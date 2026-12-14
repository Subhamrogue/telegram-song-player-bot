"""Music search, LRU-cached audio fetching, and dynamic recommendation engine."""

from __future__ import annotations

import asyncio
import base64
import hashlib
import os
import re
import tempfile
import time
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlparse

import yt_dlp

from security import validate_public_url
from storage import TrackRecord

NOISE_KEYWORDS = (
    "interview",
    "reaction",
    "making of",
    "behind the scenes",
    "teaser",
    "trailer",
    "podcast",
    "ringtone",
    "tutorial",
    "karaoke",
    "status video",
    "8d audio",
)

QUALITY_FORMATS = {
    "high": "bestaudio[ext=m4a]/bestaudio/best",
    "medium": "bestaudio[abr<=128][ext=m4a]/bestaudio[abr<=128]/bestaudio[ext=m4a]/bestaudio",
    "low": "bestaudio[abr<=64]/worstaudio/bestaudio",
}


def _is_url(value: str) -> bool:
    parsed = urlparse(value.strip())
    return parsed.scheme in ("http", "https") and bool(parsed.netloc)


def _make_track_id(url: str, title: str) -> str:
    raw = (url or title).encode("utf-8", errors="ignore")
    return hashlib.sha1(raw).hexdigest()[:12]


def _normalize_title(title: str) -> str:
    cleaned = re.sub(r"\([^)]*\)|\[[^\]]*\]", "", title.lower())
    cleaned = re.sub(r"\b(official|video|audio|lyrics?|full\s*song|hd|4k)\b", "", cleaned)
    return re.sub(r"[^a-z0-9]+", " ", cleaned).strip()


def extract_youtube_id(url: str) -> str | None:
    parsed = urlparse(url)
    host = (parsed.hostname or "").lower()
    if "youtu.be" in host:
        vid = parsed.path.lstrip("/").split("/")[0]
        return vid if len(vid) == 11 else None
    if "youtube.com" in host:
        if parsed.path == "/watch":
            vid = parse_qs(parsed.query).get("v", [""])[0]
            return vid if len(vid) == 11 else None
        for prefix in ("/shorts/", "/embed/"):
            if parsed.path.startswith(prefix):
                vid = parsed.path[len(prefix) :].split("/")[0]
                return vid if len(vid) == 11 else None
    return None


def _to_track(info: dict[str, Any]) -> TrackRecord:
    title = str(info.get("title") or "Unknown Title").strip()
    url = str(info.get("webpage_url") or info.get("url") or "").strip()
    if url and not url.startswith("http") and len(url) == 11:
        url = f"https://www.youtube.com/watch?v={url}"
    thumbs = info.get("thumbnails") or []
    thumb = str(
        info.get("thumbnail")
        or (thumbs[-1].get("url") if thumbs and isinstance(thumbs[-1], dict) else "")
        or ""
    )
    if not thumb:
        vid = extract_youtube_id(url)
        if vid:
            thumb = f"https://i.ytimg.com/vi/{vid}/hqdefault.jpg"
    release_date = str(info.get("release_date") or info.get("upload_date") or "")
    release_year = str(info.get("release_year") or (release_date[:4] if len(release_date) >= 4 else ""))
    categories = info.get("categories") or []
    genre = str(info.get("genre") or (categories[0] if categories else "") or "")
    return TrackRecord(
        track_id=_make_track_id(url, title),
        title=title,
        artist=str(info.get("artist") or info.get("uploader") or info.get("channel") or "Unknown Artist").strip(),
        album=str(info.get("album") or "").strip(),
        duration=int(info.get("duration") or 0),
        webpage_url=url,
        thumbnail=thumb,
        language=str(info.get("language") or "").strip(),
        genre=genre.strip(),
        release_year=release_year.strip(),
    )


def _resolve_cookies_path() -> str | None:
    cookies = os.getenv("YTDLP_COOKIES_FILE", "").strip()
    if cookies and Path(cookies).is_file():
        return cookies
    b64 = os.getenv("YTDLP_COOKIES_B64", "").strip()
    if b64:
        target = Path(tempfile.gettempdir()) / "pulsewave_yt_cookies.txt"
        if not target.exists():
            try:
                target.write_bytes(base64.b64decode(b64))
            except Exception:
                return None
        return str(target)
    return None


class _QuietYdlLogger:
    def debug(self, msg: str) -> None:
        pass

    def warning(self, msg: str) -> None:
        pass

    def error(self, msg: str) -> None:
        pass


def _base_ydl_opts() -> dict[str, Any]:
    opts: dict[str, Any] = {
        "quiet": True,
        "no_warnings": True,
        "logger": _QuietYdlLogger(),
        "socket_timeout": 15,
    }
    cookie_path = _resolve_cookies_path()
    if cookie_path:
        opts["cookiefile"] = cookie_path
    return opts


class MusicService:
    """Handles cached search, LRU-bounded audio caching, and dynamic song recommendations."""

    def __init__(
        self,
        download_dir: Path,
        max_duration_sec: int = 600,
        max_cache_bytes: int = 250 * 1024 * 1024,
        search_ttl_sec: int = 600,
    ) -> None:
        self.download_dir = download_dir
        self.max_duration_sec = max_duration_sec
        self.max_cache_bytes = max_cache_bytes
        self.search_ttl_sec = search_ttl_sec
        self._search_cache: dict[tuple[str, int], tuple[float, list[TrackRecord]]] = {}
        self._stream_cache: dict[tuple[str, str], tuple[str, float]] = {}
        self._download_locks: dict[str, asyncio.Lock] = {}
        self.api_calls: int = 0
        self.cache_hits: int = 0

    async def search_tracks(self, query: str, limit: int = 8) -> list[TrackRecord]:
        cleaned = query.strip()
        if not cleaned:
            raise ValueError("Search query cannot be empty.")
        if _is_url(cleaned):
            cleaned = validate_public_url(cleaned)

        key = (cleaned.lower(), limit)
        cached = self._search_cache.get(key)
        now = time.monotonic()
        if cached and now - cached[0] < self.search_ttl_sec:
            self.cache_hits += 1
            return list(cached[1])

        results = await asyncio.wait_for(
            asyncio.to_thread(self._sync_search, cleaned, limit),
            timeout=25.0,
        )
        if len(self._search_cache) > 256:
            self._search_cache.clear()
        self._search_cache[key] = (now, results)
        return list(results)

    def _sync_search(self, query: str, limit: int) -> list[TrackRecord]:
        self.api_calls += 1
        ydl_opts = {
            **_base_ydl_opts(),
            "extract_flat": True,
            "skip_download": True,
        }
        if _is_url(query):
            targets = [query]
        else:
            targets = [f"ytsearch{limit}:{query}", f"scsearch{limit}:{query}"]

        data = None
        for target in targets:
            try:
                with yt_dlp.YoutubeDL(ydl_opts) as ydl:
                    data = ydl.extract_info(target, download=False)
                if data and (data.get("entries") or _is_url(query)):
                    break
            except Exception:
                data = None
        if not data:
            return []
        entries = data.get("entries") if "entries" in data else [data]
        results: list[TrackRecord] = []
        seen_ids: set[str] = set()
        for entry in entries or []:
            if not entry:
                continue
            track = _to_track(entry)
            if not track.webpage_url or track.track_id in seen_ids:
                continue
            seen_ids.add(track.track_id)
            results.append(track)
        return results[:limit]

    async def resolve_stream_url(self, track: TrackRecord, quality: str = "high") -> str:
        """Resolve and cache a direct audio stream URL with automatic expiry parsing."""
        fmt_key = quality if quality in QUALITY_FORMATS else "high"
        cache_key = (track.track_id, fmt_key)
        now = time.time()
        cached = self._stream_cache.get(cache_key)
        if cached and cached[1] > now + 60:
            self.cache_hits += 1
            return cached[0]

        url, expires_at = await asyncio.wait_for(
            asyncio.to_thread(self._sync_resolve_stream, track.webpage_url, fmt_key),
            timeout=25.0,
        )
        self._stream_cache[cache_key] = (url, expires_at)
        return url

    def invalidate_stream_url(self, track_id: str) -> None:
        for k in [key for key in self._stream_cache if key[0] == track_id]:
            self._stream_cache.pop(k, None)

    def _sync_resolve_stream(self, webpage_url: str, quality: str) -> tuple[str, float]:
        self.api_calls += 1
        opts = {
            **_base_ydl_opts(),
            "noplaylist": True,
            "format": QUALITY_FORMATS.get(quality, QUALITY_FORMATS["high"]),
            "skip_download": True,
        }
        with yt_dlp.YoutubeDL(opts) as ydl:
            info = ydl.extract_info(webpage_url, download=False)
        if not info or not info.get("url"):
            raise ValueError("Unable to resolve playable audio stream.")
        stream_url = str(info["url"])
        exp_raw = parse_qs(urlparse(stream_url).query).get("expire", [""])[0]
        expires_at = float(exp_raw) if exp_raw.isdigit() else time.time() + 3600.0
        return stream_url, expires_at

    async def ensure_downloaded(self, track: TrackRecord, quality: str = "high") -> Path:
        """Download audio into LRU-bounded local cache for reliable seeking & Telegram sending."""
        fmt_key = quality if quality in QUALITY_FORMATS else "high"
        lock = self._download_locks.setdefault(f"{track.track_id}:{fmt_key}", asyncio.Lock())
        async with lock:
            existing = self._find_cached_file(track.track_id, fmt_key)
            if existing and existing.exists():
                existing.touch()
                self.cache_hits += 1
                return existing

            filepath = await asyncio.wait_for(
                asyncio.to_thread(self._sync_download, track, fmt_key),
                timeout=45.0,
            )
            self._evict_lru_cache()
            return filepath

    def _find_cached_file(self, track_id: str, quality: str) -> Path | None:
        if not self.download_dir.exists():
            return None
        prefix = f"{track_id}_{quality}."
        for entry in self.download_dir.iterdir():
            if entry.is_file() and entry.name.startswith(prefix):
                return entry
        return None

    def _pick_soundcloud_match(self, track: TrackRecord) -> str | None:
        clean_title = _normalize_title(track.title)
        artist = track.artist if track.artist != "Unknown Artist" else ""
        query = f"scsearch5:{clean_title} {artist}".strip()
        opts = {
            **_base_ydl_opts(),
            "extract_flat": True,
            "skip_download": True,
        }
        with yt_dlp.YoutubeDL(opts) as ydl:
            data = ydl.extract_info(query, download=False)
        entries = [e for e in ((data or {}).get("entries") or []) if e and (e.get("webpage_url") or e.get("url"))]
        if not entries:
            return None

        seed_lower = track.title.lower()
        mod_words = ("slowed", "reverb", "8d", "lofi", "nightcore", "remix", "cover", "mashup", "sped up")
        best_url: str | None = None
        best_score = -999.0
        for e in entries:
            dur = int(e.get("duration") or 0)
            if dur and (dur < 45 or dur > self.max_duration_sec):
                continue
            cand_title = str(e.get("title") or "").lower()
            score = 0.0
            if clean_title and clean_title in _normalize_title(cand_title):
                score += 3.0
            for w in mod_words:
                if w in cand_title and w not in seed_lower:
                    score -= 2.5
            if artist and artist.lower() in cand_title:
                score += 1.5
            if score > best_score:
                best_score = score
                best_url = str(e.get("webpage_url") or e.get("url"))
        return best_url

    def _sync_download(self, track: TrackRecord, quality: str) -> Path:
        self.api_calls += 1
        self.download_dir.mkdir(parents=True, exist_ok=True)
        if track.duration and track.duration > self.max_duration_sec:
            raise ValueError(f"Track '{track.title}' exceeds max duration ({self.max_duration_sec}s).")

        dl_opts = {
            **_base_ydl_opts(),
            "noplaylist": True,
            "format": QUALITY_FORMATS.get(quality, QUALITY_FORMATS["high"]),
            "outtmpl": str(self.download_dir / f"{track.track_id}_{quality}.%(ext)s"),
            "max_filesize": 48 * 1024 * 1024,
        }

        primary_err: Exception | None = None
        try:
            with yt_dlp.YoutubeDL(dl_opts) as ydl:
                info = ydl.extract_info(track.webpage_url, download=True)
                if info:
                    path = Path(ydl.prepare_filename(info))
                    if path.exists():
                        return path
        except Exception as exc:
            primary_err = exc

        # Fallback to SoundCloud when YouTube blocks cloud datacenter IPs without cookies.
        fallback_url = self._pick_soundcloud_match(track)
        if fallback_url:
            with yt_dlp.YoutubeDL(dl_opts) as ydl:
                info = ydl.extract_info(fallback_url, download=True)
                if info:
                    path = Path(ydl.prepare_filename(info))
                    if path.exists():
                        return path

        if primary_err:
            raise primary_err
        raise RuntimeError("Audio download failed across all sources.")

    def _evict_lru_cache(self) -> None:
        if not self.download_dir.exists():
            return
        files = [p for p in self.download_dir.iterdir() if p.is_file()]
        total = sum(p.stat().st_size for p in files)
        if total <= self.max_cache_bytes:
            return
        files.sort(key=lambda p: p.stat().st_mtime)
        for f in files:
            if total <= int(self.max_cache_bytes * 0.8):
                break
            size = f.stat().st_size
            f.unlink(missing_ok=True)
            total -= size

    def cache_stats(self) -> dict[str, Any]:
        if not self.download_dir.exists():
            return {"files": 0, "size_mb": 0.0, "api_calls": self.api_calls, "cache_hits": self.cache_hits}
        files = [p for p in self.download_dir.iterdir() if p.is_file()]
        total = sum(p.stat().st_size for p in files)
        return {
            "files": len(files),
            "size_mb": round(total / (1024 * 1024), 2),
            "api_calls": self.api_calls,
            "cache_hits": self.cache_hits,
        }

    # --- Intelligent Dynamic Recommendation Engine ---
    async def recommend_tracks(
        self,
        seed_track: TrackRecord,
        *,
        exclude_ids: set[str] | None = None,
        exclude_titles: set[str] | None = None,
        preferred_artists: list[str] | None = None,
        count: int = 8,
    ) -> list[TrackRecord]:
        """Dynamically fetch, filter, and rank related songs without hardcoding."""
        candidates = await asyncio.wait_for(
            asyncio.to_thread(self._sync_fetch_related_candidates, seed_track),
            timeout=25.0,
        )
        return self.rank_and_filter_candidates(
            candidates,
            seed_track=seed_track,
            exclude_ids=exclude_ids or set(),
            exclude_titles=exclude_titles or set(),
            preferred_artists=preferred_artists or [],
            count=count,
        )

    def _sync_fetch_related_candidates(self, seed_track: TrackRecord) -> list[TrackRecord]:
        collected: list[TrackRecord] = []
        vid = extract_youtube_id(seed_track.webpage_url)
        ydl_opts = {
            **_base_ydl_opts(),
            "extract_flat": True,
            "skip_download": True,
            "playlistend": 22,
        }

        if vid:
            self.api_calls += 1
            mix_url = f"https://www.youtube.com/watch?v={vid}&list=RD{vid}"
            try:
                with yt_dlp.YoutubeDL(ydl_opts) as ydl:
                    mix_data = ydl.extract_info(mix_url, download=False)
                for entry in (mix_data or {}).get("entries") or []:
                    if entry:
                        t = _to_track(entry)
                        if t.webpage_url:
                            collected.append(t)
            except Exception:
                pass

        if len(collected) < 8:
            self.api_calls += 1
            artist_part = seed_track.artist if seed_track.artist != "Unknown Artist" else ""
            search_q = f"ytsearch15:{artist_part} {_normalize_title(seed_track.title)} similar songs audio".strip()
            try:
                with yt_dlp.YoutubeDL(ydl_opts) as ydl:
                    sdata = ydl.extract_info(search_q, download=False)
                for entry in (sdata or {}).get("entries") or []:
                    if entry:
                        t = _to_track(entry)
                        if t.webpage_url:
                            collected.append(t)
            except Exception:
                pass

        return collected

    def rank_and_filter_candidates(
        self,
        candidates: list[TrackRecord],
        *,
        seed_track: TrackRecord,
        exclude_ids: set[str],
        exclude_titles: set[str],
        preferred_artists: list[str],
        count: int = 8,
    ) -> list[TrackRecord]:
        """Pure scoring & deduplication pipeline suitable for unit testing."""
        seed_norm = _normalize_title(seed_track.title)
        seed_lower = seed_track.title.lower()
        seed_artist_lower = seed_track.artist.lower()
        pref_set = {a.lower() for a in preferred_artists if a}

        blocked_ids = set(exclude_ids) | {seed_track.track_id}
        blocked_titles = {_normalize_title(t) for t in exclude_titles} | {seed_norm}

        scored: list[tuple[float, TrackRecord]] = []
        seen_norms: set[str] = set()

        for cand in candidates:
            if cand.track_id in blocked_ids:
                continue
            if cand.duration and (cand.duration < 45 or cand.duration > self.max_duration_sec):
                continue

            norm = _normalize_title(cand.title)
            if not norm or norm in blocked_titles or norm in seen_norms:
                continue

            lower_title = cand.title.lower()
            if any(noise in lower_title and noise not in seed_lower for noise in NOISE_KEYWORDS):
                continue

            seen_norms.add(norm)
            score = 1.0
            cand_artist = cand.artist.lower()
            if seed_artist_lower and seed_artist_lower != "unknown artist":
                if seed_artist_lower in cand_artist or cand_artist in seed_artist_lower:
                    score += 2.5
                elif seed_artist_lower in lower_title:
                    score += 1.8
            if cand_artist in pref_set:
                score += 1.5
            if seed_track.genre and cand.genre and seed_track.genre.lower() == cand.genre.lower():
                score += 1.2
            if seed_track.language and cand.language and seed_track.language.lower() == cand.language.lower():
                score += 1.2
            scored.append((score, cand))

        scored.sort(key=lambda pair: pair[0], reverse=True)

        # Diversify so the same artist doesn't dominate >2 consecutive slots.
        selected: list[TrackRecord] = []
        deferred: list[TrackRecord] = []
        for _, cand in scored:
            if (
                len(selected) >= 2
                and selected[-1].artist.lower() == cand.artist.lower()
                and selected[-2].artist.lower() == cand.artist.lower()
            ):
                deferred.append(cand)
            else:
                selected.append(cand)
            if len(selected) >= count:
                break

        for cand in deferred:
            if len(selected) >= count:
                break
            selected.append(cand)

        return selected[:count]
