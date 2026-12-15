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

LABEL_CHANNELS = (
    "zee music",
    "t-series",
    "sony music",
    "yrf",
    "tips official",
    "tips music",
    "saregama",
    "speed records",
    "desi music",
    "7clouds",
    "romance rewind",
    "love & lyrics",
    "musiclife",
    "kollabz",
    "unknown artist",
    "vevo",
    "topic",
)

MODIFIER_WORDS = ("slowed", "reverb", "8d", "lofi", "nightcore", "remix", "cover", "mashup", "sped up", "instrumental")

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


NOISE_WORDS_RE = re.compile(
    r"\b(official|video|audio|lyrics?|full\s*song|hd|4k|8k|mv|new\s*hindi\s*song|hindi\s*song|punjabi\s*song|"
    r"latest|song|original|hitsong|hindisong|viralsong|growth|10\s*minutes?|looped?|loop|best\s*part|20\d\d)\b",
    flags=re.I,
)
EXTRA_SEARCH_NOISE = NOISE_KEYWORDS + ("loop", "looped", "10 minutes", "best part", "qawwali", "jukebox", "mashup")


def _clean_tokens(text: str) -> list[str]:
    cleaned = NOISE_WORDS_RE.sub(" ", text or "")
    cleaned = re.sub(r"\([^)]*\)|\[[^\]]*\]", " ", cleaned)
    cleaned = re.sub(r"[^a-zA-Z0-9\s]+", " ", cleaned).lower()
    return [w for w in cleaned.split() if len(w) >= 2]


def extract_clean_song_queries(title: str, artist: str = "") -> list[str]:
    """Extract progressive short queries from noisy YouTube titles for fallback search."""
    parts = [p.strip() for p in re.split(r"[|:\-–—•/]", title) if p.strip()]
    generic_heads = {"full audio", "full song", "official", "official video", "official audio", "lyric", "lyrics", "song"}
    head_idx = 0
    if parts and parts[0].lower() in generic_heads and len(parts) > 1:
        head_idx = 1
    head_raw = parts[head_idx] if parts else title

    head = re.sub(r"\([^)]*\)|\[[^\]]*\]", "", head_raw)
    head = re.sub(r"\b(?:ft\.?|feat\.?)\b.*$", "", head, flags=re.I)
    head = NOISE_WORDS_RE.sub("", head)
    head = re.sub(r"[^a-zA-Z0-9\s]+", " ", head)
    head = re.sub(r"\s+", " ", head).strip()

    sub_tokens: list[str] = []
    for seg in parts[head_idx + 1 :]:
        seg_c = NOISE_WORDS_RE.sub(" ", re.sub(r"\([^)]*\)|\[[^\]]*\]", " ", seg))
        seg_c = re.sub(r"#\w+", " ", seg_c)
        seg_c = re.sub(r"[^a-zA-Z0-9\s]+", " ", seg_c).strip()
        for w in seg_c.split():
            if len(w) >= 2 and w.lower() not in sub_tokens and w.lower() not in head.lower().split():
                sub_tokens.append(w)

    clean_artist = re.sub(r"[^a-zA-Z0-9\s]+", " ", artist or "").strip()
    artist_lower = clean_artist.lower()
    use_artist = bool(clean_artist) and not any(lbl in artist_lower for lbl in LABEL_CHANNELS)

    queries: list[str] = []
    seen: set[str] = set()

    def _push(q: str) -> None:
        q = re.sub(r"\s+", " ", q).strip()
        if q and q.lower() not in seen:
            seen.add(q.lower())
            queries.append(q)

    if head and use_artist and clean_artist.lower() not in head.lower():
        _push(f"{head} {clean_artist}")
    if head:
        _push(head)
    if head and sub_tokens:
        _push(f"{head} {' '.join(sub_tokens[:2])}")
    words = head.split()
    if len(words) > 3:
        _push(" ".join(words[:3]))
    if not queries and title.strip():
        _push(title.strip()[:48])
    return queries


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
        target = Path(tempfile.gettempdir()) / "music_by_relax_yt_cookies.txt"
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


def _has_yt_cookies() -> bool:
    return bool(_resolve_cookies_path())


def _base_ydl_opts(use_yt_alt_clients: bool = False, *, fast: bool = False) -> dict[str, Any]:
    opts: dict[str, Any] = {
        "quiet": True,
        "no_warnings": True,
        "logger": _QuietYdlLogger(),
        "socket_timeout": 8 if fast else 12,
        "retries": 1,
        "fragment_retries": 1,
    }
    cookie_path = _resolve_cookies_path()
    if cookie_path:
        opts["cookiefile"] = cookie_path
    elif use_yt_alt_clients:
        opts["extractor_args"] = {"youtube": {"player_client": ["tv_embedded", "android_vr"]}}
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
        self._failed_downloads: dict[str, float] = {}
        self.api_calls: int = 0
        self.cache_hits: int = 0
        self.enable_youtube: bool = True
        self.enable_soundcloud: bool = True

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
            try:
                with yt_dlp.YoutubeDL(ydl_opts) as ydl:
                    data = ydl.extract_info(query, download=False)
            except Exception:
                data = None
            if not data:
                return []
            entries = data.get("entries") if "entries" in data else [data]
            out: list[TrackRecord] = []
            seen: set[str] = set()
            for entry in entries or []:
                if not entry:
                    continue
                t = _to_track(entry)
                if t.webpage_url and t.track_id not in seen:
                    seen.add(t.track_id)
                    out.append(t)
            return out[:limit]

        q_low = query.lower()
        sc_tracks: list[TrackRecord] = []
        yt_tracks: list[TrackRecord] = []

        # Search enabled audio sources; skip 30s Go+ SoundCloud previews.
        search_targets: list[tuple[str, list[TrackRecord]]] = []
        if self.enable_soundcloud:
            search_targets.append((f"scsearch{limit}:{query}", sc_tracks))
        if self.enable_youtube:
            search_targets.append((f"ytsearch{limit}:{query}", yt_tracks))

        for source_prefix, bucket in search_targets:
            try:
                with yt_dlp.YoutubeDL(ydl_opts) as ydl:
                    data = ydl.extract_info(source_prefix, download=False)
                for entry in (data or {}).get("entries") or []:
                    if not entry:
                        continue
                    t = _to_track(entry)
                    if not t.webpage_url:
                        continue
                    if "soundcloud.com" in t.webpage_url.lower() and t.duration and t.duration < 45:
                        continue
                    bucket.append(t)
            except Exception:
                pass

        def _search_relevance(t: TrackRecord, is_sc: bool) -> float:
            q_tokens = _clean_tokens(query)
            hay_tokens = set(_clean_tokens(f"{t.title} {t.artist}"))
            title_tokens = _clean_tokens(t.title)
            matched = sum(1 for w in q_tokens if w in hay_tokens)
            recall = matched / max(1, len(q_tokens))
            precision = sum(1 for w in title_tokens if w in q_tokens) / max(1, len(title_tokens))
            score = recall * 6.0 + precision * 2.5
            tl = t.title.lower()
            for nw in EXTRA_SEARCH_NOISE + MODIFIER_WORDS:
                if nw in tl and nw not in q_low:
                    score -= 3.0
            if t.duration and (t.duration < 45 or t.duration > self.max_duration_sec):
                score -= 2.5
            if is_sc and not _has_yt_cookies() and recall >= 0.65:
                score += 0.6
            return score

        ranked_pool: list[tuple[float, TrackRecord]] = []
        seen_ids: set[str] = set()
        for t in sc_tracks:
            if t.track_id not in seen_ids:
                seen_ids.add(t.track_id)
                ranked_pool.append((_search_relevance(t, is_sc=True), t))
        for t in yt_tracks:
            if t.track_id not in seen_ids:
                seen_ids.add(t.track_id)
                ranked_pool.append((_search_relevance(t, is_sc=False), t))
        ranked_pool.sort(key=lambda item: item[0], reverse=True)
        return [t for _, t in ranked_pool[:limit]]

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
        fail_key = f"{track.track_id}:{fmt_key}"
        lock = self._download_locks.setdefault(fail_key, asyncio.Lock())
        async with lock:
            existing = self._find_cached_file(track.track_id, fmt_key)
            if existing and existing.exists():
                existing.touch()
                self.cache_hits += 1
                return existing

            failed_until = self._failed_downloads.get(fail_key, 0.0)
            if failed_until > time.monotonic():
                raise RuntimeError("Track stream temporarily unavailable.")

            try:
                filepath = await asyncio.wait_for(
                    asyncio.to_thread(self._sync_download, track, fmt_key),
                    timeout=26.0,
                )
            except Exception:
                self._failed_downloads[fail_key] = time.monotonic() + 180.0
                raise
            self._failed_downloads.pop(fail_key, None)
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

    def _pick_soundcloud_candidates(self, track: TrackRecord, max_results: int = 2) -> list[str]:
        queries = extract_clean_song_queries(track.title, track.artist)
        if not queries:
            return []
        opts = {
            **_base_ydl_opts(fast=True),
            "extract_flat": True,
            "skip_download": True,
        }
        seed_lower = track.title.lower()
        artist = track.artist if track.artist != "Unknown Artist" else ""
        artist_is_label = any(lbl in artist.lower() for lbl in LABEL_CHANNELS)
        artist_words = set() if artist_is_label else set(_clean_tokens(artist))

        # Core song title tokens (from primary segment) + subtitle/artist tokens (after : or |)
        parts = [p.strip() for p in re.split(r"[|:\-–—•/]", track.title) if p.strip()]
        generic_heads = {"full audio", "full song", "official", "official video", "official audio", "lyric", "lyrics", "song"}
        head_idx = 1 if parts and parts[0].lower() in generic_heads and len(parts) > 1 else 0
        head_words = set(_clean_tokens(parts[head_idx] if parts else track.title))
        if not head_words:
            head_words = set(_clean_tokens(queries[0]))
        subtitle_words: set[str] = set()
        for seg in parts[head_idx + 1 :]:
            subtitle_words.update(_clean_tokens(re.sub(r"#\w+", " ", seg)))
        hint_artist_words = artist_words | (subtitle_words - head_words)
        allowed_words = head_words | subtitle_words | artist_words

        scored: list[tuple[float, str]] = []
        seen_urls: set[str] = set()

        for q_idx, q in enumerate(queries[:2]):
            try:
                with yt_dlp.YoutubeDL(opts) as ydl:
                    data = ydl.extract_info(f"scsearch6:{q}", download=False)
            except Exception:
                continue
            entries = [e for e in ((data or {}).get("entries") or []) if e and (e.get("webpage_url") or e.get("url"))]
            for e in entries:
                url = str(e.get("webpage_url") or e.get("url"))
                if url in seen_urls:
                    continue
                seen_urls.add(url)
                dur = int(e.get("duration") or 0)
                if dur and (dur < 45 or dur > self.max_duration_sec):
                    continue
                # Guard 1: Duration must plausibly match the requested song so unrelated remixes/medleys are rejected.
                if track.duration > 0 and dur > 0:
                    max_diff = max(25, int(track.duration * 0.22))
                    if abs(dur - track.duration) > max_diff:
                        continue

                cand_title_raw = str(e.get("title") or "")
                cand_title_lower = cand_title_raw.lower()
                cand_artist_raw = str(e.get("uploader") or e.get("artist") or "")
                cand_title_tokens = _clean_tokens(cand_title_raw)
                cand_title_set = set(cand_title_tokens)
                cand_artist_set = set(_clean_tokens(cand_artist_raw))
                cand_hay_set = cand_title_set | cand_artist_set

                if not cand_title_tokens or not head_words:
                    continue

                # Guard 2: Reject unsolicited covers/karaoke/instrumental/loops when not in original seed title.
                if any(
                    nw in cand_title_lower and nw not in seed_lower
                    for nw in ("cover", "karaoke", "instrumental", "10 minutes", "loop", "qawwali", "mashup", "jukebox")
                ):
                    continue

                # Guard 3: Require all (or >= 80% for long titles) core title words to be present in candidate title.
                head_matches = sum(1 for w in head_words if w in cand_title_set)
                min_head_required = len(head_words) if len(head_words) <= 3 else max(3, int(len(head_words) * 0.8 + 0.999))
                if head_matches < min_head_required:
                    continue

                # Guard 4: Precision check — reject unrelated titles that merely happen to contain common words like "karta hoon".
                matched_in_cand = sum(1 for w in cand_title_tokens if w in allowed_words)
                precision = matched_in_cand / max(1, len(cand_title_tokens))
                artist_match_count = sum(1 for w in hint_artist_words if w in cand_hay_set)
                min_precision = 0.78 if (len(head_words) <= 2 and artist_match_count == 0) else 0.65
                if precision < min_precision:
                    continue

                score = precision * 5.0 + head_matches * 1.5 + artist_match_count * 2.5 - q_idx * 0.25
                for w in MODIFIER_WORDS:
                    if w in cand_title_lower and w not in seed_lower:
                        score -= 3.5
                scored.append((score, url))

        scored.sort(key=lambda pair: pair[0], reverse=True)
        return [u for _, u in scored[:max_results]]

    def _pick_soundcloud_match(self, track: TrackRecord) -> str | None:
        cands = self._pick_soundcloud_candidates(track, max_results=1)
        return cands[0] if cands else None

    def _try_ytdlp_download(self, url: str, quality: str, track_id: str, *, use_yt_alt_clients: bool = False) -> Path | None:
        dl_opts = {
            **_base_ydl_opts(use_yt_alt_clients=use_yt_alt_clients),
            "noplaylist": True,
            "format": QUALITY_FORMATS.get(quality, QUALITY_FORMATS["high"]),
            "outtmpl": str(self.download_dir / f"{track_id}_{quality}.%(ext)s"),
            "max_filesize": 48 * 1024 * 1024,
        }
        with yt_dlp.YoutubeDL(dl_opts) as ydl:
            info = ydl.extract_info(url, download=True)
            if info:
                path = Path(ydl.prepare_filename(info))
                if path.exists():
                    return path
        return None

    def _sync_download(self, track: TrackRecord, quality: str) -> Path:
        self.api_calls += 1
        self.download_dir.mkdir(parents=True, exist_ok=True)
        if track.duration and track.duration > self.max_duration_sec:
            raise ValueError(f"Track '{track.title}' exceeds max duration ({self.max_duration_sec}s).")

        primary_err: Exception | None = None
        is_yt = bool(extract_youtube_id(track.webpage_url) or "youtube.com" in track.webpage_url.lower() or "youtu.be" in track.webpage_url.lower())

        try:
            path = self._try_ytdlp_download(track.webpage_url, quality, track.track_id)
            if path:
                return path
        except Exception as exc:
            primary_err = exc

        # Tier 2: Retry YouTube with alternative player clients if no cookies configured.
        if is_yt and not _has_yt_cookies():
            try:
                path = self._try_ytdlp_download(track.webpage_url, quality, track.track_id, use_yt_alt_clients=True)
                if path:
                    return path
            except Exception as exc:
                primary_err = primary_err or exc

        # Tier 3: Clean short-query SoundCloud fallback (handles noisy Bollywood/YouTube titles).
        if self.enable_soundcloud and "soundcloud.com" not in track.webpage_url.lower():
            for sc_url in self._pick_soundcloud_candidates(track, max_results=2):
                try:
                    path = self._try_ytdlp_download(sc_url, quality, track.track_id)
                    if path:
                        return path
                except Exception:
                    continue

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

    def clear_track_cache(self, track_id: str) -> int:
        self.invalidate_stream_url(track_id)
        for k in [key for key in self._failed_downloads if key.startswith(f"{track_id}:")]:
            self._failed_downloads.pop(k, None)
        if not self.download_dir.exists():
            return 0
        removed = 0
        for entry in self.download_dir.iterdir():
            if entry.is_file() and entry.name.startswith(f"{track_id}_"):
                entry.unlink(missing_ok=True)
                removed += 1
        return removed

    def purge_cache(self) -> int:
        self._stream_cache.clear()
        self._failed_downloads.clear()
        if not self.download_dir.exists():
            return 0
        removed = 0
        for entry in self.download_dir.iterdir():
            if entry.is_file():
                entry.unlink(missing_ok=True)
                removed += 1
        return removed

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

        if self.enable_soundcloud and not _has_yt_cookies():
            clean_queries = extract_clean_song_queries(seed_track.title, seed_track.artist)
            sc_q = clean_queries[0] if clean_queries else seed_track.title
            self.api_calls += 1
            try:
                with yt_dlp.YoutubeDL(ydl_opts) as ydl:
                    sdata = ydl.extract_info(f"scsearch12:{sc_q}", download=False)
                for entry in (sdata or {}).get("entries") or []:
                    if entry:
                        t = _to_track(entry)
                        if t.webpage_url and not (t.duration and t.duration < 45):
                            collected.append(t)
            except Exception:
                pass

        if self.enable_youtube and vid:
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
