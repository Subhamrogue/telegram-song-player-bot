"""Verified multi-source music search, provider-isolated caching, and recommendation engine."""

from __future__ import annotations

import asyncio
import base64
import hashlib
import html
import json
import logging
import math
import os
import re
import subprocess
import tempfile
import time
import urllib.parse
import urllib.request
from collections import deque
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlparse

import yt_dlp

from security import validate_public_url
from storage import TrackRecord

logger = logging.getLogger(__name__)

CACHE_VERSION = "v7"
AUDIUS_HOSTS = (
    "https://api.audius.co",
    "https://discoveryprovider.audius.co",
    "https://discoveryprovider2.audius.co",
    "https://discoveryprovider3.audius.co",
)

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

MODIFIER_WORDS = (
    "slowed",
    "reverb",
    "reverbed",
    "slowreverb",
    "8d",
    "16d",
    "3d audio",
    "bass boosted",
    "lofi",
    "lo-fi",
    "nightcore",
    "remix",
    "olivermix",
    "club mix",
    "cover",
    "fingerstyle",
    "unplugged",
    "acoustic",
    "revisited",
    "mashup",
    "sped up",
    "instrumental",
    "remake",
    "karaoke",
    "loop",
    "looped",
    "10 minutes",
    "qawwali",
    "jukebox",
    "status",
    "bhojpuri",
    "rework",
    "re'work",
    "dj",
    "mashup",
    "medley",
    "nonstop",
    "non-stop",
)

MODIFIER_SUBSTRINGS = (
    "slowed",
    "reverb",
    "remix",
    "emix",
    "mashup",
    "lofi",
    "lo-fi",
    "nightcore",
    "karaoke",
    "accoustic",
    "acoustic",
    "flute",
    "instrumental",
)


def _has_unsolicited_modifier(title_low: str, q_low: str = "") -> bool:
    if any(re.search(rf"\b{re.escape(w)}\b", title_low) and w not in q_low for w in MODIFIER_WORDS):
        return True
    if any(sub in title_low and sub not in q_low for sub in MODIFIER_SUBSTRINGS):
        return True
    return False

NOISE_WORDS_RE = re.compile(
    r"\b(official|video|audio|lyrics?|lyrical|full\s*song|hd|4k|8k|mv|new\s*hindi\s*song|hindi\s*song|punjabi\s*song|"
    r"telugu\s*song|bengali\s*song|tamil\s*song|malayalam\s*song|latest|song|original|motion|picture|soundtrack|"
    r"single|ep|deluxe|edition|version|sad|happy|hindi|punjabi|telugu|bengali|tamil|malayalam|hitsong|hindisong|"
    r"viralsong|growth|10\s*minutes?|looped?|loop|best\s*part|from|movie|in\s*cinemas|19th\s*july|"
    r"128k|160k|192k|256k|320k|128|160|192|256|320|kbps|mp3|m4a|flac|wav|20\d\d)\b",
    flags=re.I,
)
EXTRA_SEARCH_NOISE = NOISE_KEYWORDS + ("loop", "looped", "10 minutes", "best part", "qawwali", "jukebox", "mashup")

QUALITY_FORMATS = {
    "high": "bestaudio[protocol^=http][ext=mp3]/bestaudio[protocol^=http][ext=m4a]/bestaudio[ext=mp3]/bestaudio[ext=m4a]/bestaudio/best",
    "medium": "bestaudio[protocol^=http][abr<=128]/bestaudio[ext=mp3][abr<=128]/bestaudio[ext=m4a][abr<=128]/bestaudio[abr<=128]/bestaudio[ext=m4a]/bestaudio",
    "low": "bestaudio[ext=m4a][abr<=64]/bestaudio[abr<=64]/worstaudio/bestaudio",
}


def _validate_audio_bytes_header(hdr: bytes) -> bool:
    """Return True if leading bytes match an audio container/stream and not HTML/JSON/CMAF init stub."""
    if not hdr or len(hdr) < 8:
        return False
    low = hdr[:64].lstrip().lower()
    if low.startswith(b"{") or low.startswith(b"<") or b"styp" in hdr[:24]:
        return False
    if b"ftyp" in hdr[:24] or b"moov" in hdr[:64] or hdr[:3] == b"ID3" or hdr[:4] in (b"OggS", b"fLaC", b"ADIF"):
        return True
    # Raw MPEG ADTS / MP3 frame sync
    return hdr[0] == 0xFF and (hdr[1] & 0xE0) == 0xE0


def _validate_audio_file(path: Path, expected_duration: int) -> None:
    """Verify the downloaded container and reject audio that ends too early."""
    if not path.exists() or not path.is_file():
        raise ValueError("Audio file missing after download.")
    size = path.stat().st_size
    min_size = 100 * 1024 if expected_duration >= 45 else 4096
    if size < min_size:
        path.unlink(missing_ok=True)
        raise ValueError(f"Audio stream incomplete ({size} bytes < {min_size}).")
    with path.open("rb") as fh:
        hdr = fh.read(64)
    if not _validate_audio_bytes_header(hdr):
        path.unlink(missing_ok=True)
        raise ValueError("Downloaded stream is not a valid audio container.")

    try:
        probe = subprocess.run(
            [
                "ffprobe", "-v", "error", "-select_streams", "a:0",
                "-show_entries", "stream=duration:format=duration", "-of", "json", str(path),
            ],
            capture_output=True,
            check=True,
            text=True,
            timeout=6,
        )
        media = json.loads(probe.stdout)
        stream = media["streams"][0]
        duration = stream.get("duration")
        if not duration or duration == "N/A":
            duration = media.get("format", {}).get("duration")
        actual_duration = float(duration)
    except (OSError, subprocess.SubprocessError, KeyError, IndexError, TypeError, ValueError) as exc:
        path.unlink(missing_ok=True)
        raise ValueError("Could not verify the downloaded audio duration.") from exc

    minimum_duration = expected_duration * 0.8 if expected_duration > 0 else 45.0
    if not math.isfinite(actual_duration) or actual_duration < minimum_duration:
        path.unlink(missing_ok=True)
        raise ValueError(f"Audio stream is too short ({actual_duration:.0f}s).")


def _is_url(value: str) -> bool:
    parsed = urlparse(value.strip())
    return parsed.scheme in ("http", "https") and bool(parsed.netloc)


def _clean_tokens(text: str) -> list[str]:
    decoded = urllib.parse.unquote(text or "").replace("_", " ")
    cleaned = re.sub(r"\([^)]*\)|\[[^\]]*\]", " ", decoded)
    cleaned = NOISE_WORDS_RE.sub(" ", cleaned)
    cleaned = re.sub(r"[^a-zA-Z0-9\s]+", " ", cleaned).lower()
    return [w for w in cleaned.split() if len(w) >= 2]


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


def _make_provider_track_id(provider: str, provider_id: str, url: str, title: str) -> str:
    clean_pid = re.sub(r"[^a-zA-Z0-9_-]", "", str(provider_id or ""))
    if provider == "youtube":
        vid = extract_youtube_id(url) or clean_pid
        if vid:
            return f"yt_{vid}"
    elif provider == "audius" and clean_pid:
        return f"au_{clean_pid}"
    elif provider == "hearthis" and clean_pid:
        return f"ht_{clean_pid}"
    elif provider == "archive" and clean_pid:
        return f"ia_{clean_pid}"
    elif provider == "jamendo" and clean_pid:
        return f"jm_{clean_pid}"
    elif provider == "soundcloud" and clean_pid:
        return f"sc_{clean_pid}"
    raw = f"{provider}:{url or title}".encode("utf-8", errors="ignore")
    prefix = {"youtube": "yt", "audius": "au", "hearthis": "ht", "archive": "ia", "jamendo": "jm", "soundcloud": "sc"}.get(provider, "tr")
    return f"{prefix}_{hashlib.sha1(raw).hexdigest()[:12]}"


def _infer_provider(url: str, track_id: str = "") -> str:
    low_u = (url or "").lower()
    if track_id.startswith("au_") or "audius.co" in low_u or ("audius" in low_u and "/v1/tracks/" in low_u):
        return "audius"
    if track_id.startswith("ht_") or "hearthis.at" in low_u or "hearthis.app" in low_u:
        return "hearthis"
    if track_id.startswith("ia_") or "archive.org" in low_u:
        return "archive"
    if track_id.startswith("jm_") or "jamendo.com" in low_u:
        return "jamendo"
    if track_id.startswith("it_") or track_id.startswith("meta_") or "apple.com" in low_u:
        return "itunes"
    if track_id.startswith("sc_") or "soundcloud.com" in low_u:
        return "soundcloud"
    if track_id.startswith("yt_") or extract_youtube_id(url) or "youtube.com" in low_u or "youtu.be" in low_u:
        return "youtube"
    return "unknown"


def _infer_provider_id(track: TrackRecord) -> str:
    prov = _infer_provider(track.webpage_url, track.track_id)
    if "_" in track.track_id:
        return track.track_id.split("_", 1)[1]
    if prov == "youtube":
        return extract_youtube_id(track.webpage_url) or track.track_id
    return track.track_id


def _parse_iso8601_duration(dur_str: str) -> int:
    m = re.match(r"^PT(?:(\d+)H)?(?:(\d+)M)?(?:(\d+)S)?$", (dur_str or "").strip().upper())
    if not m:
        return 0
    return int(m.group(1) or 0) * 3600 + int(m.group(2) or 0) * 60 + int(m.group(3) or 0)


def enrich_track_dict(track: TrackRecord) -> dict[str, Any]:
    """Attach verified full-length source identity without previews or external redirects."""
    d = track.to_dict()
    provider = _infer_provider(track.webpage_url, track.track_id)
    provider_id = _infer_provider_id(track)
    yt_iframe = provider == "youtube" and not _has_yt_cookies()
    labels = {
        "soundcloud": "Audio • SoundCloud",
        "audius": "Audio • Audius",
        "hearthis": "Audio • Hearthis",
        "archive": "Audio • Archive",
        "jamendo": "Audio • Jamendo",
        "youtube": "YouTube Player" if yt_iframe else "Audio • YouTube",
    }
    d.update(
        {
            "provider": provider,
            "provider_id": provider_id,
            "playback_type": "full",
            "playback_mode": "youtube_iframe" if yt_iframe else "audio",
            "supports_background": not yt_iframe,
            "youtube_id": provider_id if provider == "youtube" else "",
            "source_badge": labels.get(provider, "Audio"),
        }
    )
    return d


def extract_clean_song_queries(title: str, artist: str = "") -> list[str]:
    """Extract progressive short queries from noisy YouTube titles."""
    parts = [p.strip() for p in re.split(r"[|:\-–—•/]", title) if p.strip()]
    generic_heads = {"full audio", "full song", "official", "official video", "official audio", "lyric", "lyrics", "song"}
    head_idx = 1 if parts and parts[0].lower() in generic_heads and len(parts) > 1 else 0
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


def _to_track(info: dict[str, Any], *, provider_hint: str = "") -> TrackRecord:
    title = str(info.get("title") or "Unknown Title").strip()
    url = str(info.get("webpage_url") or info.get("url") or "").strip()
    if url and not url.startswith("http") and len(url) == 11:
        url = f"https://www.youtube.com/watch?v={url}"
    provider = provider_hint or _infer_provider(url)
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
    raw_pid = str(info.get("id") or "")
    return TrackRecord(
        track_id=_make_provider_track_id(provider, raw_pid, url, title),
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


def _lookup_canonical_metadata_sync(query: str, limit: int = 6) -> list[tuple[TrackRecord, int]]:
    """Query Apple iTunes Search API strictly for canonical song metadata (title, artist, album, duration, artwork). Zero audio playback."""
    out: list[tuple[TrackRecord, int]] = []
    seen_ids: set[str] = set()
    for country in ("IN", "US"):
        if out:
            break
        url = (
            f"https://itunes.apple.com/search?media=music&entity=song"
            f"&limit={max(4, min(limit, 12))}&country={country}&term={urllib.parse.quote(query)}"
        )
        try:
            req = urllib.request.Request(url, headers={"User-Agent": "MusicByRelax/5.0"})
            with urllib.request.urlopen(req, timeout=6) as resp:
                payload = json.loads(resp.read().decode("utf-8", errors="replace"))
        except Exception:
            continue

        for item in payload.get("results") or []:
            tid = item.get("trackId")
            title = str(item.get("trackName") or "").strip()
            artist = str(item.get("artistName") or "Unknown Artist").strip()
            if not tid or not title:
                continue
            canonical_dur = int(round(float(item.get("trackTimeMillis") or 0) / 1000.0))
            if canonical_dur < 45:
                continue
            art = str(item.get("artworkUrl100") or item.get("artworkUrl60") or "")
            if "100x100bb" in art:
                art = art.replace("100x100bb", "600x600bb")
            rel = str(item.get("releaseDate") or "")
            trk = TrackRecord(
                track_id=f"meta_{tid}",
                title=title,
                artist=artist,
                album=str(item.get("collectionName") or "").strip(),
                duration=canonical_dur,
                webpage_url="",
                thumbnail=art,
                genre=str(item.get("primaryGenreName") or "").strip(),
                release_year=rel[:4] if len(rel) >= 4 else "",
            )
            if trk.track_id not in seen_ids:
                seen_ids.add(trk.track_id)
                out.append((trk, canonical_dur))
    q_low = (query or "").lower()
    out.sort(
        key=lambda pair: sum(
            1
            for w in MODIFIER_WORDS + ("flip", "dance mix", "chill", "stripped")
            if re.search(rf"\b{re.escape(w)}\b", f"{pair[0].title} {pair[0].album}".lower()) and w not in q_low
        )
    )
    return out[:limit]


_search_itunes_sync = _lookup_canonical_metadata_sync


def _parse_ia_duration(raw: Any) -> int:
    s = str(raw or "").strip()
    if not s:
        return 0
    if ":" in s:
        parts = s.split(":")
        try:
            if len(parts) == 2:
                return int(float(parts[0]) * 60 + float(parts[1]))
            if len(parts) == 3:
                return int(float(parts[0]) * 3600 + float(parts[1]) * 60 + float(parts[2]))
        except ValueError:
            return 0
    try:
        return int(round(float(s)))
    except ValueError:
        return 0


def _search_hearthis_sync(query: str, limit: int = 6) -> list[TrackRecord]:
    """Query Hearthis.at open public search API for full-length MP3 tracks."""
    out: list[TrackRecord] = []
    seen: set[str] = set()
    hdrs = {"User-Agent": "Mozilla/5.0 (compatible; MusicByRelax/5.0)"}
    try:
        url = f"https://api-v2.hearthis.at/search/?t={urllib.parse.quote(query)}&count={max(4, min(limit, 12))}"
        req = urllib.request.Request(url, headers=hdrs)
        with urllib.request.urlopen(req, timeout=7) as resp:
            data = json.loads(resp.read().decode("utf-8", errors="replace"))
    except Exception:
        return []
    if not isinstance(data, list):
        return []
    for item in data:
        if not isinstance(item, dict):
            continue
        tid = str(item.get("id") or "").strip()
        title = str(item.get("title") or "").strip()
        stream_url = str(item.get("stream_url") or "").strip()
        try:
            dur = int(float(item.get("duration") or 0))
        except (TypeError, ValueError):
            dur = 0
        if not tid or not title or not stream_url or dur < 45 or dur > 660:
            continue
        try:
            safe_stream = validate_public_url(stream_url)
        except ValueError:
            continue
        user = item.get("user") or {}
        artist = str(user.get("username") or "Unknown Artist").strip()
        thumb = str(item.get("artwork_url") or item.get("thumb") or "").strip()
        full_id = f"ht_{tid}"
        if full_id not in seen:
            seen.add(full_id)
            out.append(
                TrackRecord(
                    track_id=full_id,
                    title=title,
                    artist=artist,
                    album="",
                    duration=dur,
                    webpage_url=safe_stream,
                    thumbnail=thumb,
                    genre=str(item.get("genre") or "").strip(),
                )
            )
    return out[:limit]


def _search_archive_sync(query: str, limit: int = 4) -> list[TrackRecord]:
    """Query Internet Archive public audio catalog and resolve matching track MP3/M4A file metadata."""
    hdrs = {"User-Agent": "Mozilla/5.0 (compatible; MusicByRelax/5.0)"}
    q_tokens = _clean_tokens(query)
    if not q_tokens:
        return []
    try:
        full_q = f"({query}) AND mediatype:audio"
        u = f"https://archive.org/advancedsearch.php?q={urllib.parse.quote(full_q)}&fl[]=identifier,title,creator&rows=5&page=1&output=json"
        with urllib.request.urlopen(urllib.request.Request(u, headers=hdrs), timeout=6) as resp:
            docs = (json.loads(resp.read().decode("utf-8", errors="replace")).get("response") or {}).get("docs") or []
    except Exception:
        return []
    if not docs:
        return []

    def _resolve_doc(doc: dict[str, Any]) -> TrackRecord | None:
        ident = str(doc.get("identifier") or "").strip()
        if not ident:
            return None
        try:
            mu = f"https://archive.org/metadata/{urllib.parse.quote(ident)}"
            with urllib.request.urlopen(urllib.request.Request(mu, headers=hdrs), timeout=6) as resp:
                meta = json.loads(resp.read().decode("utf-8", errors="replace"))
        except Exception:
            return None
        files = meta.get("files") or []
        audio_cands = [
            f
            for f in files
            if isinstance(f, dict) and str(f.get("name") or "").lower().endswith((".mp3", ".m4a", ".ogg"))
        ]
        if not audio_cands:
            return None

        best_f = None
        best_score = -1
        for f in audio_cands:
            dur_f = _parse_ia_duration(f.get("length"))
            if dur_f < 45 or dur_f > 660:
                continue
            fname = str(f.get("name") or "")
            ftitle = str(f.get("title") or Path(fname).stem)
            ftoks = set(_clean_tokens(f"{ftitle} {Path(fname).stem}"))
            ov = sum(1 for w in q_tokens if w in ftoks)
            if ov > best_score:
                best_score = ov
                best_f = f

        if not best_f or best_score < 1:
            return None
        dur = _parse_ia_duration(best_f.get("length"))
        fname = str(best_f["name"])
        dl_url = f"https://archive.org/download/{urllib.parse.quote(ident)}/{urllib.parse.quote(fname)}"
        try:
            safe_dl = validate_public_url(dl_url)
        except ValueError:
            return None
        raw_creator = doc.get("creator")
        file_title = str(best_f.get("title") or Path(fname).stem).strip()
        # Only fall back to Archive doc title when this item is a single-track upload rather than an album collection.
        if len(audio_cands) == 1:
            raw_title = doc.get("title")
            doc_title = str(raw_title[0] if isinstance(raw_title, list) and raw_title else raw_title or "").strip()
            if doc_title and any(w in set(_clean_tokens(doc_title)) for w in q_tokens):
                file_title = doc_title
        artist = str(raw_creator[0] if isinstance(raw_creator, list) and raw_creator else raw_creator or "Internet Archive").strip()
        fhash = hashlib.sha1(fname.encode("utf-8", errors="ignore")).hexdigest()[:5]
        safe_ident = re.sub(r"[^a-zA-Z0-9_-]", "", ident)[:32] or hashlib.sha1(ident.encode()).hexdigest()[:12]
        return TrackRecord(
            track_id=f"ia_{safe_ident}_{fhash}",
            title=file_title,
            artist=artist,
            album="",
            duration=dur,
            webpage_url=safe_dl,
            thumbnail=f"https://archive.org/services/img/{urllib.parse.quote(ident)}",
        )

    out: list[TrackRecord] = []
    with ThreadPoolExecutor(max_workers=3) as pool:
        for trk in pool.map(_resolve_doc, docs[:3]):
            if trk:
                out.append(trk)
    return out[:limit]


def _search_audius_sync(query: str, limit: int = 6) -> list[TrackRecord]:
    """Query Audius Open Music API for DRM-free full-length tracks (app_name=MusicByRelax)."""
    out: list[TrackRecord] = []
    seen_ids: set[str] = set()
    hdrs = {"User-Agent": "Mozilla/5.0 (compatible; MusicByRelax/4.0)"}
    for host in AUDIUS_HOSTS:
        try:
            url = f"{host}/v1/tracks/search?query={urllib.parse.quote(query)}&app_name=MusicByRelax"
            req = urllib.request.Request(url, headers=hdrs)
            with urllib.request.urlopen(req, timeout=6) as resp:
                data = json.loads(resp.read().decode("utf-8", errors="replace")).get("data") or []
        except Exception:
            continue
        for item in data:
            if not item or not item.get("is_streamable", True):
                continue
            tid = str(item.get("id") or "").strip()
            title = str(item.get("title") or "").strip()
            dur = int(item.get("duration") or 0)
            if not tid or not title or dur < 45:
                continue
            user = item.get("user") or {}
            artist = str(user.get("name") or "Unknown Artist").strip()
            art_obj = item.get("artwork") or {}
            thumb = str(art_obj.get("480x480") or art_obj.get("150x150") or "").strip()
            stream_api = f"https://api.audius.co/v1/tracks/{tid}/stream?app_name=MusicByRelax"
            trk = TrackRecord(
                track_id=f"au_{tid}",
                title=title,
                artist=artist,
                album="",
                duration=dur,
                webpage_url=stream_api,
                thumbnail=thumb,
                genre=str(item.get("genre") or "").strip(),
            )
            if trk.track_id not in seen_ids:
                seen_ids.add(trk.track_id)
                out.append(trk)
        if out:
            break
    return out[:limit]


class MusicService:
    """Handles verified search, provider-isolated audio caching, and dynamic recommendations."""

    def __init__(
        self,
        download_dir: Path,
        max_duration_sec: int = 600,
        max_cache_bytes: int = 250 * 1024 * 1024,
        search_ttl_sec: int = 600,
        youtube_api_key: str | None = None,
        jamendo_client_id: str | None = None,
    ) -> None:
        self.download_dir = download_dir
        self.max_duration_sec = max_duration_sec
        self.max_cache_bytes = max_cache_bytes
        self.search_ttl_sec = search_ttl_sec
        self.youtube_api_key = (
            os.getenv("YOUTUBE_API_KEY", "") if youtube_api_key is None else youtube_api_key
        ).strip()
        self.jamendo_client_id = (
            os.getenv("JAMENDO_CLIENT_ID", "") if jamendo_client_id is None else jamendo_client_id
        ).strip()
        self._search_cache: dict[tuple[str, int], tuple[float, list[TrackRecord]]] = {}
        self._yt_api_cache: dict[str, tuple[float, list[TrackRecord]]] = {}
        self._jm_cache: dict[str, tuple[float, list[TrackRecord]]] = {}
        self._stream_cache: dict[tuple[str, str], tuple[str, float]] = {}
        self._probe_cache: dict[str, tuple[bool, float]] = {}
        self._download_locks: dict[str, asyncio.Lock] = {}
        self._failed_downloads: dict[str, float] = {}
        self.diag_logs: deque[dict[str, Any]] = deque(maxlen=60)
        self.provider_stats: dict[str, dict[str, int]] = {
            "soundcloud": {"calls": 0, "errors": 0},
            "audius": {"calls": 0, "errors": 0},
            "hearthis": {"calls": 0, "errors": 0},
            "archive": {"calls": 0, "errors": 0},
            "jamendo": {"calls": 0, "errors": 0},
            "youtube": {"calls": 0, "errors": 0},
            "itunes": {"calls": 0, "errors": 0},
        }
        self.api_calls: int = 0
        self.cache_hits: int = 0
        self.enable_youtube: bool = True
        self.enable_soundcloud: bool = True

    def has_youtube_cookies(self) -> bool:
        return _has_yt_cookies()

    def record_diag(self, event: dict[str, Any]) -> None:
        entry = {"ts": int(time.time()), **event}
        self.diag_logs.appendleft(entry)
        logger.info("[PLAYBACK_DIAG] %s", json.dumps(entry, ensure_ascii=False))

    def purge_legacy_cache(self) -> int:
        """Delete stale un-versioned audio files from pre-v3 cache without touching database records."""
        if not self.download_dir.exists():
            return 0
        removed = 0
        for entry in self.download_dir.iterdir():
            if entry.is_file() and f"_{CACHE_VERSION}." not in entry.name:
                entry.unlink(missing_ok=True)
                removed += 1
        return removed

    async def search_tracks_detailed(self, query: str, limit: int = 10) -> dict[str, Any]:
        cleaned = query.strip()
        if not cleaned:
            raise ValueError("Search query cannot be empty.")
        if _is_url(cleaned):
            cleaned = validate_public_url(cleaned)

        key = (f"det:{cleaned.lower()}", limit)
        cached = self._search_cache.get(key)
        now = time.monotonic()
        if cached and now - cached[0] < self.search_ttl_sec and isinstance(cached[1], dict):
            self.cache_hits += 1
            return dict(cached[1])

        t0 = time.monotonic()
        bundle = await asyncio.wait_for(
            asyncio.to_thread(self._sync_search_detailed, cleaned, limit),
            timeout=25.0,
        )
        if len(self._search_cache) > 256:
            self._search_cache.clear()
        self._search_cache[key] = (now, bundle)  # type: ignore[assignment]
        self.record_diag(
            {
                "stage": "search",
                "query": cleaned[:80],
                "full_count": len(bundle.get("results", [])),
                "top_id": bundle["results"][0].track_id if bundle.get("results") else None,
                "elapsed_ms": int((time.monotonic() - t0) * 1000),
            }
        )
        return dict(bundle)

    async def search_tracks(self, query: str, limit: int = 8) -> list[TrackRecord]:
        bundle = await self.search_tracks_detailed(query, limit=limit)
        return list(bundle.get("results") or [])[:limit]

    def _verify_full_candidate(
        self,
        cand: TrackRecord,
        query: str,
        canonical_refs: list[tuple[TrackRecord, int]],
    ) -> tuple[bool, float, str]:
        """Strictly verify whether a full-length upload matches the query & canonical recording."""
        q_low = urllib.parse.unquote(query or "").replace("_", " ").lower()
        q_tokens = _clean_tokens(query)
        cand_title_low = urllib.parse.unquote(cand.title or "").replace("_", " ").lower()
        cand_title_tokens = _clean_tokens(cand.title)
        cand_artist_tokens = _clean_tokens(cand.artist)
        cand_hay = set(cand_title_tokens) | set(cand_artist_tokens)

        if not cand_title_tokens or (cand.duration and cand.duration < 45):
            return False, -99.0, "preview_or_empty"
        if cand.duration and cand.duration > self.max_duration_sec:
            return False, -99.0, "exceeds_max_duration"

        # Reject unsolicited remakes, covers, karaoke, slowed, 16D, loops, qawwalis, DJ/mashups, etc.
        if _has_unsolicited_modifier(cand_title_low, q_low):
            return False, -99.0, "unsolicited_modifier"
        title_head = re.split(r"\s[-|–—]\s|\|", cand_title_low, maxsplit=1)[0]
        if re.search(r"\b(?:x|vs)\b", title_head) and not re.search(r"\b(?:x|vs)\b", q_low):
            return False, -99.0, "unsolicited_mashup"

        # Check match against canonical iTunes recording if available
        q_set = set(q_tokens)
        best_canon: tuple[TrackRecord, int] | None = None
        best_canon_overlap = 0.0
        for ref_trk, ref_dur in canonical_refs:
            ref_title_set = set(_clean_tokens(ref_trk.title))
            if not ref_title_set:
                continue
            # Canonical reference title itself must overlap user query title tokens (prevents "295 Sidhu" -> "So High")
            if q_set and not any(w in q_set for w in ref_title_set):
                continue
            ov = sum(1 for w in ref_title_set if w in set(cand_title_tokens)) / len(ref_title_set)
            if ov > best_canon_overlap:
                best_canon_overlap = ov
                best_canon = (ref_trk, ref_dur)

        if best_canon and best_canon_overlap >= 0.75:
            ref_trk, ref_dur = best_canon
            ref_title_tokens = _clean_tokens(ref_trk.title)
            ref_title_set = set(ref_title_tokens)
            ref_artist_set = set(_clean_tokens(ref_trk.artist))
            ref_album_set = set(_clean_tokens(ref_trk.album))
            allowed = ref_title_set | ref_artist_set | ref_album_set

            # Every non-artist token explicitly searched by the user should map onto candidate/reference
            q_non_artist = [w for w in q_tokens if w not in ref_artist_set]
            if q_non_artist:
                q_title_cov = sum(1 for w in q_non_artist if w in set(cand_title_tokens) or w in ref_title_set) / len(q_non_artist)
                if q_title_cov < 0.65:
                    return False, -99.0, "query_song_mismatch"

            # Duration check eliminates wrong songs/loops/remakes (e.g. 499s Mat Pooch vs 249s Karta Hoon)
            if ref_dur > 0 and cand.duration > 0:
                max_diff = max(24, int(ref_dur * 0.16))
                if abs(cand.duration - ref_dur) > max_diff:
                    return False, -99.0, f"duration_mismatch:{cand.duration}vs{ref_dur}"

            artist_hit = sum(1 for w in ref_artist_set if w in cand_hay)
            album_hit = sum(1 for w in ref_album_set if w in cand_hay)
            prec = sum(1 for w in cand_title_tokens if w in allowed) / max(1, len(cand_title_tokens))

            # Inspect parenthetical credits too (prevents "(Wrong Artist)" homonyms like "Heeriye - (Bilal Saeed)")
            unbracketed_low = NOISE_WORDS_RE.sub(" ", urllib.parse.unquote(cand.title or "").replace("_", " "))
            raw_tokens = [w for w in re.sub(r"[^a-zA-Z0-9\s]+", " ", unbracketed_low).lower().split() if len(w) >= 2]
            raw_prec = sum(1 for w in raw_tokens if w in allowed) / max(1, len(raw_tokens))

            if len(ref_title_set) <= 2 and ref_artist_set and artist_hit == 0 and min(prec, raw_prec) < 0.80:
                return False, -99.0, "artist_mismatch_short_title"

            # Path A: Clean title precision (>= 0.65)
            # Path B: Credit-heavy film/album uploads ("Pushpa Srivalli Allu Arjun Javed Ali DSP 128k")
            # Path C: Exact-title & tight-duration fan/lyric uploads (e.g. "Butta Bomma", "Kalaavathi", "Oo Antava")
            first_title_idx = next((i for i, w in enumerate(cand_title_tokens) if w in ref_title_set), len(cand_title_tokens))
            unexpected_leading = sum(1 for w in cand_title_tokens[:first_title_idx] if w not in allowed)
            tight_dur_ok = ref_dur > 0 and cand.duration > 0 and abs(cand.duration - ref_dur) <= max(15, int(ref_dur * 0.12))
            credit_heavy_ok = (
                best_canon_overlap >= 0.99
                and (artist_hit >= 1 or album_hit >= 1)
                and unexpected_leading <= 2
            )

            if prec < 0.65 and not credit_heavy_ok:
                return False, -99.0, f"title_precision_low:{prec:.2f}"

            # If query explicitly named an artist and a different commercial recording exists at a mismatched length, block substitution.
            if q_tokens and ref_artist_set and any(w in ref_artist_set for w in q_tokens) and artist_hit == 0 and not tight_dur_ok:
                return False, -99.0, "explicit_artist_dur_mismatch"

            prov_bonus = 0.7 if cand.track_id.startswith("au_") else (0.5 if cand.track_id.startswith("sc_") else 0.3)
            score = 10.0 + prov_bonus + prec * 3.0 + min(3.0, artist_hit * 1.5) + min(1.0, album_hit * 0.5)
            return True, score, "verified_canonical_match"

        # Fallback when iTunes has no canonical entry (indie/SoundCloud-only tracks)
        if not q_tokens:
            return False, -99.0, "empty_tokens"
        recall = sum(1 for w in q_tokens if w in cand_hay) / len(q_tokens)
        prec = sum(1 for w in cand_title_tokens if w in set(q_tokens)) / max(1, len(cand_title_tokens))
        min_prec = 0.78 if len(q_tokens) <= 2 else 0.65
        if recall < 0.75 or prec < min_prec:
            return False, -99.0, f"query_mismatch:r={recall:.2f},p={prec:.2f}"
        for ref_trk, ref_dur in canonical_refs:
            if ref_dur > 0 and cand.duration > 0 and sum(1 for w in q_tokens if w in cand_hay) >= 1:
                if abs(cand.duration - ref_dur) > max(24, int(ref_dur * 0.16)):
                    return False, -99.0, f"fallback_duration_mismatch:{cand.duration}vs{ref_dur}"
        return True, 5.5 + recall * 2.0 + prec * 2.0, "verified_query_match"

    def _verify_sc_candidate(
        self,
        sc_track: TrackRecord,
        query: str,
        canonical_refs: list[tuple[TrackRecord, int]],
    ) -> tuple[bool, float, str]:
        return self._verify_full_candidate(sc_track, query, canonical_refs)

    def _sync_search(self, query: str, limit: int) -> list[TrackRecord]:
        bundle = self._sync_search_detailed(query, limit)
        return list(bundle.get("results") or [])[:limit]

    def _sync_search_detailed(self, query: str, limit: int) -> dict[str, Any]:
        self.api_calls += 1
        ydl_opts = {
            **_base_ydl_opts(fast=True),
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
                return {"results": [], "full_count": 0}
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
            return {"results": out[:limit], "full_count": len(out[:limit])}

        q_low = query.lower()
        q_tokens = _clean_tokens(query)
        itunes_hits: list[tuple[TrackRecord, int]] = []
        sc_raw: list[TrackRecord] = []
        au_raw: list[TrackRecord] = []
        ht_raw: list[TrackRecord] = []
        ia_raw: list[TrackRecord] = []
        yt_raw: list[TrackRecord] = []

        def _fetch_itunes() -> list[tuple[TrackRecord, int]]:
            self.provider_stats["itunes"]["calls"] += 1
            try:
                return _lookup_canonical_metadata_sync(query, limit=6)
            except Exception:
                self.provider_stats["itunes"]["errors"] += 1
                return []

        def _fetch_sc(q_term: str, count: int = 10) -> list[TrackRecord]:
            if not self.enable_soundcloud:
                return []
            self.provider_stats["soundcloud"]["calls"] += 1
            res: list[TrackRecord] = []
            try:
                with yt_dlp.YoutubeDL(ydl_opts) as ydl:
                    data = ydl.extract_info(f"scsearch{count}:{q_term}", download=False)
                for entry in (data or {}).get("entries") or []:
                    if entry:
                        t = _to_track(entry, provider_hint="soundcloud")
                        if t.webpage_url:
                            res.append(t)
            except Exception:
                self.provider_stats["soundcloud"]["errors"] += 1
            return res

        def _fetch_audius(q_term: str = query, count: int = 6) -> list[TrackRecord]:
            self.provider_stats["audius"]["calls"] += 1
            try:
                return _search_audius_sync(q_term, limit=count)
            except Exception:
                self.provider_stats["audius"]["errors"] += 1
                return []

        def _fetch_hearthis(q_term: str = query, count: int = 6) -> list[TrackRecord]:
            self.provider_stats["hearthis"]["calls"] += 1
            try:
                return _search_hearthis_sync(q_term, limit=count)
            except Exception:
                self.provider_stats["hearthis"]["errors"] += 1
                return []

        def _fetch_archive(q_term: str = query, count: int = 3) -> list[TrackRecord]:
            self.provider_stats["archive"]["calls"] += 1
            try:
                return _search_archive_sync(q_term, limit=count)
            except Exception:
                self.provider_stats["archive"]["errors"] += 1
                return []

        def _fetch_yt() -> list[TrackRecord]:
            if not self.enable_youtube or not _has_yt_cookies():
                return []
            self.provider_stats["youtube"]["calls"] += 1
            res: list[TrackRecord] = []
            try:
                with yt_dlp.YoutubeDL(ydl_opts) as ydl:
                    data = ydl.extract_info(f"ytsearch{min(6, limit)}:{query}", download=False)
                for entry in (data or {}).get("entries") or []:
                    if entry:
                        t = _to_track(entry, provider_hint="youtube")
                        if t.webpage_url:
                            res.append(t)
            except Exception:
                self.provider_stats["youtube"]["errors"] += 1
            return res

        def _fetch_jamendo(q_str: str, lim: int = 6) -> list[TrackRecord]:
            return self._search_jamendo_sync(q_str, limit=lim)

        with ThreadPoolExecutor(max_workers=7) as pool:
            f_it = pool.submit(_fetch_itunes)
            f_sc = pool.submit(_fetch_sc, query, 10)
            f_au = pool.submit(_fetch_audius, query, 6)
            f_ht = pool.submit(_fetch_hearthis, query, 6)
            f_ia = pool.submit(_fetch_archive, query, 3)
            f_jm = pool.submit(_fetch_jamendo, query, 6)
            f_yt = pool.submit(_fetch_yt)
            itunes_hits = f_it.result()
            sc_raw = f_sc.result()
            au_raw = f_au.result()
            ht_raw = f_ht.result()
            ia_raw = f_ia.result()
            jm_raw = f_jm.result()
            yt_raw = f_yt.result()

        q_set = set(q_tokens)
        matching_canon: list[tuple[TrackRecord, int]] = []
        for trk, cdur in itunes_hits:
            t_set = set(_clean_tokens(trk.title))
            hay = t_set | set(_clean_tokens(trk.artist))
            title_hits = sum(1 for w in t_set if w in q_set)
            if not q_set or (
                title_hits >= 1
                and sum(1 for w in q_set if w in hay) >= max(1, int(len(q_set) * 0.5 + 0.5))
            ):
                matching_canon.append((trk, cdur))

        canon_refs = matching_canon
        top_ref = canon_refs[0][0] if canon_refs else None

        verified_full: list[tuple[float, TrackRecord]] = []
        seen_ids: set[str] = set()

        def _enrich_from_ref(trk: TrackRecord) -> TrackRecord:
            if not top_ref:
                return trk
            ref_t = set(_clean_tokens(top_ref.title))
            cand_t = set(_clean_tokens(trk.title))
            if ref_t and all(w in cand_t for w in ref_t):
                return TrackRecord(
                    track_id=trk.track_id,
                    title=trk.title,
                    artist=trk.artist if trk.artist != "Unknown Artist" else top_ref.artist,
                    album=trk.album or top_ref.album,
                    duration=trk.duration,
                    webpage_url=trk.webpage_url,
                    thumbnail=top_ref.thumbnail or trk.thumbnail,
                    language=trk.language or top_ref.language,
                    genre=trk.genre or top_ref.genre,
                    release_year=trk.release_year or top_ref.release_year,
                )
            return trk

        def _score_full_list(cands: list[TrackRecord]) -> None:
            for cand in cands:
                if cand.track_id in seen_ids:
                    continue
                ok, sc_score, _reason = self._verify_full_candidate(cand, query, canon_refs)
                if ok:
                    seen_ids.add(cand.track_id)
                    verified_full.append((sc_score, _enrich_from_ref(cand)))

        _score_full_list(au_raw)
        _score_full_list(sc_raw)
        _score_full_list(ht_raw)
        _score_full_list(ia_raw)
        _score_full_list(jm_raw)

        # Retry providers with the canonical title when the original query has few matches.
        if len(verified_full) < 2 and matching_canon:
            top_c = matching_canon[0][0]
            clean_title = " ".join(_clean_tokens(top_c.title)[:4]).strip()
            clean_art = " ".join(_clean_tokens(top_c.artist)[:2]).strip()
            alt_queries: list[str] = []
            for aq in (clean_title, f"{clean_title} {clean_art}".strip()):
                if aq and aq.lower() != query.lower() and aq not in alt_queries:
                    alt_queries.append(aq)
            if alt_queries:
                primary_alt = alt_queries[0]
                with ThreadPoolExecutor(max_workers=4) as pool2:
                    f2_au = pool2.submit(_fetch_audius, primary_alt, 6)
                    f2_sc = pool2.submit(_fetch_sc, primary_alt, 8)
                    f2_ht = pool2.submit(_fetch_hearthis, primary_alt, 5)
                    f2_jm = pool2.submit(_fetch_jamendo, primary_alt, 6)
                    alt_buckets = [f2_au.result(), f2_sc.result(), f2_ht.result(), f2_jm.result()]
                for b in alt_buckets:
                    _score_full_list(b)
                if len(verified_full) < 1 and len(alt_queries) > 1 and self.enable_soundcloud:
                    _score_full_list(_fetch_sc(alt_queries[1], 8))

        # YouTube full tracks ONLY when server cookies are explicitly configured (never external links)
        if _has_yt_cookies():
            for yt in yt_raw:
                if yt.track_id in seen_ids:
                    continue
                seen_ids.add(yt.track_id)
                hay = set(_clean_tokens(f"{yt.title} {yt.artist}"))
                recall = sum(1 for w in q_tokens if w in hay) / max(1, len(q_tokens))
                prec = sum(1 for w in _clean_tokens(yt.title) if w in q_set) / max(1, len(_clean_tokens(yt.title)))
                score = 11.0 + recall * 3.0 + prec
                tl = yt.title.lower()
                for nw in EXTRA_SEARCH_NOISE + MODIFIER_WORDS:
                    if nw in tl and nw not in q_low:
                        score -= 3.0
                if yt.duration and (yt.duration < 45 or yt.duration > self.max_duration_sec):
                    continue
                verified_full.append((score, yt))

        verified_full.sort(key=lambda pair: pair[0], reverse=True)
        # Probe top SoundCloud candidates in parallel to strip Go+ 30s-snippet traps & dead 404 URLs BEFORE showing them.
        sc_top = [t for _, t in verified_full[:10] if t.track_id.startswith("sc_")][:5]
        sc_ok_map: dict[str, bool] = {}
        if sc_top:
            with ThreadPoolExecutor(max_workers=len(sc_top)) as pool_p:
                for trk, ok in zip(sc_top, pool_p.map(self._probe_sc_playable_sync, sc_top)):
                    sc_ok_map[trk.track_id] = ok

        open_verified = [(sc, t) for sc, t in verified_full if sc_ok_map.get(t.track_id, True)]

        # Official YouTube Data API v3 fallback ONLY when open-audio lacks clean matches & no server cookies are set.
        if (
            self.enable_youtube
            and self.youtube_api_key
            and not _has_yt_cookies()
            and (len(open_verified) < 2 or not any(sc >= 10.0 for sc, _ in open_verified))
        ):
            yt_cands = self._search_youtube_api_sync(query, limit=min(6, limit))
            for yt in yt_cands:
                if yt.track_id in seen_ids:
                    continue
                ok, sc_score, _reason = self._verify_full_candidate(yt, query, canon_refs)
                if ok:
                    seen_ids.add(yt.track_id)
                    # Keep open-audio background-playable tracks prioritized ahead of YouTube IFrame fallback
                    capped_score = min(9.8, sc_score) if len(open_verified) > 0 else sc_score
                    open_verified.append((capped_score, _enrich_from_ref(yt)))

        open_verified.sort(key=lambda pair: pair[0], reverse=True)
        full_list = [t for _, t in open_verified][:limit]
        return {
            "results": full_list,
            "full_count": len(full_list),
        }

    def _search_youtube_api_sync(self, query: str, limit: int = 6) -> list[TrackRecord]:
        """Search official YouTube Data API v3 (embeddable videos with verified durations, cached 6h)."""
        if not self.enable_youtube or not self.youtube_api_key:
            return []
        norm_key = " ".join(_clean_tokens(query)) or query.lower().strip()
        now = time.monotonic()
        cached = self._yt_api_cache.get(norm_key)
        if cached and now - cached[0] < 21600.0:
            self.cache_hits += 1
            return list(cached[1])

        self.provider_stats["youtube"]["calls"] += 1
        out: list[TrackRecord] = []
        try:
            search_params = urllib.parse.urlencode(
                {
                    "part": "snippet",
                    "type": "video",
                    "videoEmbeddable": "true",
                    "maxResults": str(max(4, min(6, limit))),
                    "q": query,
                    "key": self.youtube_api_key,
                }
            )
            req = urllib.request.Request(
                f"https://www.googleapis.com/youtube/v3/search?{search_params}",
                headers={"User-Agent": "MusicByRelax/5.2"},
            )
            with urllib.request.urlopen(req, timeout=8) as resp:
                search_data = json.loads(resp.read().decode("utf-8", errors="replace"))
            vids = [
                str((item.get("id") or {}).get("videoId") or "").strip()
                for item in (search_data.get("items") or [])
                if (item.get("id") or {}).get("videoId")
            ]
            if not vids:
                self._yt_api_cache[norm_key] = (now, [])
                return []

            vid_params = urllib.parse.urlencode(
                {
                    "part": "snippet,contentDetails,status",
                    "id": ",".join(vids),
                    "key": self.youtube_api_key,
                }
            )
            vreq = urllib.request.Request(
                f"https://www.googleapis.com/youtube/v3/videos?{vid_params}",
                headers={"User-Agent": "MusicByRelax/5.2"},
            )
            with urllib.request.urlopen(vreq, timeout=8) as vresp:
                vid_data = json.loads(vresp.read().decode("utf-8", errors="replace"))
            for item in vid_data.get("items") or []:
                vid = str(item.get("id") or "").strip()
                snippet = item.get("snippet") or {}
                cdetails = item.get("contentDetails") or {}
                status = item.get("status") or {}
                if not vid or not status.get("embeddable", True) or status.get("privacyStatus") not in (None, "public"):
                    continue
                dur = _parse_iso8601_duration(str(cdetails.get("duration") or ""))
                if dur < 45 or dur > self.max_duration_sec:
                    continue
                title = html.unescape(str(snippet.get("title") or "")).strip()
                channel = html.unescape(str(snippet.get("channelTitle") or "YouTube Music")).strip()
                if channel.endswith(" - Topic"):
                    channel = channel[:-8].strip()
                thumbs = snippet.get("thumbnails") or {}
                thumb = str(
                    ((thumbs.get("high") or thumbs.get("medium") or thumbs.get("default") or {}).get("url") or "")
                ).strip()
                out.append(
                    TrackRecord(
                        track_id=f"yt_{vid}",
                        title=title,
                        artist=channel or "YouTube Music",
                        album="",
                        duration=dur,
                        webpage_url=f"https://www.youtube.com/watch?v={vid}",
                        thumbnail=thumb,
                    )
                )
            if len(self._yt_api_cache) > 512:
                self._yt_api_cache.clear()
            self._yt_api_cache[norm_key] = (now, list(out))
        except Exception:
            self.provider_stats["youtube"]["errors"] += 1
        return out

    def _search_jamendo_sync(self, query: str, limit: int = 6) -> list[TrackRecord]:
        """Search official Jamendo API v3 (Creative Commons / indie full-length MP3 streams, cached 6h)."""
        if not self.jamendo_client_id:
            return []
        norm_key = " ".join(_clean_tokens(query)) or query.lower().strip()
        now = time.monotonic()
        cached = self._jm_cache.get(norm_key)
        if cached and now - cached[0] < 21600.0:
            self.cache_hits += 1
            return list(cached[1])
        self.provider_stats["jamendo"]["calls"] += 1
        out: list[TrackRecord] = []
        try:
            params = urllib.parse.urlencode(
                {
                    "client_id": self.jamendo_client_id,
                    "format": "json",
                    "limit": str(max(1, min(10, limit))),
                    "audioformat": "mp32",
                    "search": query,
                }
            )
            req = urllib.request.Request(
                f"https://api.jamendo.com/v3.0/tracks/?{params}",
                headers={"User-Agent": "MusicByRelax/5.5"},
            )
            with urllib.request.urlopen(req, timeout=8) as resp:
                data = json.loads(resp.read().decode("utf-8", errors="replace"))
            for item in data.get("results") or []:
                tid = str(item.get("id") or "").strip()
                title = str(item.get("name") or "").strip()
                audio_url = str(item.get("audio") or "").strip()
                dur = int(item.get("duration") or 0)
                if not tid or not title or not audio_url or dur < 45 or dur > self.max_duration_sec:
                    continue
                out.append(
                    TrackRecord(
                        track_id=f"jm_{tid}",
                        title=title,
                        artist=str(item.get("artist_name") or "Unknown Artist").strip(),
                        album=str(item.get("album_name") or "").strip(),
                        duration=dur,
                        webpage_url=audio_url,
                        thumbnail=str(item.get("image") or item.get("album_image") or "").strip(),
                    )
                )
            if len(self._jm_cache) > 512:
                self._jm_cache.clear()
            self._jm_cache[norm_key] = (now, list(out))
        except Exception:
            self.provider_stats["jamendo"]["errors"] += 1
        return out

    def _probe_sc_playable_sync(self, track: TrackRecord) -> bool:
        """Verify SoundCloud candidate resolves to a real full-length (>45s) playable stream rather than a Go+ 30s snippet."""
        if not track.track_id.startswith("sc_"):
            return True
        now = time.monotonic()
        cached = self._probe_cache.get(track.track_id)
        if cached and cached[1] > now:
            return cached[0]
        opts = {
            **_base_ydl_opts(fast=True),
            "noplaylist": True,
            "format": QUALITY_FORMATS["high"],
            "skip_download": True,
        }
        ok = False
        try:
            with yt_dlp.YoutubeDL(opts) as ydl:
                info = ydl.extract_info(track.webpage_url, download=False)
            if info:
                res_dur = int(info.get("duration") or 0)
                has_media = bool(info.get("url") or any(isinstance(f, dict) and f.get("url") for f in (info.get("formats") or [])))
                dur_match = res_dur >= 45 and (
                    not track.duration or abs(res_dur - track.duration) <= max(25, int(track.duration * 0.25))
                )
                ok = has_media and dur_match
        except Exception:
            ok = False
        if len(self._probe_cache) > 512:
            self._probe_cache.clear()
        self._probe_cache[track.track_id] = (ok, now + (1800.0 if ok else 300.0))
        return ok

    async def resolve_stream_url(self, track: TrackRecord, quality: str = "high") -> str:
        """Resolve and cache a direct audio stream URL ONLY from the track's own provider URL."""
        fmt_key = quality if quality in QUALITY_FORMATS else "high"
        cache_key = (track.track_id, fmt_key)
        now = time.time()
        cached = self._stream_cache.get(cache_key)
        if cached and cached[1] > now + 60:
            self.cache_hits += 1
            return cached[0]

        provider = _infer_provider(track.webpage_url, track.track_id)
        if provider in ("audius", "hearthis", "archive", "jamendo"):
            safe = validate_public_url(track.webpage_url)
            self._stream_cache[cache_key] = (safe, now + 3600.0)
            return safe
        if provider == "itunes":
            raise ValueError("30-second previews have been removed; full-length tracks only.")

        url, expires_at = await asyncio.wait_for(
            asyncio.to_thread(self._sync_resolve_stream, track.webpage_url, fmt_key),
            timeout=20.0,
        )
        self._stream_cache[cache_key] = (url, expires_at)
        return url

    def invalidate_stream_url(self, track_id: str) -> None:
        for k in [key for key in self._stream_cache if key[0] == track_id]:
            self._stream_cache.pop(k, None)

    def _sync_resolve_stream(self, webpage_url: str, quality: str) -> tuple[str, float]:
        self.api_calls += 1
        opts = {
            **_base_ydl_opts(fast=True),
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

    async def ensure_downloaded_with_meta(self, track: TrackRecord, quality: str = "high") -> tuple[Path, bool]:
        """Download verified provider audio into versioned LRU cache. Returns (path, cache_hit)."""
        fmt_key = quality if quality in QUALITY_FORMATS else "high"
        fail_key = f"{track.track_id}:{fmt_key}"
        lock = self._download_locks.setdefault(fail_key, asyncio.Lock())
        async with lock:
            existing = self._find_cached_file(track.track_id, fmt_key)
            if existing and existing.exists() and existing.stat().st_size > 1024:
                existing.touch()
                self.cache_hits += 1
                self.record_diag(
                    {
                        "stage": "cache_hit",
                        "track_id": track.track_id,
                        "provider": _infer_provider(track.webpage_url, track.track_id),
                        "expected_title": track.title[:60],
                        "cache_key": existing.name,
                        "cache_hit": True,
                    }
                )
                return existing, True

            failed_until = self._failed_downloads.get(fail_key, 0.0)
            if failed_until > time.monotonic():
                raise RuntimeError("Track stream temporarily unavailable.")

            t0 = time.monotonic()
            try:
                filepath = await asyncio.wait_for(
                    asyncio.to_thread(self._sync_download, track, fmt_key),
                    timeout=26.0,
                )
            except Exception as exc:
                self._failed_downloads[fail_key] = time.monotonic() + 180.0
                self.record_diag(
                    {
                        "stage": "download_failed",
                        "track_id": track.track_id,
                        "provider": _infer_provider(track.webpage_url, track.track_id),
                        "expected_title": track.title[:60],
                        "expected_dur": track.duration,
                        "error": f"{type(exc).__name__}: {str(exc)[:140]}",
                        "elapsed_ms": int((time.monotonic() - t0) * 1000),
                    }
                )
                raise
            self._failed_downloads.pop(fail_key, None)
            self._evict_lru_cache()
            return filepath, False

    async def ensure_downloaded(self, track: TrackRecord, quality: str = "high") -> Path:
        """Download audio into LRU-bounded local cache for reliable seeking & Telegram sending."""
        path, _ = await self.ensure_downloaded_with_meta(track, quality)
        return path

    def _find_cached_file(self, track_id: str, quality: str) -> Path | None:
        if not self.download_dir.exists():
            return None
        prefix = f"{track_id}_{quality}_{CACHE_VERSION}."
        for entry in self.download_dir.iterdir():
            if entry.is_file() and entry.name.startswith(prefix):
                return entry
        return None

    def _pick_soundcloud_candidates(self, track: TrackRecord, max_results: int = 2) -> list[str]:
        """Diagnostic/verification helper using strict canonical scoring (never used to overwrite another track_id)."""
        queries = extract_clean_song_queries(track.title, track.artist)
        if not queries:
            return []
        opts = {**_base_ydl_opts(fast=True), "extract_flat": True, "skip_download": True}
        canon = _search_itunes_sync(queries[0], limit=3)
        if not canon:
            canon = [(track, track.duration)]
        scored: list[tuple[float, str]] = []
        seen: set[str] = set()
        for q in queries[:2]:
            try:
                with yt_dlp.YoutubeDL(opts) as ydl:
                    data = ydl.extract_info(f"scsearch6:{q}", download=False)
            except Exception:
                continue
            for e in (data or {}).get("entries") or []:
                if not e or not (e.get("webpage_url") or e.get("url")):
                    continue
                sc = _to_track(e, provider_hint="soundcloud")
                if sc.webpage_url in seen:
                    continue
                seen.add(sc.webpage_url)
                ok, score, _ = self._verify_sc_candidate(sc, q, canon)
                if ok:
                    scored.append((score, sc.webpage_url))
        scored.sort(key=lambda p: p[0], reverse=True)
        return [u for _, u in scored[:max_results]]

    def _download_audius_track(self, track: TrackRecord, quality: str) -> Path:
        safe_url = validate_public_url(track.webpage_url)
        dest = self.download_dir / f"{track.track_id}_{quality}_{CACHE_VERSION}.mp3"
        tmp = self.download_dir / f"{track.track_id}_{quality}_{CACHE_VERSION}.tmp"
        self.provider_stats["audius"]["calls"] += 1

        parsed = urlparse(safe_url)
        candidate_urls = [safe_url]
        for host in AUDIUS_HOSTS:
            h_netloc = urlparse(host).netloc
            if parsed.netloc != h_netloc:
                candidate_urls.append(parsed._replace(netloc=h_netloc).geturl())

        data = b""
        last_err: Exception | None = None
        for cand_url in candidate_urls:
            try:
                checked_url = validate_public_url(cand_url)
                req = urllib.request.Request(checked_url, headers={"User-Agent": "Mozilla/5.0 (compatible; MusicByRelax/4.0)"})
                with urllib.request.urlopen(req, timeout=11) as resp:
                    validate_public_url(resp.geturl())
                    ct = (resp.headers.get("Content-Type") or "").lower()
                    if ct and not (ct.startswith("audio/") or "mp4" in ct or "mpeg" in ct or "octet-stream" in ct):
                        raise ValueError(f"Unexpected Audius stream content-type: {ct}")
                    chunk = resp.read(32 * 1024 * 1024)
                if len(chunk) >= (100 * 1024 if track.duration >= 45 else 4096) and _validate_audio_bytes_header(chunk[:64]):
                    data = chunk
                    break
                last_err = ValueError(f"Audius stream invalid/incomplete ({len(chunk)} bytes).")
            except Exception as exc:
                last_err = exc
                continue

        if not data:
            self.provider_stats["audius"]["errors"] += 1
            raise ValueError(f"Full song unavailable from Audius ({last_err}).")
        tmp.write_bytes(data)
        _validate_audio_file(tmp, track.duration)
        tmp.replace(dest)
        self.record_diag(
            {
                "stage": "download_ok",
                "track_id": track.track_id,
                "provider": "audius",
                "provider_id": _infer_provider_id(track),
                "expected_title": track.title[:60],
                "resolved_title": track.title[:60],
                "expected_dur": track.duration,
                "resolved_dur": track.duration,
                "cache_key": dest.name,
                "cache_hit": False,
            }
        )
        return dest

    def _download_http_audio(self, track: TrackRecord, quality: str, provider: str) -> Path:
        """Download direct full-length HTTP MP3/M4A stream (Hearthis.at / Archive.org) with validation."""
        safe_url = validate_public_url(track.webpage_url)
        ext = ".m4a" if ".m4a" in safe_url.lower() else (".ogg" if ".ogg" in safe_url.lower() else ".mp3")
        dest = self.download_dir / f"{track.track_id}_{quality}_{CACHE_VERSION}{ext}"
        tmp = self.download_dir / f"{track.track_id}_{quality}_{CACHE_VERSION}.tmp"
        if provider in self.provider_stats:
            self.provider_stats[provider]["calls"] += 1
        req = urllib.request.Request(safe_url, headers={"User-Agent": "Mozilla/5.0 (compatible; MusicByRelax/5.0)"})
        try:
            with urllib.request.urlopen(req, timeout=16) as resp:
                validate_public_url(resp.geturl())
                ct = (resp.headers.get("Content-Type") or "").lower()
                if ct and not (ct.startswith("audio/") or "mp4" in ct or "mpeg" in ct or "ogg" in ct or "octet-stream" in ct):
                    raise ValueError(f"Unexpected {provider} content-type: {ct}")
                data = resp.read(32 * 1024 * 1024)
        except Exception as exc:
            if provider in self.provider_stats:
                self.provider_stats[provider]["errors"] += 1
            raise ValueError(f"Full song unavailable from {provider} ({exc}).") from exc

        if not data:
            if provider in self.provider_stats:
                self.provider_stats[provider]["errors"] += 1
            raise ValueError(f"{provider} audio stream was empty.")
        tmp.write_bytes(data)
        _validate_audio_file(tmp, track.duration)
        tmp.replace(dest)
        self.record_diag(
            {
                "stage": "download_ok",
                "track_id": track.track_id,
                "provider": provider,
                "provider_id": _infer_provider_id(track),
                "expected_title": track.title[:60],
                "resolved_title": track.title[:60],
                "expected_dur": track.duration,
                "resolved_dur": track.duration,
                "cache_key": dest.name,
                "cache_hit": False,
            }
        )
        return dest

    def _verify_resolved_info(self, track: TrackRecord, info: dict[str, Any], provider: str) -> None:
        resolved_id = str(info.get("id") or "")
        expected_id = _infer_provider_id(track)
        if provider == "youtube" and expected_id and resolved_id and resolved_id != expected_id:
            raise ValueError(f"Resolved YouTube ID mismatch ({resolved_id} != {expected_id}).")
        if provider == "soundcloud" and expected_id.isdigit() and resolved_id and resolved_id != expected_id:
            raise ValueError(f"Resolved SoundCloud ID mismatch ({resolved_id} != {expected_id}).")

        res_dur = int(info.get("duration") or 0)
        if track.duration > 0 and res_dur > 0:
            max_diff = max(20, int(track.duration * 0.20))
            if abs(res_dur - track.duration) > max_diff:
                raise ValueError(f"Resolved duration mismatch ({res_dur}s vs {track.duration}s).")

    def _try_ytdlp_download(
        self,
        track: TrackRecord,
        quality: str,
        provider: str,
        *,
        use_yt_alt_clients: bool = False,
        format_override: str | None = None,
    ) -> Path | None:
        dl_opts = {
            **_base_ydl_opts(use_yt_alt_clients=use_yt_alt_clients, fast=True),
            "noplaylist": True,
            "format": format_override or QUALITY_FORMATS.get(quality, QUALITY_FORMATS["high"]),
            "outtmpl": str(self.download_dir / f"{track.track_id}_{quality}_{CACHE_VERSION}.%(ext)s"),
            "max_filesize": 48 * 1024 * 1024,
        }
        with yt_dlp.YoutubeDL(dl_opts) as ydl:
            info = ydl.extract_info(track.webpage_url, download=False)
            if not info:
                return None
            self._verify_resolved_info(track, info, provider)
            info_dl = ydl.extract_info(track.webpage_url, download=True)
            if info_dl:
                path = Path(ydl.prepare_filename(info_dl))
                if path.exists():
                    hdr = path.read_bytes()[:32]
                    is_styp = b"styp" in hdr
                    is_mp4_hdr = b"ftyp" in hdr or is_styp
                    needs_remux = is_styp or (is_mp4_hdr and path.suffix.lower() != ".m4a") or (path.suffix.lower() not in (".m4a", ".mp3", ".aac"))
                    if needs_remux:
                        m4a_tmp = path.with_name(f"{path.stem}_fixed.m4a")
                        m4a_final = path.with_suffix(".m4a")
                        try:
                            cmd_copy = ["ffmpeg", "-y", "-i", str(path), "-c:a", "copy", "-movflags", "+faststart", str(m4a_tmp)]
                            cmd_aac = ["ffmpeg", "-y", "-i", str(path), "-c:a", "aac", "-b:a", "160k", "-movflags", "+faststart", str(m4a_tmp)]
                            proc = subprocess.run(cmd_copy if is_mp4_hdr else cmd_aac, capture_output=True, timeout=18)
                            if (proc.returncode != 0 or not m4a_tmp.exists() or m4a_tmp.stat().st_size <= 4096) and is_mp4_hdr:
                                proc = subprocess.run(cmd_aac, capture_output=True, timeout=18)
                            if proc.returncode == 0 and m4a_tmp.exists() and m4a_tmp.stat().st_size > 4096:
                                path.unlink(missing_ok=True)
                                m4a_tmp.replace(m4a_final)
                                path = m4a_final
                            else:
                                m4a_tmp.unlink(missing_ok=True)
                        except Exception:
                            m4a_tmp.unlink(missing_ok=True)
                    _validate_audio_file(path, track.duration)
                    self.record_diag(
                        {
                            "stage": "download_ok",
                            "track_id": track.track_id,
                            "provider": provider,
                            "provider_id": str(info_dl.get("id") or ""),
                            "expected_title": track.title[:60],
                            "resolved_title": str(info_dl.get("title") or "")[:60],
                            "expected_artist": track.artist[:40],
                            "resolved_artist": str(info_dl.get("uploader") or info_dl.get("artist") or "")[:40],
                            "expected_dur": track.duration,
                            "resolved_dur": int(info_dl.get("duration") or 0),
                            "cache_key": path.name,
                            "cache_hit": False,
                        }
                    )
                    return path
        return None

    def _sync_download(self, track: TrackRecord, quality: str) -> Path:
        """Strictly download ONLY the exact selected track from its own provider. Zero cross-provider substitution."""
        self.api_calls += 1
        self.download_dir.mkdir(parents=True, exist_ok=True)
        provider = _infer_provider(track.webpage_url, track.track_id)

        if provider == "itunes":
            raise ValueError("30-second previews have been removed; full-length tracks only.")
        if provider == "audius":
            return self._download_audius_track(track, quality)
        if provider in ("hearthis", "archive", "jamendo"):
            return self._download_http_audio(track, quality, provider)

        if track.duration and track.duration > self.max_duration_sec:
            raise ValueError(f"Track '{track.title}' exceeds max duration ({self.max_duration_sec}s).")

        if provider == "youtube" and not self.enable_youtube:
            raise RuntimeError("YouTube source is disabled by owner settings.")
        if provider == "soundcloud" and not self.enable_soundcloud:
            raise RuntimeError("SoundCloud source is disabled by owner settings.")

        primary_err: Exception | None = None
        if provider in ("soundcloud", "youtube"):
            self.provider_stats[provider]["calls"] += 1
        try:
            path = self._try_ytdlp_download(track, quality, provider)
            if path:
                return path
        except Exception as exc:
            primary_err = exc

        if provider == "soundcloud":
            try:
                path = self._try_ytdlp_download(
                    track,
                    quality,
                    provider,
                    format_override="bestaudio[ext=mp3]/bestaudio[protocol^=http]/bestaudio",
                )
                if path:
                    return path
            except Exception as exc:
                primary_err = primary_err or exc

        if provider == "youtube" and not _has_yt_cookies():
            try:
                path = self._try_ytdlp_download(track, quality, provider, use_yt_alt_clients=True)
                if path:
                    return path
            except Exception as exc:
                primary_err = primary_err or exc

        if provider in ("soundcloud", "youtube"):
            self.provider_stats[provider]["errors"] += 1

        # NEVER substitute another song or cross-provider match onto this track_id.
        if primary_err:
            err_msg = str(primary_err)
            if "not a bot" in err_msg.lower() or "sign in" in err_msg.lower():
                raise RuntimeError("Full song unavailable on server without YouTube cookies.") from primary_err
            raise primary_err
        raise RuntimeError("Full song unavailable from provider.")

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
        """Dynamically fetch verified playable related songs."""
        candidates = await asyncio.wait_for(
            asyncio.to_thread(self._sync_fetch_related_candidates, seed_track),
            timeout=20.0,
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
        ydl_opts = {
            **_base_ydl_opts(fast=True),
            "extract_flat": True,
            "skip_download": True,
            "playlistend": 18,
        }
        artist_clean = seed_track.artist if seed_track.artist != "Unknown Artist" else ""
        artist_is_label = any(lbl in artist_clean.lower() for lbl in LABEL_CHANNELS)
        artist_q = "" if artist_is_label else artist_clean.split(",")[0].split("&")[0].strip()

        # Resolve canonical artist & genre via metadata ONLY so recommendations query real similar songs
        genre_q = seed_track.genre or ""
        try:
            refs = _lookup_canonical_metadata_sync(" ".join(_clean_tokens(seed_track.title)[:4]) or seed_track.title, limit=1)
            if refs:
                real_artist = refs[0][0].artist.split(",")[0].split("&")[0].strip()
                if real_artist and real_artist != "Unknown Artist" and (not artist_q or seed_track.track_id.startswith("sc_") or seed_track.track_id.startswith("au_")):
                    artist_q = real_artist
                if not genre_q:
                    genre_q = refs[0][0].genre or ""
        except Exception:
            pass

        seed_norm = _normalize_title(seed_track.title)
        rec_queries: list[str] = []
        if artist_q:
            rec_queries.append(f"{artist_q} hits")
            rec_queries.append(artist_q)
        if genre_q and genre_q.lower() not in ("music", "pop"):
            rec_queries.append(f"{genre_q} full song")
        if not rec_queries:
            toks = _clean_tokens(seed_track.title)
            if toks:
                rec_queries.append(toks[0])

        def _rec_sc(q_term: str) -> list[TrackRecord]:
            out_sc: list[TrackRecord] = []
            if not self.enable_soundcloud:
                return out_sc
            try:
                with yt_dlp.YoutubeDL(ydl_opts) as ydl:
                    sdata = ydl.extract_info(f"scsearch12:{q_term}", download=False)
                for entry in (sdata or {}).get("entries") or []:
                    if entry:
                        t = _to_track(entry, provider_hint="soundcloud")
                        tl = t.title.lower()
                        if (
                            t.webpage_url
                            and _normalize_title(t.title) != seed_norm
                            and not (t.duration and (t.duration < 45 or t.duration > self.max_duration_sec))
                            and not _has_unsolicited_modifier(tl)
                        ):
                            out_sc.append(t)
            except Exception:
                pass
            return out_sc

        def _rec_au(q_term: str) -> list[TrackRecord]:
            return [
                au for au in _search_audius_sync(q_term, limit=6)
                if _normalize_title(au.title) != seed_norm
                and not _has_unsolicited_modifier(au.title.lower())
            ]

        def _rec_ht(q_term: str) -> list[TrackRecord]:
            return [
                ht for ht in _search_hearthis_sync(q_term, limit=5)
                if _normalize_title(ht.title) != seed_norm
                and not _has_unsolicited_modifier(ht.title.lower())
            ]

        primary_q = rec_queries[0] if rec_queries else ""
        if primary_q:
            with ThreadPoolExecutor(max_workers=3) as pool:
                f1 = pool.submit(_rec_sc, primary_q)
                f2 = pool.submit(_rec_au, artist_q or primary_q)
                f3 = pool.submit(_rec_ht, artist_q or primary_q)
                sc_cands = f1.result()
                au_cands = f2.result()
                ht_cands = f3.result()
            collected.extend(au_cands)
            collected.extend(ht_cands)
            if self.jamendo_client_id:
                collected.extend(
                    [
                        jm for jm in self._search_jamendo_sync(artist_q or primary_q, limit=5)
                        if _normalize_title(jm.title) != seed_norm
                        and not _has_unsolicited_modifier(jm.title.lower())
                    ]
                )
            if sc_cands:
                sc_top = sc_cands[:4]
                with ThreadPoolExecutor(max_workers=len(sc_top)) as pool_rp:
                    for trk, ok in zip(sc_top, pool_rp.map(self._probe_sc_playable_sync, sc_top)):
                        if ok:
                            collected.append(trk)

        # 3. YouTube Mix if cookies configured, OR YouTube Data API v3 fallback if open-audio found nothing
        vid = extract_youtube_id(seed_track.webpage_url)
        if self.enable_youtube and _has_yt_cookies() and vid:
            self.api_calls += 1
            try:
                with yt_dlp.YoutubeDL(ydl_opts) as ydl:
                    mix_data = ydl.extract_info(f"https://www.youtube.com/watch?v={vid}&list=RD{vid}", download=False)
                for entry in (mix_data or {}).get("entries") or []:
                    if entry:
                        t = _to_track(entry, provider_hint="youtube")
                        if t.webpage_url:
                            collected.append(t)
            except Exception:
                pass
        elif self.enable_youtube and self.youtube_api_key and not collected and (artist_q or primary_q):
            collected.extend(self._search_youtube_api_sync(f"{artist_q or primary_q} song", limit=5))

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
            prov = _infer_provider(cand.webpage_url, cand.track_id)
            if prov == "itunes":
                continue  # Never auto-recommend 30s previews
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
