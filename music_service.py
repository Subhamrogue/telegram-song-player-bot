"""Audio search, download caching, and per-chat queue management via yt-dlp."""

from __future__ import annotations

import asyncio
import hashlib
import os
from collections import deque
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

import yt_dlp


@dataclass(frozen=True)
class TrackInfo:
    track_id: str
    title: str
    artist: str
    duration: int
    webpage_url: str
    thumbnail: str = ""

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass
class ChatQueue:
    now_playing: TrackInfo | None = None
    upcoming: deque[TrackInfo] = field(default_factory=deque)

    def add_or_play(self, track: TrackInfo) -> tuple[bool, int]:
        """Set as now_playing if idle, otherwise enqueue. Returns (started_immediately, queue_pos)."""
        if self.now_playing is None:
            self.now_playing = track
            return True, 0
        self.upcoming.append(track)
        return False, len(self.upcoming)

    def advance(self) -> TrackInfo | None:
        if not self.upcoming:
            self.now_playing = None
            return None
        self.now_playing = self.upcoming.popleft()
        return self.now_playing

    def jump_to(self, index: int) -> TrackInfo | None:
        if index < 0 or index >= len(self.upcoming):
            return None
        items = list(self.upcoming)
        chosen = items.pop(index)
        self.upcoming = deque(items)
        self.now_playing = chosen
        return chosen

    def clear_upcoming(self) -> int:
        count = len(self.upcoming)
        self.upcoming.clear()
        return count


class TrackRegistry:
    """In-memory index of tracks and cached local audio files."""

    def __init__(self, download_dir: Path, max_duration_sec: int = 600) -> None:
        self.download_dir = download_dir
        self.max_duration_sec = max_duration_sec
        self.tracks: dict[str, TrackInfo] = {}
        self.files: dict[str, Path] = {}
        self._locks: dict[str, asyncio.Lock] = {}

    def register(self, track: TrackInfo) -> TrackInfo:
        self.tracks[track.track_id] = track
        return track

    def get_track(self, track_id: str) -> TrackInfo | None:
        return self.tracks.get(track_id)

    async def ensure_downloaded(self, track_id: str) -> tuple[Path, TrackInfo]:
        track = self.tracks.get(track_id)
        if not track:
            raise ValueError("Track not found.")

        cached = self.files.get(track_id)
        if cached and cached.exists():
            return cached, track

        lock = self._locks.setdefault(track_id, asyncio.Lock())
        async with lock:
            cached = self.files.get(track_id)
            if cached and cached.exists():
                return cached, track
            filepath, updated_track = await asyncio.to_thread(
                download_audio,
                track.webpage_url or track.title,
                self.download_dir,
                self.max_duration_sec,
            )
            self.files[track_id] = filepath
            return filepath, updated_track


def _is_url(value: str) -> bool:
    parsed = urlparse(value.strip())
    return parsed.scheme in ("http", "https") and bool(parsed.netloc)


def _make_track_id(url: str, title: str) -> str:
    raw = (url or title).encode("utf-8", errors="ignore")
    return hashlib.sha1(raw).hexdigest()[:12]


def _to_track(info: dict[str, Any]) -> TrackInfo:
    title = str(info.get("title") or "Unknown Title")
    url = str(info.get("webpage_url") or info.get("url") or "")
    thumbs = info.get("thumbnails") or []
    thumb = str(info.get("thumbnail") or (thumbs[-1].get("url") if thumbs and isinstance(thumbs[-1], dict) else "") or "")
    return TrackInfo(
        track_id=_make_track_id(url, title),
        title=title,
        artist=str(info.get("uploader") or info.get("channel") or "Unknown Artist"),
        duration=int(info.get("duration") or 0),
        webpage_url=url,
        thumbnail=thumb,
    )


def _base_ydl_opts() -> dict[str, Any]:
    opts: dict[str, Any] = {
        "quiet": True,
        "no_warnings": True,
    }
    cookies = os.getenv("YTDLP_COOKIES_FILE", "").strip()
    if cookies and Path(cookies).is_file():
        opts["cookiefile"] = cookies
    return opts


def search_tracks(query: str, limit: int = 5) -> list[TrackInfo]:
    """Search audio tracks without downloading media."""
    cleaned = query.strip()
    if not cleaned:
        raise ValueError("Search query cannot be empty.")

    target = cleaned if _is_url(cleaned) else f"ytsearch{limit}:{cleaned}"
    ydl_opts = {
        **_base_ydl_opts(),
        "extract_flat": True,
        "skip_download": True,
    }
    with yt_dlp.YoutubeDL(ydl_opts) as ydl:
        data = ydl.extract_info(target, download=False)

    if not data:
        return []
    entries = data.get("entries") if "entries" in data else [data]
    results: list[TrackInfo] = []
    for entry in entries or []:
        if not entry:
            continue
        track = _to_track(entry)
        if track.webpage_url:
            results.append(track)
    return results[:limit]


def download_audio(
    query_or_url: str,
    output_dir: Path,
    max_duration_sec: int = 600,
) -> tuple[Path, TrackInfo]:
    """Download the best Telegram-compatible audio track and return its path + metadata."""
    output_dir.mkdir(parents=True, exist_ok=True)
    target = query_or_url.strip()
    if not target:
        raise ValueError("Song query or URL cannot be empty.")
    if not _is_url(target):
        target = f"ytsearch1:{target}"

    probe_opts = {
        **_base_ydl_opts(),
        "noplaylist": True,
        "skip_download": True,
    }
    with yt_dlp.YoutubeDL(probe_opts) as ydl:
        info = ydl.extract_info(target, download=False)
        if info and "entries" in info:
            entries = [e for e in (info.get("entries") or []) if e]
            info = entries[0] if entries else None

    if not info:
        raise ValueError("No matching track found.")

    track = _to_track(info)
    if track.duration and track.duration > max_duration_sec:
        raise ValueError(
            f"Track '{track.title}' is {track.duration}s long (limit: {max_duration_sec}s)."
        )

    dl_opts = {
        **_base_ydl_opts(),
        "noplaylist": True,
        "format": "bestaudio[ext=m4a]/bestaudio/best",
        "outtmpl": str(output_dir / "%(id)s.%(ext)s"),
        "max_filesize": 48 * 1024 * 1024,
    }
    with yt_dlp.YoutubeDL(dl_opts) as ydl:
        dl_info = ydl.extract_info(track.webpage_url or target, download=True)
        if dl_info and "entries" in dl_info:
            dl_info = (dl_info.get("entries") or [None])[0]
        if not dl_info:
            raise RuntimeError("Audio download failed.")
        filepath = Path(ydl.prepare_filename(dl_info))

    if not filepath.exists():
        raise FileNotFoundError(f"Downloaded audio file missing: {filepath}")
    return filepath, _to_track(dl_info)
