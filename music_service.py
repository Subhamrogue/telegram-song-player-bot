"""Audio search, download, and per-chat queue management via yt-dlp."""

from __future__ import annotations

from collections import deque
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

import yt_dlp


@dataclass(frozen=True)
class TrackInfo:
    title: str
    artist: str
    duration: int
    webpage_url: str


@dataclass
class ChatQueue:
    now_playing: TrackInfo | None = None
    upcoming: deque[TrackInfo] = field(default_factory=deque)
    is_active: bool = False

    def enqueue(self, track: TrackInfo) -> int:
        self.upcoming.append(track)
        return len(self.upcoming)

    def pop_next(self) -> TrackInfo | None:
        if not self.upcoming:
            self.now_playing = None
            self.is_active = False
            return None
        nxt = self.upcoming.popleft()
        self.now_playing = nxt
        self.is_active = True
        return nxt

    def clear(self) -> int:
        count = len(self.upcoming)
        self.upcoming.clear()
        return count


def _is_url(value: str) -> bool:
    parsed = urlparse(value.strip())
    return parsed.scheme in ("http", "https") and bool(parsed.netloc)


def _to_track(info: dict[str, Any]) -> TrackInfo:
    return TrackInfo(
        title=str(info.get("title") or "Unknown Title"),
        artist=str(info.get("uploader") or info.get("channel") or "Unknown Artist"),
        duration=int(info.get("duration") or 0),
        webpage_url=str(info.get("webpage_url") or info.get("url") or ""),
    )


def search_tracks(query: str, limit: int = 5) -> list[TrackInfo]:
    """Search audio tracks without downloading media."""
    cleaned = query.strip()
    if not cleaned:
        raise ValueError("Search query cannot be empty.")

    target = cleaned if _is_url(cleaned) else f"ytsearch{limit}:{cleaned}"
    ydl_opts = {
        "quiet": True,
        "no_warnings": True,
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
        "quiet": True,
        "no_warnings": True,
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
        "quiet": True,
        "no_warnings": True,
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
