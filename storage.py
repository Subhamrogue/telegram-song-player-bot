"""Persistent multi-user SQLite database layer (async via aiosqlite)."""

from __future__ import annotations

import datetime
import time
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any

import aiosqlite


@dataclass(frozen=True)
class TrackRecord:
    track_id: str
    title: str
    artist: str
    album: str
    duration: int
    webpage_url: str
    thumbnail: str
    language: str = ""
    genre: str = ""
    release_year: str = ""

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class UserPreferences:
    user_id: int
    theme: str
    autoplay: bool
    shuffle: bool
    repeat_mode: str
    quality: str
    volume: int
    is_banned: bool
    rate_limit_rpm: int | None

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


class MusicDatabase:
    """Async SQLite store managing independent multi-user sessions, queues, history, and analytics."""

    def __init__(self, db_path: str | Path = "music_bot.db") -> None:
        self.db_path = str(db_path)
        self._conn: aiosqlite.Connection | None = None

    async def connect(self) -> None:
        if self._conn is not None:
            return
        self._conn = await aiosqlite.connect(self.db_path)
        self._conn.row_factory = aiosqlite.Row
        await self._conn.execute("PRAGMA foreign_keys = ON")
        await self._conn.execute("PRAGMA journal_mode = WAL")
        await self._init_schema()

    async def close(self) -> None:
        if self._conn is not None:
            await self._conn.close()
            self._conn = None

    @property
    def conn(self) -> aiosqlite.Connection:
        if self._conn is None:
            raise RuntimeError("MusicDatabase is not connected.")
        return self._conn

    async def _init_schema(self) -> None:
        await self.conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS users (
                user_id INTEGER PRIMARY KEY,
                username TEXT NOT NULL DEFAULT '',
                first_name TEXT NOT NULL DEFAULT '',
                theme TEXT NOT NULL DEFAULT 'dark',
                autoplay INTEGER NOT NULL DEFAULT 1,
                shuffle INTEGER NOT NULL DEFAULT 0,
                repeat_mode TEXT NOT NULL DEFAULT 'off',
                quality TEXT NOT NULL DEFAULT 'high',
                volume INTEGER NOT NULL DEFAULT 90,
                is_banned INTEGER NOT NULL DEFAULT 0,
                rate_limit_rpm INTEGER,
                last_active_at INTEGER NOT NULL DEFAULT (unixepoch()),
                created_at INTEGER NOT NULL DEFAULT (unixepoch())
            );

            CREATE TABLE IF NOT EXISTS tracks (
                track_id TEXT PRIMARY KEY,
                title TEXT NOT NULL,
                artist TEXT NOT NULL DEFAULT 'Unknown Artist',
                album TEXT NOT NULL DEFAULT '',
                duration INTEGER NOT NULL DEFAULT 0,
                webpage_url TEXT NOT NULL,
                thumbnail TEXT NOT NULL DEFAULT '',
                language TEXT NOT NULL DEFAULT '',
                genre TEXT NOT NULL DEFAULT '',
                release_year TEXT NOT NULL DEFAULT '',
                updated_at INTEGER NOT NULL DEFAULT (unixepoch())
            );

            CREATE TABLE IF NOT EXISTS playback_sessions (
                user_id INTEGER PRIMARY KEY REFERENCES users(user_id) ON DELETE CASCADE,
                current_track_id TEXT REFERENCES tracks(track_id) ON DELETE SET NULL,
                position_sec REAL NOT NULL DEFAULT 0,
                is_playing INTEGER NOT NULL DEFAULT 0,
                seed_query TEXT NOT NULL DEFAULT '',
                history_cursor INTEGER NOT NULL DEFAULT 0,
                updated_at INTEGER NOT NULL DEFAULT (unixepoch())
            );

            CREATE TABLE IF NOT EXISTS queue_items (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                user_id INTEGER NOT NULL REFERENCES users(user_id) ON DELETE CASCADE,
                track_id TEXT NOT NULL REFERENCES tracks(track_id) ON DELETE CASCADE,
                position INTEGER NOT NULL,
                is_recommended INTEGER NOT NULL DEFAULT 0,
                added_at INTEGER NOT NULL DEFAULT (unixepoch())
            );
            CREATE INDEX IF NOT EXISTS idx_queue_user_pos ON queue_items(user_id, position);

            CREATE TABLE IF NOT EXISTS playback_history (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                user_id INTEGER NOT NULL REFERENCES users(user_id) ON DELETE CASCADE,
                track_id TEXT NOT NULL REFERENCES tracks(track_id) ON DELETE CASCADE,
                played_at INTEGER NOT NULL DEFAULT (unixepoch())
            );
            CREATE INDEX IF NOT EXISTS idx_history_user_id ON playback_history(user_id, id DESC);

            CREATE TABLE IF NOT EXISTS favorites (
                user_id INTEGER NOT NULL REFERENCES users(user_id) ON DELETE CASCADE,
                track_id TEXT NOT NULL REFERENCES tracks(track_id) ON DELETE CASCADE,
                created_at INTEGER NOT NULL DEFAULT (unixepoch()),
                PRIMARY KEY (user_id, track_id)
            );

            CREATE TABLE IF NOT EXISTS playlists (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                user_id INTEGER NOT NULL REFERENCES users(user_id) ON DELETE CASCADE,
                name TEXT NOT NULL,
                created_at INTEGER NOT NULL DEFAULT (unixepoch())
            );

            CREATE TABLE IF NOT EXISTS playlist_tracks (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                playlist_id INTEGER NOT NULL REFERENCES playlists(id) ON DELETE CASCADE,
                track_id TEXT NOT NULL REFERENCES tracks(track_id) ON DELETE CASCADE,
                position INTEGER NOT NULL,
                added_at INTEGER NOT NULL DEFAULT (unixepoch())
            );

            CREATE TABLE IF NOT EXISTS search_history (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                user_id INTEGER NOT NULL REFERENCES users(user_id) ON DELETE CASCADE,
                query TEXT NOT NULL,
                created_at INTEGER NOT NULL DEFAULT (unixepoch())
            );
            CREATE INDEX IF NOT EXISTS idx_search_user ON search_history(user_id, id DESC);

            CREATE TABLE IF NOT EXISTS app_events (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                user_id INTEGER,
                event_type TEXT NOT NULL,
                detail TEXT NOT NULL DEFAULT '',
                created_at INTEGER NOT NULL DEFAULT (unixepoch())
            );
            CREATE INDEX IF NOT EXISTS idx_events_type_time ON app_events(event_type, created_at DESC);

            CREATE TABLE IF NOT EXISTS app_settings (
                key TEXT PRIMARY KEY,
                value TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS broadcast_logs (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                message TEXT NOT NULL,
                sent_count INTEGER NOT NULL DEFAULT 0,
                delivered_count INTEGER NOT NULL DEFAULT 0,
                failed_count INTEGER NOT NULL DEFAULT 0,
                created_at INTEGER NOT NULL DEFAULT (unixepoch())
            );
            """
        )
        await self.conn.commit()

    # --- Users & Preferences ---
    async def ensure_user(self, user_id: int, username: str = "", first_name: str = "") -> UserPreferences:
        now = int(time.time())
        await self.conn.execute(
            """
            INSERT INTO users (user_id, username, first_name, last_active_at, created_at)
            VALUES (?, ?, ?, ?, ?)
            ON CONFLICT(user_id) DO UPDATE SET
                username = CASE WHEN excluded.username != '' THEN excluded.username ELSE users.username END,
                first_name = CASE WHEN excluded.first_name != '' THEN excluded.first_name ELSE users.first_name END,
                last_active_at = excluded.last_active_at
            """,
            (user_id, username, first_name, now, now),
        )
        await self.conn.execute(
            "INSERT OR IGNORE INTO playback_sessions (user_id) VALUES (?)",
            (user_id,),
        )
        await self.conn.commit()
        return await self.get_preferences(user_id)

    async def get_preferences(self, user_id: int) -> UserPreferences:
        cur = await self.conn.execute("SELECT * FROM users WHERE user_id = ?", (user_id,))
        row = await cur.fetchone()
        if not row:
            return await self.ensure_user(user_id)
        return UserPreferences(
            user_id=int(row["user_id"]),
            theme=str(row["theme"]),
            autoplay=bool(row["autoplay"]),
            shuffle=bool(row["shuffle"]),
            repeat_mode=str(row["repeat_mode"]),
            quality=str(row["quality"]),
            volume=int(row["volume"]),
            is_banned=bool(row["is_banned"]),
            rate_limit_rpm=row["rate_limit_rpm"],
        )

    async def update_preferences(
        self,
        user_id: int,
        *,
        theme: str | None = None,
        autoplay: bool | None = None,
        shuffle: bool | None = None,
        repeat_mode: str | None = None,
        quality: str | None = None,
        volume: int | None = None,
    ) -> UserPreferences:
        await self.ensure_user(user_id)
        updates: list[str] = []
        params: list[Any] = []
        if theme in ("dark", "light"):
            updates.append("theme = ?")
            params.append(theme)
        if autoplay is not None:
            updates.append("autoplay = ?")
            params.append(int(autoplay))
        if shuffle is not None:
            updates.append("shuffle = ?")
            params.append(int(shuffle))
        if repeat_mode in ("off", "one", "all"):
            updates.append("repeat_mode = ?")
            params.append(repeat_mode)
        if quality in ("high", "medium", "low"):
            updates.append("quality = ?")
            params.append(quality)
        if volume is not None:
            updates.append("volume = ?")
            params.append(max(0, min(100, int(volume))))
        if updates:
            params.append(user_id)
            await self.conn.execute(f"UPDATE users SET {', '.join(updates)} WHERE user_id = ?", params)
            await self.conn.commit()
        return await self.get_preferences(user_id)

    # --- Tracks ---
    async def upsert_track(self, track: TrackRecord) -> None:
        await self.conn.execute(
            """
            INSERT INTO tracks (track_id, title, artist, album, duration, webpage_url, thumbnail, language, genre, release_year, updated_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(track_id) DO UPDATE SET
                title = excluded.title,
                artist = excluded.artist,
                album = CASE WHEN excluded.album != '' THEN excluded.album ELSE tracks.album END,
                duration = CASE WHEN excluded.duration > 0 THEN excluded.duration ELSE tracks.duration END,
                webpage_url = excluded.webpage_url,
                thumbnail = CASE WHEN excluded.thumbnail != '' THEN excluded.thumbnail ELSE tracks.thumbnail END,
                language = CASE WHEN excluded.language != '' THEN excluded.language ELSE tracks.language END,
                genre = CASE WHEN excluded.genre != '' THEN excluded.genre ELSE tracks.genre END,
                release_year = CASE WHEN excluded.release_year != '' THEN excluded.release_year ELSE tracks.release_year END,
                updated_at = excluded.updated_at
            """,
            (
                track.track_id,
                track.title,
                track.artist,
                track.album,
                track.duration,
                track.webpage_url,
                track.thumbnail,
                track.language,
                track.genre,
                track.release_year,
                int(time.time()),
            ),
        )
        await self.conn.commit()

    async def get_track(self, track_id: str) -> TrackRecord | None:
        cur = await self.conn.execute("SELECT * FROM tracks WHERE track_id = ?", (track_id,))
        row = await cur.fetchone()
        return self._row_to_track(row) if row else None

    # --- Playback Session & Queue ---
    async def get_session(self, user_id: int) -> dict[str, Any]:
        await self.ensure_user(user_id)
        cur = await self.conn.execute("SELECT * FROM playback_sessions WHERE user_id = ?", (user_id,))
        row = await cur.fetchone()
        current_track = await self.get_track(row["current_track_id"]) if row and row["current_track_id"] else None
        queue = await self.get_queue(user_id)
        return {
            "current_track": current_track.to_dict() if current_track else None,
            "position_sec": float(row["position_sec"]) if row else 0.0,
            "is_playing": bool(row["is_playing"]) if row else False,
            "seed_query": str(row["seed_query"]) if row else "",
            "history_cursor": int(row["history_cursor"]) if row else 0,
            "queue": queue,
        }

    async def set_current_track(
        self,
        user_id: int,
        track: TrackRecord | None,
        *,
        seed_query: str | None = None,
        record_history: bool = True,
        position_sec: float = 0.0,
        is_playing: bool = True,
        history_cursor: int = 0,
    ) -> None:
        await self.ensure_user(user_id)
        if track:
            await self.upsert_track(track)
            if record_history:
                await self.conn.execute(
                    "INSERT INTO playback_history (user_id, track_id, played_at) VALUES (?, ?, ?)",
                    (user_id, track.track_id, int(time.time())),
                )
        await self.conn.execute(
            """
            UPDATE playback_sessions
            SET current_track_id = ?,
                position_sec = ?,
                is_playing = ?,
                seed_query = COALESCE(?, seed_query),
                history_cursor = ?,
                updated_at = ?
            WHERE user_id = ?
            """,
            (
                track.track_id if track else None,
                position_sec,
                int(is_playing),
                seed_query,
                history_cursor,
                int(time.time()),
                user_id,
            ),
        )
        await self.conn.commit()

    async def save_playback_progress(self, user_id: int, position_sec: float, is_playing: bool) -> None:
        await self.conn.execute(
            "UPDATE playback_sessions SET position_sec = ?, is_playing = ?, updated_at = ? WHERE user_id = ?",
            (max(0.0, position_sec), int(is_playing), int(time.time()), user_id),
        )
        await self.conn.commit()

    async def get_queue(self, user_id: int) -> list[dict[str, Any]]:
        cur = await self.conn.execute(
            """
            SELECT q.id AS queue_item_id, q.is_recommended, q.position, t.*
            FROM queue_items q
            JOIN tracks t ON t.track_id = q.track_id
            WHERE q.user_id = ?
            ORDER BY q.position ASC, q.id ASC
            """,
            (user_id,),
        )
        rows = await cur.fetchall()
        out = []
        for r in rows:
            item = self._row_to_track(r).to_dict()
            item["queue_item_id"] = int(r["queue_item_id"])
            item["is_recommended"] = bool(r["is_recommended"])
            out.append(item)
        return out

    async def add_to_queue(self, user_id: int, track: TrackRecord, *, is_recommended: bool = False) -> None:
        await self.ensure_user(user_id)
        await self.upsert_track(track)
        cur = await self.conn.execute(
            "SELECT COALESCE(MAX(position), 0) AS max_pos FROM queue_items WHERE user_id = ?",
            (user_id,),
        )
        row = await cur.fetchone()
        next_pos = int(row["max_pos"]) + 1 if row else 1
        await self.conn.execute(
            "INSERT INTO queue_items (user_id, track_id, position, is_recommended) VALUES (?, ?, ?, ?)",
            (user_id, track.track_id, next_pos, int(is_recommended)),
        )
        await self.conn.commit()

    async def replace_recommended_queue(self, user_id: int, tracks: list[TrackRecord], *, keep_manual: bool = True) -> None:
        await self.ensure_user(user_id)
        if keep_manual:
            await self.conn.execute("DELETE FROM queue_items WHERE user_id = ? AND is_recommended = 1", (user_id,))
        else:
            await self.conn.execute("DELETE FROM queue_items WHERE user_id = ?", (user_id,))
        cur = await self.conn.execute(
            "SELECT COALESCE(MAX(position), 0) AS max_pos FROM queue_items WHERE user_id = ?",
            (user_id,),
        )
        row = await cur.fetchone()
        pos = int(row["max_pos"]) if row else 0
        for t in tracks:
            await self.upsert_track(t)
            pos += 1
            await self.conn.execute(
                "INSERT INTO queue_items (user_id, track_id, position, is_recommended) VALUES (?, ?, ?, 1)",
                (user_id, t.track_id, pos),
            )
        await self.conn.commit()

    async def pop_next_from_queue(self, user_id: int, *, shuffle: bool = False) -> TrackRecord | None:
        queue = await self.get_queue(user_id)
        if not queue:
            return None
        chosen = queue[0]
        if shuffle and len(queue) > 1:
            # Prefer manual items first, otherwise pick deterministically rotated / random index.
            import random
            manual = [q for q in queue if not q["is_recommended"]]
            chosen = manual[0] if manual else random.choice(queue)
        await self.conn.execute(
            "DELETE FROM queue_items WHERE id = ? AND user_id = ?",
            (chosen["queue_item_id"], user_id),
        )
        await self.conn.commit()
        return await self.get_track(chosen["track_id"])

    async def pop_queue_index(self, user_id: int, index: int) -> TrackRecord | None:
        queue = await self.get_queue(user_id)
        if index < 0 or index >= len(queue):
            return None
        chosen = queue[index]
        await self.conn.execute("DELETE FROM queue_items WHERE id = ? AND user_id = ?", (chosen["queue_item_id"], user_id))
        await self.conn.commit()
        return await self.get_track(chosen["track_id"])

    async def remove_queue_item(self, user_id: int, queue_item_id: int) -> bool:
        cur = await self.conn.execute(
            "DELETE FROM queue_items WHERE id = ? AND user_id = ?",
            (queue_item_id, user_id),
        )
        await self.conn.commit()
        return cur.rowcount > 0

    async def move_queue_item(self, user_id: int, queue_item_id: int, direction: str) -> bool:
        queue = await self.get_queue(user_id)
        idx = next((i for i, q in enumerate(queue) if q["queue_item_id"] == queue_item_id), -1)
        if idx == -1:
            return False
        swap_idx = idx - 1 if direction == "up" else idx + 1
        if swap_idx < 0 or swap_idx >= len(queue):
            return False
        a, b = queue[idx], queue[swap_idx]
        await self.conn.execute("UPDATE queue_items SET position = ? WHERE id = ?", (b["position"], a["queue_item_id"]))
        await self.conn.execute("UPDATE queue_items SET position = ? WHERE id = ?", (a["position"], b["queue_item_id"]))
        await self.conn.commit()
        return True

    async def clear_queue(self, user_id: int) -> int:
        cur = await self.conn.execute("DELETE FROM queue_items WHERE user_id = ?", (user_id,))
        await self.conn.commit()
        return cur.rowcount

    # --- Previous / History Navigation ---
    async def get_history(self, user_id: int, limit: int = 30) -> list[TrackRecord]:
        cur = await self.conn.execute(
            """
            SELECT t.*
            FROM playback_history h
            JOIN tracks t ON t.track_id = h.track_id
            WHERE h.user_id = ?
            ORDER BY h.id DESC
            LIMIT ?
            """,
            (user_id, limit),
        )
        rows = await cur.fetchall()
        return [self._row_to_track(r) for r in rows]

    async def get_previous_track(self, user_id: int) -> tuple[TrackRecord | None, int]:
        """Navigate backward through actual playback_history using history_cursor."""
        cur = await self.conn.execute("SELECT history_cursor FROM playback_sessions WHERE user_id = ?", (user_id,))
        sess = await cur.fetchone()
        cursor = int(sess["history_cursor"]) if sess else 0
        history = await self.get_history(user_id, limit=50)
        next_cursor = cursor + 1
        if next_cursor >= len(history):
            return None, cursor
        return history[next_cursor], next_cursor

    async def get_forward_history_track(self, user_id: int) -> tuple[TrackRecord | None, int]:
        """If the user stepped back with Previous, Next steps forward cleanly before consuming queue."""
        cur = await self.conn.execute("SELECT history_cursor FROM playback_sessions WHERE user_id = ?", (user_id,))
        sess = await cur.fetchone()
        cursor = int(sess["history_cursor"]) if sess else 0
        if cursor <= 0:
            return None, 0
        history = await self.get_history(user_id, limit=50)
        new_cursor = cursor - 1
        if new_cursor >= len(history):
            return None, 0
        return history[new_cursor], new_cursor

    async def clear_user_history(self, user_id: int) -> None:
        await self.conn.execute("DELETE FROM playback_history WHERE user_id = ?", (user_id,))
        await self.conn.execute("DELETE FROM search_history WHERE user_id = ?", (user_id,))
        await self.conn.execute("UPDATE playback_sessions SET history_cursor = 0 WHERE user_id = ?", (user_id,))
        await self.conn.commit()

    # --- Favorites, Playlists, Search History ---
    async def toggle_favorite(self, user_id: int, track: TrackRecord) -> bool:
        await self.ensure_user(user_id)
        await self.upsert_track(track)
        cur = await self.conn.execute(
            "SELECT 1 FROM favorites WHERE user_id = ? AND track_id = ?",
            (user_id, track.track_id),
        )
        exists = await cur.fetchone()
        if exists:
            await self.conn.execute("DELETE FROM favorites WHERE user_id = ? AND track_id = ?", (user_id, track.track_id))
            await self.conn.commit()
            return False
        await self.conn.execute("INSERT INTO favorites (user_id, track_id) VALUES (?, ?)", (user_id, track.track_id))
        await self.conn.commit()
        return True

    async def is_favorite(self, user_id: int, track_id: str) -> bool:
        cur = await self.conn.execute(
            "SELECT 1 FROM favorites WHERE user_id = ? AND track_id = ?",
            (user_id, track_id),
        )
        return (await cur.fetchone()) is not None

    async def list_favorites(self, user_id: int) -> list[TrackRecord]:
        cur = await self.conn.execute(
            """
            SELECT t.*
            FROM favorites f
            JOIN tracks t ON t.track_id = f.track_id
            WHERE f.user_id = ?
            ORDER BY f.created_at DESC
            """,
            (user_id,),
        )
        rows = await cur.fetchall()
        return [self._row_to_track(r) for r in rows]

    async def create_playlist(self, user_id: int, name: str) -> int:
        await self.ensure_user(user_id)
        cleaned = name.strip()[:60]
        if not cleaned:
            raise ValueError("Playlist name cannot be empty.")
        cur = await self.conn.execute("INSERT INTO playlists (user_id, name) VALUES (?, ?)", (user_id, cleaned))
        await self.conn.commit()
        return int(cur.lastrowid)

    async def add_track_to_playlist(self, user_id: int, playlist_id: int, track: TrackRecord) -> None:
        cur = await self.conn.execute("SELECT 1 FROM playlists WHERE id = ? AND user_id = ?", (playlist_id, user_id))
        if not await cur.fetchone():
            raise ValueError("Playlist not found.")
        await self.upsert_track(track)
        cur2 = await self.conn.execute(
            "SELECT COALESCE(MAX(position), 0) AS mp FROM playlist_tracks WHERE playlist_id = ?",
            (playlist_id,),
        )
        row = await cur2.fetchone()
        pos = (int(row["mp"]) if row else 0) + 1
        await self.conn.execute(
            "INSERT INTO playlist_tracks (playlist_id, track_id, position) VALUES (?, ?, ?)",
            (playlist_id, track.track_id, pos),
        )
        await self.conn.commit()

    async def list_playlists(self, user_id: int) -> list[dict[str, Any]]:
        cur = await self.conn.execute(
            "SELECT id, name, created_at FROM playlists WHERE user_id = ? ORDER BY id DESC",
            (user_id,),
        )
        playlists = await cur.fetchall()
        result = []
        for pl in playlists:
            tcur = await self.conn.execute(
                """
                SELECT t.*
                FROM playlist_tracks pt
                JOIN tracks t ON t.track_id = pt.track_id
                WHERE pt.playlist_id = ?
                ORDER BY pt.position ASC
                """,
                (pl["id"],),
            )
            tracks = [self._row_to_track(r).to_dict() for r in await tcur.fetchall()]
            result.append({"id": int(pl["id"]), "name": str(pl["name"]), "tracks": tracks})
        return result

    async def delete_playlist(self, user_id: int, playlist_id: int) -> bool:
        cur = await self.conn.execute("DELETE FROM playlists WHERE id = ? AND user_id = ?", (playlist_id, user_id))
        await self.conn.commit()
        return cur.rowcount > 0

    async def remove_track_from_playlist(self, user_id: int, playlist_id: int, track_id: str) -> bool:
        own = await self.conn.execute("SELECT 1 FROM playlists WHERE id = ? AND user_id = ?", (playlist_id, user_id))
        if not await own.fetchone():
            return False
        cur = await self.conn.execute(
            "DELETE FROM playlist_tracks WHERE id = (SELECT id FROM playlist_tracks WHERE playlist_id = ? AND track_id = ? LIMIT 1)",
            (playlist_id, track_id),
        )
        await self.conn.commit()
        return cur.rowcount > 0

    async def record_search(self, user_id: int, query: str) -> None:
        cleaned = query.strip()[:120]
        if not cleaned:
            return
        await self.ensure_user(user_id)
        await self.conn.execute("INSERT INTO search_history (user_id, query) VALUES (?, ?)", (user_id, cleaned))
        await self.conn.commit()

    async def get_recent_searches(self, user_id: int, limit: int = 8) -> list[str]:
        cur = await self.conn.execute(
            "SELECT query FROM search_history WHERE user_id = ? ORDER BY id DESC LIMIT ?",
            (user_id, limit * 2),
        )
        seen: list[str] = []
        for r in await cur.fetchall():
            q = str(r["query"])
            if q not in seen:
                seen.append(q)
            if len(seen) >= limit:
                break
        return seen

    # --- Events, Settings & Owner Dashboard ---
    async def log_event(self, event_type: str, user_id: int | None = None, detail: str = "") -> None:
        await self.conn.execute(
            "INSERT INTO app_events (user_id, event_type, detail) VALUES (?, ?, ?)",
            (user_id, event_type, detail[:300]),
        )
        await self.conn.commit()

    async def get_setting(self, key: str, default: str = "") -> str:
        cur = await self.conn.execute("SELECT value FROM app_settings WHERE key = ?", (key,))
        row = await cur.fetchone()
        return str(row["value"]) if row else default

    async def set_setting(self, key: str, value: str) -> None:
        await self.conn.execute("INSERT OR REPLACE INTO app_settings (key, value) VALUES (?, ?)", (key, value))
        await self.conn.commit()

    async def set_user_ban(self, user_id: int, banned: bool) -> None:
        await self.ensure_user(user_id)
        await self.conn.execute("UPDATE users SET is_banned = ? WHERE user_id = ?", (int(banned), user_id))
        await self.conn.commit()

    async def set_user_rate_limit(self, user_id: int, rate_limit_rpm: int | None) -> None:
        await self.ensure_user(user_id)
        val = max(5, min(300, int(rate_limit_rpm))) if rate_limit_rpm is not None else None
        await self.conn.execute("UPDATE users SET rate_limit_rpm = ? WHERE user_id = ?", (val, user_id))
        await self.conn.commit()

    async def list_broadcast_recipients(self) -> list[int]:
        cur = await self.conn.execute("SELECT user_id FROM users WHERE is_banned = 0 ORDER BY last_active_at DESC")
        return [int(r["user_id"]) for r in await cur.fetchall()]

    async def record_broadcast(self, message: str, sent: int, delivered: int, failed: int) -> None:
        await self.conn.execute(
            "INSERT INTO broadcast_logs (message, sent_count, delivered_count, failed_count) VALUES (?, ?, ?, ?)",
            (message[:500], sent, delivered, failed),
        )
        await self.conn.commit()

    async def get_owner_metrics(self) -> dict[str, Any]:
        now = int(time.time())
        day_ago = now - 86400
        month_ago = now - 30 * 86400
        active_cutoff = now - 900

        total_users = int((await (await self.conn.execute("SELECT COUNT(*) AS c FROM users")).fetchone())["c"])
        dau = int(
            (await (await self.conn.execute("SELECT COUNT(*) AS c FROM users WHERE last_active_at >= ?", (day_ago,))).fetchone())["c"]
        )
        mau = int(
            (await (await self.conn.execute("SELECT COUNT(*) AS c FROM users WHERE last_active_at >= ?", (month_ago,))).fetchone())["c"]
        )
        active_sessions = int(
            (
                await (
                    await self.conn.execute(
                        "SELECT COUNT(*) AS c FROM playback_sessions WHERE current_track_id IS NOT NULL AND updated_at >= ?",
                        (active_cutoff,),
                    )
                ).fetchone()
            )["c"]
        )
        total_plays = int(
            (await (await self.conn.execute("SELECT COUNT(*) AS c FROM playback_history")).fetchone())["c"]
        )
        total_shares = int(
            (await (await self.conn.execute("SELECT COUNT(*) AS c FROM app_events WHERE event_type = 'share'")).fetchone())["c"]
        )
        total_errors = int(
            (await (await self.conn.execute("SELECT COUNT(*) AS c FROM app_events WHERE event_type = 'error'")).fetchone())["c"]
        )
        pop_cur = await self.conn.execute(
            "SELECT LOWER(query) AS q, COUNT(*) AS c FROM search_history GROUP BY LOWER(query) ORDER BY c DESC LIMIT 8"
        )
        popular_searches = [{"query": str(r["q"]), "count": int(r["c"])} for r in await pop_cur.fetchall()]

        top_tr_cur = await self.conn.execute(
            """
            SELECT t.track_id, t.title, t.artist, t.thumbnail, COUNT(*) AS plays
            FROM playback_history h
            JOIN tracks t ON t.track_id = h.track_id
            GROUP BY t.track_id
            ORDER BY plays DESC
            LIMIT 6
            """
        )
        popular_tracks = [
            {
                "track_id": str(r["track_id"]),
                "title": str(r["title"]),
                "artist": str(r["artist"]),
                "thumbnail": str(r["thumbnail"]),
                "plays": int(r["plays"]),
            }
            for r in await top_tr_cur.fetchall()
        ]

        top_art_cur = await self.conn.execute(
            """
            SELECT t.artist, COUNT(*) AS plays
            FROM playback_history h
            JOIN tracks t ON t.track_id = h.track_id
            WHERE t.artist != '' AND t.artist != 'Unknown Artist'
            GROUP BY t.artist
            ORDER BY plays DESC
            LIMIT 6
            """
        )
        popular_artists = [{"artist": str(r["artist"]), "plays": int(r["plays"])} for r in await top_art_cur.fetchall()]

        week_ago = now - 6 * 86400
        hist_ts_cur = await self.conn.execute(
            "SELECT played_at FROM playback_history WHERE played_at >= ?", (week_ago - 86400,)
        )
        day_buckets: dict[str, int] = {}
        for offset in range(6, -1, -1):
            d = datetime.datetime.fromtimestamp(now - offset * 86400, tz=datetime.timezone.utc).strftime("%Y-%m-%d")
            day_buckets[d] = 0
        for r in await hist_ts_cur.fetchall():
            d = datetime.datetime.fromtimestamp(int(r["played_at"]), tz=datetime.timezone.utc).strftime("%Y-%m-%d")
            if d in day_buckets:
                day_buckets[d] += 1
        daily_plays = [
            {
                "date": d,
                "label": datetime.datetime.strptime(d, "%Y-%m-%d").strftime("%a"),
                "count": cnt,
            }
            for d, cnt in day_buckets.items()
        ]

        err_cur = await self.conn.execute(
            "SELECT user_id, detail, created_at FROM app_events WHERE event_type = 'error' ORDER BY id DESC LIMIT 15"
        )
        recent_errors = [
            {"user_id": r["user_id"], "detail": str(r["detail"]), "created_at": int(r["created_at"])}
            for r in await err_cur.fetchall()
        ]

        audit_cur = await self.conn.execute(
            "SELECT user_id, event_type, detail, created_at FROM app_events WHERE event_type IN ('owner_login','owner_logout','ban','unban','user_limit','broadcast','settings','rate_limit','cache_purge') ORDER BY id DESC LIMIT 20"
        )
        audit_logs = [
            {
                "user_id": r["user_id"],
                "event_type": str(r["event_type"]),
                "detail": str(r["detail"]),
                "created_at": int(r["created_at"]),
            }
            for r in await audit_cur.fetchall()
        ]

        users_cur = await self.conn.execute(
            """
            SELECT u.user_id, u.username, u.first_name, u.is_banned, u.rate_limit_rpm, u.last_active_at,
                   (SELECT COUNT(*) FROM playback_history h WHERE h.user_id = u.user_id) AS play_count
            FROM users u
            ORDER BY u.last_active_at DESC
            LIMIT 60
            """
        )
        recent_users = [
            {
                "user_id": int(r["user_id"]),
                "username": str(r["username"]),
                "first_name": str(r["first_name"]),
                "is_banned": bool(r["is_banned"]),
                "rate_limit_rpm": r["rate_limit_rpm"],
                "last_active_at": int(r["last_active_at"]),
                "play_count": int(r["play_count"]),
            }
            for r in await users_cur.fetchall()
        ]

        bc_cur = await self.conn.execute(
            "SELECT id, message, sent_count, delivered_count, failed_count, created_at FROM broadcast_logs ORDER BY id DESC LIMIT 10"
        )
        recent_broadcasts = [
            {
                "id": int(r["id"]),
                "message": str(r["message"]),
                "sent": int(r["sent_count"]),
                "delivered": int(r["delivered_count"]),
                "failed": int(r["failed_count"]),
                "created_at": int(r["created_at"]),
            }
            for r in await bc_cur.fetchall()
        ]

        return {
            "total_users": total_users,
            "daily_active_users": dau,
            "monthly_active_users": mau,
            "active_sessions": active_sessions,
            "total_songs_played": total_plays,
            "total_songs_shared": total_shares,
            "playback_errors": total_errors,
            "popular_searches": popular_searches,
            "popular_tracks": popular_tracks,
            "popular_artists": popular_artists,
            "daily_plays": daily_plays,
            "recent_errors": recent_errors,
            "audit_logs": audit_logs,
            "recent_users": recent_users,
            "recent_broadcasts": recent_broadcasts,
            "maintenance_mode": (await self.get_setting("maintenance_mode", "0")) == "1",
            "default_rpm": int(await self.get_setting("default_rpm", "45")),
            "announcement": await self.get_setting("announcement", ""),
            "enable_youtube": (await self.get_setting("enable_youtube", "1")) == "1",
            "enable_soundcloud": (await self.get_setting("enable_soundcloud", "1")) == "1",
            "enable_recommendations": (await self.get_setting("enable_recommendations", "1")) == "1",
            "enable_send_to_chat": (await self.get_setting("enable_send_to_chat", "1")) == "1",
        }

    @staticmethod
    def _row_to_track(row: aiosqlite.Row) -> TrackRecord:
        return TrackRecord(
            track_id=str(row["track_id"]),
            title=str(row["title"]),
            artist=str(row["artist"]),
            album=str(row["album"]),
            duration=int(row["duration"]),
            webpage_url=str(row["webpage_url"]),
            thumbnail=str(row["thumbnail"]),
            language=str(row["language"]),
            genre=str(row["genre"]),
            release_year=str(row["release_year"]),
        )
