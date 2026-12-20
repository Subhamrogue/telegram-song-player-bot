"""Production aiohttp backend for Telegram Mini App, audio streaming, and Owner Dashboard."""

from __future__ import annotations

import asyncio
import json
import logging
import time
import urllib.parse
import urllib.request
from pathlib import Path
from typing import Any, Awaitable, Callable

from aiohttp import web

from music_service import MusicService, enrich_track_dict
from security import (
    SlidingWindowRateLimiter,
    VerifiedTelegramUser,
    create_owner_session_token,
    create_stream_token,
    create_user_session_token,
    verify_owner_session_token,
    verify_stream_token,
    verify_telegram_init_data,
    verify_user_session_token,
)
from storage import MusicDatabase, TrackRecord

logger = logging.getLogger(__name__)
FRONTEND_DIR = Path(__file__).resolve().parent / "frontend"

AUDIO_MIME_MAP = {
    ".m4a": "audio/mp4",
    ".mp4": "audio/mp4",
    ".aac": "audio/aac",
    ".mp3": "audio/mpeg",
    ".ogg": "audio/ogg",
    ".opus": "audio/ogg",
    ".webm": "audio/webm",
    ".wav": "audio/wav",
}


def _enrich_dict_track(raw: dict[str, Any] | None) -> dict[str, Any] | None:
    if not raw or not isinstance(raw, dict) or not raw.get("track_id"):
        return raw
    try:
        trk = TrackRecord(
            track_id=str(raw["track_id"]),
            title=str(raw.get("title") or ""),
            artist=str(raw.get("artist") or "Unknown Artist"),
            album=str(raw.get("album") or ""),
            duration=int(raw.get("duration") or 0),
            webpage_url=str(raw.get("webpage_url") or ""),
            thumbnail=str(raw.get("thumbnail") or ""),
            language=str(raw.get("language") or ""),
            genre=str(raw.get("genre") or ""),
            release_year=str(raw.get("release_year") or ""),
        )
        enriched = enrich_track_dict(trk)
        for extra_k in ("queue_item_id", "is_recommended", "position"):
            if extra_k in raw:
                enriched[extra_k] = raw[extra_k]
        return enriched
    except Exception:
        return raw


class PlaybackController:
    """Thread/async-safe per-user playback state, queue, history, and recommendations."""

    def __init__(
        self,
        db: MusicDatabase,
        music: MusicService,
        bot_token: str,
        stream_secret: str = "",
    ) -> None:
        self.db = db
        self.music = music
        self.bot_token = bot_token
        self.stream_secret = stream_secret
        self._user_locks: dict[int, asyncio.Lock] = {}

    def _lock(self, user_id: int) -> asyncio.Lock:
        return self._user_locks.setdefault(user_id, asyncio.Lock())

    def sign_stream_url(self, user_id: int, track_id: str, quality: str = "high") -> str:
        if track_id.startswith("yt_") and not self.music.has_youtube_cookies():
            return ""
        st = create_stream_token(user_id, track_id, self.bot_token, self.stream_secret)
        return f"/stream/{track_id}?st={st}&q={quality}"

    async def build_user_state(
        self,
        user_id: int,
        is_owner: bool = False,
        bot_username: str = "",
    ) -> dict[str, Any]:
        del is_owner  # Owner privilege never exposed in public Mini App state
        prefs = await self.db.get_preferences(user_id)
        session = await self.db.get_session(user_id)
        current = _enrich_dict_track(session["current_track"])
        session["current_track"] = current
        session["queue"] = [_enrich_dict_track(q) for q in (session.get("queue") or [])]
        stream_url = (
            self.sign_stream_url(user_id, current["track_id"], prefs.quality) if current else ""
        )
        is_fav = await self.db.is_favorite(user_id, current["track_id"]) if current else False
        playlists = await self.db.list_playlists(user_id)
        for pl in playlists:
            pl["tracks"] = [_enrich_dict_track(t) for t in (pl.get("tracks") or [])]
        return {
            "user": {"user_id": user_id},
            "bot_username": bot_username,
            "features": {
                "recommendations": (await self.db.get_setting("enable_recommendations", "1")) == "1",
                "send_to_chat": (await self.db.get_setting("enable_send_to_chat", "1")) == "1",
            },
            "preferences": prefs.to_dict(),
            "session": session,
            "stream_url": stream_url,
            "is_favorite": is_fav,
            "history": [enrich_track_dict(t) for t in await self.db.get_history(user_id, limit=25)],
            "favorites": [enrich_track_dict(t) for t in await self.db.list_favorites(user_id)],
            "playlists": playlists,
            "recent_searches": await self.db.get_recent_searches(user_id),
            "announcement": await self.db.get_setting("announcement", ""),
        }

    async def play_track(
        self,
        user_id: int,
        track: TrackRecord,
        *,
        seed_query: str = "",
        reset_recommendations: bool = True,
        defer_recommendations: bool = False,
        is_owner: bool = False,
    ) -> dict[str, Any]:
        async with self._lock(user_id):
            prefs = await self.db.get_preferences(user_id)
            await self.db.set_current_track(
                user_id,
                track,
                seed_query=seed_query or track.title,
                record_history=True,
                position_sec=0.0,
                is_playing=True,
                history_cursor=0,
            )
            await self.db.log_event("play", user_id, track.title)
            if reset_recommendations and prefs.autoplay:
                if defer_recommendations:
                    asyncio.create_task(self._populate_recommendations_bg(user_id, track))
                else:
                    await self._populate_recommendations(user_id, track, keep_manual=True)
            asyncio.create_task(self._warm_track(track, prefs.quality))
            return await self.build_user_state(user_id, is_owner=is_owner)

    async def _populate_recommendations_bg(self, user_id: int, seed: TrackRecord) -> None:
        try:
            if (await self.db.get_setting("enable_recommendations", "1")) != "1":
                return
            history = await self.db.get_history(user_id, limit=25)
            favs = await self.db.list_favorites(user_id)
            recs = await self.music.recommend_tracks(
                seed,
                exclude_ids={t.track_id for t in history},
                exclude_titles={t.title for t in history},
                preferred_artists=[t.artist for t in favs[:8]],
                count=8,
            )
            async with self._lock(user_id):
                sess = await self.db.get_session(user_id)
                cur = sess.get("current_track") or {}
                if cur.get("track_id") != seed.track_id:
                    return
                await self.db.replace_recommended_queue(user_id, recs, keep_manual=True)
        except Exception as exc:
            logger.debug("Deferred recommendations skipped: %s", exc)

    async def next_track(self, user_id: int, *, is_owner: bool = False) -> dict[str, Any]:
        async with self._lock(user_id):
            prefs = await self.db.get_preferences(user_id)
            session = await self.db.get_session(user_id)

            fwd, new_cursor = await self.db.get_forward_history_track(user_id)
            if fwd is not None:
                await self.db.set_current_track(
                    user_id,
                    fwd,
                    record_history=False,
                    position_sec=0.0,
                    is_playing=True,
                    history_cursor=new_cursor,
                )
                return await self.build_user_state(user_id, is_owner=is_owner)

            nxt = await self.db.pop_next_from_queue(user_id, shuffle=prefs.shuffle)
            if nxt is None and prefs.autoplay and session["current_track"]:
                seed = TrackRecord(**session["current_track"])
                await self._populate_recommendations(user_id, seed, keep_manual=True)
                nxt = await self.db.pop_next_from_queue(user_id, shuffle=prefs.shuffle)

            if nxt is None and prefs.repeat_mode == "all":
                hist = await self.db.get_history(user_id, limit=25)
                if hist:
                    nxt = hist[-1]

            if nxt is not None:
                await self.db.set_current_track(
                    user_id,
                    nxt,
                    record_history=True,
                    position_sec=0.0,
                    is_playing=True,
                    history_cursor=0,
                )
                await self.db.log_event("play", user_id, nxt.title)
                remaining = await self.db.get_queue(user_id)
                if prefs.autoplay and len(remaining) < 3:
                    asyncio.create_task(self._refill_if_needed(user_id, nxt))
                asyncio.create_task(self._warm_track(nxt, prefs.quality))
            else:
                await self.db.save_playback_progress(user_id, 0.0, False)

            return await self.build_user_state(user_id, is_owner=is_owner)

    async def previous_track(self, user_id: int, *, is_owner: bool = False) -> dict[str, Any]:
        async with self._lock(user_id):
            prefs = await self.db.get_preferences(user_id)
            prev, new_cursor = await self.db.get_previous_track(user_id)
            if prev is not None:
                await self.db.set_current_track(
                    user_id,
                    prev,
                    record_history=False,
                    position_sec=0.0,
                    is_playing=True,
                    history_cursor=new_cursor,
                )
                asyncio.create_task(self._warm_track(prev, prefs.quality))
            return await self.build_user_state(user_id, is_owner=is_owner)

    async def play_queue_index(self, user_id: int, index: int, *, is_owner: bool = False) -> dict[str, Any]:
        async with self._lock(user_id):
            prefs = await self.db.get_preferences(user_id)
            chosen = await self.db.pop_queue_index(user_id, index)
            if chosen:
                await self.db.set_current_track(
                    user_id,
                    chosen,
                    record_history=True,
                    position_sec=0.0,
                    is_playing=True,
                    history_cursor=0,
                )
                await self.db.log_event("play", user_id, chosen.title)
                remaining = await self.db.get_queue(user_id)
                if prefs.autoplay and len(remaining) < 3:
                    asyncio.create_task(self._refill_if_needed(user_id, chosen))
            return await self.build_user_state(user_id, is_owner=is_owner)

    async def regenerate_recommendations(self, user_id: int) -> list[dict[str, Any]]:
        async with self._lock(user_id):
            session = await self.db.get_session(user_id)
            if not session["current_track"]:
                return []
            seed = TrackRecord(**session["current_track"])
            await self._populate_recommendations(user_id, seed, keep_manual=True)
            return await self.db.get_queue(user_id)

    async def _populate_recommendations(
        self,
        user_id: int,
        seed: TrackRecord,
        *,
        keep_manual: bool = True,
    ) -> None:
        if (await self.db.get_setting("enable_recommendations", "1")) != "1":
            if not keep_manual:
                await self.db.clear_queue(user_id)
            return
        history = await self.db.get_history(user_id, limit=25)
        favs = await self.db.list_favorites(user_id)
        exclude_ids = {t.track_id for t in history}
        exclude_titles = {t.title for t in history}
        preferred_artists = [t.artist for t in favs[:8]]
        try:
            recs = await self.music.recommend_tracks(
                seed,
                exclude_ids=exclude_ids,
                exclude_titles=exclude_titles,
                preferred_artists=preferred_artists,
                count=8,
            )
        except Exception as exc:
            logger.warning("Recommendation fetch failed for %s: %s", seed.title, exc)
            recs = []
        await self.db.replace_recommended_queue(user_id, recs, keep_manual=keep_manual)

    async def _refill_if_needed(self, user_id: int, seed: TrackRecord) -> None:
        async with self._lock(user_id):
            if (await self.db.get_setting("enable_recommendations", "1")) != "1":
                return
            queue = await self.db.get_queue(user_id)
            if len(queue) >= 3:
                return
            history = await self.db.get_history(user_id, limit=25)
            favs = await self.db.list_favorites(user_id)
            exclude_ids = {t.track_id for t in history} | {q["track_id"] for q in queue}
            exclude_titles = {t.title for t in history} | {q["title"] for q in queue}
            try:
                recs = await self.music.recommend_tracks(
                    seed,
                    exclude_ids=exclude_ids,
                    exclude_titles=exclude_titles,
                    preferred_artists=[t.artist for t in favs[:8]],
                    count=6,
                )
                for r in recs:
                    await self.db.add_to_queue(user_id, r, is_recommended=True)
            except Exception as exc:
                logger.debug("Background refill skipped: %s", exc)

    async def _warm_track(self, track: TrackRecord, quality: str) -> None:
        if track.track_id.startswith("yt_") and not self.music.has_youtube_cookies():
            return
        try:
            await self.music.ensure_downloaded(track, quality)
        except Exception as exc:
            logger.debug("Preload failed for %s: %s", track.track_id, exc)


def _track_from_payload(payload: dict[str, Any]) -> TrackRecord:
    raw = payload.get("track") if isinstance(payload.get("track"), dict) else payload
    title = str(raw.get("title") or "").strip()
    webpage_url = str(raw.get("webpage_url") or "").strip()
    track_id = str(raw.get("track_id") or "").strip()
    if not track_id or not title or not webpage_url:
        raise ValueError("Invalid track payload.")
    return TrackRecord(
        track_id=track_id,
        title=title[:200],
        artist=str(raw.get("artist") or "Unknown Artist")[:150],
        album=str(raw.get("album") or "")[:150],
        duration=int(raw.get("duration") or 0),
        webpage_url=webpage_url,
        thumbnail=str(raw.get("thumbnail") or ""),
        language=str(raw.get("language") or ""),
        genre=str(raw.get("genre") or ""),
        release_year=str(raw.get("release_year") or ""),
    )


def _read_process_memory_mb() -> str:
    """Read Linux process RSS memory cleanly; return 'Unavailable' when not exposed."""
    try:
        status_path = Path("/proc/self/status")
        if status_path.exists():
            for line in status_path.read_text(encoding="utf-8", errors="ignore").splitlines():
                if line.startswith("VmRSS:"):
                    parts = line.split()
                    if len(parts) >= 2 and parts[1].isdigit():
                        return f"{round(int(parts[1]) / 1024.0, 1)} MB"
    except Exception:
        pass
    return "Unavailable"


def create_player_app(
    *,
    db: MusicDatabase,
    music: MusicService,
    controller: PlaybackController,
    bot_token: str,
    owner_ids: set[int],
    rate_limiter: SlidingWindowRateLimiter | None = None,
    stream_secret: str = "",
    send_audio_cb: Callable[[int, str], Awaitable[None]] | None = None,
    broadcast_cb: Callable[[str], Awaitable[tuple[int, int, int]]] | None = None,
    bot_username: str = "",
    allowed_origins: set[str] | None = None,
) -> web.Application:
    """Create the aiohttp web application for the Mini App, streaming, and Owner Dashboard."""
    start_monotonic = time.monotonic()
    limiter = rate_limiter or SlidingWindowRateLimiter()
    revoked_owner_jtis: set[str] = set()

    @web.middleware
    async def security_headers_middleware(request: web.Request, handler) -> web.StreamResponse:
        if request.method == "OPTIONS":
            resp = web.Response(status=204)
        else:
            try:
                resp = await handler(request)
            except web.HTTPException as http_exc:
                raise http_exc
            except Exception as exc:
                logger.exception("Unhandled error on %s", request.path)
                await db.log_event("error", None, f"{request.path}: {type(exc).__name__}")
                resp = web.json_response({"error": "Internal server error."}, status=500)

        origin = request.headers.get("Origin", "")
        if origin and (not allowed_origins or origin in allowed_origins):
            resp.headers["Access-Control-Allow-Origin"] = origin
            resp.headers["Vary"] = "Origin"
        resp.headers["Access-Control-Allow-Headers"] = "Content-Type, X-Telegram-Init-Data, X-Owner-Session, X-App-Session"
        resp.headers["Access-Control-Allow-Methods"] = "GET, POST, DELETE, OPTIONS"
        resp.headers["X-Content-Type-Options"] = "nosniff"
        resp.headers["Referrer-Policy"] = "strict-origin-when-cross-origin"
        if not request.path.startswith("/stream/"):
            resp.headers.setdefault("Cache-Control", "no-store, no-cache, must-revalidate, max-age=0")
            resp.headers.setdefault("Pragma", "no-cache")
        return resp

    app = web.Application(middlewares=[security_headers_middleware])
    lyrics_cache: dict[str, tuple[float, dict[str, Any]]] = {}

    async def _auth_user(
        request: web.Request,
        *,
        require_owner: bool = False,
        allow_pwa_session: bool = True,
    ) -> VerifiedTelegramUser:
        init_data = request.headers.get("X-Telegram-Init-Data", "") or request.query.get("initData", "")
        pwa_tok = request.headers.get("X-App-Session", "").strip() or request.query.get("session", "").strip()
        if init_data:
            try:
                tg_user = verify_telegram_init_data(init_data, bot_token)
            except ValueError as exc:
                raise web.HTTPUnauthorized(
                    text='{"error":"' + str(exc).replace('"', "'") + '"}',
                    content_type="application/json",
                ) from exc
            prefs = await db.ensure_user(tg_user.user_id, tg_user.username, tg_user.first_name)
        elif allow_pwa_session and not require_owner and pwa_tok:
            try:
                uid = verify_user_session_token(pwa_tok, bot_token, stream_secret)
            except ValueError as exc:
                raise web.HTTPUnauthorized(
                    text='{"error":"' + str(exc).replace('"', "'") + '"}',
                    content_type="application/json",
                ) from exc
            prefs = await db.ensure_user(uid, "", "")
            tg_user = VerifiedTelegramUser(
                user_id=uid,
                username="",
                first_name="Listener",
                auth_date=int(time.time()),
            )
        else:
            raise web.HTTPUnauthorized(
                text='{"error":"Missing Telegram initData."}',
                content_type="application/json",
            )

        is_owner = tg_user.user_id in owner_ids

        if prefs.is_banned and not is_owner:
            raise web.HTTPForbidden(text='{"error":"Your access has been restricted."}', content_type="application/json")
        if require_owner and not is_owner:
            raise web.HTTPForbidden(text='{"error":"Owner access required."}', content_type="application/json")

        if not is_owner:
            maint = await db.get_setting("maintenance_mode", "0")
            if maint == "1":
                raise web.HTTPServiceUnavailable(
                    text='{"error":"Bot is temporarily under maintenance. Please try again soon."}',
                    content_type="application/json",
                )
            default_rpm = int(await db.get_setting("default_rpm", str(limiter.default_rpm)))
            effective_limit = prefs.rate_limit_rpm or default_rpm
            if not limiter.allow(tg_user.user_id, limit_override=effective_limit):
                await db.log_event("rate_limit", tg_user.user_id, request.path)
                raise web.HTTPTooManyRequests(
                    text='{"error":"Too many requests. Please slow down."}',
                    content_type="application/json",
                )
        return tg_user

    async def _auth_owner(request: web.Request) -> int:
        sess_tok = request.headers.get("X-Owner-Session", "").strip()
        if sess_tok:
            try:
                owner_id = verify_owner_session_token(
                    sess_tok,
                    owner_ids,
                    bot_token,
                    stream_secret,
                    revoked_jtis=revoked_owner_jtis,
                )
            except ValueError as exc:
                raise web.HTTPUnauthorized(
                    text='{"error":"' + str(exc).replace('"', "'") + '"}',
                    content_type="application/json",
                ) from exc
            parts = sess_tok.split(".")
            if len(parts) == 4 and await db.is_owner_session_revoked(parts[2]):
                revoked_owner_jtis.add(parts[2])
                raise web.HTTPUnauthorized(
                    text='{"error":"Owner session has been logged out."}',
                    content_type="application/json",
                )
            return owner_id
        tg_user = await _auth_user(request, require_owner=True)
        return tg_user.user_id

    async def handle_health(request: web.Request) -> web.Response:
        return web.json_response({"status": "ok", "uptime_sec": int(time.monotonic() - start_monotonic)})

    async def handle_favicon(request: web.Request) -> web.Response:
        return web.Response(status=204)

    async def handle_app_page(request: web.Request) -> web.Response:
        return web.FileResponse(FRONTEND_DIR / "index.html")

    async def handle_manifest(request: web.Request) -> web.Response:
        return web.FileResponse(FRONTEND_DIR / "manifest.json", headers={"Content-Type": "application/manifest+json"})

    async def handle_sw(request: web.Request) -> web.Response:
        return web.FileResponse(FRONTEND_DIR / "sw.js", headers={"Content-Type": "application/javascript", "Service-Worker-Allowed": "/"})

    async def handle_icon(request: web.Request) -> web.Response:
        return web.FileResponse(FRONTEND_DIR / "icon.svg", headers={"Content-Type": "image/svg+xml"})

    async def handle_pwa_link(request: web.Request) -> web.Response:
        user = await _auth_user(request, allow_pwa_session=False)
        tok = create_user_session_token(user.user_id, bot_token, stream_secret, ttl_seconds=86400 * 7)
        scheme = request.headers.get("X-Forwarded-Proto") or request.scheme
        base = f"{scheme}://{request.host}"
        return web.json_response({"url": f"{base}/app?session={tok}", "token": tok, "expires_in_sec": 86400 * 7})

    def _fetch_lrclib_sync(title: str, artist: str, duration: int) -> dict[str, Any]:
        clean_t = title.split("|")[0].split("(")[0].split("[")[0].strip()
        clean_a = artist.split(",")[0].split("&")[0].split("feat")[0].strip()
        if clean_a.lower() in ("unknown artist", "youtube music"):
            clean_a = ""
        try:
            if clean_t and clean_a:
                params: dict[str, str] = {"track_name": clean_t, "artist_name": clean_a}
                if duration > 0:
                    params["duration"] = str(int(duration))
                url = "https://lrclib.net/api/get?" + urllib.parse.urlencode(params)
                req = urllib.request.Request(url, headers={"User-Agent": "MusicByRelax/5.4"})
                with urllib.request.urlopen(req, timeout=6) as resp:
                    data = json.loads(resp.read().decode("utf-8", errors="replace"))
                    synced = str(data.get("syncedLyrics") or "")
                    plain = str(data.get("plainLyrics") or "")
                    if synced or plain:
                        return {"found": True, "synced": synced, "plain": plain, "source": "lrclib.net"}
        except Exception:
            pass
        try:
            q = f"{clean_t} {clean_a}".strip() or title.strip()
            surl = "https://lrclib.net/api/search?" + urllib.parse.urlencode({"q": q})
            req = urllib.request.Request(surl, headers={"User-Agent": "MusicByRelax/5.4"})
            with urllib.request.urlopen(req, timeout=6) as resp:
                items = json.loads(resp.read().decode("utf-8", errors="replace"))
            if isinstance(items, list):
                for item in items[:3]:
                    synced = str(item.get("syncedLyrics") or "")
                    plain = str(item.get("plainLyrics") or "")
                    if synced or plain:
                        return {"found": True, "synced": synced, "plain": plain, "source": "lrclib.net"}
        except Exception:
            pass
        return {"found": False, "synced": "", "plain": "", "source": "lrclib.net"}

    async def handle_me_lyrics(request: web.Request) -> web.Response:
        await _auth_user(request)
        title = request.query.get("title", "").strip()
        artist = request.query.get("artist", "").strip()
        raw_dur = request.query.get("duration", "0").strip()
        dur = int(float(raw_dur)) if raw_dur.replace(".", "", 1).isdigit() else 0
        if not title:
            return web.json_response({"error": "Missing title."}, status=400)
        ck = f"{title.lower()}|{artist.lower()}|{dur // 5}"
        now = time.monotonic()
        cached = lyrics_cache.get(ck)
        if cached and now - cached[0] < 21600.0:
            return web.json_response(cached[1])
        result = await asyncio.to_thread(_fetch_lrclib_sync, title, artist, dur)
        if len(lyrics_cache) > 256:
            lyrics_cache.clear()
        lyrics_cache[ck] = (now, result)
        return web.json_response(result)

    async def handle_owner_page(request: web.Request) -> web.Response:
        return web.FileResponse(FRONTEND_DIR / "owner.html")

    async def handle_me_state(request: web.Request) -> web.Response:
        user = await _auth_user(request)
        payload = await controller.build_user_state(user.user_id, bot_username=bot_username)
        payload["user"] = {"user_id": user.user_id, "username": user.username, "first_name": user.first_name}
        if request.query.get("refresh_stream") == "1" and payload["session"]["current_track"]:
            music.invalidate_stream_url(payload["session"]["current_track"]["track_id"])
            payload["stream_url"] = controller.sign_stream_url(
                user.user_id,
                payload["session"]["current_track"]["track_id"],
                payload["preferences"]["quality"],
            )
        return web.json_response(payload)

    async def handle_me_home(request: web.Request) -> web.Response:
        user = await _auth_user(request)
        history = await db.get_history(user.user_id, limit=15)
        favs = await db.list_favorites(user.user_id)
        session = await db.get_session(user.user_id)
        seed: TrackRecord | None = None
        if session["current_track"]:
            seed = TrackRecord(**session["current_track"])
        elif favs:
            seed = favs[0]
        elif history:
            seed = history[0]

        recs: list[dict[str, Any]] = []
        if seed:
            try:
                rec_tracks = await music.recommend_tracks(
                    seed,
                    exclude_ids={t.track_id for t in history},
                    preferred_artists=[t.artist for t in favs[:6]],
                    count=8,
                )
                recs = [enrich_track_dict(t) for t in rec_tracks]
            except Exception as exc:
                logger.debug("Home recommendations skipped: %s", exc)
        artists = []
        for t in favs + history:
            if t.artist and t.artist != "Unknown Artist" and t.artist not in artists:
                artists.append(t.artist)
            if len(artists) >= 8:
                break
        return web.json_response({"recommendations": recs, "suggested_artists": artists})

    async def handle_me_search(request: web.Request) -> web.Response:
        user = await _auth_user(request)
        q = request.query.get("q", "").strip()
        if not q:
            return web.json_response({"error": "Missing search query."}, status=400)
        await db.record_search(user.user_id, q)
        await db.log_event("search", user.user_id, q)
        try:
            bundle = await music.search_tracks_detailed(q, limit=10)
        except ValueError as exc:
            return web.json_response({"error": str(exc)}, status=400)
        except Exception as exc:
            await db.log_event("error", user.user_id, f"search:{type(exc).__name__}")
            return web.json_response({"error": "Search failed. Please try again."}, status=502)
        results = list(bundle.get("results") or [])
        for t in results:
            await db.upsert_track(t)
        return web.json_response(
            {
                "results": [enrich_track_dict(t) for t in results],
                "full_count": len(results),
                "recent_searches": await db.get_recent_searches(user.user_id),
            }
        )

    async def handle_me_play(request: web.Request) -> web.Response:
        t0 = time.monotonic()
        user = await _auth_user(request)
        body = await request.json()
        try:
            track = _track_from_payload(body)
        except ValueError as exc:
            return web.json_response({"error": str(exc)}, status=400)
        if track.track_id.startswith("it_") or track.track_id.startswith("meta_"):
            return web.json_response({"error": "30-second previews have been disabled; full songs only."}, status=400)
        payload = await controller.play_track(
            user.user_id,
            track,
            seed_query=str(body.get("seed_query") or track.title),
            reset_recommendations=bool(body.get("reset_recommendations", True)),
            defer_recommendations=bool(body.get("defer_recommendations", False)),
            is_owner=user.user_id in owner_ids,
        )
        meta = enrich_track_dict(track)
        await db.log_event("play_full", user.user_id, f"{meta['provider']}:{track.track_id}")
        music.record_diag(
            {
                "stage": "api_play",
                "user_id": user.user_id,
                "track_id": track.track_id,
                "provider": meta["provider"],
                "provider_id": meta["provider_id"],
                "playback_type": meta["playback_type"],
                "expected_title": track.title[:60],
                "expected_artist": track.artist[:40],
                "expected_dur": track.duration,
                "elapsed_ms": int((time.monotonic() - t0) * 1000),
            }
        )
        return web.json_response(payload)

    async def handle_me_next(request: web.Request) -> web.Response:
        user = await _auth_user(request)
        return web.json_response(await controller.next_track(user.user_id, is_owner=user.user_id in owner_ids))

    async def handle_me_previous(request: web.Request) -> web.Response:
        user = await _auth_user(request)
        return web.json_response(await controller.previous_track(user.user_id, is_owner=user.user_id in owner_ids))

    async def handle_me_progress(request: web.Request) -> web.Response:
        user = await _auth_user(request)
        body = await request.json()
        await db.save_playback_progress(
            user.user_id,
            float(body.get("position_sec") or 0.0),
            bool(body.get("is_playing", False)),
        )
        return web.json_response({"ok": True})

    async def handle_queue_add(request: web.Request) -> web.Response:
        user = await _auth_user(request)
        body = await request.json()
        try:
            track = _track_from_payload(body)
        except ValueError as exc:
            return web.json_response({"error": str(exc)}, status=400)
        await db.add_to_queue(user.user_id, track, is_recommended=False)
        return web.json_response({"queue": await db.get_queue(user.user_id)})

    async def handle_queue_play_index(request: web.Request) -> web.Response:
        user = await _auth_user(request)
        body = await request.json()
        idx = int(body.get("index", -1))
        return web.json_response(await controller.play_queue_index(user.user_id, idx, is_owner=user.user_id in owner_ids))

    async def handle_queue_move(request: web.Request) -> web.Response:
        user = await _auth_user(request)
        body = await request.json()
        await db.move_queue_item(user.user_id, int(body.get("queue_item_id", 0)), str(body.get("direction", "up")))
        return web.json_response({"queue": await db.get_queue(user.user_id)})

    async def handle_queue_remove(request: web.Request) -> web.Response:
        user = await _auth_user(request)
        raw_id = request.match_info["queue_item_id"]
        if not raw_id.isdigit():
            return web.json_response({"error": "Invalid item ID"}, status=400)
        await db.remove_queue_item(user.user_id, int(raw_id))
        return web.json_response({"queue": await db.get_queue(user.user_id)})

    async def handle_queue_clear(request: web.Request) -> web.Response:
        user = await _auth_user(request)
        await db.clear_queue(user.user_id)
        return web.json_response({"queue": []})

    async def handle_queue_regen(request: web.Request) -> web.Response:
        user = await _auth_user(request)
        return web.json_response({"queue": await controller.regenerate_recommendations(user.user_id)})

    async def handle_favorite(request: web.Request) -> web.Response:
        user = await _auth_user(request)
        body = await request.json()
        track = _track_from_payload(body)
        is_fav = await db.toggle_favorite(user.user_id, track)
        return web.json_response(
            {"is_favorite": is_fav, "favorites": [t.to_dict() for t in await db.list_favorites(user.user_id)]}
        )

    async def handle_playlist_create(request: web.Request) -> web.Response:
        user = await _auth_user(request)
        body = await request.json()
        try:
            await db.create_playlist(user.user_id, str(body.get("name") or ""))
        except ValueError as exc:
            return web.json_response({"error": str(exc)}, status=400)
        return web.json_response({"playlists": await db.list_playlists(user.user_id)})

    async def handle_playlist_add(request: web.Request) -> web.Response:
        user = await _auth_user(request)
        pid = request.match_info["playlist_id"]
        if not pid.isdigit():
            return web.json_response({"error": "Invalid playlist ID"}, status=400)
        track = _track_from_payload(await request.json())
        try:
            await db.add_track_to_playlist(user.user_id, int(pid), track)
        except ValueError as exc:
            return web.json_response({"error": str(exc)}, status=404)
        return web.json_response({"playlists": await db.list_playlists(user.user_id)})

    async def handle_playlist_play(request: web.Request) -> web.Response:
        user = await _auth_user(request)
        pid = request.match_info["playlist_id"]
        if not pid.isdigit():
            return web.json_response({"error": "Invalid playlist ID"}, status=400)
        playlists = await db.list_playlists(user.user_id)
        chosen = next((p for p in playlists if p["id"] == int(pid)), None)
        if not chosen or not chosen["tracks"]:
            return web.json_response({"error": "Playlist is empty or not found."}, status=404)
        tracks = [TrackRecord(**t) for t in chosen["tracks"]]
        await db.clear_queue(user.user_id)
        for extra in tracks[1:]:
            await db.add_to_queue(user.user_id, extra, is_recommended=False)
        payload = await controller.play_track(
            user.user_id,
            tracks[0],
            reset_recommendations=False,
            is_owner=user.user_id in owner_ids,
        )
        return web.json_response(payload)

    async def handle_playlist_delete(request: web.Request) -> web.Response:
        user = await _auth_user(request)
        pid = request.match_info["playlist_id"]
        if pid.isdigit():
            await db.delete_playlist(user.user_id, int(pid))
        return web.json_response({"playlists": await db.list_playlists(user.user_id)})

    async def handle_playlist_remove_track(request: web.Request) -> web.Response:
        user = await _auth_user(request)
        pid = request.match_info["playlist_id"]
        tid = request.match_info["track_id"]
        if pid.isdigit():
            await db.remove_track_from_playlist(user.user_id, int(pid), tid)
        return web.json_response({"playlists": await db.list_playlists(user.user_id)})

    async def handle_preferences(request: web.Request) -> web.Response:
        user = await _auth_user(request)
        body = await request.json()
        prefs = await db.update_preferences(
            user.user_id,
            theme=body.get("theme"),
            autoplay=body.get("autoplay"),
            shuffle=body.get("shuffle"),
            repeat_mode=body.get("repeat_mode"),
            quality=body.get("quality"),
            volume=body.get("volume"),
        )
        return web.json_response({"preferences": prefs.to_dict()})

    async def handle_history_clear(request: web.Request) -> web.Response:
        user = await _auth_user(request)
        await db.clear_user_history(user.user_id)
        return web.json_response({"ok": True})

    async def handle_send_audio(request: web.Request) -> web.Response:
        user = await _auth_user(request)
        if (await db.get_setting("enable_send_to_chat", "1")) != "1":
            return web.json_response({"error": "Send to Chat is temporarily disabled by owner."}, status=403)
        track_id = request.match_info["track_id"]
        if not send_audio_cb:
            return web.json_response({"error": "Bot sender unavailable"}, status=503)
        await send_audio_cb(user.user_id, track_id)
        await db.log_event("share", user.user_id, track_id)
        return web.json_response({"ok": True, "track_id": track_id})

    async def handle_stream(request: web.Request) -> web.StreamResponse:
        t0 = time.monotonic()
        track_id = request.match_info["track_id"]
        token = request.query.get("st", "")
        quality = request.query.get("q", "high")
        try:
            user_id = verify_stream_token(token, track_id, bot_token, stream_secret)
        except ValueError as exc:
            return web.json_response({"error": str(exc)}, status=401)

        track = await db.get_track(track_id)
        if not track:
            return web.json_response({"error": "Track metadata not found."}, status=404)

        meta = enrich_track_dict(track)
        if track_id.startswith("yt_") and not music.has_youtube_cookies():
            return web.json_response({"error": "Use the built-in YouTube Player for this track."}, status=400)
        before_hits = music.cache_hits
        try:
            filepath = await music.ensure_downloaded(track, quality)
        except Exception as exc:
            err_msg = str(exc) or "Full song unavailable."
            await db.log_event("error", user_id, f"stream:{track_id}:{type(exc).__name__}")
            await db.log_event("track_unavailable", user_id, f"{meta['provider']}:{track_id}")
            music.record_diag(
                {
                    "stage": "stream_error",
                    "track_id": track_id,
                    "provider": meta["provider"],
                    "expected_title": track.title[:60],
                    "status": 502,
                    "error": err_msg[:140],
                    "elapsed_ms": int((time.monotonic() - t0) * 1000),
                }
            )
            return web.json_response(
                {
                    "error": err_msg,
                    "track_id": track_id,
                    "provider": meta["provider"],
                },
                status=502,
            )

        cache_hit = music.cache_hits > before_hits
        mime_type = AUDIO_MIME_MAP.get(filepath.suffix.lower(), "audio/mpeg")
        music.record_diag(
            {
                "stage": "stream_ready",
                "track_id": track_id,
                "provider": meta["provider"],
                "playback_type": meta["playback_type"],
                "content_type": mime_type,
                "cache_key": filepath.name,
                "cache_hit": cache_hit,
                "elapsed_ms": int((time.monotonic() - t0) * 1000),
            }
        )
        return web.FileResponse(
            path=filepath,
            headers={
                "Content-Type": mime_type,
                "Cache-Control": "private, max-age=300",
                "X-Track-Id": track_id,
                "X-Resolved-Provider": str(meta["provider"]),
                "X-Playback-Type": str(meta["playback_type"]),
                "X-Cache-Hit": "1" if cache_hit else "0",
            },
        )

    async def handle_me_diag_event(request: web.Request) -> web.Response:
        user = await _auth_user(request)
        body = await request.json()
        music.record_diag(
            {
                "stage": "client_event",
                "user_id": user.user_id,
                "event": str(body.get("event") or "")[:40],
                "track_id": str(body.get("track_id") or "")[:32],
                "detail": str(body.get("detail") or "")[:140],
                "build": str(body.get("build") or "")[:24],
            }
        )
        return web.json_response({"ok": True})

    async def handle_owner_diagnostics(request: web.Request) -> web.Response:
        await _auth_owner(request)
        return web.json_response({"logs": list(music.diag_logs)})

    # --- Owner Dashboard APIs (Strictly Private) ---
    async def handle_owner_auth(request: web.Request) -> web.Response:
        user = await _auth_user(request, require_owner=True)
        tok, exp = create_owner_session_token(user.user_id, bot_token, stream_secret)
        await db.log_event("owner_login", user.user_id, f"@{user.username or 'owner'}")
        return web.json_response(
            {
                "owner_session": tok,
                "expires_at": exp,
                "owner_id": user.user_id,
                "username": user.username,
                "first_name": user.first_name,
            }
        )

    async def handle_owner_logout(request: web.Request) -> web.Response:
        owner_id = await _auth_owner(request)
        sess_tok = request.headers.get("X-Owner-Session", "").strip()
        parts = sess_tok.split(".")
        if len(parts) == 4 and parts[1].isdigit():
            revoked_owner_jtis.add(parts[2])
            await db.revoke_owner_session(parts[2], int(parts[1]))
        await db.log_event("owner_logout", owner_id, "manual_logout")
        return web.json_response({"ok": True})

    async def handle_owner_dashboard(request: web.Request) -> web.Response:
        await _auth_owner(request)
        metrics = await db.get_owner_metrics()
        metrics["cache"] = music.cache_stats()
        metrics["provider_stats"] = music.provider_stats
        stream_timings = [
            int(e["elapsed_ms"])
            for e in music.diag_logs
            if e.get("stage") in ("stream_ready", "api_play") and isinstance(e.get("elapsed_ms"), int)
        ]
        metrics["avg_startup_ms"] = round(sum(stream_timings) / len(stream_timings), 1) if stream_timings else None
        metrics["rate_limit_blocked"] = limiter.total_blocked
        metrics["uptime_sec"] = int(time.monotonic() - start_monotonic)
        db_info = metrics.get("database") or {}
        metrics["telemetry"] = {
            "memory_rss": _read_process_memory_mb(),
            "hosting_tier": "Render Free Web Service (512 MB RAM)",
            "bandwidth_quota": "Unavailable (not exposed by Render runtime)",
            "operating_cost": "$0.00 / mo (Render Free + Supabase Free)",
            "db_engine": db_info.get("engine", "SQLite WAL"),
            "db_persistent": bool(db_info.get("persistent", False)),
            "db_size_mb": db_info.get("size_mb", 0.0),
            "db_quota_mb": db_info.get("quota_mb"),
        }
        return web.json_response(metrics)

    async def handle_owner_ban(request: web.Request) -> web.Response:
        owner_id = await _auth_owner(request)
        body = await request.json()
        target_uid = int(body["user_id"])
        banned = bool(body["banned"])
        await db.set_user_ban(target_uid, banned)
        await db.log_event("ban" if banned else "unban", owner_id, f"target={target_uid}")
        return web.json_response({"ok": True})

    async def handle_owner_user_limit(request: web.Request) -> web.Response:
        owner_id = await _auth_owner(request)
        body = await request.json()
        target_uid = int(body["user_id"])
        raw_limit = body.get("rate_limit_rpm")
        limit = int(raw_limit) if raw_limit not in (None, "") else None
        await db.set_user_rate_limit(target_uid, limit)
        await db.log_event("user_limit", owner_id, f"target={target_uid} rpm={limit or 'default'}")
        return web.json_response({"ok": True})

    async def handle_owner_settings(request: web.Request) -> web.Response:
        owner_id = await _auth_owner(request)
        body = await request.json()
        changed: list[str] = []
        if "maintenance_mode" in body:
            await db.set_setting("maintenance_mode", "1" if body["maintenance_mode"] else "0")
            changed.append(f"maintenance={bool(body['maintenance_mode'])}")
        if "default_rpm" in body:
            rpm = max(5, min(300, int(body["default_rpm"])))
            await db.set_setting("default_rpm", str(rpm))
            changed.append(f"rpm={rpm}")
        if "announcement" in body:
            await db.set_setting("announcement", str(body["announcement"]).strip()[:240])
            changed.append("announcement")
        if "enable_youtube" in body:
            val = bool(body["enable_youtube"])
            await db.set_setting("enable_youtube", "1" if val else "0")
            music.enable_youtube = val
            changed.append(f"yt={val}")
        if "enable_soundcloud" in body:
            val = bool(body["enable_soundcloud"])
            await db.set_setting("enable_soundcloud", "1" if val else "0")
            music.enable_soundcloud = val
            changed.append(f"sc={val}")
        if "enable_recommendations" in body:
            val = bool(body["enable_recommendations"])
            await db.set_setting("enable_recommendations", "1" if val else "0")
            changed.append(f"recs={val}")
        if "enable_send_to_chat" in body:
            val = bool(body["enable_send_to_chat"])
            await db.set_setting("enable_send_to_chat", "1" if val else "0")
            changed.append(f"send={val}")
        if changed:
            await db.log_event("settings", owner_id, ", ".join(changed))
        return web.json_response({"ok": True})

    async def handle_owner_broadcast(request: web.Request) -> web.Response:
        owner_id = await _auth_owner(request)
        body = await request.json()
        msg = str(body.get("message") or "").strip()[:500]
        if not msg:
            return web.json_response({"error": "Broadcast message cannot be empty."}, status=400)
        if not broadcast_cb:
            return web.json_response({"error": "Telegram broadcast sender is unavailable in this environment."}, status=503)
        sent, delivered, failed = await broadcast_cb(msg)
        await db.record_broadcast(msg, sent, delivered, failed)
        await db.log_event("broadcast", owner_id, f"sent={sent} ok={delivered} fail={failed}")
        return web.json_response({"sent": sent, "delivered": delivered, "failed": failed})

    async def handle_owner_cache_purge(request: web.Request) -> web.Response:
        owner_id = await _auth_owner(request)
        removed = music.purge_cache()
        await db.log_event("cache_purge", owner_id, f"removed_files={removed}")
        return web.json_response({"ok": True, "removed": removed})

    async def handle_owner_remove_track(request: web.Request) -> web.Response:
        owner_id = await _auth_owner(request)
        tid = request.match_info["track_id"]
        removed = music.clear_track_cache(tid)
        await db.log_event("cache_purge", owner_id, f"track={tid} removed={removed}")
        return web.json_response({"ok": True, "removed": removed})

    app.router.add_get("/", handle_health)
    app.router.add_get("/health", handle_health)
    app.router.add_get("/favicon.ico", handle_favicon)
    app.router.add_get("/app", handle_app_page)
    app.router.add_get("/manifest.json", handle_manifest)
    app.router.add_get("/sw.js", handle_sw)
    app.router.add_get("/icon.svg", handle_icon)
    app.router.add_get("/player/{chat_id}", handle_app_page)
    app.router.add_get("/owner", handle_owner_page)

    app.router.add_get("/api/me/state", handle_me_state)
    app.router.add_post("/api/me/pwa-link", handle_pwa_link)
    app.router.add_get("/api/me/lyrics", handle_me_lyrics)
    app.router.add_get("/api/me/home", handle_me_home)
    app.router.add_get("/api/me/search", handle_me_search)
    app.router.add_post("/api/me/play", handle_me_play)
    app.router.add_post("/api/me/next", handle_me_next)
    app.router.add_post("/api/me/previous", handle_me_previous)
    app.router.add_post("/api/me/progress", handle_me_progress)
    app.router.add_post("/api/me/queue/add", handle_queue_add)
    app.router.add_post("/api/me/queue/play-index", handle_queue_play_index)
    app.router.add_post("/api/me/queue/move", handle_queue_move)
    app.router.add_delete("/api/me/queue/{queue_item_id}", handle_queue_remove)
    app.router.add_post("/api/me/queue/clear", handle_queue_clear)
    app.router.add_post("/api/me/queue/regenerate", handle_queue_regen)
    app.router.add_post("/api/me/favorite", handle_favorite)
    app.router.add_post("/api/me/playlists", handle_playlist_create)
    app.router.add_post("/api/me/playlists/{playlist_id}/add", handle_playlist_add)
    app.router.add_post("/api/me/playlists/{playlist_id}/play", handle_playlist_play)
    app.router.add_delete("/api/me/playlists/{playlist_id}", handle_playlist_delete)
    app.router.add_delete("/api/me/playlists/{playlist_id}/tracks/{track_id}", handle_playlist_remove_track)
    app.router.add_post("/api/me/preferences", handle_preferences)
    app.router.add_post("/api/me/history/clear", handle_history_clear)
    app.router.add_post("/api/me/send/{track_id}", handle_send_audio)
    app.router.add_post("/api/me/diag-event", handle_me_diag_event)
    app.router.add_get("/stream/{track_id}", handle_stream)

    app.router.add_post("/api/owner/auth", handle_owner_auth)
    app.router.add_post("/api/owner/logout", handle_owner_logout)
    app.router.add_get("/api/owner/dashboard", handle_owner_dashboard)
    app.router.add_get("/api/owner/diagnostics", handle_owner_diagnostics)
    app.router.add_post("/api/owner/ban", handle_owner_ban)
    app.router.add_post("/api/owner/user-limit", handle_owner_user_limit)
    app.router.add_post("/api/owner/settings", handle_owner_settings)
    app.router.add_post("/api/owner/broadcast", handle_owner_broadcast)
    app.router.add_post("/api/owner/cache/purge", handle_owner_cache_purge)
    app.router.add_delete("/api/owner/track/{track_id}", handle_owner_remove_track)
    return app
