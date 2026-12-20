"""Production Telegram Music Bot with Webhook/Polling, Multi-User Mini App, and Owner Controls."""

from __future__ import annotations

import asyncio
import hashlib
import hmac
import logging
import os
from pathlib import Path

from aiogram import Bot, Dispatcher, F, Router
from aiogram.filters import Command, CommandObject
from aiogram.types import (
    BotCommand,
    CallbackQuery,
    ChosenInlineResult,
    FSInputFile,
    InlineKeyboardButton,
    InlineKeyboardMarkup,
    InlineQuery,
    InlineQueryResultArticle,
    InputTextMessageContent,
    MenuButtonWebApp,
    Message,
    WebAppInfo,
)
from aiogram.webhook.aiohttp_server import SimpleRequestHandler, setup_application
from aiohttp import web
from dotenv import load_dotenv

from music_service import MusicService
from player_server import PlaybackController, create_player_app
from security import SlidingWindowRateLimiter
from storage import MusicDatabase, TrackRecord

load_dotenv()
logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(name)s: %(message)s")
logger = logging.getLogger(__name__)


def _resolve_player_base_url(port: int) -> str:
    explicit = os.getenv("PLAYER_BASE_URL", "").strip()
    if explicit:
        return explicit.rstrip("/")
    render_url = os.getenv("RENDER_EXTERNAL_URL", "").strip()
    if render_url:
        return render_url.rstrip("/")
    railway_domain = os.getenv("RAILWAY_PUBLIC_DOMAIN", "").strip()
    if railway_domain:
        return f"https://{railway_domain}".rstrip("/")
    return f"http://127.0.0.1:{port}"


def _parse_owner_ids() -> set[int]:
    raw = os.getenv("OWNER_IDS") or os.getenv("ADMIN_IDS") or ""
    return {int(p.strip()) for p in raw.split(",") if p.strip().isdigit()}


def _derive_webhook_secret(bot_token: str) -> str:
    explicit = os.getenv("WEBHOOK_SECRET", "").strip()
    if explicit:
        return explicit
    return hmac.new(b"PulseWaveWebhook", bot_token.encode("utf-8"), hashlib.sha256).hexdigest()[:32]


BOT_TOKEN = os.getenv("BOT_TOKEN", "").strip()
DOWNLOAD_DIR = Path(os.getenv("DOWNLOAD_DIR", "downloads"))
DB_PATH = Path(os.getenv("DB_PATH", "music_bot.db"))
DATABASE_URL = os.getenv("DATABASE_URL", "").strip()
DB_SCHEMA = os.getenv("DB_SCHEMA", "public").strip() or "public"
MAX_DURATION_SEC = int(os.getenv("MAX_DURATION_SEC", "600"))
MAX_CACHE_MB = int(os.getenv("MAX_CACHE_MB", "250"))
PLAYER_PORT = int(os.getenv("PORT") or os.getenv("PLAYER_PORT", "8080"))
PLAYER_HOST = os.getenv("PLAYER_HOST") or ("0.0.0.0" if os.getenv("PORT") else "127.0.0.1")
PLAYER_BASE_URL = _resolve_player_base_url(PLAYER_PORT)
OWNER_IDS = _parse_owner_ids()
STREAM_SECRET = os.getenv("STREAM_SECRET", "").strip()

DB = MusicDatabase(DATABASE_URL or DB_PATH, db_schema=DB_SCHEMA)
MUSIC = MusicService(
    download_dir=DOWNLOAD_DIR,
    max_duration_sec=MAX_DURATION_SEC,
    max_cache_bytes=MAX_CACHE_MB * 1024 * 1024,
)
RATE_LIMITER = SlidingWindowRateLimiter(default_rpm=int(os.getenv("DEFAULT_RPM", "45")))
CONTROLLER = PlaybackController(DB, MUSIC, BOT_TOKEN, STREAM_SECRET)
SEARCH_CACHE: dict[int, list[TrackRecord]] = {}
router = Router()


def _format_duration(seconds: int) -> str:
    if seconds <= 0:
        return "?:??"
    mins, secs = divmod(seconds, 60)
    return f"{mins}:{secs:02d}"


def _is_https_public() -> bool:
    return PLAYER_BASE_URL.startswith("https://")


def _open_player_button(chat_type: str, bot_username: str = "") -> list[InlineKeyboardButton] | None:
    if _is_https_public() and chat_type == "private":
        return [InlineKeyboardButton(text="Open Music Player", web_app=WebAppInfo(url=f"{PLAYER_BASE_URL}/app"))]
    if bot_username:
        return [InlineKeyboardButton(text="Open in Private Chat", url=f"https://t.me/{bot_username}?start=player")]
    return None


def _player_card(
    track: TrackRecord,
    queue_len: int,
    chat_type: str = "private",
    bot_username: str = "",
) -> tuple[str, InlineKeyboardMarkup]:
    text = (
        f"Now Playing: {track.title}\n"
        f"Artist: {track.artist}\n"
        f"Duration: {_format_duration(track.duration)}\n"
        f"Up Next: {queue_len} related track(s) queued"
    )
    rows: list[list[InlineKeyboardButton]] = []
    open_row = _open_player_button(chat_type, bot_username)
    if open_row:
        rows.append(open_row)
    rows.append(
        [
            InlineKeyboardButton(text="Previous", callback_data="ctl:prev"),
            InlineKeyboardButton(text="Next", callback_data="ctl:next"),
        ]
    )
    rows.append(
        [
            InlineKeyboardButton(text="Send Audio File", callback_data=f"send:{track.track_id}"),
            InlineKeyboardButton(text="Queue", callback_data="ctl:queue"),
        ]
    )
    return text, InlineKeyboardMarkup(inline_keyboard=rows)


async def _send_track_audio(user_id: int, track_id: str, bot: Bot, target_chat_id: int | None = None) -> None:
    chat_id = target_chat_id or user_id
    track = await DB.get_track(track_id)
    if not track:
        await bot.send_message(chat_id=chat_id, text="Track metadata not found. Try searching again.")
        return
    status_msg = await bot.send_message(chat_id=chat_id, text=f"Preparing '{track.title}'...")
    try:
        if track.track_id.startswith("yt_") and not MUSIC.has_youtube_cookies():
            me = await bot.me()
            bot_user = me.username or ""
            share_url = f"https://t.me/{bot_user}?start=play_{track.track_id}" if bot_user else ""
            vid = track.track_id.split("_", 1)[1] if "_" in track.track_id else ""
            watch_url = f"https://youtu.be/{vid}" if vid else track.webpage_url
            kb = (
                InlineKeyboardMarkup(
                    inline_keyboard=[[InlineKeyboardButton(text="Open in Music by Relax", url=share_url)]]
                )
                if share_url
                else None
            )
            await bot.send_message(
                chat_id=chat_id,
                text=(
                    f"🎵 {track.title}\n"
                    f"👤 {track.artist} ({_format_duration(track.duration)})\n"
                    f"▶️ Play inside Music by Relax or via YouTube: {watch_url}"
                ),
                reply_markup=kb,
            )
            try:
                await status_msg.delete()
            except Exception:
                pass
            return
        prefs = await DB.get_preferences(user_id)
        filepath = await MUSIC.ensure_downloaded(track, prefs.quality)
        await bot.send_audio(
            chat_id=chat_id,
            audio=FSInputFile(filepath),
            title=track.title,
            performer=track.artist,
            duration=track.duration or None,
            caption=f"{track.title} — {track.artist}",
        )
        try:
            await status_msg.delete()
        except Exception:
            pass
    except Exception as exc:
        await DB.log_event("error", user_id, f"send_audio:{type(exc).__name__}")
        await status_msg.edit_text(f"Could not send audio: {exc}")
        raise


async def _ensure_allowed(message: Message) -> int | None:
    if not message.from_user:
        return None
    uid = message.from_user.id
    prefs = await DB.ensure_user(uid, message.from_user.username or "", message.from_user.first_name or "")
    if prefs.is_banned and uid not in OWNER_IDS:
        await message.answer("Your access has been restricted.")
        return None
    if uid not in OWNER_IDS:
        if await DB.get_setting("maintenance_mode", "0") == "1":
            await message.answer("Music Bot is temporarily under maintenance. Please try again soon.")
            return None
        rpm = prefs.rate_limit_rpm or int(await DB.get_setting("default_rpm", str(RATE_LIMITER.default_rpm)))
        if not RATE_LIMITER.allow(uid, limit_override=rpm):
            await message.answer("Too many requests. Please wait a few seconds.")
            return None
    return uid


@router.message(Command("start", "help"))
async def cmd_start(message: Message, command: CommandObject, bot: Bot) -> None:
    uid = await _ensure_allowed(message)
    if uid is None:
        return
    me = await bot.me()
    args = (command.args or "").strip()
    if args.startswith("play_"):
        tid = args[5:].strip()
        trk = await DB.get_track(tid)
        if trk:
            st = await CONTROLLER.play_track(uid, trk, seed_query=trk.title, reset_recommendations=True)
            txt, mk = _player_card(trk, len(st["session"]["queue"]), message.chat.type, me.username or "")
            await message.answer(txt, reply_markup=mk)
            return
    rows: list[list[InlineKeyboardButton]] = []
    open_btn = _open_player_button(message.chat.type, me.username or "")
    if open_btn:
        rows.append(open_btn)
    rows.append(
        [
            InlineKeyboardButton(text="Favorites", callback_data="nav:favorites"),
            InlineKeyboardButton(text="History", callback_data="nav:history"),
            InlineKeyboardButton(text="Settings", callback_data="nav:settings"),
        ]
    )
    ann = await DB.get_setting("announcement", "")
    ann_line = f"\nNotice: {ann}\n" if ann else ""
    await message.answer(
        f"Welcome to Music by Relax!{ann_line}\n"
        "Search or play any song — I'll build an automatic radio queue of related songs inside the Mini App.\n\n"
        "Commands:\n"
        "/play <song> — Play a song (or just type a song name)\n"
        "/search <song> — Pick from top search results\n"
        "/player — Open the Music by Relax Mini App player\n"
        "/favorites — View liked songs\n"
        "/history — View recently played songs\n"
        "/settings — Theme, autoplay & quality settings\n"
        "/send — Send current track audio file to chat",
        reply_markup=InlineKeyboardMarkup(inline_keyboard=rows),
    )


@router.message(Command("player"))
async def cmd_player(message: Message, bot: Bot) -> None:
    uid = await _ensure_allowed(message)
    if uid is None:
        return
    me = await bot.me()
    btn = _open_player_button(message.chat.type, me.username or "")
    if not btn:
        await message.answer(
            "Mini App button requires an HTTPS deployment URL. Set PLAYER_BASE_URL to your HTTPS domain."
        )
        return
    await message.answer("Launch Music by Relax Player:", reply_markup=InlineKeyboardMarkup(inline_keyboard=[btn]))


async def _play_query(message: Message, query: str, bot: Bot) -> None:
    uid = await _ensure_allowed(message)
    if uid is None:
        return
    wait_msg = await message.answer(f"Searching for '{query}'...")
    await DB.record_search(uid, query)
    await DB.log_event("search", uid, query)
    try:
        results = await MUSIC.search_tracks(query, limit=1)
    except Exception as exc:
        await DB.log_event("error", uid, f"bot_search:{type(exc).__name__}")
        await wait_msg.edit_text(f"Search failed: {exc}")
        return
    if not results:
        await wait_msg.edit_text("No matching song found. Try a different title or artist.")
        return

    state = await CONTROLLER.play_track(uid, results[0], seed_query=query, reset_recommendations=True)
    me = await bot.me()
    text, markup = _player_card(
        results[0],
        len(state["session"]["queue"]),
        chat_type=message.chat.type,
        bot_username=me.username or "",
    )
    await wait_msg.edit_text(text, reply_markup=markup)


@router.message(Command("play"))
async def cmd_play(message: Message, command: CommandObject, bot: Bot) -> None:
    query = (command.args or "").strip()
    if not query:
        await message.answer("Usage: /play <song name or URL>")
        return
    await _play_query(message, query, bot)


@router.message(Command("search"))
async def cmd_search(message: Message, command: CommandObject) -> None:
    uid = await _ensure_allowed(message)
    if uid is None:
        return
    query = (command.args or "").strip()
    if not query:
        await message.answer("Usage: /search <song name or artist>")
        return
    wait_msg = await message.answer(f"Searching '{query}'...")
    await DB.record_search(uid, query)
    try:
        results = await MUSIC.search_tracks(query, limit=5)
    except Exception as exc:
        await wait_msg.edit_text(f"Search failed: {exc}")
        return
    if not results:
        await wait_msg.edit_text("No songs found.")
        return

    for t in results:
        await DB.upsert_track(t)
    SEARCH_CACHE[uid] = results
    lines = ["Select a track to play:\n"]
    buttons = []
    for idx, t in enumerate(results):
        lines.append(f"{idx + 1}. {t.title} — {t.artist} ({_format_duration(t.duration)})")
        buttons.append([InlineKeyboardButton(text=f"Play #{idx + 1}: {t.title[:32]}", callback_data=f"pick:{idx}")])
    await wait_msg.edit_text("\n".join(lines), reply_markup=InlineKeyboardMarkup(inline_keyboard=buttons))


@router.message(Command("favorites"))
async def cmd_favorites(message: Message) -> None:
    uid = await _ensure_allowed(message)
    if uid is None:
        return
    favs = await DB.list_favorites(uid)
    if not favs:
        await message.answer("You have no liked songs yet. Tap the heart icon in the Mini App player!")
        return
    lines = ["Your Liked Songs:\n"] + [f"{i + 1}. {t.title} — {t.artist}" for i, t in enumerate(favs[:15])]
    await message.answer("\n".join(lines))


@router.message(Command("history"))
async def cmd_history(message: Message) -> None:
    uid = await _ensure_allowed(message)
    if uid is None:
        return
    hist = await DB.get_history(uid, limit=15)
    if not hist:
        await message.answer("Your playback history is empty.")
        return
    lines = ["Recently Played:\n"] + [f"{i + 1}. {t.title} — {t.artist}" for i, t in enumerate(hist)]
    await message.answer("\n".join(lines))


@router.message(Command("settings"))
async def cmd_settings(message: Message) -> None:
    uid = await _ensure_allowed(message)
    if uid is None:
        return
    prefs = await DB.get_preferences(uid)
    markup = InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(
                    text=f"Autoplay: {'ON' if prefs.autoplay else 'OFF'}",
                    callback_data="set:autoplay",
                ),
                InlineKeyboardButton(text=f"Theme: {prefs.theme}", callback_data="set:theme"),
            ],
            [InlineKeyboardButton(text=f"Quality: {prefs.quality}", callback_data="set:quality")],
        ]
    )
    await message.answer("Your Playback Settings:", reply_markup=markup)


@router.message(Command("queue"))
async def cmd_queue(message: Message) -> None:
    uid = await _ensure_allowed(message)
    if uid is None:
        return
    session = await DB.get_session(uid)
    lines: list[str] = []
    if session["current_track"]:
        ct = session["current_track"]
        lines.append(f"Now Playing: {ct['title']} — {ct['artist']}")
    if session["queue"]:
        lines.append("\nUp Next:")
        for i, q in enumerate(session["queue"][:10], start=1):
            lines.append(f"{i}. {q['title']} — {q['artist']}")
    await message.answer("\n".join(lines) if lines else "Queue is empty. Send a song name or /play <song>.")


@router.message(Command("skip"))
async def cmd_skip(message: Message, bot: Bot) -> None:
    uid = await _ensure_allowed(message)
    if uid is None:
        return
    state = await CONTROLLER.next_track(uid)
    ct = state["session"]["current_track"]
    if not ct:
        await message.answer("Queue is empty.")
        return
    me = await bot.me()
    text, markup = _player_card(
        TrackRecord(**ct),
        len(state["session"]["queue"]),
        chat_type=message.chat.type,
        bot_username=me.username or "",
    )
    await message.answer(text, reply_markup=markup)


@router.message(Command("previous"))
async def cmd_previous(message: Message, bot: Bot) -> None:
    uid = await _ensure_allowed(message)
    if uid is None:
        return
    state = await CONTROLLER.previous_track(uid)
    ct = state["session"]["current_track"]
    if not ct:
        await message.answer("No previous track in history.")
        return
    me = await bot.me()
    text, markup = _player_card(
        TrackRecord(**ct),
        len(state["session"]["queue"]),
        chat_type=message.chat.type,
        bot_username=me.username or "",
    )
    await message.answer(text, reply_markup=markup)


@router.message(Command("clear"))
async def cmd_clear(message: Message) -> None:
    uid = await _ensure_allowed(message)
    if uid is None:
        return
    removed = await DB.clear_queue(uid)
    await message.answer(f"Cleared {removed} queued track(s).")


@router.message(Command("send"))
async def cmd_send(message: Message, bot: Bot) -> None:
    uid = await _ensure_allowed(message)
    if uid is None:
        return
    session = await DB.get_session(uid)
    ct = session["current_track"]
    if not ct:
        await message.answer("Nothing is currently playing. Use /play <song> first.")
        return
    await _send_track_audio(uid, ct["track_id"], bot, target_chat_id=message.chat.id)


@router.message(Command("owner"))
async def cmd_owner(message: Message) -> None:
    if not message.from_user or message.from_user.id not in OWNER_IDS:
        await message.answer("Owner access required.")
        return
    m = await DB.get_owner_metrics()
    text = (
        f"Owner Metrics:\n"
        f"Users: {m['total_users']} | DAU: {m['daily_active_users']}\n"
        f"Songs Played: {m['total_songs_played']} | Errors: {m['playback_errors']}\n"
        f"Maintenance: {'ON' if m['maintenance_mode'] else 'OFF'}"
    )
    markup = None
    if _is_https_public() and message.chat.type == "private":
        markup = InlineKeyboardMarkup(
            inline_keyboard=[[InlineKeyboardButton(text="Open Owner Dashboard", web_app=WebAppInfo(url=f"{PLAYER_BASE_URL}/owner"))]]
        )
    await message.answer(text, reply_markup=markup)


@router.message(F.text & ~F.text.startswith("/"))
async def msg_plain_song(message: Message, bot: Bot) -> None:
    if message.chat.type != "private":
        return
    query = (message.text or "").strip()
    if query:
        await _play_query(message, query, bot)


async def _send_broadcast_to_users(text: str, bot: Bot) -> tuple[int, int, int]:
    """Send an owner announcement to all non-banned users with Telegram-safe pacing."""
    recipients = await DB.list_broadcast_recipients()
    sent = len(recipients)
    delivered = 0
    failed = 0
    for uid in recipients:
        try:
            await bot.send_message(chat_id=uid, text=f"Announcement from Music by Relax:\n\n{text}")
            delivered += 1
        except Exception:
            failed += 1
        await asyncio.sleep(0.05)
    return sent, delivered, failed


@router.inline_query()
async def handle_inline_share(inline_query: InlineQuery, bot: Bot) -> None:
    """Support native Telegram 'Choose Chat' song sharing via switchInlineQuery."""
    q = (inline_query.query or "").strip()
    me = await bot.me()
    bot_user = me.username or ""
    tracks: list[TrackRecord] = []
    if q:
        try:
            tracks = await MUSIC.search_tracks(q, limit=5)
            for t in tracks:
                await DB.upsert_track(t)
        except Exception:
            tracks = []
    elif inline_query.from_user:
        sess = await DB.get_session(inline_query.from_user.id)
        if sess.get("current_track"):
            tracks = [TrackRecord(**sess["current_track"])]

    articles: list[InlineQueryResultArticle] = []
    for t in tracks:
        share_url = f"https://t.me/{bot_user}?start=play_{t.track_id}" if bot_user else ""
        kb = InlineKeyboardMarkup(
            inline_keyboard=[[InlineKeyboardButton(text="Listen in Music by Relax", url=share_url)]]
            if share_url
            else []
        )
        articles.append(
            InlineQueryResultArticle(
                id=t.track_id,
                title=t.title,
                description=f"{t.artist} ({_format_duration(t.duration)})",
                thumbnail_url=t.thumbnail or None,
                input_message_content=InputTextMessageContent(
                    message_text=f"🎵 {t.title}\n👤 {t.artist} ({_format_duration(t.duration)})\n🔗 {share_url or t.webpage_url}"
                ),
                reply_markup=kb if kb.inline_keyboard else None,
            )
        )
    await inline_query.answer(articles, cache_time=15, is_personal=True)


@router.chosen_inline_result()
async def handle_chosen_inline_result(chosen: ChosenInlineResult) -> None:
    """Log inline share only after the user actually sends a result in a chat."""
    if chosen.from_user and chosen.result_id:
        await DB.log_event("share", chosen.from_user.id, f"inline:{chosen.result_id}")


@router.callback_query(F.data.startswith("pick:"))
async def cb_pick(query: CallbackQuery, bot: Bot) -> None:
    await query.answer()
    if not query.message:
        return
    raw_idx = (query.data or "").split(":", 1)[1]
    cached = SEARCH_CACHE.get(query.from_user.id, [])
    if not raw_idx.isdigit() or int(raw_idx) >= len(cached):
        await query.message.answer("Search expired. Run /search again.")
        return
    chosen = cached[int(raw_idx)]
    state = await CONTROLLER.play_track(query.from_user.id, chosen, seed_query=chosen.title, reset_recommendations=True)
    me = await bot.me()
    text, markup = _player_card(
        chosen,
        len(state["session"]["queue"]),
        chat_type=query.message.chat.type,
        bot_username=me.username or "",
    )
    await query.message.edit_text(text, reply_markup=markup)


@router.callback_query(F.data.startswith("send:"))
async def cb_send(query: CallbackQuery, bot: Bot) -> None:
    await query.answer("Sending audio...")
    if not query.message:
        return
    tid = (query.data or "").split(":", 1)[1]
    await _send_track_audio(query.from_user.id, tid, bot, target_chat_id=query.message.chat.id)


@router.callback_query(F.data.startswith("ctl:"))
async def cb_ctl(query: CallbackQuery, bot: Bot) -> None:
    await query.answer()
    if not query.message:
        return
    action = (query.data or "").split(":", 1)[1]
    uid = query.from_user.id
    if action == "queue":
        session = await DB.get_session(uid)
        lines = [f"{i + 1}. {q['title']} — {q['artist']}" for i, q in enumerate(session["queue"][:10])]
        await query.message.answer("Up Next:\n" + "\n".join(lines) if lines else "Queue is empty.")
        return
    state = await (CONTROLLER.previous_track(uid) if action == "prev" else CONTROLLER.next_track(uid))
    ct = state["session"]["current_track"]
    if not ct:
        await query.message.answer("No track available.")
        return
    me = await bot.me()
    text, markup = _player_card(
        TrackRecord(**ct),
        len(state["session"]["queue"]),
        chat_type=query.message.chat.type,
        bot_username=me.username or "",
    )
    await query.message.answer(text, reply_markup=markup)


@router.callback_query(F.data.startswith("nav:"))
async def cb_nav(query: CallbackQuery) -> None:
    await query.answer()
    if not query.message:
        return
    target = (query.data or "").split(":", 1)[1]
    uid = query.from_user.id
    if target == "favorites":
        favs = await DB.list_favorites(uid)
        await query.message.answer("\n".join(f"- {t.title}" for t in favs[:15]) if favs else "No liked songs yet.")
    elif target == "history":
        hist = await DB.get_history(uid, limit=15)
        await query.message.answer("\n".join(f"- {t.title}" for t in hist) if hist else "No playback history yet.")
    elif target == "settings":
        prefs = await DB.get_preferences(uid)
        await query.message.answer(f"Theme: {prefs.theme} | Autoplay: {prefs.autoplay} | Quality: {prefs.quality}")


@router.callback_query(F.data.startswith("set:"))
async def cb_set(query: CallbackQuery) -> None:
    await query.answer()
    if not query.message:
        return
    key = (query.data or "").split(":", 1)[1]
    uid = query.from_user.id
    prefs = await DB.get_preferences(uid)
    if key == "autoplay":
        prefs = await DB.update_preferences(uid, autoplay=not prefs.autoplay)
    elif key == "theme":
        prefs = await DB.update_preferences(uid, theme="light" if prefs.theme == "dark" else "dark")
    elif key == "quality":
        order = ["high", "medium", "low"]
        prefs = await DB.update_preferences(uid, quality=order[(order.index(prefs.quality) + 1) % 3])
    await query.message.answer(f"Updated -> Theme: {prefs.theme} | Autoplay: {prefs.autoplay} | Quality: {prefs.quality}")


async def _configure_bot_ui(bot: Bot) -> None:
    commands = [
        BotCommand(command="start", description="Open welcome & player menu"),
        BotCommand(command="play", description="Play a song or radio mix"),
        BotCommand(command="search", description="Search top songs"),
        BotCommand(command="player", description="Launch Music by Relax Mini App"),
        BotCommand(command="favorites", description="View liked songs"),
        BotCommand(command="history", description="View listening history"),
        BotCommand(command="settings", description="Playback preferences"),
        BotCommand(command="send", description="Send current audio file"),
        BotCommand(command="queue", description="Show upcoming queue"),
        BotCommand(command="skip", description="Skip to next song"),
        BotCommand(command="previous", description="Go back to previous song"),
    ]
    try:
        await bot.set_my_commands(commands)
        if _is_https_public():
            await bot.set_chat_menu_button(
                menu_button=MenuButtonWebApp(text="Music Player", web_app=WebAppInfo(url=f"{PLAYER_BASE_URL}/app"))
            )
    except Exception as exc:
        logger.warning("Could not configure bot menu UI: %s", exc)


async def main() -> None:
    if not BOT_TOKEN:
        raise RuntimeError("BOT_TOKEN environment variable is not set.")

    await DB.connect()
    removed_legacy = MUSIC.purge_legacy_cache()
    if removed_legacy:
        logger.info("Purged %d stale pre-v3 cached audio file(s).", removed_legacy)
    if DB.is_postgres and DB_PATH.is_file():
        mig = await DB.migrate_from_sqlite(DB_PATH)
        logger.info("SQLite -> PostgreSQL migration status: %s", mig)
    MUSIC.enable_youtube = (await DB.get_setting("enable_youtube", "1")) == "1"
    MUSIC.enable_soundcloud = (await DB.get_setting("enable_soundcloud", "1")) == "1"
    bot = Bot(token=BOT_TOKEN)
    me_info = await bot.me()
    dp = Dispatcher()
    dp.include_router(router)

    app = create_player_app(
        db=DB,
        music=MUSIC,
        controller=CONTROLLER,
        bot_token=BOT_TOKEN,
        owner_ids=OWNER_IDS,
        rate_limiter=RATE_LIMITER,
        stream_secret=STREAM_SECRET,
        send_audio_cb=lambda uid, tid: _send_track_audio(uid, tid, bot),
        broadcast_cb=lambda msg: _send_broadcast_to_users(msg, bot),
        bot_username=me_info.username or "",
    )

    web_only = os.getenv("WEB_ONLY", "0") == "1"
    use_webhook = _is_https_public() and os.getenv("DISABLE_WEBHOOK", "0") != "1" and not web_only
    if web_only:
        runner = web.AppRunner(app)
        await runner.setup()
        await web.TCPSite(runner, PLAYER_HOST, PLAYER_PORT).start()
        logger.info("Staging WEB_ONLY server listening on %s:%s (%s/app) — webhook/polling skipped", PLAYER_HOST, PLAYER_PORT, PLAYER_BASE_URL)
        try:
            await asyncio.Event().wait()
        finally:
            await runner.cleanup()
            await DB.close()
    elif use_webhook:
        secret = _derive_webhook_secret(BOT_TOKEN)

        async def _on_startup(bot: Bot) -> None:
            await _configure_bot_ui(bot)

        dp.startup.register(_on_startup)
        SimpleRequestHandler(dispatcher=dp, bot=bot, secret_token=secret).register(app, path="/webhook")
        setup_application(app, dp, bot=bot)
        runner = web.AppRunner(app)
        await runner.setup()
        await web.TCPSite(runner, PLAYER_HOST, PLAYER_PORT).start()
        await bot.set_webhook(f"{PLAYER_BASE_URL}/webhook", secret_token=secret, drop_pending_updates=False)
        logger.info("Webhook server listening on %s:%s -> %s/webhook", PLAYER_HOST, PLAYER_PORT, PLAYER_BASE_URL)
        try:
            await asyncio.Event().wait()
        finally:
            await runner.cleanup()
            await DB.close()
    else:
        await _configure_bot_ui(bot)
        runner = web.AppRunner(app)
        await runner.setup()
        await web.TCPSite(runner, PLAYER_HOST, PLAYER_PORT).start()
        logger.info("Polling mode + local player server at http://%s:%s/app", PLAYER_HOST, PLAYER_PORT)
        try:
            await bot.delete_webhook(drop_pending_updates=False)
            await dp.start_polling(bot)
        finally:
            await runner.cleanup()
            await DB.close()


if __name__ == "__main__":
    asyncio.run(main())
