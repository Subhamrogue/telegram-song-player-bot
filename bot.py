"""Telegram Song Playing Bot with Web Player + On-Demand Audio Send."""

from __future__ import annotations

import asyncio
import logging
import os
from collections import defaultdict
from pathlib import Path

from aiogram import Bot, Dispatcher, F, Router
from aiogram.filters import Command, CommandObject
from aiogram.types import (
    CallbackQuery,
    FSInputFile,
    InlineKeyboardButton,
    InlineKeyboardMarkup,
    Message,
    WebAppInfo,
)
from aiohttp import web
from dotenv import load_dotenv

from music_service import ChatQueue, TrackInfo, TrackRegistry, search_tracks
from player_server import create_player_app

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


DOWNLOAD_DIR = Path(os.getenv("DOWNLOAD_DIR", "downloads"))
MAX_DURATION_SEC = int(os.getenv("MAX_DURATION_SEC", "600"))
PLAYER_PORT = int(os.getenv("PORT") or os.getenv("PLAYER_PORT", "8080"))
PLAYER_HOST = os.getenv("PLAYER_HOST") or ("0.0.0.0" if os.getenv("PORT") else "127.0.0.1")
PLAYER_BASE_URL = _resolve_player_base_url(PLAYER_PORT)

QUEUES: dict[int, ChatQueue] = defaultdict(ChatQueue)
REGISTRY = TrackRegistry(download_dir=DOWNLOAD_DIR, max_duration_sec=MAX_DURATION_SEC)
SEARCH_CACHE: dict[tuple[int, int], list[TrackInfo]] = {}
router = Router()


def _format_duration(seconds: int) -> str:
    if seconds <= 0:
        return "?:??"
    mins, secs = divmod(seconds, 60)
    return f"{mins}:{secs:02d}"


def _format_queue(chat_id: int) -> str:
    queue = QUEUES[chat_id]
    lines: list[str] = []
    if queue.now_playing:
        lines.append(
            f"Now Playing: {queue.now_playing.title} ({_format_duration(queue.now_playing.duration)})"
        )
    if queue.upcoming:
        lines.append("\nUp Next:")
        for idx, track in enumerate(queue.upcoming, start=1):
            lines.append(f"{idx}. {track.title} ({_format_duration(track.duration)})")
    if not lines:
        return "Queue is empty. Use /play <song name> to start the player."
    return "\n".join(lines)


def _player_card(chat_id: int, track: TrackInfo, started_now: bool, queue_pos: int) -> tuple[str, InlineKeyboardMarkup]:
    player_url = f"{PLAYER_BASE_URL}/player/{chat_id}"
    header = "Now Playing in Player" if started_now else f"Added to Queue (#{queue_pos})"
    text = (
        f"{header}\n\n"
        f"Title: {track.title}\n"
        f"Artist: {track.artist}\n"
        f"Duration: {_format_duration(track.duration)}\n"
        f"Player URL: {player_url}"
    )

    buttons: list[list[InlineKeyboardButton]] = []
    if player_url.startswith("https://"):
        buttons.append([InlineKeyboardButton(text="Open Audio Player", web_app=WebAppInfo(url=player_url))])

    buttons.append(
        [
            InlineKeyboardButton(text="Send Audio File", callback_data=f"send:{track.track_id}"),
            InlineKeyboardButton(text="Next / Skip", callback_data="player:skip"),
        ]
    )
    buttons.append([InlineKeyboardButton(text="View Queue", callback_data="player:queue")])
    return text, InlineKeyboardMarkup(inline_keyboard=buttons)


async def _send_track_audio(chat_id: int, track_id: str, bot: Bot, notify_message: Message | None = None) -> None:
    status_msg = await bot.send_message(chat_id=chat_id, text="Preparing audio file...")
    try:
        filepath, info = await REGISTRY.ensure_downloaded(track_id)
        await bot.send_audio(
            chat_id=chat_id,
            audio=FSInputFile(filepath),
            title=info.title,
            performer=info.artist,
            duration=info.duration or None,
            caption=f"{info.title} — {info.artist}",
        )
        try:
            await status_msg.delete()
        except Exception:
            pass
    except Exception as exc:
        logger.warning("Send audio error in chat %s: %s", chat_id, exc)
        await status_msg.edit_text(f"Failed to send audio: {exc}")


@router.message(Command("start"))
async def cmd_start(message: Message) -> None:
    await message.answer(
        "Welcome to the Telegram Song Playing Bot!\n\n"
        "Play songs in the Web Audio Player without flooding chat, and request the audio file anytime:\n"
        "/play <song name or URL> - Load song into the player (or just type a song name!)\n"
        "/search <song name> - Pick from top 5 results\n"
        "/send - Send the currently playing song as an audio file\n"
        "/queue - View current queue\n"
        "/skip - Advance to next track\n"
        "/clear - Clear upcoming queue\n"
        "/help - Show help"
    )


@router.message(Command("help"))
async def cmd_help(message: Message) -> None:
    await cmd_start(message)


async def _load_song_into_player(message: Message, query: str) -> None:
    wait_msg = await message.answer(f"Searching for '{query}'...")
    try:
        results = await asyncio.to_thread(search_tracks, query, 1)
    except Exception as exc:
        await wait_msg.edit_text(f"Search failed: {exc}")
        return

    if not results:
        await wait_msg.edit_text("No matching song found.")
        return

    track = REGISTRY.register(results[0])
    started_now, pos = QUEUES[message.chat.id].add_or_play(track)
    if started_now:
        asyncio.create_task(REGISTRY.ensure_downloaded(track.track_id))

    text, markup = _player_card(message.chat.id, track, started_now, pos)
    await wait_msg.edit_text(text, reply_markup=markup)


@router.message(Command("play"))
async def cmd_play(message: Message, command: CommandObject) -> None:
    query = (command.args or "").strip()
    if not query:
        await message.answer("Usage: /play <song name or URL>")
        return
    await _load_song_into_player(message, query)


@router.message(F.text & ~F.text.startswith("/"))
async def msg_plain_song(message: Message) -> None:
    query = (message.text or "").strip()
    if not query:
        return
    await _load_song_into_player(message, query)


@router.message(Command("search"))
async def cmd_search(message: Message, command: CommandObject) -> None:
    if not message.from_user:
        return
    query = (command.args or "").strip()
    if not query:
        await message.answer("Usage: /search <song name>")
        return

    wait_msg = await message.answer(f"Searching top tracks for '{query}'...")
    try:
        results = await asyncio.to_thread(search_tracks, query, 5)
    except Exception as exc:
        await wait_msg.edit_text(f"Search failed: {exc}")
        return

    if not results:
        await wait_msg.edit_text("No songs found.")
        return

    registered = [REGISTRY.register(t) for t in results]
    SEARCH_CACHE[(message.chat.id, message.from_user.id)] = registered
    lines = ["Select a track for the player:\n"]
    buttons: list[list[InlineKeyboardButton]] = []
    for idx, track in enumerate(registered):
        dur = _format_duration(track.duration)
        lines.append(f"{idx + 1}. {track.title} ({dur})")
        buttons.append(
            [InlineKeyboardButton(text=f"Play #{idx + 1}: {track.title[:32]}", callback_data=f"pick:{idx}")]
        )
    await wait_msg.edit_text("\n".join(lines), reply_markup=InlineKeyboardMarkup(inline_keyboard=buttons))


@router.message(Command("send"))
async def cmd_send(message: Message, bot: Bot) -> None:
    current = QUEUES[message.chat.id].now_playing
    if not current:
        await message.answer("Nothing is currently loaded in the player. Use /play <song> first.")
        return
    await _send_track_audio(message.chat.id, current.track_id, bot)


@router.message(Command("queue"))
async def cmd_queue(message: Message) -> None:
    await message.answer(_format_queue(message.chat.id))


@router.message(Command("clear"))
async def cmd_clear(message: Message) -> None:
    removed = QUEUES[message.chat.id].clear_upcoming()
    await message.answer(f"Cleared {removed} queued track(s).")


@router.message(Command("skip"))
async def cmd_skip(message: Message) -> None:
    nxt = QUEUES[message.chat.id].advance()
    if not nxt:
        await message.answer("Playback stopped. Queue is empty.")
        return
    asyncio.create_task(REGISTRY.ensure_downloaded(nxt.track_id))
    text, markup = _player_card(message.chat.id, nxt, True, 0)
    await message.answer(text, reply_markup=markup)


@router.callback_query(F.data.startswith("pick:"))
async def cb_pick(query: CallbackQuery) -> None:
    await query.answer()
    if not query.message:
        return
    raw_idx = (query.data or "").split(":", 1)[1]
    if not raw_idx.isdigit():
        return
    cached = SEARCH_CACHE.get((query.message.chat.id, query.from_user.id), [])
    idx = int(raw_idx)
    if idx < 0 or idx >= len(cached):
        await query.message.answer("Search results expired. Run /search again.")
        return

    track = cached[idx]
    started_now, pos = QUEUES[query.message.chat.id].add_or_play(track)
    if started_now:
        asyncio.create_task(REGISTRY.ensure_downloaded(track.track_id))
    text, markup = _player_card(query.message.chat.id, track, started_now, pos)
    await query.message.edit_text(text, reply_markup=markup)


@router.callback_query(F.data.startswith("send:"))
async def cb_send_audio(query: CallbackQuery, bot: Bot) -> None:
    await query.answer("Sending audio file...")
    if not query.message:
        return
    track_id = (query.data or "").split(":", 1)[1]
    await _send_track_audio(query.message.chat.id, track_id, bot)


@router.callback_query(F.data.startswith("player:"))
async def cb_player_control(query: CallbackQuery) -> None:
    await query.answer()
    if not query.message:
        return
    action = (query.data or "").split(":", 1)[1]
    chat_id = query.message.chat.id
    if action == "queue":
        await query.message.answer(_format_queue(chat_id))
    elif action == "skip":
        nxt = QUEUES[chat_id].advance()
        if not nxt:
            await query.message.answer("Queue is empty.")
            return
        asyncio.create_task(REGISTRY.ensure_downloaded(nxt.track_id))
        text, markup = _player_card(chat_id, nxt, True, 0)
        await query.message.answer(text, reply_markup=markup)


async def main() -> None:
    token = os.getenv("BOT_TOKEN")
    if not token:
        raise RuntimeError("BOT_TOKEN environment variable is not set.")

    bot = Bot(token=token)
    app = create_player_app(
        lambda cid: QUEUES[cid],
        REGISTRY,
        send_audio_cb=lambda cid, tid: _send_track_audio(cid, tid, bot),
    )
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, PLAYER_HOST, PLAYER_PORT)
    await site.start()
    logger.info("Web Audio Player listening at http://%s:%s/player/<chat_id>", PLAYER_HOST, PLAYER_PORT)

    dp = Dispatcher()
    dp.include_router(router)
    try:
        await dp.start_polling(bot)
    finally:
        await runner.cleanup()


if __name__ == "__main__":
    asyncio.run(main())
