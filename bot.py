"""Telegram Song Playing Bot powered by aiogram 3 and yt-dlp."""

from __future__ import annotations

import asyncio
import logging
import os
from collections import defaultdict
from pathlib import Path

from aiogram import Bot, Dispatcher, F, Router
from aiogram.filters import Command, CommandObject
from aiogram.types import CallbackQuery, FSInputFile, InlineKeyboardButton, InlineKeyboardMarkup, Message
from dotenv import load_dotenv

from music_service import ChatQueue, TrackInfo, download_audio, search_tracks

load_dotenv()
logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(name)s: %(message)s")
logger = logging.getLogger(__name__)

DOWNLOAD_DIR = Path(os.getenv("DOWNLOAD_DIR", "downloads"))
MAX_DURATION_SEC = int(os.getenv("MAX_DURATION_SEC", "600"))

QUEUES: dict[int, ChatQueue] = defaultdict(ChatQueue)
SEARCH_CACHE: dict[tuple[int, int], list[TrackInfo]] = {}
CHAT_TASKS: dict[int, asyncio.Task[None]] = {}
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
        return "Queue is empty. Use /play <song name> to add a track."
    return "\n".join(lines)


async def _process_queue(chat_id: int, bot: Bot) -> None:
    queue = QUEUES[chat_id]
    try:
        while True:
            track = queue.pop_next()
            if not track:
                break
            status_msg = await bot.send_message(
                chat_id=chat_id,
                text=f"Fetching audio: {track.title}...",
            )
            audio_path: Path | None = None
            try:
                audio_path, downloaded = await asyncio.to_thread(
                    download_audio,
                    track.webpage_url or track.title,
                    DOWNLOAD_DIR,
                    MAX_DURATION_SEC,
                )
                await bot.send_audio(
                    chat_id=chat_id,
                    audio=FSInputFile(audio_path),
                    title=downloaded.title,
                    performer=downloaded.artist,
                    duration=downloaded.duration or None,
                    caption=f"Playing: {downloaded.title}",
                )
                try:
                    await status_msg.delete()
                except Exception:
                    pass
            except Exception as exc:
                logger.warning("Track playback error in chat %s: %s", chat_id, exc)
                await status_msg.edit_text(f"Could not play '{track.title}': {exc}")
            finally:
                if audio_path and audio_path.exists():
                    audio_path.unlink(missing_ok=True)
    finally:
        queue.now_playing = None
        queue.is_active = False
        CHAT_TASKS.pop(chat_id, None)


def _ensure_worker(chat_id: int, bot: Bot) -> None:
    existing = CHAT_TASKS.get(chat_id)
    if existing and not existing.done():
        return
    CHAT_TASKS[chat_id] = asyncio.create_task(_process_queue(chat_id, bot))


async def _enqueue_and_start(chat_id: int, track: TrackInfo, bot: Bot) -> str:
    queue = QUEUES[chat_id]
    pos = queue.enqueue(track)
    was_active = queue.is_active
    _ensure_worker(chat_id, bot)
    if was_active:
        return f"Added to queue (#{pos}): {track.title}"
    return f"Queued: {track.title}"


@router.message(Command("start"))
async def cmd_start(message: Message) -> None:
    await message.answer(
        "Welcome to the Telegram Song Playing Bot!\n\n"
        "Commands:\n"
        "/play <song name or URL> - Play or queue a song\n"
        "/search <song name> - Pick from top 5 results\n"
        "/queue - View current queue\n"
        "/skip - Skip waiting / stop current queue worker\n"
        "/clear - Clear upcoming queue\n"
        "/help - Show help"
    )


@router.message(Command("help"))
async def cmd_help(message: Message) -> None:
    await cmd_start(message)


@router.message(Command("play"))
async def cmd_play(message: Message, command: CommandObject, bot: Bot) -> None:
    query = (command.args or "").strip()
    if not query:
        await message.answer("Usage: /play <song name or URL>")
        return

    wait_msg = await message.answer(f"Searching for '{query}'...")
    try:
        results = await asyncio.to_thread(search_tracks, query, 1)
    except Exception as exc:
        await wait_msg.edit_text(f"Search failed: {exc}")
        return

    if not results:
        await wait_msg.edit_text("No matching song found.")
        return

    status = await _enqueue_and_start(message.chat.id, results[0], bot)
    await wait_msg.edit_text(status)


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

    SEARCH_CACHE[(message.chat.id, message.from_user.id)] = results
    lines = ["Select a track to play:\n"]
    buttons: list[list[InlineKeyboardButton]] = []
    for idx, track in enumerate(results):
        dur = _format_duration(track.duration)
        lines.append(f"{idx + 1}. {track.title} ({dur})")
        buttons.append(
            [InlineKeyboardButton(text=f"Play #{idx + 1}: {track.title[:32]}", callback_data=f"pick:{idx}")]
        )
    await wait_msg.edit_text("\n".join(lines), reply_markup=InlineKeyboardMarkup(inline_keyboard=buttons))


@router.callback_query(F.data.startswith("pick:"))
async def cb_pick(query: CallbackQuery, bot: Bot) -> None:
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

    status = await _enqueue_and_start(query.message.chat.id, cached[idx], bot)
    await query.message.edit_text(status)


@router.message(Command("queue"))
async def cmd_queue(message: Message) -> None:
    await message.answer(_format_queue(message.chat.id))


@router.message(Command("clear"))
async def cmd_clear(message: Message) -> None:
    removed = QUEUES[message.chat.id].clear()
    await message.answer(f"Cleared {removed} queued track(s).")


@router.message(Command("skip"))
async def cmd_skip(message: Message, bot: Bot) -> None:
    chat_id = message.chat.id
    task = CHAT_TASKS.pop(chat_id, None)
    if task and not task.done():
        task.cancel()
    queue = QUEUES[chat_id]
    queue.now_playing = None
    queue.is_active = False
    if queue.upcoming:
        _ensure_worker(chat_id, bot)
        await message.answer("Skipped current track. Starting next in queue...")
    else:
        await message.answer("Stopped current playback. Queue is empty.")


async def main() -> None:
    token = os.getenv("BOT_TOKEN")
    if not token:
        raise RuntimeError("BOT_TOKEN environment variable is not set.")

    bot = Bot(token=token)
    dp = Dispatcher()
    dp.include_router(router)
    await dp.start_polling(bot)


if __name__ == "__main__":
    asyncio.run(main())
