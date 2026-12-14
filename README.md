# Telegram Song Playing Bot

A Python Telegram bot built with `aiogram` and `yt-dlp` that searches songs, manages a per-chat playlist queue, and streams playable audio tracks directly in Telegram.

## Features
- `/play <song name or URL>` — Search and play audio directly in chat
- `/search <song name>` — Pick from top 5 search results using inline buttons
- `/queue` — View currently playing and queued songs
- `/skip` — Skip to the next queued song
- `/clear` — Clear upcoming tracks in the queue

## Setup
1. Install dependencies:
   ```bash
   pip install -r requirements.txt
   ```
2. Copy `.env.example` to `.env` and add your `BOT_TOKEN` from [@BotFather](https://t.me/BotFather).
3. Run the bot:
   ```bash
   python bot.py
   ```
4. Run unit tests:
   ```bash
   python -m unittest discover -s tests
   ```
