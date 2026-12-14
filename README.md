# Telegram Song Playing Bot

A Python Telegram music bot built with `aiogram`, `aiohttp`, and `yt-dlp`. It plays tracks in an embedded HTML5 Web Audio Player (or Telegram Mini App over HTTPS) **without flooding the chat**, and sends the playable audio file on demand whenever the user taps **Send Audio File** or runs `/send`.

## Features
- `/play <song name or URL>` — Loads the song into the live player and sends an interactive Player Card
- `/search <song name>` — Pick from top 5 search results using inline buttons
- **Built-in Web Audio Player** (`/player/<chat_id>`) — Streams audio with seekbar, auto-advance, and queue view
- **On-Demand Audio Delivery** (`/send` or `Send Audio File` button) — Sends the audio file in Telegram chat only when requested
- `/queue`, `/skip`, `/clear` — Per-chat playlist management

## Setup
1. Install dependencies:
   ```bash
   pip install -r requirements.txt
   ```
2. Copy `.env.example` to `.env` and set your `BOT_TOKEN` from [@BotFather](https://t.me/BotFather).
   *(Optional: set `PLAYER_BASE_URL` to an `https://` URL such as a tunnel/domain to enable the in-Telegram Mini App **Open Audio Player** button.)*
3. Run the bot & player server:
   ```bash
   python bot.py
   ```
4. Run unit tests:
   ```bash
   python -m unittest discover -s tests -v
   ```
