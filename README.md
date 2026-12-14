# Telegram Song Playing Bot

[![Tests](https://github.com/berelaxwithmrrelax-cell/telegram-song-player-bot/actions/workflows/ci.yml/badge.svg)](https://github.com/berelaxwithmrrelax-cell/telegram-song-player-bot/actions/workflows/ci.yml)
[![Python 3.12](https://img.shields.io/badge/python-3.12-blue.svg)](https://www.python.org/downloads/)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](./LICENSE)

A Python Telegram music bot built with `aiogram`, `aiohttp`, and `yt-dlp`. It plays tracks inside the **PulseWave Telegram Mini App** audio player (over HTTPS) **without flooding the chat**, and sends the playable audio file on demand whenever the user taps **Send Audio File** or runs `/send`.

<p align="center">
  <img src="docs/pulsewave-preview.png" alt="PulseWave Telegram Mini App Player" width="320" />
</p>

## Features
- `/play <song name or URL>` (or just type a song name directly in chat) — Loads the song into the live player and sends an interactive Player Card
- `/search <song name>` — Pick from top 5 search results using inline buttons
- **PulseWave Telegram Mini App / Web Audio Player** (`/player/<chat_id>`) — Streams audio with seekbar, loop toggle, auto-advance, queue jump, and an in-app **Send Audio to Chat** button
- **On-Demand Audio Delivery** (`/send` or **Send Audio File** button) — Sends the audio file in Telegram chat only when requested
- `/queue`, `/skip`, `/clear` — Per-chat playlist management
- **Cloud-Ready** — Auto-detects `PORT`, `RENDER_EXTERNAL_URL`, and `RAILWAY_PUBLIC_DOMAIN`, exposes `GET /health`, and includes a `Dockerfile` with `ffmpeg`

## Local Setup
1. Install dependencies:
   ```bash
   pip install -r requirements.txt
   ```
2. Copy `.env.example` to `.env` and set your `BOT_TOKEN` from [@BotFather](https://t.me/BotFather).
3. Run the bot & player server:
   ```bash
   python bot.py
   ```
4. Run unit tests:
   ```bash
   python -m unittest discover -s tests -v
   ```

## Deploying Live (Render / Railway / Docker)
1. Push this repository to GitHub and create a new **Web Service** on **Render**, **Railway**, or **Fly.io** (using the included `Dockerfile`).
2. Add environment variable `BOT_TOKEN` (from `@BotFather`).
3. On Render or Railway, `PORT` and the public `https://` URL (`RENDER_EXTERNAL_URL` / `RAILWAY_PUBLIC_DOMAIN`) are detected automatically — enabling the **Open Audio Player** Telegram Mini App button right inside Telegram.
4. *(Optional)* If YouTube blocks cloud datacenter IPs, mount a cookies file and set `YTDLP_COOKIES_FILE=/path/to/cookies.txt`.
