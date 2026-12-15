# Music by Relax — Telegram Music Bot & Mini App

[![Tests](https://github.com/berelaxwithmrrelax-cell/telegram-song-player-bot/actions/workflows/ci.yml/badge.svg)](https://github.com/berelaxwithmrrelax-cell/telegram-song-player-bot/actions/workflows/ci.yml)
[![Python 3.12](https://img.shields.io/badge/python-3.12-blue.svg)](https://www.python.org/downloads/)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](./LICENSE)

A production-ready, multi-user Telegram Music Bot and **Aurora Glassmorphism Telegram Mini App** (`aiogram` + `aiohttp` + `asyncpg`/`aiosqlite` + `yt-dlp` + `ffmpeg`). Plays songs inside Telegram with a **dynamic related-song recommendation engine**, true **Next / Previous history navigation**, persistent per-user libraries backed by PostgreSQL/SQLite, and a private **Owner Console**.

<p align="center">
  <img src="docs/pulsewave-preview.png" alt="PulseWave Telegram Mini App Player" width="320" />
</p>

## Key Features
- **5-Tab Telegram Mini App (`/app`):**
  - **Home:** Continue Listening, personalized recommendations, recently played, suggested artists
  - **Search:** Search by song, artist, album, or URL with recent search chips & skeleton states
  - **Now Playing:** Album artwork, waveform visualizer, seekbar (`±10s`), Play/Pause, true **Previous** (from playback history) & **Next** (from queue/mix), Shuffle, Repeat (`off/all/one`), Autoplay toggle, Volume/Mute, Favorites, Playlists, **Send Audio to Chat**, and interactive Up Next queue (reorder, remove, clear, regenerate mix)
  - **Library:** Liked songs, custom playlists, listening history
  - **Settings:** Dark/Light theme, Autoplay toggle, Audio quality (`high/medium/low`), Clear history
- **Dynamic Recommendation Engine:** Uses YouTube Mix Radio (`RD{video_id}`) + metadata-aware scoring, deduplication, history filtering, and artist diversity capping — zero hardcoded playlists
- **Security & Multi-User Isolation:** Server-side HMAC-SHA256 `Telegram.WebApp.initData` validation, short-lived signed `/stream` tokens, revocable `X-Owner-Session` tokens, sliding-window rate limiter, SSRF URL validation, and independent PostgreSQL/SQLite user sessions
- **Webhook + Polling Dual Mode:** Auto-enables Telegram Webhooks + Menu Button when deployed on HTTPS (`RENDER_EXTERNAL_URL` / `RAILWAY_PUBLIC_DOMAIN` / `PLAYER_BASE_URL`)
- **Private Owner Dashboard (`/owner`):** Protected by `OWNER_IDS` + `initData` for live metrics, user ban/unban, rate-limit config, maintenance mode, and announcements

## Local Setup
1. Install dependencies:
   ```bash
   pip install -r requirements.txt
   ```
2. Copy `.env.example` to `.env` and configure `BOT_TOKEN` and `OWNER_IDS`.
3. Run tests:
   ```bash
   python -m unittest discover -s tests -v
   ```
4. Start the bot:
   ```bash
   python bot.py
   ```

## Free Cloud Deployment (Render / Railway / Docker)
1. Create a Web Service connected to this GitHub repository using the included `Dockerfile`.
2. Set environment variables:
   - `BOT_TOKEN` (from `@BotFather`)
   - `OWNER_IDS` (your numeric Telegram user ID)
3. `PORT`, `RENDER_EXTERNAL_URL` / `RAILWAY_PUBLIC_DOMAIN`, Telegram Webhook, and Mini App Menu Button are configured automatically on startup.
