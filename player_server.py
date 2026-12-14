"""Embedded aiohttp Telegram Mini App player UI and audio streaming server."""

from __future__ import annotations

import logging
from typing import Awaitable, Callable

from aiohttp import web

from music_service import ChatQueue, TrackRegistry

logger = logging.getLogger(__name__)

PLAYER_HTML = """<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1, maximum-scale=1, user-scalable=no" />
  <title>Telegram Music Player</title>
  <script src="https://telegram.org/js/telegram-web-app.js"></script>
  <style>
    :root {
      color-scheme: dark;
      --bg: var(--tg-theme-bg-color, #0f172a);
      --card: var(--tg-theme-secondary-bg-color, #1e293b);
      --text: var(--tg-theme-text-color, #f8fafc);
      --hint: var(--tg-theme-hint-color, #94a3b8);
      --accent: var(--tg-theme-button-color, #38bdf8);
      --accent-text: var(--tg-theme-button-text-color, #0f172a);
    }
    body {
      margin: 0; font-family: system-ui, -apple-system, sans-serif;
      background: var(--bg); color: var(--text);
      display: flex; justify-content: center; padding: 16px;
    }
    .card {
      width: 100%; max-width: 440px; background: var(--card);
      border-radius: 16px; padding: 18px; box-shadow: 0 10px 28px rgba(0,0,0,.3);
    }
    .badge { font-size: 11px; color: var(--accent); text-transform: uppercase; letter-spacing: .08em; font-weight: 700; }
    h1 { font-size: 19px; margin: 8px 0 4px; line-height: 1.3; }
    .artist { color: var(--hint); font-size: 14px; margin-bottom: 14px; }
    audio { width: 100%; margin: 8px 0 14px; border-radius: 8px; }
    .controls { display: flex; gap: 8px; margin-bottom: 10px; }
    button {
      flex: 1; border: 0; border-radius: 10px; padding: 10px 12px;
      background: var(--accent); color: var(--accent-text); font-weight: 600; cursor: pointer; font-size: 13px;
    }
    button.secondary { background: rgba(148, 163, 184, 0.2); color: var(--text); }
    .status { font-size: 12px; color: var(--hint); min-height: 18px; margin-bottom: 8px; }
    h2 { font-size: 13px; color: var(--hint); margin: 10px 0 8px; text-transform: uppercase; letter-spacing: .05em; }
    ul { list-style: none; padding: 0; margin: 0; }
    li {
      padding: 8px 10px; background: var(--bg); border-radius: 8px;
      margin-bottom: 6px; font-size: 13px; color: var(--text);
    }
  </style>
</head>
<body>
  <div class="card">
    <div class="badge">Now Playing</div>
    <h1 id="title">Loading...</h1>
    <div class="artist" id="artist"></div>
    <audio id="audio" controls autoplay playsinline></audio>
    <div class="controls">
      <button id="nextBtn">Next Track</button>
      <button class="secondary" id="sendBtn">Send Audio to Chat</button>
    </div>
    <div class="status" id="status"></div>
    <h2>Up Next</h2>
    <ul id="queue"></ul>
  </div>
  <script>
    const tg = window.Telegram && window.Telegram.WebApp;
    if (tg) {
      tg.ready();
      tg.expand();
    }

    const chatId = __CHAT_ID__;
    let activeTrackId = null;
    const audio = document.getElementById("audio");
    const titleEl = document.getElementById("title");
    const artistEl = document.getElementById("artist");
    const queueEl = document.getElementById("queue");
    const statusEl = document.getElementById("status");

    async function loadState() {
      const res = await fetch(`/api/state/${chatId}`);
      const data = await res.json();
      const np = data.now_playing;
      if (!np) {
        titleEl.textContent = "Nothing playing right now";
        artistEl.textContent = "Send /play <song> in Telegram";
        if (activeTrackId) {
          audio.removeAttribute("src");
          audio.load();
          activeTrackId = null;
        }
      } else {
        titleEl.textContent = np.title;
        artistEl.textContent = np.artist;
        if (activeTrackId !== np.track_id) {
          activeTrackId = np.track_id;
          audio.src = `/stream/${np.track_id}`;
          audio.play().catch(() => {});
        }
      }
      queueEl.innerHTML = "";
      if (!data.upcoming.length) {
        const li = document.createElement("li");
        li.textContent = "Queue is empty";
        queueEl.appendChild(li);
      } else {
        data.upcoming.forEach((t, i) => {
          const li = document.createElement("li");
          li.textContent = `${i + 1}. ${t.title} — ${t.artist}`;
          queueEl.appendChild(li);
        });
      }
    }

    async function nextTrack() {
      await fetch(`/api/next/${chatId}`, { method: "POST" });
      await loadState();
    }

    async function sendAudioToChat() {
      if (!activeTrackId) return;
      statusEl.textContent = "Sending audio file to Telegram chat...";
      const res = await fetch(`/api/send/${chatId}/${activeTrackId}`, { method: "POST" });
      statusEl.textContent = res.ok ? "Audio sent to your chat!" : "Failed to send audio.";
    }

    audio.addEventListener("ended", nextTrack);
    document.getElementById("nextBtn").addEventListener("click", nextTrack);
    document.getElementById("sendBtn").addEventListener("click", sendAudioToChat);
    loadState();
    setInterval(loadState, 5000);
  </script>
</body>
</html>
"""


def create_player_app(
    get_queue: Callable[[int], ChatQueue],
    registry: TrackRegistry,
    send_audio_cb: Callable[[int, str], Awaitable[None]] | None = None,
) -> web.Application:
    """Create the aiohttp web app serving the Telegram Mini App player UI and audio stream."""
    app = web.Application()

    async def handle_player_page(request: web.Request) -> web.Response:
        raw_id = request.match_info["chat_id"]
        if not raw_id.lstrip("-").isdigit():
            raise web.HTTPBadRequest(text="Invalid chat_id")
        html = PLAYER_HTML.replace("__CHAT_ID__", raw_id)
        return web.Response(text=html, content_type="text/html")

    async def handle_state(request: web.Request) -> web.Response:
        raw_id = request.match_info["chat_id"]
        if not raw_id.lstrip("-").isdigit():
            raise web.HTTPBadRequest(text="Invalid chat_id")
        q = get_queue(int(raw_id))
        return web.json_response(
            {
                "now_playing": q.now_playing.to_dict() if q.now_playing else None,
                "upcoming": [t.to_dict() for t in q.upcoming],
            }
        )

    async def handle_next(request: web.Request) -> web.Response:
        raw_id = request.match_info["chat_id"]
        if not raw_id.lstrip("-").isdigit():
            raise web.HTTPBadRequest(text="Invalid chat_id")
        q = get_queue(int(raw_id))
        nxt = q.advance()
        return web.json_response({"now_playing": nxt.to_dict() if nxt else None})

    async def handle_send(request: web.Request) -> web.Response:
        raw_id = request.match_info["chat_id"]
        track_id = request.match_info["track_id"]
        if not raw_id.lstrip("-").isdigit():
            raise web.HTTPBadRequest(text="Invalid chat_id")
        if not send_audio_cb:
            raise web.HTTPServiceUnavailable(text="Audio sender unavailable")
        await send_audio_cb(int(raw_id), track_id)
        return web.json_response({"ok": True})

    async def handle_stream(request: web.Request) -> web.StreamResponse:
        track_id = request.match_info["track_id"]
        try:
            filepath, _ = await registry.ensure_downloaded(track_id)
        except ValueError as exc:
            raise web.HTTPNotFound(text=str(exc)) from exc
        except Exception as exc:
            logger.warning("Stream download failed for %s: %s", track_id, exc)
            raise web.HTTPInternalServerError(text=str(exc)) from exc
        return web.FileResponse(path=filepath)

    async def handle_health(request: web.Request) -> web.Response:
        return web.json_response({"status": "ok"})

    app.router.add_get("/", handle_health)
    app.router.add_get("/health", handle_health)
    app.router.add_get("/player/{chat_id}", handle_player_page)
    app.router.add_get("/api/state/{chat_id}", handle_state)
    app.router.add_post("/api/next/{chat_id}", handle_next)
    app.router.add_post("/api/send/{chat_id}/{track_id}", handle_send)
    app.router.add_get("/stream/{track_id}", handle_stream)
    return app
