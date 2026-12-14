"""Embedded aiohttp web player UI and audio streaming server."""

from __future__ import annotations

import logging
from typing import Callable

from aiohttp import web

from music_service import ChatQueue, TrackRegistry

logger = logging.getLogger(__name__)

PLAYER_HTML = """<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1" />
  <title>Telegram Music Player</title>
  <style>
    :root { color-scheme: dark; }
    body {
      margin: 0; font-family: system-ui, -apple-system, sans-serif;
      background: #0f172a; color: #f8fafc;
      display: flex; justify-content: center; padding: 24px;
    }
    .card {
      width: 100%; max-width: 440px; background: #1e293b;
      border-radius: 16px; padding: 20px; box-shadow: 0 12px 30px rgba(0,0,0,.35);
    }
    .badge { font-size: 12px; color: #38bdf8; text-transform: uppercase; letter-spacing: .08em; }
    h1 { font-size: 20px; margin: 8px 0 4px; line-height: 1.3; }
    .artist { color: #94a3b8; font-size: 14px; margin-bottom: 16px; }
    audio { width: 100%; margin: 10px 0 16px; }
    .controls { display: flex; gap: 10px; margin-bottom: 16px; }
    button {
      flex: 1; border: 0; border-radius: 10px; padding: 10px 14px;
      background: #38bdf8; color: #0f172a; font-weight: 600; cursor: pointer;
    }
    button.secondary { background: #334155; color: #f8fafc; }
    h2 { font-size: 14px; color: #cbd5e1; margin: 12px 0 8px; }
    ul { list-style: none; padding: 0; margin: 0; }
    li {
      padding: 8px 10px; background: #0f172a; border-radius: 8px;
      margin-bottom: 6px; font-size: 13px; color: #cbd5e1;
    }
  </style>
</head>
<body>
  <div class="card">
    <div class="badge">Now Playing</div>
    <h1 id="title">Loading...</h1>
    <div class="artist" id="artist"></div>
    <audio id="audio" controls autoplay></audio>
    <div class="controls">
      <button id="nextBtn">Next Track</button>
      <button class="secondary" id="refreshBtn">Refresh</button>
    </div>
    <h2>Up Next</h2>
    <ul id="queue"></ul>
  </div>
  <script>
    const chatId = __CHAT_ID__;
    let activeTrackId = null;
    const audio = document.getElementById("audio");
    const titleEl = document.getElementById("title");
    const artistEl = document.getElementById("artist");
    const queueEl = document.getElementById("queue");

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

    audio.addEventListener("ended", nextTrack);
    document.getElementById("nextBtn").addEventListener("click", nextTrack);
    document.getElementById("refreshBtn").addEventListener("click", loadState);
    loadState();
    setInterval(loadState, 5000);
  </script>
</body>
</html>
"""


def create_player_app(
    get_queue: Callable[[int], ChatQueue],
    registry: TrackRegistry,
) -> web.Application:
    """Create the aiohttp web app serving the player UI and audio stream."""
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

    app.router.add_get("/player/{chat_id}", handle_player_page)
    app.router.add_get("/api/state/{chat_id}", handle_state)
    app.router.add_post("/api/next/{chat_id}", handle_next)
    app.router.add_get("/stream/{track_id}", handle_stream)
    return app
