"""Tests for music_service, player_server endpoints, and player card builder."""

import os
import tempfile
import unittest
from collections import defaultdict
from pathlib import Path
from unittest.mock import MagicMock, patch

from aiohttp.test_utils import TestClient, TestServer

import bot as music_bot
from music_service import ChatQueue, TrackInfo, TrackRegistry, download_audio, search_tracks
from player_server import create_player_app


class TestMusicService(unittest.TestCase):
    def test_chat_queue_lifecycle(self) -> None:
        q = ChatQueue()
        t1 = TrackInfo("id1", "Song One", "Artist A", 180, "https://example.com/1")
        t2 = TrackInfo("id2", "Song Two", "Artist B", 210, "https://example.com/2")

        started, pos = q.add_or_play(t1)
        self.assertTrue(started)
        self.assertEqual(pos, 0)
        self.assertEqual(q.now_playing, t1)

        started2, pos2 = q.add_or_play(t2)
        self.assertFalse(started2)
        self.assertEqual(pos2, 1)

        self.assertEqual(q.advance(), t2)
        self.assertIsNone(q.advance())

    @patch("music_service.yt_dlp.YoutubeDL")
    def test_search_tracks(self, mock_ydl_cls: MagicMock) -> None:
        ydl = mock_ydl_cls.return_value.__enter__.return_value
        ydl.extract_info.return_value = {
            "entries": [
                {"title": "Track A", "uploader": "Artist A", "duration": 200, "webpage_url": "https://youtu.be/aaa"},
                {"title": "Track B", "channel": "Artist B", "duration": 150, "url": "https://youtu.be/bbb"},
            ]
        }
        results = search_tracks("lofi beats", limit=2)
        self.assertEqual(len(results), 2)
        self.assertEqual(results[0].title, "Track A")
        self.assertEqual(results[1].artist, "Artist B")

    @patch("music_service.yt_dlp.YoutubeDL")
    def test_download_duration_guard(self, mock_ydl_cls: MagicMock) -> None:
        ydl = mock_ydl_cls.return_value.__enter__.return_value
        ydl.extract_info.return_value = {
            "title": "Long Mix",
            "uploader": "DJ",
            "duration": 9999,
            "webpage_url": "https://youtu.be/long",
        }
        with tempfile.TemporaryDirectory() as tmp:
            with self.assertRaises(ValueError):
                download_audio("long mix", Path(tmp), max_duration_sec=600)

    def test_player_card_and_queue_helpers(self) -> None:
        t1 = TrackInfo("id1", "Demo Song", "Tester", 185, "https://example.com/demo")
        music_bot.QUEUES[42] = ChatQueue()
        self.assertIn("Queue is empty", music_bot._format_queue(42))
        text, markup = music_bot._player_card(42, t1, True, 0)
        self.assertIn("Now Playing in Player", text)
        self.assertIn("http://127.0.0.1:8080/player/42", text)
        self.assertTrue(len(markup.inline_keyboard) >= 2)

    def test_resolve_player_base_url(self) -> None:
        with patch.dict(os.environ, {"RAILWAY_PUBLIC_DOMAIN": "demo.up.railway.app"}, clear=True):
            self.assertEqual(music_bot._resolve_player_base_url(8080), "https://demo.up.railway.app")
        with patch.dict(os.environ, {"RENDER_EXTERNAL_URL": "https://demo.onrender.com/"}, clear=True):
            self.assertEqual(music_bot._resolve_player_base_url(10000), "https://demo.onrender.com")


class TestPlayerServer(unittest.IsolatedAsyncioTestCase):
    async def test_player_endpoints(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            queues: dict[int, ChatQueue] = defaultdict(ChatQueue)
            registry = TrackRegistry(Path(tmp))
            t1 = registry.register(TrackInfo("abc123", "Track One", "Singer", 120, "https://example.com/1"))
            t2 = registry.register(TrackInfo("def456", "Track Two", "Singer", 140, "https://example.com/2"))
            queues[77].add_or_play(t1)
            queues[77].add_or_play(t2)

            app = create_player_app(lambda cid: queues[cid], registry)
            async with TestClient(TestServer(app)) as client:
                health = await client.get("/health")
                self.assertEqual(health.status, 200)
                self.assertEqual((await health.json())["status"], "ok")

                page = await client.get("/player/77")
                self.assertEqual(page.status, 200)
                body = await page.text()
                self.assertIn("const chatId = 77", body)
                self.assertIn("telegram-web-app.js", body)
                self.assertIn("PulseWave", body)

                state_resp = await client.get("/api/state/77")
                self.assertEqual(state_resp.status, 200)
                state = await state_resp.json()
                self.assertEqual(state["now_playing"]["track_id"], "abc123")
                self.assertEqual(len(state["upcoming"]), 1)

                jump_resp = await client.post("/api/jump/77/0")
                self.assertEqual(jump_resp.status, 200)
                jumped = await jump_resp.json()
                self.assertEqual(jumped["now_playing"]["track_id"], "def456")

                next_resp = await client.post("/api/next/77")
                self.assertEqual(next_resp.status, 200)
                nxt = await next_resp.json()
                self.assertIsNone(nxt["now_playing"])


if __name__ == "__main__":
    unittest.main()
