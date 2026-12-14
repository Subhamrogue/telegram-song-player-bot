"""Tests for music_service queue and mocked yt-dlp search/download."""

import tempfile
import unittest
from pathlib import Path
from unittest.mock import MagicMock, patch

import bot as music_bot
from music_service import ChatQueue, TrackInfo, download_audio, search_tracks


class TestMusicService(unittest.TestCase):
    def test_chat_queue_lifecycle(self) -> None:
        q = ChatQueue()
        t1 = TrackInfo("Song One", "Artist A", 180, "https://example.com/1")
        t2 = TrackInfo("Song Two", "Artist B", 210, "https://example.com/2")
        self.assertEqual(q.enqueue(t1), 1)
        self.assertEqual(q.enqueue(t2), 2)

        self.assertEqual(q.pop_next(), t1)
        self.assertTrue(q.is_active)
        self.assertEqual(q.now_playing, t1)

        self.assertEqual(q.clear(), 1)
        self.assertIsNone(q.pop_next())
        self.assertFalse(q.is_active)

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

    def test_format_queue_helper(self) -> None:
        music_bot.QUEUES[42] = ChatQueue()
        self.assertIn("Queue is empty", music_bot._format_queue(42))


if __name__ == "__main__":
    unittest.main()
