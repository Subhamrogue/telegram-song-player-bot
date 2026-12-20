"""Comprehensive unit, security, recommendation, API, and concurrency tests."""

from __future__ import annotations

import asyncio
import hashlib
import hmac
import json
import os
import tempfile
import time
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, patch
from urllib.parse import urlencode

from aiohttp.test_utils import TestClient, TestServer

import bot as music_bot
from music_service import MusicService
from player_server import PlaybackController, create_player_app
from security import (
    SlidingWindowRateLimiter,
    create_stream_token,
    validate_public_url,
    verify_stream_token,
    verify_telegram_init_data,
)
from storage import MusicDatabase, TrackRecord

TEST_BOT_TOKEN = "123456789:TEST_BOT_TOKEN_FOR_UNIT_TESTS"


def build_signed_init_data(
    user_id: int,
    *,
    username: str = "tester",
    first_name: str = "Test",
    bot_token: str = TEST_BOT_TOKEN,
    auth_date: int | None = None,
) -> str:
    ts = auth_date if auth_date is not None else int(time.time())
    user_json = json.dumps({"id": user_id, "username": username, "first_name": first_name}, separators=(",", ":"))
    fields = {"auth_date": str(ts), "query_id": "AAEAAAE", "user": user_json}
    data_check = "\n".join(f"{k}={v}" for k, v in sorted(fields.items()))
    secret = hmac.new(b"WebAppData", bot_token.encode("utf-8"), hashlib.sha256).digest()
    sig = hmac.new(secret, data_check.encode("utf-8"), hashlib.sha256).hexdigest()
    fields["hash"] = sig
    return urlencode(fields)


def make_track(tid: str, title: str, artist: str = "Arijit Singh", duration: int = 220) -> TrackRecord:
    return TrackRecord(
        track_id=tid,
        title=title,
        artist=artist,
        album="Album",
        duration=duration,
        webpage_url=f"https://www.youtube.com/watch?v={tid.ljust(11, '0')[:11]}",
        thumbnail="https://i.ytimg.com/vi/dQw4w9WgXcQ/hqdefault.jpg",
    )


class TestSecurity(unittest.TestCase):
    def test_init_data_verification(self) -> None:
        raw = build_signed_init_data(1001, username="alice", first_name="Alice")
        verified = verify_telegram_init_data(raw, TEST_BOT_TOKEN)
        self.assertEqual(verified.user_id, 1001)
        self.assertEqual(verified.username, "alice")

        with self.assertRaises(ValueError):
            verify_telegram_init_data(raw + "tamper", TEST_BOT_TOKEN)

        expired = build_signed_init_data(1001, auth_date=int(time.time()) - 100000)
        with self.assertRaises(ValueError):
            verify_telegram_init_data(expired, TEST_BOT_TOKEN, max_age_seconds=3600)

    def test_stream_token_and_ssrf(self) -> None:
        tok = create_stream_token(42, "trk1", TEST_BOT_TOKEN, ttl_seconds=60)
        self.assertEqual(verify_stream_token(tok, "trk1", TEST_BOT_TOKEN), 42)
        with self.assertRaises(ValueError):
            verify_stream_token(tok, "other_track", TEST_BOT_TOKEN)

        for bad in ("http://127.0.0.1:8080", "http://localhost/x", "http://192.168.1.5/a", "file:///etc/passwd"):
            with self.assertRaises(ValueError):
                validate_public_url(bad)
        self.assertEqual(validate_public_url("https://www.youtube.com/watch?v=abcdefghijk"), "https://www.youtube.com/watch?v=abcdefghijk")

    def test_rate_limiter(self) -> None:
        rl = SlidingWindowRateLimiter(default_rpm=3, window_seconds=60)
        self.assertTrue(rl.allow(1, now=10.0))
        self.assertTrue(rl.allow(1, now=10.1))
        self.assertTrue(rl.allow(1, now=10.2))
        self.assertFalse(rl.allow(1, now=10.3))
        self.assertTrue(rl.allow(1, now=75.0))


class TestRecommendationAndCache(unittest.TestCase):
    def test_recommendation_filtering_and_diversity(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            svc = MusicService(Path(tmp), max_duration_sec=600)
            seed = make_track("seed1", "Tum Hi Ho (From Aashiqui 2)", "Arijit Singh", 260)
            candidates = [
                seed,  # duplicate id
                make_track("dup_t", "Tum Hi Ho [Lyrics]", "Arijit Singh", 255),  # normalized duplicate
                make_track("noise1", "Tum Hi Ho Interview Reaction", "Channel", 300),  # noise
                make_track("short1", "Teaser", "Arijit Singh", 20),  # too short
                make_track("r1", "Chahun Main Ya Naa", "Arijit Singh", 304),
                make_track("r2", "Agar Tum Saath Ho", "Arijit Singh", 341),
                make_track("r3", "Hamari Adhuri Kahani", "Arijit Singh", 390),
                make_track("r4", "Channa Mereya", "Pritam", 290),
                make_track("hist1", "Already Played", "Pritam", 210),
            ]
            recs = svc.rank_and_filter_candidates(
                candidates,
                seed_track=seed,
                exclude_ids={"hist1"},
                exclude_titles=set(),
                preferred_artists=["Pritam"],
                count=5,
            )
            titles = [r.title for r in recs]
            self.assertNotIn("Tum Hi Ho [Lyrics]", titles)
            self.assertNotIn("Tum Hi Ho Interview Reaction", titles)
            self.assertNotIn("Teaser", titles)
            self.assertNotIn("Already Played", titles)
            self.assertEqual(len(recs), 4)
            # Diversity check: Channa Mereya inserted before 3rd consecutive Arijit Singh track
            self.assertEqual(titles[2], "Channa Mereya")

    def test_lru_cache_eviction(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            d = Path(tmp)
            svc = MusicService(d, max_cache_bytes=1500)
            f1 = d / "old_high.m4a"
            f2 = d / "new_high.m4a"
            f1.write_bytes(b"a" * 1000)
            os.utime(f1, (1000, 1000))
            f2.write_bytes(b"b" * 1000)
            os.utime(f2, (2000, 2000))
            svc._evict_lru_cache()
            self.assertFalse(f1.exists())
            self.assertTrue(f2.exists())

    @patch("music_service._search_itunes_sync", return_value=[])
    @patch("music_service.yt_dlp.YoutubeDL")
    def test_no_cross_provider_substitution_on_youtube_block(self, mock_ydl_cls: MagicMock, _mock_it) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            d = Path(tmp)
            svc = MusicService(d, max_duration_sec=600)
            trk = make_track("yt_dQw4w9WgXcQ", "Tum Hi Ho", "Arijit Singh", 260)

            ydl = mock_ydl_cls.return_value.__enter__.return_value

            def _extract(target: str, download: bool = False):
                if "youtube.com" in target:
                    raise RuntimeError("Sign in to confirm you're not a bot")
                if target.startswith("scsearch"):
                    return {
                        "entries": [
                            {"id": "2", "title": "Tum Hi Ho (Slowed + Reverb)", "duration": 310, "webpage_url": "https://soundcloud.com/a/slow"},
                            {"id": "1", "title": "Tum Hi Ho - Arijit Singh", "duration": 260, "webpage_url": "https://soundcloud.com/a/orig"},
                        ]
                    }
                if target.startswith("https://soundcloud.com/a/full"):
                    return {"id": "full1", "duration": 240, "url": "https://cdn.sc/a/full.m4a"}
                return None

            ydl.extract_info.side_effect = _extract

            # Must refuse to play a SoundCloud file under a YouTube track's metadata
            with self.assertRaises(RuntimeError):
                svc._sync_download(trk, "high")

            # Diagnostic helper strictly picks exact original over slowed+reverb
            self.assertEqual(svc._pick_soundcloud_candidates(trk, max_results=2), ["https://soundcloud.com/a/orig"])

    @patch("music_service._search_archive_sync", return_value=[])
    @patch("music_service._search_hearthis_sync", return_value=[])
    @patch("music_service._search_audius_sync", return_value=[])
    @patch("music_service._lookup_canonical_metadata_sync", return_value=[])
    @patch("music_service.yt_dlp.YoutubeDL")
    def test_clean_song_queries_and_merged_search(self, mock_ydl_cls, _mock_it, _mock_au, _mock_ht, _mock_ia) -> None:
        from music_service import extract_clean_song_queries

        qs = extract_clean_song_queries(
            "Apna Bana Le - Full Audio | Bhediya | Varun Dhawan",
            "Zee Music Company",
        )
        self.assertEqual(qs[0], "Apna Bana Le")

        with tempfile.TemporaryDirectory() as tmp:
            svc = MusicService(Path(tmp))
            ydl = mock_ydl_cls.return_value.__enter__.return_value

            def _extract(target: str, download: bool = False):
                if target.startswith("scsearch"):
                    return {
                        "entries": [
                            {"id": "prev1", "title": "Preview Clip", "duration": 30, "webpage_url": "https://soundcloud.com/a/prev"},
                            {"id": "full1", "title": "Apna Bana Le", "duration": 240, "webpage_url": "https://soundcloud.com/a/full"},
                        ]
                    }
                if target.startswith("ytsearch"):
                    return {
                        "entries": [
                            {"id": "abcdefghijk", "title": "Apna Bana Le YT", "duration": 250, "webpage_url": "https://youtube.com/watch?v=abcdefghijk"},
                        ]
                    }
                if target.startswith("https://soundcloud.com/a/full"):
                    return {"id": "full1", "duration": 240, "url": "https://cdn.sc/a/full.m4a"}
                return None

            ydl.extract_info.side_effect = _extract
            results = svc._sync_search("Apna Bana Le", 5)
            urls = [r.webpage_url for r in results]
            self.assertNotIn("https://soundcloud.com/a/prev", urls)
            self.assertIn("https://soundcloud.com/a/full", urls)
            self.assertEqual(urls[0], "https://soundcloud.com/a/full")
            self.assertTrue(results[0].track_id.startswith("sc_"))


class TestProductionAppAndConcurrency(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.tmpdir = tempfile.TemporaryDirectory()
        self.root = Path(self.tmpdir.name)
        self.db = MusicDatabase(self.root / "test.db")
        await self.db.connect()
        self.music = MusicService(self.root / "downloads", max_duration_sec=600)
        self.controller = PlaybackController(self.db, self.music, TEST_BOT_TOKEN)
        self.limiter = SlidingWindowRateLimiter(default_rpm=500)
        self.app = create_player_app(
            db=self.db,
            music=self.music,
            controller=self.controller,
            bot_token=TEST_BOT_TOKEN,
            owner_ids={9999},
            rate_limiter=self.limiter,
        )
        self.client = TestClient(TestServer(self.app))
        await self.client.start_server()

    async def asyncTearDown(self) -> None:
        await self.client.close()
        await self.db.close()
        self.tmpdir.cleanup()

    async def test_multi_user_next_previous_and_owner_security(self) -> None:
        hdr_a = {"X-Telegram-Init-Data": build_signed_init_data(1001, username="alice")}
        hdr_b = {"X-Telegram-Init-Data": build_signed_init_data(2002, username="bob")}
        hdr_owner = {"X-Telegram-Init-Data": build_signed_init_data(9999, username="owner")}

        # Unauthenticated request must fail
        unauth = await self.client.get("/api/me/state")
        self.assertEqual(unauth.status, 401)

        t1 = make_track("trk1", "Tum Hi Ho", "Arijit Singh")
        t2 = make_track("trk2", "Chahun Main Ya Naa", "Arijit Singh")
        t3 = make_track("trk3", "Agar Tum Saath Ho", "Alka Yagnik")
        t_bob = make_track("trkb", "Blinding Lights", "The Weeknd")

        with patch.object(self.music, "recommend_tracks", AsyncMock(return_value=[t2, t3])), patch.object(
            self.music, "ensure_downloaded", AsyncMock(return_value=self.root / "dummy.m4a")
        ):
            r_play = await self.client.post("/api/me/play", headers=hdr_a, json={"track": t1.to_dict()})
            self.assertEqual(r_play.status, 200)
            s_a = await r_play.json()
            self.assertEqual(s_a["session"]["current_track"]["track_id"], "trk1")
            self.assertEqual(len(s_a["session"]["queue"]), 2)

            # User B has an isolated session
            r_bob = await self.client.post("/api/me/play", headers=hdr_b, json={"track": t_bob.to_dict()})
            self.assertEqual((await r_bob.json())["session"]["current_track"]["track_id"], "trkb")
            s_a_again = await (await self.client.get("/api/me/state", headers=hdr_a)).json()
            self.assertEqual(s_a_again["session"]["current_track"]["track_id"], "trk1")

            # Next plays t2, then Previous returns to t1 (exact history, not random), then Next returns to t2
            s_next = await (await self.client.post("/api/me/next", headers=hdr_a)).json()
            self.assertEqual(s_next["session"]["current_track"]["track_id"], "trk2")
            s_prev = await (await self.client.post("/api/me/previous", headers=hdr_a)).json()
            self.assertEqual(s_prev["session"]["current_track"]["track_id"], "trk1")
            s_fwd = await (await self.client.post("/api/me/next", headers=hdr_a)).json()
            self.assertEqual(s_fwd["session"]["current_track"]["track_id"], "trk2")

        # Favorites & Playlists
        fav_res = await (await self.client.post("/api/me/favorite", headers=hdr_a, json={"track": t1.to_dict()})).json()
        self.assertTrue(fav_res["is_favorite"])
        pl_res = await (await self.client.post("/api/me/playlists", headers=hdr_a, json={"name": "Night Drive"})).json()
        pl_id = pl_res["playlists"][0]["id"]
        await self.client.post(f"/api/me/playlists/{pl_id}/add", headers=hdr_a, json={"track": t1.to_dict()})

        # Signed stream endpoint serves cached file & rejects forged tokens
        cached_audio = self.root / "sample.m4a"
        cached_audio.write_bytes(b"RIFFDEMOAUDIO")
        with patch.object(self.music, "ensure_downloaded", AsyncMock(return_value=cached_audio)):
            stream_url = s_next["stream_url"]
            ok_stream = await self.client.get(stream_url)
            self.assertEqual(ok_stream.status, 200)
            bad_stream = await self.client.get("/stream/trk2?st=bad.123.sig")
            self.assertEqual(bad_stream.status, 401)

        # Owner dashboard rejects non-owner and allows owner
        self.assertEqual((await self.client.get("/api/owner/dashboard", headers=hdr_a)).status, 403)
        dash = await self.client.get("/api/owner/dashboard", headers=hdr_owner)
        self.assertEqual(dash.status, 200)
        dash_data = await dash.json()
        self.assertEqual(dash_data["total_users"], 3)
        self.assertGreaterEqual(dash_data["total_songs_played"], 3)

    async def test_concurrency_1_10_50_100_users(self) -> None:
        t1 = make_track("conc1", "Test Song", "Artist")
        await self.db.upsert_track(t1)

        async def _hit_user(uid: int) -> int:
            hdr = {"X-Telegram-Init-Data": build_signed_init_data(5000 + uid, username=f"u{uid}")}
            r1 = await self.client.get("/api/me/state", headers=hdr)
            return r1.status

        for batch_size in (1, 10, 50, 100):
            statuses = await asyncio.gather(*(_hit_user(i) for i in range(batch_size)))
            self.assertTrue(all(s == 200 for s in statuses), f"Batch {batch_size} failed: {statuses}")

    def test_resolve_player_base_url_helper(self) -> None:
        with patch.dict(os.environ, {"RAILWAY_PUBLIC_DOMAIN": "demo.up.railway.app"}, clear=True):
            self.assertEqual(music_bot._resolve_player_base_url(8080), "https://demo.up.railway.app")
        with patch.dict(os.environ, {"RENDER_EXTERNAL_URL": "https://demo.onrender.com/"}, clear=True):
            self.assertEqual(music_bot._resolve_player_base_url(10000), "https://demo.onrender.com")

    async def test_webhook_app_startup_and_health(self) -> None:
        from aiogram import Bot, Dispatcher
        from aiogram.webhook.aiohttp_server import SimpleRequestHandler, setup_application

        webhook_app = create_player_app(
            db=self.db,
            music=self.music,
            controller=self.controller,
            bot_token=TEST_BOT_TOKEN,
            owner_ids={9999},
            rate_limiter=self.limiter,
        )
        fake_bot = MagicMock(spec=Bot)
        fake_bot.set_my_commands = AsyncMock()
        fake_bot.set_chat_menu_button = AsyncMock()
        fake_bot.session = MagicMock()
        fake_bot.session.close = AsyncMock()

        dp = Dispatcher()

        async def _on_startup(bot: Bot) -> None:
            await music_bot._configure_bot_ui(bot)

        dp.startup.register(_on_startup)
        SimpleRequestHandler(dispatcher=dp, bot=fake_bot, secret_token="sec").register(webhook_app, path="/webhook")
        setup_application(webhook_app, dp, bot=fake_bot)

        async with TestClient(TestServer(webhook_app)) as cli:
            health = await cli.get("/health")
            self.assertEqual(health.status, 200)
            self.assertEqual((await health.json())["status"], "ok")
        fake_bot.set_my_commands.assert_awaited()

    async def test_owner_auth_logout_isolation_broadcast_and_playlist_remove(self) -> None:
        hdr_a = {"X-Telegram-Init-Data": build_signed_init_data(1001, username="alice")}
        hdr_owner = {"X-Telegram-Init-Data": build_signed_init_data(9999, username="owner")}

        # Public player state must not leak owner privileges or /owner links
        me_state = await (await self.client.get("/api/me/state", headers=hdr_owner)).json()
        self.assertNotIn("is_owner", me_state["user"])
        public_html = Path(__file__).resolve().parent.parent / "frontend" / "index.html"
        self.assertNotIn("/owner", public_html.read_text(encoding="utf-8"))

        # Playlist add & remove track
        t1 = make_track("pltrk1", "Kesariya", "Arijit Singh")
        pl = await (await self.client.post("/api/me/playlists", headers=hdr_a, json={"name": "Mix"})).json()
        pid = pl["playlists"][0]["id"]
        await self.client.post(f"/api/me/playlists/{pid}/add", headers=hdr_a, json={"track": t1.to_dict()})
        rem = await (await self.client.delete(f"/api/me/playlists/{pid}/tracks/pltrk1", headers=hdr_a)).json()
        self.assertEqual(len(rem["playlists"][0]["tracks"]), 0)

        # Owner auth -> session token works -> logout revokes token
        self.assertEqual((await self.client.post("/api/owner/auth", headers=hdr_a)).status, 403)
        auth_res = await self.client.post("/api/owner/auth", headers=hdr_owner)
        self.assertEqual(auth_res.status, 200)
        sess_tok = (await auth_res.json())["owner_session"]
        sess_hdr = {"X-Owner-Session": sess_tok}
        self.assertEqual((await self.client.get("/api/owner/dashboard", headers=sess_hdr)).status, 200)

        # Per-user rate limit & settings
        self.assertEqual(
            (await self.client.post("/api/owner/user-limit", headers=sess_hdr, json={"user_id": 1001, "rate_limit_rpm": 25})).status,
            200,
        )
        self.assertEqual(
            (await self.client.post("/api/owner/settings", headers=sess_hdr, json={"enable_soundcloud": False, "enable_recommendations": True})).status,
            200,
        )
        self.assertFalse(self.music.enable_soundcloud)

        # Logout revokes session token
        self.assertEqual((await self.client.post("/api/owner/logout", headers=sess_hdr)).status, 200)
        self.assertEqual((await self.client.get("/api/owner/dashboard", headers=sess_hdr)).status, 401)

    async def test_broadcast_and_send_to_chat_logging(self) -> None:
        hdr_a = {"X-Telegram-Init-Data": build_signed_init_data(1001, username="alice")}
        hdr_owner = {"X-Telegram-Init-Data": build_signed_init_data(9999, username="owner")}
        sent_calls: list[tuple[int, str]] = []

        async def _fake_send(uid: int, tid: str) -> None:
            sent_calls.append((uid, tid))

        async def _fake_bc(msg: str) -> tuple[int, int, int]:
            return (3, 2, 1)

        app2 = create_player_app(
            db=self.db,
            music=self.music,
            controller=self.controller,
            bot_token=TEST_BOT_TOKEN,
            owner_ids={9999},
            rate_limiter=self.limiter,
            send_audio_cb=_fake_send,
            broadcast_cb=_fake_bc,
            bot_username="Dudamusicbot",
        )
        async with TestClient(TestServer(app2)) as cli:
            res = await cli.post("/api/me/send/trk1", headers=hdr_a)
            self.assertEqual(res.status, 200)
            self.assertEqual(sent_calls, [(1001, "trk1")])

            bc = await cli.post("/api/owner/broadcast", headers=hdr_owner, json={"message": "Live mix update"})
            self.assertEqual(bc.status, 200)
            bc_json = await bc.json()
            self.assertEqual((bc_json["sent"], bc_json["delivered"], bc_json["failed"]), (3, 2, 1))

            dash = await (await cli.get("/api/owner/dashboard", headers=hdr_owner)).json()
            self.assertGreaterEqual(dash["total_songs_shared"], 1)
            self.assertEqual(dash["recent_broadcasts"][0]["delivered"], 2)
            self.assertIn("db_engine", dash["telemetry"])

    @patch("music_service._search_itunes_sync", return_value=[])
    def test_strict_soundcloud_fallback_rejects_mismatched_songs(self, _mock_it) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            svc = MusicService(Path(tmp), max_duration_sec=600)
            yt_track = TrackRecord(
                track_id="yt_-OYTPbOGWEU",
                title="Karta Hoon (Official MV) : Gurman | Saaheal | New Hindi Song 2026",
                artist="Kollabz",
                album="",
                duration=251,
                webpage_url="https://www.youtube.com/watch?v=-OYTPbOGWEU",
                thumbnail="",
            )
            fake_entries = [
                {"id": "1", "title": "Mat Pooch Mere Mehboob Sanam Tujhe Kitna Pyar Mein Karta Hoon", "uploader": "Shony Jutt", "duration": 499, "webpage_url": "https://soundcloud.com/x/mat-pooch"},
                {"id": "2", "title": "Fariyad main tujhse karta hoon-original", "uploader": "Musa Qureshi", "duration": 231, "webpage_url": "https://soundcloud.com/x/fariyad"},
                {"id": "3", "title": "Ride Karta Hoon", "uploader": "Rap'Ops", "duration": 172, "webpage_url": "https://soundcloud.com/x/ride"},
            ]
            with patch("music_service.yt_dlp.YoutubeDL") as mock_ydl_cls:
                ydl = mock_ydl_cls.return_value.__enter__.return_value
                ydl.extract_info.return_value = {"entries": fake_entries}
                # None of the unrelated songs should ever match under Karta Hoon - Gurman
                self.assertEqual(svc._pick_soundcloud_candidates(yt_track, max_results=3), [])

                # Exact song & plausible duration should still match cleanly
                valid_entries = fake_entries + [
                    {"id": "4", "title": "Karta Hoon - Gurman", "uploader": "Gurman Official", "duration": 250, "webpage_url": "https://soundcloud.com/x/karta-hoon-gurman"}
                ]
                ydl.extract_info.return_value = {"entries": valid_entries}
                self.assertEqual(
                    svc._pick_soundcloud_candidates(yt_track, max_results=3),
                    ["https://soundcloud.com/x/karta-hoon-gurman"],
                )

    def test_underscored_credit_heavy_canonical_match_and_no_preview_recs(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            svc = MusicService(Path(tmp), max_duration_sec=600)
            canon = [
                (
                    TrackRecord(
                        track_id="it_1602184669",
                        title="Srivalli",
                        artist="Javed Ali",
                        album="Pushpa the Rise Part - 01",
                        duration=30,
                        webpage_url="https://audio-ssl.itunes.apple.com/example.m4a",
                        thumbnail="",
                    ),
                    224,
                )
            ]
            sc_credit = TrackRecord(
                track_id="sc_1178453878",
                title="Pushpa__Srivalli_-_Lyrical__Hindi____Allu_Arjun%2C_Rashmika_Mandanna___Javed_Ali___DSP___Sukumar(128",
                artist="M.Usman",
                album="",
                duration=224,
                webpage_url="https://soundcloud.com/musman/srivalli",
                thumbnail="",
            )
            ok, _sc, reason = svc._verify_full_candidate(sc_credit, "Srivalli Pushpa", canon)
            self.assertTrue(ok, reason)

            # Recommendations must strictly exclude iTunes 30s previews
            recs = svc.rank_and_filter_candidates(
                [canon[0][0], sc_credit],
                seed_track=make_track("seed_x", "Saami Saami", "Sunidhi Chauhan", 220),
                exclude_ids=set(),
                exclude_titles=set(),
                preferred_artists=[],
                count=5,
            )
            self.assertEqual([r.track_id for r in recs], ["sc_1178453878"])

    async def test_revoked_owner_session_persists_across_app_restarts(self) -> None:
        hdr_owner = {"X-Telegram-Init-Data": build_signed_init_data(9999, username="owner")}
        auth_res = await self.client.post("/api/owner/auth", headers=hdr_owner)
        self.assertEqual(auth_res.status, 200)
        tok = (await auth_res.json())["owner_session"]
        self.assertEqual((await self.client.post("/api/owner/logout", headers={"X-Owner-Session": tok})).status, 200)

        # Simulate full server restart by instantiating a brand-new app against the same DB
        app_restarted = create_player_app(
            db=self.db,
            music=self.music,
            controller=self.controller,
            bot_token=TEST_BOT_TOKEN,
            owner_ids={9999},
            rate_limiter=SlidingWindowRateLimiter(default_rpm=500),
        )
        async with TestClient(TestServer(app_restarted)) as cli2:
            res = await cli2.get("/api/owner/dashboard", headers={"X-Owner-Session": tok})
            self.assertEqual(res.status, 401)

    def test_postgres_sql_translator_and_schema_guard(self) -> None:
        from storage import _to_pg_sql

        self.assertEqual(_to_pg_sql("SELECT * FROM users WHERE user_id = ? AND theme = ?"), "SELECT * FROM users WHERE user_id = $1 AND theme = $2")
        with self.assertRaises(ValueError):
            MusicDatabase("postgresql://user:pass@host/db", db_schema="bad;schema")

    def test_reject_wrong_song_same_artist_mashup_and_cmaf_stub(self) -> None:
        from music_service import _validate_audio_file

        with tempfile.TemporaryDirectory() as tmp:
            svc = MusicService(Path(tmp))
            so_high_canon = [
                (make_track("it_11", "So High", "Sidhu Moose Wala", 30), 213),
            ]
            sc_wrong = TrackRecord(
                track_id="sc_1280138911",
                title="So High - Sidhu Moose Wala",
                artist="Moose Wala Land",
                album="",
                duration=213,
                webpage_url="https://soundcloud.com/x/so-high",
                thumbnail="",
            )
            ok_295, _sc, _reason = svc._verify_full_candidate(sc_wrong, "295 Sidhu Moose Wala", so_high_canon)
            self.assertFalse(ok_295)

            kesariya_canon = [(make_track("it_22", "Kesariya", "Arijit Singh", 30), 268)]
            sc_mashup = TrackRecord(
                track_id="sc_1453609525",
                title="Kesariya X Ku Lo Sa | DJ Sam",
                artist="DJ Sam",
                album="",
                duration=225,
                webpage_url="https://soundcloud.com/x/kesariya-mashup",
                thumbnail="",
            )
            ok_mash, _sc2, _reason2 = svc._verify_full_candidate(sc_mashup, "Kesariya Arijit Singh", kesariya_canon)
            self.assertFalse(ok_mash)

            heeriye_canon = [(make_track("meta_h", "Heeriye", "Jasleen Royal & Arijit Singh", 194), 194)]
            sc_bilal = TrackRecord(
                track_id="sc_187297974",
                title="Heeriye - (Bilal Saeed) - (4songs.PK)",
                artist="hummaira",
                album="",
                duration=195,
                webpage_url="https://soundcloud.com/x/heeriye-bilal",
                thumbnail="",
            )
            ok_bilal, _sc3, _reason3 = svc._verify_full_candidate(sc_bilal, "Heeriye Jasleen Royal Arijit Singh", heeriye_canon)
            self.assertFalse(ok_bilal)

            # Substring modifiers without word boundaries must be rejected
            self.assertFalse(svc._verify_full_candidate(
                TrackRecord(track_id="sc_r1", title="Zara Zara Bahekta Hai SlowedReverb", artist="x", album="", duration=279, webpage_url="https://soundcloud.com/x/r1", thumbnail=""),
                "Zara Zara Bahekta Hai",
                [],
            )[0])
            self.assertFalse(svc._verify_full_candidate(
                TrackRecord(track_id="sc_r2", title="Anirudh - Song(DARMENЯEMIX)", artist="x", album="", duration=220, webpage_url="https://soundcloud.com/x/r2", thumbnail=""),
                "Song Anirudh",
                [],
            )[0])

            stub = Path(tmp) / "stub.m4a"
            stub.write_bytes(b"\x00\x00\x00\x18stypmsdh" + b"\x00" * 30000)
            with self.assertRaises(ValueError):
                _validate_audio_file(stub, 216)
            self.assertFalse(stub.exists())

    async def test_no_previews_no_external_and_tight_duration_full_match(self) -> None:
        from music_service import _infer_provider, enrich_track_dict

        with tempfile.TemporaryDirectory() as tmp:
            svc = MusicService(Path(tmp))
            butta_canon = [(make_track("meta_1", "Butta Bomma", "Armaan Malik & Thaman S", 198), 198)]
            au_butta = TrackRecord(
                track_id="au_bbMRb",
                title="Butta Bomma",
                artist="Telugu Lyrics",
                album="",
                duration=196,
                webpage_url="https://api.audius.co/v1/tracks/bbMRb/stream?app_name=MusicByRelax",
                thumbnail="",
            )
            ok_butta, _s, reason = svc._verify_full_candidate(au_butta, "Butta Bomma Armaan Malik", butta_canon)
            self.assertTrue(ok_butta, reason)
            meta_dict = enrich_track_dict(au_butta)
            self.assertEqual(meta_dict["playback_type"], "full")
            self.assertNotIn("external_url", meta_dict)
            self.assertEqual(_infer_provider("https://hearthis.app/a/b/listen/", "ht_123"), "hearthis")
            self.assertEqual(_infer_provider("https://archive.org/download/a/b.mp3", "ia_a"), "archive")

            # SoundCloud Go+ 30s snippet whose flat metadata claims 279s must fail _probe_sc_playable_sync
            go_track = TrackRecord(
                track_id="sc_1222030201",
                title="Arabic Kuthu",
                artist="Anirudh",
                album="",
                duration=279,
                webpage_url="https://soundcloud.com/anirudh/arabic-kuthu",
                thumbnail="",
            )
            with patch("music_service.yt_dlp.YoutubeDL") as mock_ydl:
                mock_ydl.return_value.__enter__.return_value.extract_info.return_value = {
                    "id": "1222030201",
                    "duration": 30,
                    "url": "https://cf-preview-media.sndcdn.com/preview.mp3",
                }
                self.assertFalse(svc._probe_sc_playable_sync(go_track))

        hdr_u = {"X-Telegram-Init-Data": build_signed_init_data(1001, username="alice")}
        bad_play = await self.client.post(
            "/api/me/play",
            headers=hdr_u,
            json={"track": {"track_id": "it_999", "title": "Old Preview", "artist": "X", "duration": 30, "webpage_url": "https://audio-ssl.itunes.apple.com/x.m4a"}},
        )
        self.assertEqual(bad_play.status, 400)

    async def test_youtube_api_fallback_and_iframe_mode(self) -> None:
        from music_service import _parse_iso8601_duration, enrich_track_dict
        import security

        self.assertEqual(_parse_iso8601_duration("PT3M45S"), 225)
        self.assertEqual(_parse_iso8601_duration("PT1H2M3S"), 3723)

        class _FakeResp:
            def __init__(self, payload: dict):
                self._raw = json.dumps(payload).encode("utf-8")

            def __enter__(self):
                return self

            def __exit__(self, *args):
                return False

            def read(self) -> bytes:
                return self._raw

        with tempfile.TemporaryDirectory() as tmp:
            svc = MusicService(Path(tmp), youtube_api_key="test_yt_key")
            svc.enable_soundcloud = False
            calls: list[str] = []

            def _fake_urlopen(req, timeout=8):
                u = req.full_url if hasattr(req, "full_url") else str(req)
                calls.append(u)
                if "youtube/v3/search" in u:
                    return _FakeResp({"items": [
                        {"id": {"videoId": "abc12345678"}},
                        {"id": {"videoId": "short999999"}},
                        {"id": {"videoId": "noembed9999"}},
                    ]})
                if "youtube/v3/videos" in u:
                    return _FakeResp({"items": [
                        {
                            "id": "abc12345678",
                            "snippet": {"title": "Karta Hoon", "channelTitle": "Gurman - Topic", "thumbnails": {"high": {"url": "https://i.ytimg.com/vi/abc12345678/hqdefault.jpg"}}},
                            "contentDetails": {"duration": "PT3M30S"},
                            "status": {"embeddable": True, "privacyStatus": "public"},
                        },
                        {
                            "id": "short999999",
                            "snippet": {"title": "Karta Hoon Short", "channelTitle": "Gurman"},
                            "contentDetails": {"duration": "PT25S"},
                            "status": {"embeddable": True, "privacyStatus": "public"},
                        },
                        {
                            "id": "noembed9999",
                            "snippet": {"title": "Karta Hoon Blocked", "channelTitle": "Gurman"},
                            "contentDetails": {"duration": "PT3M20S"},
                            "status": {"embeddable": False, "privacyStatus": "public"},
                        },
                    ]})
                raise RuntimeError(f"unexpected url: {u}")

            with (
                patch("music_service._lookup_canonical_metadata_sync", return_value=[]),
                patch("music_service._search_audius_sync", return_value=[]),
                patch("music_service._search_hearthis_sync", return_value=[]),
                patch("music_service._search_archive_sync", return_value=[]),
                patch("music_service.urllib.request.urlopen", side_effect=_fake_urlopen),
            ):
                res = await svc.search_tracks_detailed("Karta Hoon Gurman", limit=6)
                self.assertEqual(len(res["results"]), 1)
                trk = res["results"][0]
                self.assertEqual(trk.track_id, "yt_abc12345678")
                self.assertEqual(trk.artist, "Gurman")
                self.assertEqual(trk.duration, 210)
                enriched = enrich_track_dict(trk)
                self.assertEqual(enriched["playback_mode"], "youtube_iframe")
                self.assertEqual(enriched["youtube_id"], "abc12345678")
                self.assertEqual(enriched["source_badge"], "YouTube Player")
                before = len(calls)
                _res2 = svc._search_youtube_api_sync("Karta Hoon Gurman", limit=6)
                self.assertEqual(len(_res2), 1)
                self.assertEqual(len(calls), before)

        hdr_u = {"X-Telegram-Init-Data": build_signed_init_data(1001, username="alice")}
        with patch.object(self.music, "has_youtube_cookies", return_value=False):
            yt_play = await self.client.post(
                "/api/me/play",
                headers=hdr_u,
                json={"track": {"track_id": "yt_abc12345678", "title": "Karta Hoon", "artist": "Gurman", "duration": 210, "webpage_url": "https://www.youtube.com/watch?v=abc12345678"}},
            )
            self.assertEqual(yt_play.status, 200)
            pdata = await yt_play.json()
            self.assertEqual(pdata["stream_url"], "")
            self.assertEqual(pdata["session"]["current_track"]["playback_mode"], "youtube_iframe")
            self.assertEqual(pdata["session"]["current_track"]["youtube_id"], "abc12345678")

            st_tok = security.create_stream_token(1001, "yt_abc12345678", TEST_BOT_TOKEN, "")
            bad_stream = await self.client.get(f"/stream/yt_abc12345678?st={st_tok}&q=high")
            self.assertEqual(bad_stream.status, 400)

    async def test_pwa_session_security_assets_and_lyrics(self) -> None:
        hdr_owner = {"X-Telegram-Init-Data": build_signed_init_data(9999, username="owner")}
        pwa_res = await self.client.post("/api/me/pwa-link", headers=hdr_owner)
        self.assertEqual(pwa_res.status, 200)
        tok = (await pwa_res.json())["token"]

        # PWA token works for public player endpoints
        hdr_pwa = {"X-App-Session": tok}
        st_ok = await self.client.get("/api/me/state", headers=hdr_pwa)
        self.assertEqual(st_ok.status, 200)

        # PWA token MUST NEVER grant Owner Console access or mint another PWA token
        self.assertEqual((await self.client.get("/api/owner/dashboard", headers=hdr_pwa)).status, 401)
        self.assertEqual((await self.client.post("/api/me/pwa-link", headers=hdr_pwa)).status, 401)

        # Tampered token rejected
        self.assertEqual((await self.client.get("/api/me/state", headers={"X-App-Session": tok[:-2] + "xx"})).status, 401)

        # PWA assets served cleanly
        self.assertEqual((await self.client.get("/manifest.json")).status, 200)
        self.assertEqual((await self.client.get("/sw.js")).status, 200)
        self.assertEqual((await self.client.get("/icon.svg")).status, 200)

        # Lyrics proxy & cache
        class _FakeResp:
            def __init__(self, payload: dict):
                self._raw = json.dumps(payload).encode("utf-8")

            def __enter__(self):
                return self

            def __exit__(self, *args):
                return False

            def read(self) -> bytes:
                return self._raw

        with patch(
            "player_server.urllib.request.urlopen",
            return_value=_FakeResp({"syncedLyrics": "[00:01.00] Hello world", "plainLyrics": "Hello world"}),
        ) as mock_open:
            r1 = await self.client.get("/api/me/lyrics?title=TestSong&artist=Artist&duration=180", headers=hdr_pwa)
            self.assertEqual(r1.status, 200)
            d1 = await r1.json()
            self.assertTrue(d1["found"])
            self.assertIn("Hello world", d1["synced"])
            r2 = await self.client.get("/api/me/lyrics?title=TestSong&artist=Artist&duration=180", headers=hdr_pwa)
            self.assertEqual(r2.status, 200)
            self.assertEqual(mock_open.call_count, 1)

    async def test_jamendo_api_search_enrichment_and_cache(self) -> None:
        from music_service import _infer_provider, enrich_track_dict

        class _FakeResp:
            def __init__(self, payload: dict):
                self._raw = json.dumps(payload).encode("utf-8")

            def __enter__(self):
                return self

            def __exit__(self, *args):
                return False

            def read(self) -> bytes:
                return self._raw

        with tempfile.TemporaryDirectory() as tmp:
            svc = MusicService(Path(tmp), jamendo_client_id="demo_jm_id")
            svc.enable_soundcloud = False
            calls: list[str] = []

            def _fake_urlopen(req, timeout=8):
                u = req.full_url if hasattr(req, "full_url") else str(req)
                calls.append(u)
                return _FakeResp({"results": [
                    {
                        "id": "123456",
                        "name": "Acoustic Breeze",
                        "duration": 165,
                        "artist_name": "Sample Artist",
                        "album_name": "Indie Album",
                        "image": "https://usercontent.jamendo.com/albums/123/images/270.jpg",
                        "audio": "https://prod-1.storage.jamendo.com/?trackid=123456&format=mp32",
                    },
                    {
                        "id": "999",
                        "name": "Tiny Clip",
                        "duration": 20,
                        "artist_name": "Sample Artist",
                        "audio": "https://prod-1.storage.jamendo.com/?trackid=999&format=mp32",
                    },
                ]})

            with (
                patch("music_service._lookup_canonical_metadata_sync", return_value=[]),
                patch("music_service._search_audius_sync", return_value=[]),
                patch("music_service._search_hearthis_sync", return_value=[]),
                patch("music_service._search_archive_sync", return_value=[]),
                patch("music_service.urllib.request.urlopen", side_effect=_fake_urlopen),
            ):
                res = await svc.search_tracks_detailed("Acoustic Breeze", limit=5)
                self.assertEqual(len(res["results"]), 1)
                trk = res["results"][0]
                self.assertEqual(trk.track_id, "jm_123456")
                self.assertEqual(_infer_provider(trk.webpage_url, trk.track_id), "jamendo")
                meta = enrich_track_dict(trk)
                self.assertEqual(meta["playback_mode"], "audio")
                self.assertTrue(meta["supports_background"])
                self.assertEqual(meta["source_badge"], "Audio • Jamendo")
                before = len(calls)
                _res2 = svc._search_jamendo_sync("Acoustic Breeze", limit=5)
                self.assertEqual(len(_res2), 1)
                self.assertEqual(len(calls), before)


if __name__ == "__main__":
    unittest.main()
