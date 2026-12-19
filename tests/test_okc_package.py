"""★ OKCREAL (Dec 19, 2026) — Rover Autonomy API & Reliability Package: token expiry, parking, RTM-down control,
camera health, ALL STOP, missions."""
import asyncio
import os
import time
import unittest
from unittest.mock import AsyncMock, MagicMock, patch

import cv2
import numpy as np
from fastapi import HTTPException

import main
import okc_autonomy
from browser_service import TOKEN_FAILURE_RE, ParkedError


def _jpeg(img):
    ok, buf = cv2.imencode(".jpg", img)
    return bytes(buf)


class FakeRequest:
    def __init__(self, body):
        self._b = body

    async def json(self):
        return self._b


class FrameHealthTest(unittest.TestCase):
    def test_black_dark_live(self):
        black = _jpeg(np.zeros((360, 640, 3), np.uint8))
        rng = np.random.default_rng(1)
        dark = _jpeg(np.clip(rng.normal(15, 6, (360, 640, 3)), 0, 255).astype(np.uint8))
        live = _jpeg(np.clip(rng.normal(120, 40, (360, 640, 3)), 0, 255).astype(np.uint8))
        self.assertEqual(okc_autonomy.classify(okc_autonomy.frame_stats(black)), "black")
        self.assertEqual(okc_autonomy.classify(okc_autonomy.frame_stats(dark)), "dark")
        self.assertEqual(okc_autonomy.classify(okc_autonomy.frame_stats(live)), "live")
        self.assertEqual(okc_autonomy.classify(None), "missing")

    def test_shrink_keeps_snapshots_small(self):
        rng = np.random.default_rng(2)
        big = _jpeg(np.clip(rng.normal(120, 40, (576, 1024, 3)), 0, 255).astype(np.uint8))
        small = okc_autonomy.shrink(big, 480, 60)
        self.assertLess(len(small), len(big))
        self.assertEqual(cv2.imdecode(np.frombuffer(small, np.uint8), 1).shape[1], 480)

    def test_person_in_path_only_when_close_and_central(self):
        self.assertIsNone(okc_autonomy.person_in_path([{"x": 0.0, "y": 0.1, "w": 0.1, "h": 0.6, "score": 1}]))   # off to the side
        self.assertIsNone(okc_autonomy.person_in_path([{"x": 0.45, "y": 0.4, "w": 0.05, "h": 0.1, "score": 1}]))  # far
        self.assertIsNotNone(okc_autonomy.person_in_path([{"x": 0.4, "y": 0.1, "w": 0.2, "h": 0.5, "score": 1}]))


class TokenExpiryTest(unittest.IsolatedAsyncioTestCase):
    async def asyncTearDown(self):
        main.auth_response_data = {}
        main.auth_fetched_at = 0.0

    def test_token_failure_patterns(self):
        for t in ("AgoraRTM client login failure RtmTimeoutError: Error Code 9", "Error Code 6", "token expired", "invalid token"):
            self.assertTrue(TOKEN_FAILURE_RE.search(t), t)
        self.assertFalse(TOKEN_FAILURE_RE.search("Page.goto: net::ERR_CONNECTION_REFUSED"))

    async def test_stale_tokens_refetched(self):
        main.auth_response_data = {"RTM_TOKEN": "old"}
        main.auth_fetched_at = time.time() - main.SDK_TOKEN_MAX_AGE_S - 5
        self.assertTrue(main.auth_is_stale())
        fresh = {"CHANNEL_NAME": "c", "RTC_TOKEN": "r", "RTM_TOKEN": "new", "USERID": "u", "APP_ID": "a", "BOT_UID": "b"}
        env = {"SDK_API_TOKEN": "x", "BOT_SLUG": "volt-radon-lima"}
        with patch.dict(os.environ, env), patch.object(main, "retrieve_tokens", AsyncMock(return_value=fresh)), patch.object(main, "get_env_tokens", return_value=None):
            os.environ.pop("MISSION_SLUG", None)
            out = await main.auth_common()
        self.assertEqual(out["RTM_TOKEN"], "new")
        self.assertFalse(main.auth_is_stale())
        self.assertEqual(main.auth_last_clear["reason"].split(" ")[0], "tokens")

    async def test_fresh_tokens_kept(self):
        main.auth_response_data = {"RTM_TOKEN": "keep"}
        main.auth_fetched_at = time.time()
        with patch.object(main, "retrieve_tokens", AsyncMock()) as rt:
            out = await main.auth_common()
        rt.assert_not_awaited()
        self.assertEqual(out["RTM_TOKEN"], "keep")

    def test_launch_failure_callback_is_clear_auth(self):
        self.assertIs(main.browser_service.on_auth_failure, main.clear_auth)


class ParkedTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        main.auth_response_data = {"BOT_UID": "bot"}
        main.auth_fetched_at = time.time()
        main.browser_service.parked = True

    async def asyncTearDown(self):
        main.browser_service.parked = False
        main.auth_response_data = {}
        main.cancel_control_watchdog()

    async def test_parked_read_never_launches(self):
        with patch.object(main.browser_service, "_launch", AsyncMock()) as launch:
            with self.assertRaises(ParkedError):
                await main.browser_service.ensure_page()
        launch.assert_not_awaited()

    async def test_parked_stop_is_answered_without_a_session(self):
        out = await main.control(FakeRequest({"command": {"linear": 0, "angular": 0}}))
        self.assertTrue(out["parked"])
        self.assertFalse(out["delivered"])

    async def test_parked_drive_wakes_but_is_not_replayed(self):
        with patch.object(main._okc, "wake_in_background") as wk, patch.object(main, "_dispatch_browser_control", AsyncMock()) as disp:
            with self.assertRaises(HTTPException) as ctx:
                await main.control(FakeRequest({"command": {"linear": 0.2, "angular": 0}}))
        self.assertEqual(ctx.exception.status_code, 503)
        wk.assert_called_once()
        disp.assert_not_awaited()


class RtmDownControlTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        main.auth_response_data = {"BOT_UID": "bot"}
        main.auth_fetched_at = time.time()

    async def asyncTearDown(self):
        main.auth_response_data = {}
        main.cancel_control_watchdog()

    async def test_rtm_not_connected_is_reported_and_rejoined(self):
        err = RuntimeError("Page.evaluate: Error: RTM client is not connected\n at dispatchToRover (basicRtm.js:103)")
        with patch.object(main, "_dispatch_browser_control", AsyncMock(side_effect=err)), \
             patch.object(main._okc, "rtm_kick") as kick, \
             patch.object(main.browser_service, "send_message_confirmed", AsyncMock(return_value=True)), \
             patch.object(type(main.browser_service), "is_ready", new_callable=lambda: property(lambda self: True)):
            with self.assertRaises(HTTPException) as ctx:
                await main.control(FakeRequest({"command": {"linear": 0.2, "angular": 0}}))
            self.assertEqual(ctx.exception.status_code, 503)
            self.assertIn("NOT delivered", ctx.exception.detail)
            kick.assert_called()
            with self.assertRaises(HTTPException) as ctx2:
                await main.control(FakeRequest({"command": {"linear": 0, "angular": 0}}))
            self.assertIn("re-sent", ctx2.exception.detail)

    async def test_api_drive_refused_when_blind(self):
        with patch.object(main._okc, "blind_reason", AsyncMock(return_value="the front camera is black - the rover never drives blind")), \
             patch.object(main, "_dispatch_browser_control", AsyncMock()) as disp, \
             patch.object(type(main.browser_service), "is_ready", new_callable=lambda: property(lambda self: True)):
            with self.assertRaises(HTTPException) as ctx:
                await main.control(FakeRequest({"command": {"linear": 0.2, "angular": 0}, "source": "api"}))
        self.assertEqual(ctx.exception.status_code, 409)
        disp.assert_not_awaited()


class AllStopTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        main.auth_response_data = {"BOT_UID": "bot"}
        main.auth_fetched_at = time.time()

    async def asyncTearDown(self):
        main.auth_response_data = {}
        main.cancel_control_watchdog()

    async def test_all_stop_cancels_mission_and_confirms(self):
        okc = main._okc
        mi = {"id": "m_test", "type": "room_sweep", "state": "running", "steps": [], "snapshots": [], "findings": {}}
        okc.missions["m_test"] = mi; okc.active_id = "m_test"
        okc._mission_task = asyncio.create_task(asyncio.sleep(30))
        with patch.object(main.browser_service, "send_message_confirmed", AsyncMock(return_value=True)) as conf, \
             patch.object(type(main.browser_service), "is_ready", new_callable=lambda: property(lambda self: True)):
            out = await okc.halt_all("test")
        self.assertTrue(out["confirmed"])
        self.assertIn("mission", out["cancelled"])
        conf.assert_awaited()
        await asyncio.sleep(0)
        self.assertTrue(okc._mission_task.cancelled())

    async def test_all_stop_when_parked(self):
        with patch.object(main.browser_service, "parked", True):
            out = await main._okc.halt_all("test")
        self.assertIsNone(out["confirmed"])
        self.assertIn("parked", out["note"])


class MissionApiTest(unittest.IsolatedAsyncioTestCase):
    async def test_bad_type(self):
        with self.assertRaises(HTTPException) as ctx:
            await main._okc.start_mission({"type": "dance"})
        self.assertEqual(ctx.exception.status_code, 400)

    async def test_mission_runs_blocked_when_session_wont_open_and_reports_steps(self):
        okc = main._okc
        okc.active_id = None
        with patch.object(main.browser_service, "warmup", AsyncMock(return_value=False)):
            mi = await okc.start_mission({"type": "deadbolt_inspection", "caller": "grok-bot"})
            await asyncio.sleep(0.1)
        full = okc.missions[mi["id"]]
        self.assertEqual(full["state"], "blocked")
        self.assertEqual(full["steps"][0]["name"], "wake")
        self.assertEqual(full["steps"][-1]["state"], "blocked")
        self.assertNotIn("jpeg_base64", str(okc._public(full)))


if __name__ == "__main__":
    unittest.main()
