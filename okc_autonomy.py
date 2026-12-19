"""
★ OKCREAL Rover Autonomy & Reliability (Dec 19, 2026 — Cap's "Rover Autonomy API & Reliability Package").

Everything here rides the SDK's existing control path (the dispatch lock, the dead-man watchdog, the confirmed stop) — it
adds no second way to move the motors.

  · RTM monitor (package 4B): watches the page's RTM state every few seconds; a link that stays down is rejoined with fresh
    tokens (clear_auth → page reset → warm-up), rate-limited with backoff so a powered-off rover cannot cause a Chrome launch
    storm (the Oct 19 RV2g thread exhaustion).
  · Camera health (package 4B / 2): per camera live | dark | black | stale | missing | standby | offline from the real frame
    (mean / spread of the pixels and the frame's capture age). Black or missing frames → re-subscribe the video tracks in
    place; still bad → full rejoin.
  · ALL STOP (package 5): POST /okc/stop cancels any mission, self-dock and return, then sends the stop through the confirmed
    path and answers with the rover's own receipt.
  · Safety guard (package 5): API and mission drives never go out blind (front camera must be live; reverse needs the rear),
    never toward a person detected close in the path, and a drive whose wheels do not turn is treated as contact and stopped.
    The rover has no depth sensor: person detection (OpenCV HOG, presence only — nobody is identified) plus stall detection at
    the 0.21 speed cap, in short pulses with a look between, lowers the risk. It is not a guarantee.
  · Missions (package 3): return_to_dock, goto_waypoint (teach-and-repeat routes from HOME), room_sweep (occupant presence),
    photograph_workers, deadbolt_inspection. One at a time, interruptible, step-by-step status with snapshots.
"""
import asyncio
import base64
import contextlib
import logging
import math
import os
import re
import time
import uuid
from typing import Optional

import cv2
import numpy as np
from fastapi import HTTPException, Request
from fastapi.responses import JSONResponse

logger = logging.getLogger("okc_autonomy")


def _envf(name, default):
    try:
        return float(os.getenv(name, str(default)))
    except ValueError:
        return float(default)


CFG = {
    "rtm_every_s": _envf("RTM_MONITOR_EVERY_S", 3),
    "rtm_recover_after_s": _envf("RTM_RECOVER_AFTER_S", 6),
    "rtm_min_gap_s": _envf("RTM_RECOVER_MIN_GAP_S", 45),
    "rtm_max_gap_s": _envf("RTM_RECOVER_MAX_GAP_S", 600),
    "cam_every_s": _envf("CAM_MONITOR_EVERY_S", 15),
    "cam_stale_s": _envf("CAM_STALE_S", 3),
    "cam_resub_after_s": _envf("CAM_RECOVER_AFTER_S", 20),
    "cam_rejoin_after_s": _envf("CAM_REJOIN_AFTER_S", 50),
    "black_mean": _envf("CAM_BLACK_MEAN", 6),     # a dead Agora track decodes to flat 0-4 luminance
    "black_std": _envf("CAM_BLACK_STD", 2.5),
    "dark_mean": _envf("CAM_DARK_MEAN", 28),      # live but too dark to drive on (noise std is still > black_std)
    "mission_speed": _envf("MISSION_SPEED", 0.18),
    "mission_turn": _envf("MISSION_TURN", 0.5),
    "pulse_s": _envf("MISSION_PULSE_S", 0.6),
    "person_near_h": _envf("MISSION_PERSON_NEAR_H", 0.28),   # a person box this tall (fraction of the frame) is close
    "person_wait_s": _envf("MISSION_PERSON_WAIT_S", 20),
    "mission_timeout_s": _envf("MISSION_TIMEOUT_S", 600),
    "at_route_m": _envf("MISSION_AT_ROUTE_M", 1.0),
}
STATUS_OK = ("live",)


def _b64(jpeg: bytes) -> str:
    return base64.b64encode(jpeg).decode("ascii")


def frame_stats(jpeg: bytes) -> Optional[dict]:
    """Mean, spread and sharpness of a frame (small grey copy — cheap)."""
    try:
        img = cv2.imdecode(np.frombuffer(jpeg, dtype=np.uint8), cv2.IMREAD_GRAYSCALE)
        if img is None or img.size == 0:
            return None
        h, w = img.shape[:2]
        sm = cv2.resize(img, (160, max(1, int(h * 160.0 / w))), interpolation=cv2.INTER_AREA)
        return {"w": int(w), "h": int(h), "mean": round(float(sm.mean()), 1), "std": round(float(sm.std()), 1),
                "sharpness": round(float(cv2.Laplacian(img, cv2.CV_64F).var()), 1)}
    except Exception:
        return None


def shrink(jpeg: bytes, width: int = 480, quality: int = 60) -> Optional[bytes]:
    try:
        img = cv2.imdecode(np.frombuffer(jpeg, dtype=np.uint8), cv2.IMREAD_COLOR)
        h, w = img.shape[:2]
        if w > width:
            img = cv2.resize(img, (width, int(h * width / w)), interpolation=cv2.INTER_AREA)
        ok, buf = cv2.imencode(".jpg", img, [cv2.IMWRITE_JPEG_QUALITY, int(quality)])
        return bytes(buf) if ok else None
    except Exception:
        return None


def classify(stats: Optional[dict]) -> str:
    if not stats:
        return "missing"
    if stats["mean"] <= CFG["black_mean"] and stats["std"] <= CFG["black_std"]:
        return "black"
    if stats["mean"] <= CFG["dark_mean"]:
        return "dark"
    return "live"


_HOG = None


def _hog():
    global _HOG
    if _HOG is None:
        _HOG = cv2.HOGDescriptor()
        _HOG.setSVMDetector(cv2.HOGDescriptor_getDefaultPeopleDetector())
    return _HOG


def detect_people(jpeg: bytes) -> list:
    """Presence only: boxes as fractions of the frame, no identity. (OpenCV's stock HOG people detector.)"""
    try:
        img = cv2.imdecode(np.frombuffer(jpeg, dtype=np.uint8), cv2.IMREAD_COLOR)
        if img is None:
            return []
        h, w = img.shape[:2]
        scale = 480.0 / w if w > 480 else 1.0
        sm = cv2.resize(img, (int(w * scale), int(h * scale))) if scale != 1.0 else img
        rects, weights = _hog().detectMultiScale(sm, winStride=(8, 8), padding=(8, 8), scale=1.05)
        out = []
        sh, sw = sm.shape[:2]
        for (x, y, bw, bh), wt in zip(rects, np.array(weights).reshape(-1)):
            if float(wt) < 0.5:
                continue
            out.append({"x": round(x / sw, 3), "y": round(y / sh, 3), "w": round(bw / sw, 3), "h": round(bh / sh, 3), "score": round(float(wt), 2)})
        return out
    except Exception as e:
        logger.warning("person detection failed: %s", e)
        return []


def person_in_path(people: list) -> Optional[dict]:
    for p in people:
        cx = p["x"] + p["w"] / 2.0
        if 0.2 <= cx <= 0.8 and p["h"] >= CFG["person_near_h"]:
            return p
    return None


class MissionCancelled(Exception):
    pass


class MissionBlocked(Exception):
    pass


class Okc:
    def __init__(self, app, m):
        self.app = app
        self.m = m   # the main module (browser_service, _dock_*, _odo, feed_broadcasters, …), read at call time
        # RTM
        self.rtm_state = "unknown"
        self.rtm_down_since = None
        self.rtm_offline_since = None
        self.rtm_recoveries = 0
        self.rtm_failures_in_row = 0
        self.rtm_last_recovery = None
        self._rtm_task = None
        self._rtm_last_try = 0.0
        self._rtm_lock = asyncio.Lock()
        # cameras
        self.cam = {v: {"status": "unknown", "checked_at": None} for v in ("front", "rear")}
        self._cam_bad_since = {"front": None, "rear": None}
        self._cam_resubbed = {"front": False, "rear": False}
        self._rear_seen = False
        self.cam_recoveries = []
        # missions
        self.missions = {}
        self.mission_order = []
        self.active_id = None
        self._mission_task = None
        self._guard_stop = None
        self.waypoints = {}
        self.last_stop = None

    # ── status ────────────────────────────────────────────────────────────────────────────────────────────────
    def status_extra(self) -> dict:
        a = self.missions.get(self.active_id) if self.active_id else None
        return {
            "rtm_state": self.rtm_state,
            "rtm_down_for_s": round(time.time() - self.rtm_down_since, 1) if self.rtm_down_since else None,
            "rtm_recoveries": self.rtm_recoveries,
            "rtm_last_recovery": self.rtm_last_recovery,
            "camera_status": {v: dict(self.cam[v]) for v in self.cam},
            "mission_active": bool(a and a["state"] in ("queued", "running")),
            "mission": ({"id": a["id"], "type": a["type"], "state": a["state"], "step": (a["steps"][-1]["name"] if a["steps"] else None)} if a else None),
            "waypoints": sorted(self.waypoints.keys()),
            "last_stop": self.last_stop,
        }

    # ── RTM ───────────────────────────────────────────────────────────────────────────────────────────────────
    def _gap(self):
        return min(CFG["rtm_max_gap_s"], CFG["rtm_min_gap_s"] * (2 ** min(self.rtm_failures_in_row, 4)))

    def rtm_kick(self, reason: str, force: bool = False) -> bool:
        bs = self.m.browser_service
        if bs.parked:
            return False
        if self._rtm_task and not self._rtm_task.done():
            return True
        if not force and time.time() - self._rtm_last_try < self._gap():
            return False
        self._rtm_last_try = time.time()
        self._rtm_task = asyncio.create_task(self._recover(reason))
        return True

    def wake_in_background(self, reason: str):
        bs = self.m.browser_service
        bs.parked = False
        if self._rtm_task and not self._rtm_task.done():
            return
        self._rtm_last_try = time.time()
        self._rtm_task = asyncio.create_task(self._wake(reason))

    async def _wake(self, reason):
        logger.info("waking the rover (%s)", reason)
        if self.m.auth_is_stale():
            self.m.clear_auth("stale tokens before wake")
        with contextlib.suppress(Exception):
            await self.m.browser_service.warmup(max_attempts=3)

    async def _recover(self, reason: str):
        m = self.m
        bs = m.browser_service
        async with self._rtm_lock:
            if bs.parked:
                return
            self.rtm_state = "recovering"
            t0 = time.time()
            logger.warning("RTM recovery: %s — rejoining with fresh tokens", reason)
            ok = False
            try:
                m.clear_auth("rtm recovery: " + reason[:80])
                await bs.reset()
                ok = await bs.warmup(max_attempts=2)
                if ok:
                    h = await bs.rtm_health()
                    ok = bool(h and h.get("ready"))
            except Exception as e:
                logger.warning("RTM recovery failed: %s", e)
            self.rtm_recoveries += 1
            self.rtm_failures_in_row = 0 if ok else self.rtm_failures_in_row + 1
            self.rtm_last_recovery = {"at": round(t0, 1), "reason": reason[:120], "ok": ok, "took_s": round(time.time() - t0, 1),
                                      "next_try_in_s": None if ok else round(self._gap())}
            self.rtm_state = "connected" if ok else "down"
            if ok:
                self.rtm_down_since = None
                self.rtm_offline_since = None
                # whatever the rover was last told, it is told to stop on the fresh link (a drive is never replayed)
                with contextlib.suppress(Exception):
                    m._ensure_confirmed_stop(0)
                logger.info("RTM recovered in %.1fs", time.time() - t0)

    async def _rtm_monitor(self):
        m = self.m
        while True:
            try:
                bs = m.browser_service
                now = time.time()
                if bs.parked:
                    self.rtm_state = "parked"; self.rtm_down_since = None; self.rtm_offline_since = None
                elif self._rtm_task and not self._rtm_task.done():
                    self.rtm_state = "recovering"
                elif not bs.is_ready:
                    # no page open: nothing to recover. The next real request (console, API drive, mission) opens one - never the
                    # monitor, or an idle / powered-off rover would be relaunched on a timer (the wake cycling package 4C removes).
                    self.rtm_state = "joining" if bs.launching else "offline"
                    self.rtm_down_since = None
                else:
                    self.rtm_offline_since = None
                    h = await bs.rtm_health()
                    if h and h.get("ready"):
                        self.rtm_state = "connected"; self.rtm_down_since = None
                    else:
                        self.rtm_state = "down"
                        self.rtm_down_since = self.rtm_down_since or now
                        if now - self.rtm_down_since >= CFG["rtm_recover_after_s"]:
                            why = (h or {}).get("state") or "no RTM health"
                            if (h or {}).get("login_error"):
                                why += " · " + str(h["login_error"])[:60]
                            self.rtm_kick("RTM %s for %ds" % (why, int(now - self.rtm_down_since)))
            except asyncio.CancelledError:
                raise
            except Exception as e:
                logger.warning("RTM monitor: %s", e)
            await asyncio.sleep(CFG["rtm_every_s"])

    # ── cameras ───────────────────────────────────────────────────────────────────────────────────────────────
    async def grab(self, view: str, max_age: float = 1.0, timeout: float = 3.0, width: int = 0):
        """(jpeg, captured_at) of a FRESH frame, or (None, error text). Never launches a parked rover."""
        m = self.m
        bs = m.browser_service
        if bs.parked and not bs.is_ready:
            return None, "standby"
        if not bs.is_ready:
            return None, "offline"
        try:
            if view == "rear" and not await bs.has_rear_camera():
                return None, "rear camera track not subscribed"
            if width and width > 640:
                fr = await m._dock_capture(view, width)
                return (fr.jpeg, time.time()) if fr else (None, "camera frame is not available")
            fr = await m.feed_broadcasters[view].get_frame(max_age=max_age, timeout=timeout, fps=5)
            if not fr:
                return None, "camera frame is not available"
            return fr.jpeg, fr.captured_at
        except Exception as e:
            return None, str(e).split("\n", 1)[0][:120]

    async def check_camera(self, view: str, max_age: float = 1.0) -> dict:
        jpeg, at = await self.grab(view, max_age=max_age)
        now = time.time()
        if jpeg is None:
            st = at if at in ("standby", "offline") else "missing"
            out = {"status": st, "checked_at": round(now, 1), "error": None if st in ("standby", "offline") else at}
        else:
            stats = frame_stats(jpeg)
            age = max(0.0, now - float(at)) if at else None
            st = classify(stats)
            if st in ("live", "dark") and age is not None and age > CFG["cam_stale_s"]:
                st = "stale"
            out = {"status": st, "checked_at": round(now, 1), "frame_age_s": round(age, 2) if age is not None else None,
                   **({k: stats[k] for k in ("w", "h", "mean", "std", "sharpness")} if stats else {})}
            if view == "rear" and st in ("live", "dark"):
                self._rear_seen = True
        self.cam[view] = out
        return out

    async def _cam_monitor(self):
        while True:
            try:
                bs = self.m.browser_service
                if bs.parked or not bs.is_ready:
                    for v in self.cam:
                        self.cam[v] = {"status": "standby" if bs.parked else "offline", "checked_at": round(time.time(), 1)}
                    self._cam_bad_since = {"front": None, "rear": None}
                    self._cam_resubbed = {"front": False, "rear": False}
                elif self.rtm_state == "connected":
                    now = time.time()
                    for v in ("front", "rear"):
                        r = await self.check_camera(v, max_age=2.0)
                        bad = r["status"] in ("black", "missing", "stale")
                        if v == "rear" and not self._rear_seen and r["status"] == "missing":
                            bad = False   # a rear track that never attached this session is reported, not chased
                        if not bad:
                            self._cam_bad_since[v] = None; self._cam_resubbed[v] = False; continue
                        self._cam_bad_since[v] = self._cam_bad_since[v] or now
                        bad_for = now - self._cam_bad_since[v]
                        if bad_for >= CFG["cam_resub_after_s"] and not self._cam_resubbed[v]:
                            self._cam_resubbed[v] = True
                            res = None
                            with contextlib.suppress(Exception):
                                res = await bs.resubscribe_video()
                            self.cam_recoveries.append({"at": round(now, 1), "view": v, "status": r["status"], "action": "resubscribe", "result": res})
                            logger.warning("camera %s %s for %ds - video tracks re-subscribed: %s", v, r["status"], int(bad_for), res)
                        elif bad_for >= CFG["cam_rejoin_after_s"]:
                            if self.rtm_kick("%s camera %s for %ds" % (v, r["status"], int(bad_for))):
                                self.cam_recoveries.append({"at": round(now, 1), "view": v, "status": r["status"], "action": "rejoin"})
                                self._cam_bad_since[v] = None; self._cam_resubbed[v] = False
                    del self.cam_recoveries[:-20]
            except asyncio.CancelledError:
                raise
            except Exception as e:
                logger.warning("camera monitor: %s", e)
            await asyncio.sleep(CFG["cam_every_s"])

    async def blind_reason(self, command) -> Optional[str]:
        """Why an API / mission drive must not go out right now (None = clear)."""
        try:
            lin = float(command.get("linear") or 0)
        except Exception:
            lin = 0.0
        view = "rear" if lin < 0 else "front"
        if lin == 0:
            return None   # an in-place turn: allowed on any picture
        c = self.cam.get(view) or {}
        if not c.get("checked_at") or time.time() - c["checked_at"] > 2.0:
            c = await self.check_camera(view, max_age=1.0)
        if c.get("status") == "dark":
            return "the %s camera is too dark to drive on (turn the lamp on)" % view
        if c.get("status") not in STATUS_OK:
            return "the %s camera is %s - the rover never drives blind" % (view, c.get("status"))
        return None

    # ── ALL STOP ──────────────────────────────────────────────────────────────────────────────────────────────
    async def halt_all(self, reason: str, wait_s: float = None) -> dict:
        m = self.m
        bs = m.browser_service
        t0 = time.time()
        if wait_s is None:
            wait_s = m.SAFETY_STOP_CONFIRM_TIMEOUT_S
        stop_task = None
        if bs.is_ready:
            stop_task = m._ensure_confirmed_stop(0)   # first: the stop goes out before anything is unwound
        cancelled = []
        if self._mission_task and not self._mission_task.done():
            a = self.missions.get(self.active_id)
            if a:
                a["cancel_reason"] = reason
            self._mission_task.cancel(); cancelled.append("mission")
        if m._dock_active():
            cancelled.append("self-dock")
        if m._return_active():
            cancelled.append("return")
        with contextlib.suppress(Exception):
            await asyncio.wait_for(asyncio.gather(m._dock_cancel("ALL STOP: " + reason), m._return_cancel("ALL STOP: " + reason), return_exceptions=True), timeout=3.0)
        confirmed = None
        if stop_task is not None:
            try:
                confirmed = bool(await asyncio.wait_for(asyncio.shield(stop_task), timeout=wait_s))
            except asyncio.TimeoutError:
                confirmed = False
                self.rtm_kick("ALL STOP not confirmed", force=True)
        out = {"stopped": True, "confirmed": confirmed, "cancelled": cancelled, "reason": reason,
               "took_ms": int((time.time() - t0) * 1000), "at": round(time.time(), 3)}
        if stop_task is None:
            out["note"] = "parked - no session is open, so nothing can be moving" if bs.parked else "no session open - nothing to stop"
            out["confirmed"] = None
        elif not confirmed:
            out["note"] = "the rover has not acknowledged yet - the stop keeps being re-sent until it does (RTM rejoin started)"
        self.last_stop = {k: out[k] for k in ("confirmed", "reason", "at", "took_ms")}
        logger.warning("ALL STOP (%s): confirmed=%s cancelled=%s in %dms", reason, confirmed, cancelled, out["took_ms"])
        return out

    # ── motion primitives for missions ────────────────────────────────────────────────────────────────────────
    async def _send(self, linear: float, angular: float, lamp: int = 0):
        m = self.m
        cmd = {"linear": round(linear, 3), "angular": round(angular, 3), "lamp": 1 if lamp else 0}
        m.arm_control_watchdog(cmd)
        m._odo_note(cmd)
        await m._dispatch_browser_control(cmd)

    async def _stop(self, lamp=0):
        if not self.m.browser_service.is_ready:
            return   # no session = nothing moving; never launch Chrome just to say stop
        with contextlib.suppress(Exception):
            await self._send(0, 0, lamp)

    def _check(self, mi):
        if mi.get("_cancel"):
            raise MissionCancelled(mi.get("cancel_reason") or "cancelled")
        if time.time() - mi["_t0"] > CFG["mission_timeout_s"]:
            raise MissionBlocked("mission timed out after %ds" % int(CFG["mission_timeout_s"]))
        if self.rtm_state not in ("connected",):
            raise MissionBlocked("RTM link is %s" % self.rtm_state)

    async def _guarded_pulse(self, mi, linear: float, angular: float, lamp: int, seconds: float = None):
        """One short move, then stop and look. Refuses blind drives and drives at a person; stall = contact."""
        self._check(mi)
        seconds = seconds or CFG["pulse_s"]
        if linear:
            waited = 0.0
            while True:
                why = await self.blind_reason({"linear": linear})
                if why:
                    raise MissionBlocked(why)
                view = "rear" if linear < 0 else "front"
                jpeg, _ = await self.grab(view, max_age=0.5)
                p = person_in_path(await asyncio.to_thread(detect_people, jpeg)) if jpeg else None
                if not p:
                    break
                if waited == 0:
                    self.step(mi, "waiting", "a person is in the path - holding still until they move")
                    self.snap(mi, "person in path", view, jpeg)
                if waited >= CFG["person_wait_s"]:
                    raise MissionBlocked("a person stayed in the path for %ds" % int(waited))
                await asyncio.sleep(2.0); waited += 2.0
                self._check(mi)
        await self._send(linear, angular, lamp)
        await asyncio.sleep(seconds)
        await self._stop(lamp)
        await asyncio.sleep(self.m.DOCK["settle_s"])
        if linear and self.m._dock_rpms_zero() and self.m._dock_speed_zero():
            mi["_stalls"] = mi.get("_stalls", 0) + 1
            if mi["_stalls"] >= 2:
                raise MissionBlocked("the wheels did not turn on two drives in a row - treated as contact with something; stopped")
        elif linear:
            mi["_stalls"] = 0

    # ── missions: bookkeeping ─────────────────────────────────────────────────────────────────────────────────
    def step(self, mi, name: str, note: str = None, state: str = "running"):
        now = round(time.time(), 2)
        if mi["steps"] and mi["steps"][-1]["state"] == "running":
            mi["steps"][-1]["state"] = "done"; mi["steps"][-1]["ended_at"] = now
        mi["steps"].append({"n": len(mi["steps"]) + 1, "name": name, "state": state, "note": note, "started_at": now, "ended_at": None})
        logger.info("mission %s: %s%s", mi["id"], name, (" - " + note) if note else "")

    def snap(self, mi, label: str, view: str, jpeg: bytes, extra: dict = None, full: bool = False):
        """★ Owner efficiency directive (Dec 19): evidence frames are kept at 480 px / q60 (~15-25 KB) unless full=True
        (deadbolt and worker photos). Status JSON never carries the pictures - each one is fetched by URL on demand."""
        if not jpeg or len(mi["snapshots"]) >= 30:
            return None
        sid = len(mi["snapshots"]) + 1
        stats = frame_stats(jpeg) or {}
        if not full:
            jpeg = shrink(jpeg, 480, 60) or jpeg
        mi["snapshots"].append({"id": sid, "label": label, "view": view, "at": round(time.time(), 2), "bytes": len(jpeg),
                                "stats": stats, "jpeg_base64": _b64(jpeg), **(extra or {})})
        return sid

    def _public(self, mi, images: bool = False):
        out = {k: v for k, v in mi.items() if not k.startswith("_")}
        if not images:
            out["snapshots"] = [dict({k: v for k, v in s.items() if k not in ("jpeg_base64", "stats")},
                                     path="/okc/missions/%s/snapshots/%d" % (mi["id"], s["id"])) for s in mi["snapshots"]]
        return out

    # ── missions: start / run ─────────────────────────────────────────────────────────────────────────────────
    TYPES = ("return_to_dock", "goto_waypoint", "room_sweep", "photograph_workers", "deadbolt_inspection")

    async def start_mission(self, body: dict) -> dict:
        m = self.m
        mtype = str(body.get("type") or "").strip()
        if mtype not in self.TYPES:
            raise HTTPException(status_code=400, detail="type must be one of: " + ", ".join(self.TYPES))
        if self.active_id and self.missions[self.active_id]["state"] in ("queued", "running"):
            raise HTTPException(status_code=409, detail="mission %s is still running - cancel it or POST /okc/stop first" % self.active_id)
        if (m._dock_active() or m._return_active()) and mtype != "return_to_dock":
            raise HTTPException(status_code=409, detail="a self-dock / return is running - stop it first")
        m.browser_service.parked = False   # an explicit mission may wake the rover
        mid = "m_" + time.strftime("%Y%m%d-%H%M%S") + "_" + uuid.uuid4().hex[:4]
        mi = {"id": mid, "type": mtype, "params": {k: v for k, v in body.items() if k != "type"}, "state": "queued",
              "caller": str(body.get("caller") or "")[:40] or None, "created_at": round(time.time(), 2), "ended_at": None,
              "steps": [], "snapshots": [], "findings": {}, "result": None, "error": None, "_t0": time.time()}
        self.missions[mid] = mi
        self.mission_order.append(mid)
        while len(self.mission_order) > 20:
            self.missions.pop(self.mission_order.pop(0), None)
        self.active_id = mid
        self._mission_task = asyncio.create_task(self._run(mi))
        return self._public(mi, images=False)

    async def cancel_mission(self, mid: str, reason: str) -> dict:
        mi = self.missions.get(mid)
        if not mi:
            raise HTTPException(status_code=404, detail="no such mission")
        if mi["state"] in ("queued", "running") and self.active_id == mid:
            await self.halt_all("mission %s cancelled: %s" % (mid, reason))
        return self._public(mi, images=False)

    async def _run(self, mi):
        m = self.m
        mi["state"] = "running"
        lamp_was = 0
        try:
            self.step(mi, "wake", "opening the rover session")
            if not m.browser_service.is_ready:
                if m.auth_is_stale():
                    m.clear_auth("stale tokens before a mission")
                if not await m.browser_service.warmup(max_attempts=3):
                    raise MissionBlocked("could not open the rover session: " + str(m.browser_service.last_error or "")[:120])
            for _ in range(20):
                if self.rtm_state == "connected" or (await m.browser_service.rtm_health() or {}).get("ready"):
                    self.rtm_state = "connected"; break
                await asyncio.sleep(1.0)
            else:
                raise MissionBlocked("RTM never connected")
            fn = getattr(self, "_m_" + mi["type"])
            mi["result"] = await fn(mi)
            mi["state"] = "succeeded" if not mi.get("_failed_soft") else "failed"
            self.step(mi, "done", mi["result"] if isinstance(mi["result"], str) else None, state="done")
        except (MissionCancelled, asyncio.CancelledError) as e:
            mi["state"] = "cancelled"
            mi["error"] = mi.get("cancel_reason") or str(e) or "cancelled"
            await self._stop()
            self.step(mi, "cancelled", mi["error"], state="cancelled")
        except MissionBlocked as e:
            mi["state"] = "blocked"; mi["error"] = str(e)
            await self._stop()
            self.step(mi, "blocked", str(e), state="blocked")
        except Exception as e:
            logger.exception("mission %s crashed", mi["id"])
            mi["state"] = "failed"; mi["error"] = str(e)[:200]
            await self._stop()
            self.step(mi, "error", str(e)[:200], state="failed")
        finally:
            mi["ended_at"] = round(time.time(), 2)
            if mi["steps"] and mi["steps"][-1]["ended_at"] is None:
                mi["steps"][-1]["ended_at"] = mi["ended_at"]
            with contextlib.suppress(Exception):
                await self._stop(lamp_was)

    # ── helpers shared by missions ────────────────────────────────────────────────────────────────────────────
    async def _lamp_for(self, mi, view="front") -> int:
        c = await self.check_camera(view, max_age=0.5)
        if c.get("status") == "dark":
            await self._send(0, 0, 1)
            await asyncio.sleep(1.2)
            self.step(mi, "lamp", "too dark (mean %s) - lamp on" % c.get("mean"))
            return 1
        return 0

    async def _best_frame(self, view: str, n: int = 4, width: int = 1024):
        best = None
        for _ in range(n):
            jpeg, _ = await self.grab(view, max_age=0.2, width=width if view == "front" else 0)
            st = frame_stats(jpeg) if jpeg else None
            if st and (best is None or st["sharpness"] > best[1]["sharpness"]):
                best = (jpeg, st)
            await asyncio.sleep(0.35)
        return best

    async def _turn_step(self, mi, direction: float, target_deg: float = 45.0, lamp: int = 0):
        """Turn in place ~target_deg, measured on the compass when it reads; a pulse count when it does not."""
        h0 = self.m._dock_heading(); turned = 0.0
        for _ in range(6):
            await self._guarded_pulse(mi, 0, CFG["mission_turn"] * self.m._dock["sign"]["spin"] * (1 if direction > 0 else -1), lamp, seconds=0.35)
            h = self.m._dock_heading()
            if h0 is None or h is None:
                turned += 15.0
            else:
                turned = abs(((h - h0 + 540.0) % 360.0) - 180.0)
            if turned >= target_deg:
                break
        return turned

    async def _scan(self, mi, label: str, lamp: int, steps: int = 8, keep_people: bool = True):
        """A 360° look: front (and rear) frame at each heading, people counted. Returns the hits."""
        hits = []
        for i in range(steps):
            self._check(mi)
            for view in ("front", "rear"):
                jpeg, _ = await self.grab(view, max_age=0.3)
                if not jpeg:
                    continue
                people = await asyncio.to_thread(detect_people, jpeg)
                if people:
                    sid = self.snap(mi, "%s · heading %d/%d · %s · %d person(s)" % (label, i + 1, steps, view, len(people)), view, jpeg, {"people": people}) if keep_people else None
                    hits.append({"heading_step": i + 1, "view": view, "people": len(people), "snapshot": sid})
                elif i % 2 == 0 and view == "front":
                    self.snap(mi, "%s · heading %d/%d · clear" % (label, i + 1, steps), view, jpeg)
            if i < steps - 1:
                await self._turn_step(mi, 1, 360.0 / steps, lamp)
        return hits

    async def _follow_route(self, mi, name: str, lamp: int = 0):
        """Teach-and-repeat: replay a route that was driven from HOME and saved as a waypoint."""
        m = self.m
        wp = self.waypoints.get(name)
        if not wp:
            raise MissionBlocked("no waypoint named %r (saved: %s)" % (name, ", ".join(sorted(self.waypoints)) or "none"))
        if not m._odo["home_set"]:
            raise MissionBlocked("HOME is not set - dock the rover (or SET HOME while docked) before using routes")
        trail = [tuple(c) for c in wp["trail"]] + [tuple(wp["pos"])]
        x, y = m._odo["x"], m._odo["y"]
        dists = [math.hypot(c[0] - x, c[1] - y) for c in trail]
        start = min(range(len(trail)), key=lambda i: dists[i]) if math.hypot(x, y) > CFG["at_route_m"] else 0
        if math.hypot(x, y) > CFG["at_route_m"] and dists[start] > CFG["at_route_m"]:
            raise MissionBlocked("the rover is %.1f m from the taught route to %r - send it home first (return_to_dock)" % (dists[start], name))
        self.step(mi, "route", "following the taught route to %r: %d crumbs from #%d" % (name, len(trail), start + 1))
        spin = m._dock["sign"]["spin"]
        for i in range(start, len(trail)):
            tx, ty = trail[i][0], trail[i][1]; t_c = time.time()
            while True:
                self._check(mi)
                dx, dy = tx - m._odo["x"], ty - m._odo["y"]; d = math.hypot(dx, dy)
                if d <= m.ODO["reach_m"]:
                    break
                if time.time() - t_c > m.ODO["crumb_timeout_s"]:
                    raise MissionBlocked("could not reach crumb %d of the route (%.1f m off) - blocked or lost" % (i + 1, d))
                h = m._dock_heading()
                if h is None:
                    raise MissionBlocked("no compass heading - cannot follow a route")
                rel = ((math.degrees(math.atan2(dx, dy)) % 360.0 - h + 540.0) % 360.0) - 180.0
                if abs(rel) > m.ODO["turn_only_deg"]:
                    await self._guarded_pulse(mi, 0, CFG["mission_turn"] * spin * (-1 if rel < 0 else 1), lamp, seconds=0.3)
                else:
                    ang = max(-0.35, min(0.35, spin * rel / 40.0)) if abs(rel) > 6 else 0.0
                    await self._guarded_pulse(mi, CFG["mission_speed"], ang, lamp)
            mi["findings"]["route_progress"] = "%d/%d" % (i + 1, len(trail))
        self.step(mi, "arrived", "at %r (dead-reckoned)" % name)

    # ── the five missions ─────────────────────────────────────────────────────────────────────────────────────
    async def _m_return_to_dock(self, mi):
        m = self.m
        if m._dock["state"] == "docked" and not m._dock_active():
            jpeg, _ = await self.grab("rear", max_age=0.5)
            self.snap(mi, "already docked", "rear", jpeg)
            mi["findings"].update({"docked": True, "charging": True, "note": "already docked (docker's charge verdict)"})
            return "already docked"
        jpeg, _ = await self.grab("front", max_age=0.5); self.snap(mi, "start", "front", jpeg)
        if not (m._dock_active() or m._return_active()):
            far = m._odo["home_set"] and math.hypot(m._odo["x"], m._odo["y"]) > m.ODO["handoff_m"]
            if far:
                self.step(mi, "return", "retracing the breadcrumbs home (%.1f m out)" % math.hypot(m._odo["x"], m._odo["y"]))
                m._ret["task"] = asyncio.create_task(m._return_loop())
            else:
                self.step(mi, "self-dock", "vision self-dock (the dock is close or HOME is not set)")
                m._dock["task"] = asyncio.create_task(m._dock_loop())
        last = None
        try:
            while m._dock_active() or m._return_active():
                self._check_cancel_only(mi)
                ph = "return: %s" % m._ret["phase"] if m._return_active() and m._ret["state"] == "returning" else "dock: %s" % m._dock["phase"]
                if ph != last:
                    self.step(mi, ph, m._dock.get("reason") if ph.startswith("dock") else m._ret.get("reason")); last = ph
                if mi.get("_snapped_phase") != ph:
                    mi["_snapped_phase"] = ph
                    cam = m._dock.get("cam") or "front"
                    jpeg, _ = await self.grab(cam, max_age=0.5); self.snap(mi, ph, cam, jpeg)
                await asyncio.sleep(1.5)
        except (MissionCancelled, asyncio.CancelledError):
            await m._dock_cancel("mission cancelled"); await m._return_cancel("mission cancelled"); raise
        docked = m._dock["state"] == "docked"
        if docked:
            self.step(mi, "seat calibration", "calibrating the charge seat on the confirmed dock")
            await m._dock_self_calibrate("mission %s" % mi["id"])
        jpeg, _ = await self.grab("rear", max_age=0.5); self.snap(mi, "end", "rear", jpeg)
        mi["findings"].update({"docked": docked, "charging": docked, "dock_state": m._dock["state"], "dock_reason": m._dock.get("reason"),
                               "seat_ref": m._dock.get("seat_ref"), "note": "charging is the docker's verdict (trickle/LED/battery) - it never declares a dock without charge"})
        if not docked:
            mi["_failed_soft"] = True
            return "not docked: %s - %s" % (m._dock["state"], m._dock.get("reason"))
        return "docked and charging"

    def _check_cancel_only(self, mi):
        if mi.get("_cancel"):
            raise MissionCancelled(mi.get("cancel_reason") or "cancelled")

    async def _m_goto_waypoint(self, mi):
        name = str(mi["params"].get("waypoint") or mi["params"].get("site") or "").strip()
        if not name:
            raise MissionBlocked("goto_waypoint needs a waypoint name")
        lamp = await self._lamp_for(mi)
        await self._follow_route(mi, name, lamp)
        jpeg, _ = await self.grab("front", max_age=0.3); self.snap(mi, "arrived at %s" % name, "front", jpeg)
        mi["findings"].update({"arrived": True, "waypoint": name})
        return "arrived at %s" % name

    async def _m_room_sweep(self, mi):
        names = mi["params"].get("waypoints") or []
        if isinstance(names, str):
            names = [n.strip() for n in names.split(",") if n.strip()]
        stops = names or ["here"]
        lamp = await self._lamp_for(mi)
        rooms = []
        for nm in stops:
            if nm != "here":
                await self._follow_route(mi, nm, lamp)
            self.step(mi, "sweep %s" % nm, "360° look, front and rear")
            hits = await self._scan(mi, nm, lamp)
            rooms.append({"stop": nm, "occupants_detected": bool(hits), "frames_with_people": len(hits), "hits": hits})
        occ = any(r["occupants_detected"] for r in rooms)
        mi["findings"].update({"occupants_detected": occ, "rooms": rooms,
                               "method": "OpenCV HOG person detector on each frame - presence only, nobody is identified; low-camera views miss people, so the snapshots are the evidence"})
        if mi["params"].get("return_home", bool(names)):
            mi["findings"]["returned_home"] = await self._go_home(mi)
        return "occupants detected" if occ else "no occupants detected"

    async def _m_photograph_workers(self, mi):
        names = mi["params"].get("waypoint")
        want = max(1, min(12, int(mi["params"].get("max_photos") or 6)))
        if names:
            lamp0 = await self._lamp_for(mi)
            await self._follow_route(mi, str(names), lamp0)
        lamp = await self._lamp_for(mi)
        self.step(mi, "look for workers", "360° look for people")
        photos = []
        for i in range(8):
            self._check(mi)
            jpeg, _ = await self.grab("front", max_age=0.3)
            people = await asyncio.to_thread(detect_people, jpeg) if jpeg else []
            if people:
                best = await self._best_frame("front", n=3, width=1024)
                if best:
                    sid = self.snap(mi, "workers · heading %d/8 · %d person(s)" % (i + 1, len(people)), "front", best[0],
                                    {"people": people, "sharpness": best[1]["sharpness"], "taken_at_iso": time.strftime("%Y-%m-%dT%H:%M:%S%z")}, full=True)
                    photos.append(sid)
                if len(photos) >= want:
                    break
            if i < 7:
                await self._turn_step(mi, 1, 45.0, lamp)
        mi["findings"].update({"photos": photos, "count": len(photos), "note": "framed on detected people; nobody is identified"})
        if names and mi["params"].get("return_home", True):
            mi["findings"]["returned_home"] = await self._go_home(mi)
        if not photos:
            mi["_failed_soft"] = True
            return "no workers found in a 360° look"
        return "%d photo(s)" % len(photos)

    async def _m_deadbolt_inspection(self, mi):
        name = str(mi["params"].get("waypoint") or ("front_door" if "front_door" in self.waypoints else "")).strip()
        if name:
            lamp0 = await self._lamp_for(mi)
            await self._follow_route(mi, name, lamp0)
        else:
            self.step(mi, "position", "inspecting from where the rover is (the dock is placed with the front door in view)")
        self.step(mi, "light", "lamp on for the close-up")
        await self._send(0, 0, 1); await asyncio.sleep(1.5)
        best = await self._best_frame("front", n=6, width=1024)
        lit = best
        self.step(mi, "ambient", "a second look with the lamp off (glare check)")
        await self._send(0, 0, 0); await asyncio.sleep(1.2)
        amb = await self._best_frame("front", n=3, width=1024)
        shots = []
        for lab, b in (("deadbolt · lamp on", lit), ("deadbolt · lamp off", amb)):
            if b:
                shots.append(self.snap(mi, lab, "front", b[0], {"sharpness": b[1]["sharpness"]}, full=True))
        if not shots:
            raise MissionBlocked("no front frame for the deadbolt")
        top = max((s for s in mi["snapshots"] if s["id"] in shots), key=lambda s: s.get("sharpness") or 0)
        mi["findings"].update({"best_snapshot": top["id"], "sharpness": top.get("sharpness"), "lock_state": "for vision review",
                               "note": "the SDK does not judge locked/unlocked - the sharpest close-up is returned for Grok Bot / Muse to read"})
        if name and mi["params"].get("return_home", True):
            mi["findings"]["returned_home"] = await self._go_home(mi)
        return "deadbolt close-up captured"

    async def _go_home(self, mi) -> bool:
        self.step(mi, "return home", "back to the dock")
        sub = {"_cancel": False, "steps": [], "snapshots": mi["snapshots"], "findings": {}, "id": mi["id"], "_t0": time.time(), "params": {}}
        try:
            r = await self._m_return_to_dock(sub)
        finally:
            mi["steps"].extend([dict(s, name="home: " + s["name"]) for s in sub["steps"]])
        mi["findings"]["home"] = sub["findings"]
        return bool(sub["findings"].get("docked"))

    # ── waypoints ─────────────────────────────────────────────────────────────────────────────────────────────
    def save_waypoint(self, name: str, note: str = None) -> dict:
        m = self.m
        name = re.sub(r"[^a-z0-9_\-]", "_", str(name or "").strip().lower())[:40]
        if not name:
            raise HTTPException(status_code=400, detail="a waypoint needs a name")
        if not m._odo["home_set"]:
            raise HTTPException(status_code=409, detail="HOME is not set - dock the rover first, then drive from the dock to the spot and save it")
        trail = [list(c[:3]) for c in m._odo["crumbs"]]
        wp = {"name": name, "trail": trail, "pos": [round(m._odo["x"], 3), round(m._odo["y"], 3), m._dock_heading()],
              "dist_from_home_m": round(math.hypot(m._odo["x"], m._odo["y"]), 2), "saved_at": round(time.time(), 1), "note": (note or "")[:120]}
        self.waypoints[name] = wp
        return wp

    # ── background ────────────────────────────────────────────────────────────────────────────────────────────
    def start_background(self):
        return [asyncio.create_task(self._rtm_monitor()), asyncio.create_task(self._cam_monitor())]


def install(app, m) -> Okc:
    okc = Okc(app, m)

    @app.post("/okc/stop")
    async def okc_stop(request: Request):
        """ALL STOP: preempts everything, zeroes the motors, answers with the rover's receipt."""
        try:
            body = await request.json()
        except Exception:
            body = {}
        return await okc.halt_all("ALL STOP" + ((" by " + str(body.get("caller"))[:40]) if body.get("caller") else ""))

    @app.get("/okc/health")
    async def okc_health(fresh: int = 1):
        """Camera + RTM health. fresh=1 reads both cameras now (never wakes a parked rover)."""
        if fresh and m.browser_service.is_ready:
            for v in ("front", "rear"):
                await okc.check_camera(v, max_age=0.5)
        h = await m.browser_service.rtm_health()
        return {"parked": m.browser_service.parked, "browser_ready": m.browser_service.is_ready, "rtm": h, **okc.status_extra(),
                "auth_age_s": m.auth_age_s(), "camera_recoveries": okc.cam_recoveries[-5:]}

    @app.get("/okc/camera/{view}")
    async def okc_camera(view: str, width: int = 0, max_age: float = 1.0, format: str = "json"):
        """A fresh frame with its timestamp and health. Never silently black or stale: those come back as 503 with the reason."""
        if view not in ("front", "rear"):
            raise HTTPException(status_code=400, detail="view is front or rear")
        jpeg, at = await okc.grab(view, max_age=max(0.1, min(max_age, 5.0)), width=max(0, min(width, 1920)))
        if jpeg is None:
            st = at if at in ("standby", "offline") else "missing"
            okc.cam[view] = {"status": st, "checked_at": round(time.time(), 1), "error": at}
            return JSONResponse(status_code=503, content={"view": view, "camera_status": st, "detail": at})
        stats = frame_stats(jpeg); st = classify(stats); age = max(0.0, time.time() - float(at))
        if st in ("live", "dark") and age > CFG["cam_stale_s"]:
            st = "stale"
        okc.cam[view] = {"status": st, "checked_at": round(time.time(), 1), "frame_age_s": round(age, 2), **(stats or {})}
        if format == "jpeg" and st in ("live", "dark"):
            from fastapi.responses import Response
            return Response(content=jpeg, media_type="image/jpeg", headers={"Cache-Control": "no-store", "X-Camera-Status": st,
                            "X-Captured-At": "%.3f" % float(at), "X-Frame-Age-S": "%.2f" % age})
        body = {"view": view, "camera_status": st, "captured_at": round(float(at), 3), "frame_age_s": round(age, 2), "stats": stats,
                "mime": "image/jpeg", "jpeg_base64": _b64(jpeg)}
        if st in ("black", "stale", "missing"):
            body["detail"] = "the %s camera is %s - recovery runs automatically" % (view, st)
            return JSONResponse(status_code=503, content=body)
        return body

    @app.post("/okc/missions")
    async def okc_mission_start(request: Request):
        body = await request.json()
        return await okc.start_mission(body or {})

    @app.get("/okc/missions")
    async def okc_mission_list():
        return {"active": okc.active_id, "missions": [okc._public(okc.missions[i], images=False) for i in reversed(okc.mission_order) if i in okc.missions]}

    @app.get("/okc/missions/{mid}")
    async def okc_mission_get(mid: str, images: int = 0):
        mi = okc.missions.get(mid)
        if not mi:
            raise HTTPException(status_code=404, detail="no such mission")
        return okc._public(mi, images=bool(images))

    @app.get("/okc/missions/{mid}/snapshots/{sid}")
    async def okc_mission_snapshot(mid: str, sid: int):
        from fastapi.responses import Response
        mi = okc.missions.get(mid)
        s = next((x for x in (mi or {}).get("snapshots", []) if x["id"] == sid), None)
        if not s:
            raise HTTPException(status_code=404, detail="no such snapshot")
        return Response(content=base64.b64decode(s["jpeg_base64"]), media_type="image/jpeg", headers={"Cache-Control": "private, max-age=86400"})

    @app.post("/okc/missions/{mid}/cancel")
    async def okc_mission_cancel(mid: str, request: Request):
        try:
            body = await request.json()
        except Exception:
            body = {}
        return await okc.cancel_mission(mid, str((body or {}).get("reason") or "cancelled by caller")[:80])

    @app.get("/okc/waypoints")
    async def okc_waypoints():
        return {"waypoints": okc.waypoints, "home_set": m._odo["home_set"], "pos": m._odo_pos()}

    @app.post("/okc/waypoints")
    async def okc_waypoints_post(request: Request):
        body = await request.json() or {}
        action = body.get("action", "save")
        if action == "save":
            return {"ok": True, "waypoint": okc.save_waypoint(body.get("name"), body.get("note"))}
        if action == "delete":
            okc.waypoints.pop(str(body.get("name") or ""), None); return {"ok": True, "waypoints": sorted(okc.waypoints)}
        if action == "load":   # Connect restores the saved routes after an SDK deploy
            wps = body.get("waypoints") or {}
            if isinstance(wps, dict):
                for k, v in wps.items():
                    if isinstance(v, dict) and isinstance(v.get("trail"), list) and isinstance(v.get("pos"), list):
                        okc.waypoints[str(k)[:40]] = v
            return {"ok": True, "waypoints": sorted(okc.waypoints)}
        raise HTTPException(status_code=400, detail="action is save, delete or load")

    return okc
