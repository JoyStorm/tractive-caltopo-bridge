#!/usr/bin/env python3
"""Tractive -> CalTopo position bridge.

OFF BY DEFAULT. The switch is Tractive's own LIVE mode:

- Turn LIVE tracking on (in the Tractive app, or `bridge.py --on`) and the
  bridge relays every position fix to a CalTopo live track.
- Turn LIVE off (app, or `bridge.py --off`) and the bridge goes silent.
  No positions are reported outside a deployment.

Each deployment posts to a DATED device id ({DEVICE_ID}-yymmdd, minted when
the deployment starts), so every deployment is its own CalTopo track. A map
that subscribed to one deployment's call sign never sees the next one; the
old live track finalizes into a plain line ~24h after its last fix. Date is
taken in BRIDGE_TZ (default America/Los_Angeles).

The worker holds Tractive's real-time event channel open, so the switch
takes effect within seconds, and positions arrive pushed (no polling).
Tractive switches LIVE off 3600s after it was last armed or refreshed. While
a deployment is on the bridge re-sends LIVE-on every KEEPALIVE_SECONDS, which
resets that timer; if Tractive rejects the worker's token (401/403 — it
happens hours after boot once newer logins on the account supersede it) the
bridge logs in again and retries. Should the timer still run out, a LIVE-off
arriving at the 60-min mark is treated as a timeout, not an operator stop,
and LIVE is re-armed on the same track. So LIVE stays on until someone turns
it off (app or --off) — a deployment never times out mid-search. Set
MAX_LIVE_SECONDS to add a hard battery-protection cap (0 = none, the
default; the collar battery itself is the natural limit).

Commands:
  bridge.py                run the relay worker (deploy this)
  bridge.py --on           start a deployment: enable LIVE tracking, then exit
  bridge.py --off          end a deployment: disable LIVE tracking, then exit
  bridge.py --status       show LIVE state and last known position, then exit
  bridge.py --once         post the latest fix to CalTopo once (test), then exit
  bridge.py --export DATE  export a day's recorded positions as a GPX file.
                           DATE = today | yesterday | yymmdd | YYYY-MM-DD.
                           Pulls from Tractive's stored history, so it works
                           even for days with no cell coverage in the field —
                           the collar uploads its offline fixes once it's back
                           in coverage. Writes {DEVICE_ID}-{yymmdd}.gpx (or
                           --out PATH). The file is yours to share or import;
                           nothing touches any CalTopo map.

Configuration via environment variables (see .env.example).
"""

import argparse
import asyncio
import logging
import os
import signal
import sys
import time
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

import aiohttp
from aiotractive import Tractive
from aiotractive.exceptions import TractiveError, UnauthorizedError

try:
    from dotenv import load_dotenv

    load_dotenv()
except ImportError:
    pass

LOG = logging.getLogger("bridge")

CALTOPO_URL = "https://caltopo.com/api/v1/position/report/{group}"

# One-off mid-day track splits, keyed by Pacific date (yymmdd). The dated call
# sign alone can't start a second track on the same day, so an entry here adds
# a suffix for that date only and the scheme reverts to the plain
# <base>-yymmdd call sign at midnight without another deploy.
# CALTOPO_TRACK_SUFFIX overrides this if set.
TRACK_SUFFIXES = {
    "260809": "b",  # search track split off from the drive-out track
}


# A fix this fresh can only come from the ~4s LIVE clock; default mode is
# ~2-3 min apart. Used both to adopt an in-progress deployment on boot and to
# tell a deliberate LIVE-off from one caused by losing cell.
LIVE_FIX_AGE_SECONDS = 20

# Tractive turns LIVE off this long after it was last armed or refreshed
# (the command response reports it as "timeout"; 3600 on every reply seen).
# Proven 2026-11-13: LIVE went off exactly 3600s after the last keepalive that
# Tractive accepted.
DEFAULT_LIVE_TIMEOUT_SECONDS = 3600
# A LIVE-off this close to (or past) the expected expiry is a timeout.
TIMEOUT_TOLERANCE_SECONDS = 120
# Never log in again more often than this when Tractive rejects the token
# (Tractive throttles logins; a fresh token then lasts for hours).
RELOGIN_MIN_SECONDS = 300


def require_env(name: str) -> str:
    value = os.environ.get(name, "").strip()
    if not value:
        sys.exit(f"Missing required environment variable: {name}")
    return value


class Bridge:
    def __init__(self) -> None:
        self.email = require_env("TRACTIVE_EMAIL")
        self.password = require_env("TRACTIVE_PASSWORD")
        self.group = require_env("CALTOPO_GROUP")
        self.device_base = require_env("CALTOPO_DEVICE_ID")
        self.tz = os.environ.get("BRIDGE_TZ", "America/Los_Angeles")
        self.device_id: str | None = None  # minted per deployment
        self.tracker_id = os.environ.get("TRACTIVE_TRACKER_ID", "").strip()
        self.keepalive_seconds = int(os.environ.get("KEEPALIVE_SECONDS", "240"))
        self.max_live_seconds = int(os.environ.get("MAX_LIVE_SECONDS", "0"))  # 0 = no cap
        # How often to re-arm LIVE after cell loss, and how long to keep trying
        # before assuming the deployment is really over.
        self.rearm_seconds = int(os.environ.get("REARM_SECONDS", "60"))
        self.rearm_max_seconds = int(os.environ.get("REARM_MAX_SECONDS", "7200"))
        # intent_on = a deployment is meant to be running (survives cell loss).
        # live_active = LIVE is actually up right now. Losing cell clears the
        # second, never the first — only an operator stop clears intent.
        self.intent_on = False
        self.live_active = False
        self.lost_since: float | None = None
        self.last_keepalive: float = 0.0
        self.deployment_started: float | None = None
        self.last_fix_time: float | None = None
        # Tractive's LIVE timer: when it was last armed/refreshed (as Tractive
        # confirmed it), the timeout it reports, and the expiry implied by its
        # own "remaining" field. Used to tell a 60-min timeout from a stop.
        self.live_timeout = DEFAULT_LIVE_TIMEOUT_SECONDS
        self.live_refreshed_at: float | None = None
        self.live_remaining_expiry: float | None = None
        self.live_started_at = None
        self.last_relogin: float = 0.0
        # Battery log: % at deployment start, then every battery_log_seconds,
        # then at the end, with the burn rate in %/h since the start.
        self.battery_log_seconds = int(os.environ.get("BATTERY_LOG_SECONDS", "900"))
        self.battery_start: tuple[float, int] | None = None  # (time, pct)
        self.last_battery_log: float = 0.0
        self.tracker = None
        self.stop = asyncio.Event()

    async def resolve_tracker(self, client: Tractive):
        if self.tracker_id:
            return client.tracker(self.tracker_id)
        trackers = await client.trackers()
        if not trackers:
            sys.exit("No trackers on this Tractive account")
        if len(trackers) > 1:
            ids = ", ".join(t._id for t in trackers)
            sys.exit(f"Multiple trackers found ({ids}) — set TRACTIVE_TRACKER_ID")
        return trackers[0]

    def dated_device_id(self) -> str:
        day = datetime.now(ZoneInfo(self.tz)).strftime("%y%m%d")
        suffix = (os.environ.get("CALTOPO_TRACK_SUFFIX", "").strip()
                  or TRACK_SUFFIXES.get(day, ""))
        return f"{self.device_base}-{day}-{suffix}" if suffix else f"{self.device_base}-{day}"

    def call_sign(self, device_id: str) -> str:
        return f"{self.group}-{device_id}"

    async def _log_battery(self, label: str) -> None:
        """Log collar battery %, and %/h burn since the deployment started.

        Lines look like:
          BATTERY START 54K9-Storm-261108: 92%
          BATTERY 54K9-Storm-261108: 85% — 7 pts in 0.75h = 9.3%/h
          BATTERY END 54K9-Storm-261108: 71% — 21 pts in 2.10h = 10.0%/h
        """
        if self.tracker is None:
            return
        try:
            pct = (await self.tracker.hw_info()).get("battery_level")
        except Exception:
            LOG.warning("BATTERY %s: could not read collar battery", label)
            return
        if pct is None:
            return
        now = time.time()
        self.last_battery_log = now
        track = self.call_sign(self.device_id or "?")
        tag = f"BATTERY {label} " if label else "BATTERY "
        if label == "START" or self.battery_start is None:
            self.battery_start = (now, int(pct))
            LOG.info("%s%s: %s%%", tag, track, pct)
            return
        t0, p0 = self.battery_start
        hours = (now - t0) / 3600
        used = p0 - int(pct)
        rate = f"{used / hours:.1f}%/h" if hours >= 0.05 else "n/a (too soon)"
        LOG.info("%s%s: %s%% — %s pts in %.2fh = %s", tag, track, pct, used, hours, rate)
        if label == "END":
            self.battery_start = None

    # ---- Tractive LIVE timer --------------------------------------------------

    def _note_live_state(self, live: dict, refreshed: bool = False) -> None:
        """Record what Tractive says about its LIVE timer.

        `refreshed` = Tractive just confirmed LIVE was armed or re-armed (an
        accepted on-command, or an off->on transition). A new started_at also
        counts. Plain status repeats do not, so they can't hide a timeout.
        """
        now = time.time()
        timeout = live.get("timeout")
        if isinstance(timeout, (int, float)) and timeout > 0:
            self.live_timeout = timeout
        started = live.get("started_at")
        if started and started != self.live_started_at:
            self.live_started_at = started
            refreshed = True
        if refreshed:
            self.live_refreshed_at = now
        remaining = live.get("remaining")
        if live.get("active") and isinstance(remaining, (int, float)) and remaining > 0:
            self.live_remaining_expiry = now + remaining

    def _reset_live_timer(self) -> None:
        self.live_refreshed_at = None
        self.live_remaining_expiry = None
        self.live_started_at = None

    def _expected_expiry(self) -> float | None:
        """Latest time Tractive's LIVE timer could plausibly run out."""
        candidates = []
        if self.live_refreshed_at is not None:
            candidates.append(self.live_refreshed_at + self.live_timeout)
        if self.live_remaining_expiry is not None:
            candidates.append(self.live_remaining_expiry)
        return max(candidates) if candidates else None

    def _looks_like_timeout(self) -> bool:
        expiry = self._expected_expiry()
        return expiry is not None and time.time() >= expiry - TIMEOUT_TOLERANCE_SECONDS

    def _relogin(self, tracker) -> bool:
        """Drop the cached Tractive token so the next request logs in again.

        Tractive starts answering the worker's commands with 403 a few hours
        after boot once newer logins on the same account (battery watch, CLI
        runs) supersede its token — seen on every deployment since 2026-11-13.
        aiotractive never refreshes a rejected token by itself.
        """
        now = time.time()
        if now - self.last_relogin < RELOGIN_MIN_SECONDS:
            return False
        self.last_relogin = now
        api = getattr(tracker, "_api", None)
        if api is None:
            return False
        api._user_credentials = None
        api._auth_headers = None
        LOG.warning("Tractive rejected the worker's token (401/403) — logging in again")
        return True

    async def _live_command(self, tracker, active: bool) -> dict:
        """Send LIVE on/off; on a rejected token, log in again and retry once."""
        try:
            state = await tracker.set_live_tracking_active(active)
        except UnauthorizedError:
            if not self._relogin(tracker):
                raise
            state = await tracker.set_live_tracking_active(active)
        state = state if isinstance(state, dict) else {}
        if active and (state.get("active") or state.get("pending")):
            self._note_live_state(state, refreshed=True)
        return state

    async def _rearm_after_timeout(self) -> None:
        track = self.call_sign(self.device_id or "?")
        if self.tracker is None:
            return
        try:
            await self._live_command(self.tracker, True)
            LOG.warning("LIVE TIMEOUT at %.0f min — re-armed, same track %s",
                        self.live_timeout / 60, track)
        except TractiveError as err:
            LOG.warning("LIVE TIMEOUT re-arm failed (%r) — retrying every %ss, "
                        "same track %s", err, self.rearm_seconds, track)

    # ---- worker -----------------------------------------------------------

    async def run(self) -> None:
        LOG.info(
            "Bridge up — OFF by default; LIVE tracking is the switch "
            "(feed %s-%s-yymmdd, keepalive %ss, max live %s)",
            self.group, self.device_base, self.keepalive_seconds,
            f"{self.max_live_seconds // 3600}h" if self.max_live_seconds else "uncapped",
        )
        while not self.stop.is_set():
            try:
                await self._session()
            except Exception:
                LOG.exception("Session dropped; reconnecting in 15s")
            if not self.stop.is_set():
                await asyncio.sleep(15)

    async def _session(self) -> None:
        async with Tractive(self.email, self.password) as client:
            tracker = await self.resolve_tracker(client)
            self.tracker = tracker
            await self._adopt_running_deployment(tracker)
            keepalive = asyncio.create_task(self._keepalive(tracker))
            try:
                async with aiohttp.ClientSession() as http:
                    async for event in client.events():
                        if self.stop.is_set():
                            break
                        await self._handle_event(event, http)
            finally:
                keepalive.cancel()

    async def _adopt_running_deployment(self, tracker) -> None:
        """Pick up a deployment that is already running when the worker boots.

        LIVE state only ever arrives as an event, so a restart mid-deployment
        (a redeploy, a crash) would otherwise leave the bridge silent until
        someone toggled LIVE by hand. A fix on the 4s clock means it's live.
        """
        try:
            report = await tracker.pos_report()
        except Exception:
            LOG.exception("Could not check for a running deployment on boot")
            return
        fix_time = report.get("time")
        if not fix_time:
            return
        age = time.time() - fix_time
        if age <= LIVE_FIX_AGE_SECONDS:
            self.intent_on = True
            self.live_active = True
            self.deployment_started = time.time()
            self.device_id = self.dated_device_id()
            # Arm time unknown; the first keepalive (within a minute) refreshes it.
            self.live_refreshed_at = time.time()
            LOG.info("Adopted a deployment already in progress (fix %.0fs old) "
                     "— call sign %s", age, self.call_sign(self.device_id))
            # Start time is unknown after a restart, so the rate counts from here.
            await self._log_battery("START")

    async def _handle_event(self, event: dict, http: aiohttp.ClientSession) -> None:
        if event.get("message") != "tracker_status":
            return
        if self.tracker_id and event.get("tracker_id") not in (None, self.tracker_id):
            return

        live = event.get("live_tracking")
        if live is not None:
            on = bool(live.get("active") or live.get("pending"))
            if on:
                # An off->on transition means Tractive (re)started its timer.
                self._note_live_state(
                    live, refreshed=not (self.intent_on and self.live_active))
                if not self.intent_on:
                    self.intent_on = True
                    self.deployment_started = time.time()
                    self.device_id = self.dated_device_id()
                    LOG.info("DEPLOYMENT ON — LIVE tracking active, call sign %s",
                             self.call_sign(self.device_id))
                    asyncio.create_task(self._log_battery("START"))
                elif not self.live_active:
                    offline = time.time() - (self.lost_since or time.time())
                    LOG.info("LIVE RE-ARMED after %.0fs offline — same track %s",
                             offline, self.call_sign(self.device_id or "?"))
                self.live_active = True
                self.lost_since = None
            elif self.intent_on and self.live_active:
                # Losing cell and being switched off both arrive as LIVE-off.
                # Treat it as a stop only when the collar is demonstrably still
                # reachable; otherwise the deployment stays armed and the
                # keepalive keeps re-arming until coverage returns.
                stale = (self.last_fix_time is None
                         or time.time() - self.last_fix_time > LIVE_FIX_AGE_SECONDS)
                if live.get("reconnecting") or stale:
                    self.live_active = False
                    self.lost_since = time.time()
                    LOG.warning(
                        "LIVE LOST (collar unreachable — no cell?) — track %s stays "
                        "armed, re-arming every %ss for up to %.0f min",
                        self.call_sign(self.device_id or "?"), self.rearm_seconds,
                        self.rearm_max_seconds / 60)
                elif self._looks_like_timeout():
                    # Tractive's 3600s LIVE timer ran out (the keepalive could
                    # not refresh it). The collar is reachable, so this looks
                    # like a stop — but it lands on the 60-min mark, so it's
                    # a timeout: keep the deployment and re-arm right away.
                    since = time.time() - (self.live_refreshed_at or time.time())
                    self.live_active = False
                    self.lost_since = time.time()
                    LOG.warning(
                        "LIVE TIMEOUT — Tractive switched LIVE off %.0f min after it was "
                        "last armed/refreshed; re-arming now, same track %s",
                        since / 60, self.call_sign(self.device_id or "?"))
                    asyncio.create_task(self._rearm_after_timeout())
                else:
                    LOG.info("DEPLOYMENT OFF — operator stop, feed silent "
                             "(track %s is done)", self.call_sign(self.device_id or "?"))
                    await self._log_battery("END")
                    self.intent_on = False
                    self.live_active = False
                    self.lost_since = None
                    self.deployment_started = None
                    self.device_id = None
                    self._reset_live_timer()

        position = event.get("position")
        # Post whatever arrives while a deployment is armed: during a re-arm the
        # collar reports at the coarse default interval, and a sparse track beats
        # a dead one.
        if position and self.intent_on:
            await self._post(position, http)

    async def _post(self, position: dict, http: aiohttp.ClientSession) -> None:
        fix_time = position.get("time")
        latlong = position.get("latlong")
        if not fix_time or not latlong:
            return
        if fix_time == self.last_fix_time:
            return
        lat, lng = latlong[0], latlong[1]
        device_id = self.device_id or self.dated_device_id()
        url = CALTOPO_URL.format(group=self.group)
        async with http.get(
            url, params={"id": device_id, "lat": lat, "lng": lng}
        ) as resp:
            body = await resp.text()
            if resp.status == 200:
                if self.last_fix_time is not None:
                    LOG.info("Fix interval: %ss", int(fix_time - self.last_fix_time))
                self.last_fix_time = fix_time
                LOG.info("Posted %.6f,%.6f (fix %ss old)",
                         lat, lng, int(time.time() - fix_time))
            else:
                LOG.error("CalTopo rejected report: HTTP %s %s", resp.status, body)

    async def _keepalive(self, tracker) -> None:
        """Refresh LIVE while a deployment is on; hard-stop at max_live_seconds."""
        try:
            while True:
                # Poll at the re-arm cadence; a live deployment only needs a
                # refresh every keepalive_seconds, but a lost one wants picking
                # up the moment coverage returns.
                await asyncio.sleep(min(self.rearm_seconds, self.keepalive_seconds))
                if not self.intent_on:
                    continue
                if (self.battery_log_seconds
                        and time.time() - self.last_battery_log >= self.battery_log_seconds):
                    await self._log_battery("")
                if not self.live_active:
                    offline = time.time() - (self.lost_since or time.time())
                    if offline > self.rearm_max_seconds:
                        LOG.warning(
                            "Giving up re-arming %s after %.0f min offline — "
                            "deployment considered over",
                            self.call_sign(self.device_id or "?"), offline / 60)
                        await self._log_battery("END")
                        self.intent_on = False
                        self.lost_since = None
                        self.device_id = None
                        self._reset_live_timer()
                        continue
                    try:
                        await self._live_command(tracker, True)
                        LOG.info("Re-arm sent (%.0fs offline)", offline)
                    except TractiveError as err:
                        LOG.info("Re-arm failed — %r (%.0fs offline)", err, offline)
                    continue
                if time.time() - self.last_keepalive < self.keepalive_seconds:
                    continue
                self.last_keepalive = time.time()
                elapsed = time.time() - (self.deployment_started or time.time())
                if self.max_live_seconds and elapsed > self.max_live_seconds:
                    LOG.warning(
                        "Deployment exceeded %sh — turning LIVE off to save collar battery",
                        self.max_live_seconds // 3600,
                    )
                    try:
                        await self._live_command(tracker, False)
                    except TractiveError:
                        LOG.exception("Failed to turn LIVE off at cap")
                    continue
                try:
                    state = await self._live_command(tracker, True)
                    # INFO on purpose: this line is the proof the 60-min timer
                    # is being reset (Tractive's own "remaining" each time).
                    LOG.info("LIVE keepalive OK — Tractive timer remaining %ss",
                             state.get("remaining", "?"))
                except TractiveError:
                    LOG.exception("LIVE keepalive failed")
        except asyncio.CancelledError:
            pass

    # ---- one-shot commands ------------------------------------------------

    def parse_export_date(self, spec: str) -> datetime:
        tz = ZoneInfo(self.tz)
        today = datetime.now(tz).replace(hour=0, minute=0, second=0, microsecond=0)
        if spec == "today":
            return today
        if spec == "yesterday":
            return today - timedelta(days=1)
        for fmt in ("%y%m%d", "%Y-%m-%d"):
            try:
                return datetime.strptime(spec, fmt).replace(tzinfo=tz)
            except ValueError:
                continue
        sys.exit(f"Unrecognized date {spec!r} — use today, yesterday, yymmdd, or YYYY-MM-DD")

    async def export(self, spec: str, out: str | None) -> None:
        day = self.parse_export_date(spec)
        t_from, t_to = day.timestamp(), (day + timedelta(days=1)).timestamp()
        async with Tractive(self.email, self.password) as client:
            tracker = await self.resolve_tracker(client)
            data = await tracker.positions(t_from, t_to, "json_segments")

        segments = data if isinstance(data, list) else data.get("positions", [])
        if segments and isinstance(segments[0], dict):
            segments = [segments]  # flat list of points -> one segment
        points = sum(len(s) for s in segments)
        if not points:
            sys.exit(f"No recorded positions for {day.date()} — nothing to export.")

        def trkpt(p: dict) -> str:
            lat, lng = p["latlong"][0], p["latlong"][1]
            iso = datetime.fromtimestamp(p["time"], tz=timezone.utc).strftime(
                "%Y-%m-%dT%H:%M:%SZ")
            ele = f"<ele>{p['alt']}</ele>" if p.get("alt") is not None else ""
            return f'      <trkpt lat="{lat}" lon="{lng}">{ele}<time>{iso}</time></trkpt>'

        name = f"{self.device_base}-{day.strftime('%y%m%d')}"
        segs = "\n".join(
            "    <trkseg>\n" + "\n".join(trkpt(p) for p in seg if p.get("latlong")
                                         and p.get("time")) + "\n    </trkseg>"
            for seg in segments if seg
        )
        gpx = (
            '<?xml version="1.0" encoding="UTF-8"?>\n'
            '<gpx version="1.1" creator="tractive-caltopo-bridge" '
            'xmlns="http://www.topografix.com/GPX/1/1">\n'
            f"  <trk>\n    <name>{name}</name>\n{segs}\n  </trk>\n</gpx>\n"
        )
        path = os.path.abspath(out or f"{name}.gpx")
        with open(path, "w", encoding="utf-8") as fh:
            fh.write(gpx)
        first = datetime.fromtimestamp(segments[0][0]["time"], tz=ZoneInfo(self.tz))
        last = datetime.fromtimestamp(segments[-1][-1]["time"], tz=ZoneInfo(self.tz))
        print(f"Exported {points} points across {len(segments)} segment(s), "
              f"{first.strftime('%H:%M')}–{last.strftime('%H:%M %Z')} on {day.date()}")
        print(path)

    async def _confirm_off(self, tracker) -> None:
        """Make --off win even if the worker reads it as a 60-min timeout.

        A stop that lands within TIMEOUT_TOLERANCE_SECONDS of Tractive's LIVE
        expiry (only possible when the worker's keepalive has been failing)
        looks like a timeout to the worker, which re-arms. Watch for LIVE
        coming back and send off once more: right after a re-arm the timer is
        fresh, so the worker reads the second off as an operator stop.
        OFF_CONFIRM_SECONDS=0 skips the check.
        """
        window = int(os.environ.get("OFF_CONFIRM_SECONDS", "60"))
        if window <= 0:
            return
        sent_at = time.time()
        resent = False
        print(f"Confirming LIVE stays off (~{window}s)…", flush=True)
        while time.time() - sent_at < window:
            await asyncio.sleep(15)
            # The last pre-off LIVE fix is still young for ~20s; ignore it.
            if time.time() - sent_at < 30:
                continue
            try:
                fix_time = (await tracker.pos_report()).get("time")
            except TractiveError:
                continue
            if fix_time and fix_time > sent_at and time.time() - fix_time <= LIVE_FIX_AGE_SECONDS:
                if resent:
                    print("WARNING: LIVE is back on after two off commands — "
                          "check the worker logs and turn LIVE off in the app.")
                    return
                LOG.warning("LIVE came back after --off (worker read it as a "
                            "timeout) — sending off again")
                await tracker.set_live_tracking_active(False)
                sent_at, resent = time.time(), True

    async def command(self, mode: str) -> None:
        async with Tractive(self.email, self.password) as client:
            tracker = await self.resolve_tracker(client)
            if mode == "on":
                state = await tracker.set_live_tracking_active(True)
                LOG.info("LIVE tracking ON requested: %s", state)
                print(f"Deployment started — today's call sign is "
                      f"{self.call_sign(self.dated_device_id())}. Add it to the "
                      "incident map as a live track (Fleet/Email/Other) EARLY; "
                      "tracks do not backfill.")
            elif mode == "off":
                state = await tracker.set_live_tracking_active(False)
                LOG.info("LIVE tracking OFF requested: %s", state)
                await self._confirm_off(tracker)
                print("Deployment ended — feed is silent. The track finalizes "
                      "to a plain line on subscribed maps within ~24h.")
            elif mode == "status":
                details = await tracker.details()
                report = await tracker.pos_report()
                latlong = report.get("latlong")
                age = int(time.time() - report["time"]) if report.get("time") else None
                # details() carries no live_tracking field, so LIVE is inferred
                # from the fix clock: 4s means LIVE, minutes means default mode.
                if age is None:
                    live = "UNKNOWN (no fix on record)"
                elif age <= LIVE_FIX_AGE_SECONDS:
                    live = f"ON (fix {age}s ago — 4s LIVE clock)"
                elif details.get("state_reason") == "OFF_PET_POWER_SAVING":
                    live = f"OFF — collar powered off or off the dog ({age // 60} min silent)"
                else:
                    live = (f"OFF or out of cell — last fix {age // 60} min ago "
                            "(default-mode interval, not LIVE)")
                try:
                    pct = (await tracker.hw_info()).get("battery_level")
                except Exception:
                    pct = None
                battery = f"{pct}%" if pct is not None else details.get("battery_state")
                print(f"tracker: {tracker._id}  state: {details.get('state')} "
                      f"({details.get('state_reason')})  battery: {battery}")
                print(f"LIVE: {live}")
                print(f"today's call sign: {self.call_sign(self.dated_device_id())}")
                if latlong:
                    print(f"last fix: {latlong[0]:.6f},{latlong[1]:.6f}  ({age}s ago)")
            elif mode == "once":
                async with aiohttp.ClientSession() as http:
                    self.intent_on = True
                    await self._post(report_from(await tracker.pos_report()), http)


def report_from(pos_report: dict) -> dict:
    return {"time": pos_report.get("time"), "latlong": pos_report.get("latlong")}


async def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    group = parser.add_mutually_exclusive_group()
    group.add_argument("--on", action="store_true", help="start a deployment (enable LIVE)")
    group.add_argument("--off", action="store_true", help="end a deployment (disable LIVE)")
    group.add_argument("--status", action="store_true", help="show LIVE state + last fix")
    group.add_argument("--once", action="store_true", help="post latest fix once (test)")
    group.add_argument("--export", metavar="DATE",
                       help="export a day's positions as GPX "
                            "(today | yesterday | yymmdd | YYYY-MM-DD)")
    parser.add_argument("--out", metavar="PATH",
                        help="output file for --export (default {DEVICE_ID}-{yymmdd}.gpx)")
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    bridge = Bridge()

    if args.export:
        await bridge.export(args.export, args.out)
        return
    if args.on or args.off or args.status or args.once:
        mode = "on" if args.on else "off" if args.off else "status" if args.status else "once"
        # Tractive throttles logins after a day of keeper polls: the token reply then has
        # no user_id and aiotractive raises TractiveError(KeyError). Back off and retry
        # instead of failing the command (friction ^mmwic78sz, 2026-11-16).
        for attempt, wait in enumerate((0, 20, 60, 120)):
            if wait:
                LOG.warning("Tractive login failed; retrying in %ss (%d/3)", wait, attempt)
                await asyncio.sleep(wait)
            try:
                await bridge.command(mode)
                return
            except UnauthorizedError:
                raise  # bad password: never hammer the login
            except TractiveError as err:
                last = err
        sys.exit(f"Tractive login still failing after 4 tries ({last!r}) — likely "
                 "rate-limited; try again in ~15 min.")

    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, bridge.stop.set)
    await bridge.run()


if __name__ == "__main__":
    asyncio.run(main())
