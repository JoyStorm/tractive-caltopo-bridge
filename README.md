# tractive-caltopo-bridge

Put a SAR dog's Tractive GPS collar on a live CalTopo map — **only while
you're actually deployed.**

Search-and-rescue teams run their incident maps in [CalTopo](https://caltopo.com).
A K9's Tractive collar only shows position inside the Tractive app — visible to
the handler, invisible to the team. This bridge relays the collar's fixes to a
CalTopo live track, so the dog draws a real track on the map the team is
already using.

## The switch: Tractive LIVE mode

The bridge is **off by default** and posts nothing. Tractive's own LIVE
tracking is the on/off switch:

- **Start a deployment:** turn LIVE on in the Tractive app (or run
  `bridge.py --on`). The bridge notices within seconds and starts relaying
  every fix to CalTopo.
- **End a deployment:** turn LIVE off (or `bridge.py --off`). The feed goes
  silent.

This means the handler's existing muscle memory — opening Tractive on a
callout — is the control surface. No extra app, no dashboard, works at 3am.

The bridge re-asserts LIVE during a deployment, so **a deployment never times
out mid-search** — LIVE stays on until someone turns it off in the app or runs
`--off`. If you'd rather have a hard auto-stop as battery protection, set
`MAX_LIVE_SECONDS` (e.g. `28800` for 8h; `0` = no cap, the default).

**The 60-minute LIVE timeout.** Tractive switches LIVE off 3600 s after it was
last armed or refreshed (the command reply reports `timeout: 3600`). A LIVE-on
sent while LIVE is already active resets that timer (`started_at` stays the
same), so the worker re-sends it every `KEEPALIVE_SECONDS` (240) and logs
`LIVE keepalive OK — Tractive timer remaining …s`. Two things make sure it
keeps working:

- **Rejected token → log in again.** Some hours after the worker logs in,
  Tractive starts answering its commands with `403 Forbidden`, once newer
  logins on the same account have replaced its token. Before this fix every
  keepalive failed this way and LIVE died at exactly 60 min. The worker now
  drops the token, logs in again (at most every 5 min) and retries.
- **Timeout ≠ operator stop.** If LIVE still goes off while the collar is
  plainly reachable, and it happens within 2 min of the expected expiry (last
  confirmed arm/refresh + timeout), the worker treats it as a timeout: it logs
  `LIVE TIMEOUT … re-armed, same track` and re-arms at once on the same call
  sign. Any other LIVE-off with a fresh fix is still an operator stop. `--off`
  always wins: after sending off it watches for ~60 s
  (`OFF_CONFIRM_SECONDS`, 0 = skip), and if the worker re-armed (a stop that
  happened to land on the 60-min mark) it sends off again, which the worker then
  reads as a stop. An app stop in that same 2-min window gets re-armed once;
  stop it again.

**Losing cell does not end a deployment.** Out of coverage, Tractive reports
LIVE as off — indistinguishable from an operator switching it off. The bridge
ends the deployment only when the collar is demonstrably still reachable (a
fix newer than 20s and no `reconnecting` flag); otherwise it stays armed and
re-arms every `REARM_SECONDS` (60) for up to `REARM_MAX_SECONDS` (7200) until
coverage returns. The track id is preserved across the outage, so a reconnect
continues the same CalTopo track rather than splitting it, and fixes are
relayed whenever a deployment is armed — a coarse default-mode track beats a
dead one. The worker also adopts a deployment already running when it boots,
so a restart mid-search doesn't strand it.

Note that no cell means no live track at all: the collar records offline at
the coarse default interval (~2–3 min, not the 4s LIVE clock) and uploads
later, so `--export` afterwards is the reliable record in backcountry terrain.

## Every deployment is its own track

A CalTopo map that adds a live track stays subscribed to that call sign
forever — with a fixed call sign, the dog reappears live on last month's
incident map the next time you deploy (like an ADS-B plane that shows up
whenever it flies). So the bridge mints a **dated device id per deployment**:
when a deployment starts it appends the date, `{DEVICE_ID}-yymmdd`, e.g.
call sign `TEAM1-Dog-260804`. `bridge.py --on` and `--status` print the
day's call sign; that's what the team adds to the incident map.

Old maps' subscriptions point at an id that never reports again, so CalTopo
finalizes the live track into a plain line object ~24h after its last fix —
a permanent record of that search, and nothing more ever draws on it. The
date is taken in `BRIDGE_TZ` (default `America/Los_Angeles`) so the call
sign matches the operational day, not UTC.

## How it works

```
Tractive collar -> Tractive event channel (push) -> bridge -> CalTopo live track
```

- Holds Tractive's real-time channel open via
  [aiotractive](https://github.com/zhulik/aiotractive) (the reverse-engineered
  app API — Tractive publishes no official one). Positions and LIVE-state
  changes arrive pushed; there is no polling loop.
- Posts to CalTopo's position-report endpoint
  (`https://caltopo.com/api/v1/position/report/{GROUP}?id={DEVICE}&lat=..&lng=..`)
  only when the fix timestamp changes — no duplicate points.

## CalTopo setup (once per map)

In CalTopo: map → add **live track** → Track Details → Type
`Fleet, Email, Other`. The **Call Sign** is the routing key — CalTopo splits it
at the first hyphen as `{GROUP}-{DEVICE}` (e.g. `TEAM1-Dog-260804`, where the
device id is `Dog-260804`). Use the day's call sign printed by `--on` /
`--status`. The **Label** is what shows on the map, independent of the call
sign.

Notes learned in the field:

- Save the track **before** positions arrive — earlier reports don't bind, and
  tracks do **not** backfill. Add the track early in an incident.
- Any team member can add the call sign to their own map; the bridge doesn't
  know or care how many maps subscribe.
- The endpoint has no authentication — the call sign is the only routing
  secret. Off-by-default means it only matters during a deployment, but still
  don't publish your real one.

## Running

```sh
python3 -m venv .venv && .venv/bin/pip install -r requirements.txt
cp .env.example .env    # fill in credentials + call sign
.venv/bin/python bridge.py            # the relay worker (deploy this)
.venv/bin/python bridge.py --status   # LIVE state + last fix
.venv/bin/python bridge.py --on       # start a deployment
.venv/bin/python bridge.py --off      # end a deployment (confirms ~60s)
.venv/bin/python bridge.py --once     # post one fix (test the CalTopo side)
.venv/bin/python bridge.py --export yesterday   # a day's track as GPX
```

`--export` pulls a day's recorded positions from Tractive's stored history
(`today | yesterday | yymmdd | YYYY-MM-DD`; `--out PATH` to choose the file).
The collar records fixes even with no cell service and uploads them once it's
back in coverage — so a search in a dead zone, where live tracking couldn't
work at all, can still be recovered afterward as a GPX file to share or
import wherever you choose. Nothing touches any CalTopo map.

Credentials are the Tractive app login — keep them in `.env` (gitignored)
locally or your host's environment-variable settings in production. Never
commit them.

### Deploying (Sevalla or any worker host)

The worker is a plain long-lived process — e.g. a
[Sevalla](https://sevalla.com) **Background Worker** deployed from this repo
(the `Procfile` provides the start command; Nixpacks needs it). Set the
`.env.example` variables in the host's environment UI. The worker itself is
always running; whether it *reports* is governed entirely by LIVE mode.

## License

MIT
