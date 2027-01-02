#!/usr/bin/env python3
"""
Worbus hub — a headless Spotify-Connect-style relay for Navidrome clients.

See ../PROTOCOL.md for the wire protocol. The hub owns the *session intent*
(queue, order, repeat/shuffle, which device is active) and routes commands to
the active receiver; audio never flows through here — receivers stream from
Navidrome themselves. State is persisted so the queue survives restarts, and
(optionally) mirrored to Navidrome's native savePlayQueue for other clients.

Stdlib + `websockets` only. Python 3.11+.
"""
from __future__ import annotations

import asyncio
import contextvars
import dataclasses
import hashlib
import hmac
import http
import ipaddress
import json
import math
import os
import random
import re
import secrets
import signal
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from collections import OrderedDict, deque
from dataclasses import dataclass, field
from typing import Any, Callable, Optional

import websockets

# --------------------------------------------------------------------------- #
# Config (all via env so the container is 12-factor)
# --------------------------------------------------------------------------- #
HOST = os.environ.get("HUB_HOST", "0.0.0.0")
PORT = int(os.environ.get("HUB_PORT", "4790"))
# Plain-HTTP health endpoint (for Docker HEALTHCHECK / uptime probes). Defaults to PORT+1.
HEALTH_PORT = int(os.environ.get("HUB_HEALTH_PORT", str(PORT + 1)))
TOKEN = os.environ.get("HUB_TOKEN", "")
# Running with no token used to be a warning. It shouldn't be: the WebSocket is a full
# administrative surface even when the HTTP proxies correctly disable themselves without
# one. Anybody who can reach the port can enumerate devices and sessions, rewrite the
# queue, transfer playback, and claim an existing device id — registration deliberately
# supersedes the socket already holding it (close 4003). This hub is documented as sitting
# behind a publicly reachable server, so the default has to be "refuse to start".
#
# The escape hatch is explicit and loopback-only: a LAN experiment can set
# HUB_ALLOW_INSECURE_NO_AUTH=true, and then HUB_HOST must be a loopback address.
ALLOW_INSECURE_NO_AUTH = os.environ.get("HUB_ALLOW_INSECURE_NO_AUTH", "").lower() in (
    "1", "true", "yes", "on")
STATE_PATH = os.environ.get("HUB_STATE", "/data/state.json")
# Drop known devices not seen within this many days. 0 = keep forever.
# Runs on load AND on a periodic sweep (DEVICE_SWEEP_INTERVAL): without the sweep a
# long-lived hub accretes a picker row per device that ever connected — including a
# `cast-<id>` for every speaker ever seen on any network the bridging client visited.
# Since Worbus P2 a device's sign-in goes with it (`_prune_device_auth`), so 0 also
# keeps every credential forever. Unset or blank is the default, 7 (R19): a blank
# line in a copied .env used to read as 0.
DEVICE_TTL_DAYS = float((os.environ.get("HUB_DEVICE_TTL_DAYS") or "").strip() or "7")
DEVICE_SWEEP_INTERVAL = 3600.0  # seconds between stale-device sweeps

NAVIDROME_URL = os.environ.get("NAVIDROME_URL", "").rstrip("/")
MIRROR_PLAYQUEUE = os.environ.get("HUB_MIRROR_PLAYQUEUE", "true").lower() == "true"
ND_USER = os.environ.get("HUB_ND_USER", "")
ND_PASS = os.environ.get("HUB_ND_PASS", "")

# --- device sign-in (Worbus P2, design §6.2; PROTOCOL §3) ---
# The legacy shared HUB_TOKEN, in a hello or as a client's HTTP bearer, is still
# accepted as the primary user (HUB_ND_USER) while this is true, so clients that
# predate sign-in keep working through the upgrade. Packaging turns it off for a
# stranger's server. lb-bot's inbound callbacks (/lb/notify, /lb/fill, /lb/index)
# authenticate with HUB_TOKEN whatever this says: it is the service secret (R3).
ACCEPT_SHARED_TOKEN = os.environ.get("HUB_ACCEPT_SHARED_TOKEN", "true").strip().lower() \
    not in ("0", "false", "no", "off")
SIGNIN_PATH = "/hub/signin"
SIGNOUT_PATH = "/hub/signout"
SIGNIN_ND_TIMEOUT = 8.0       # the Navidrome getUser check; past it, navidrome_unreachable
# Ruling 11: the sign-in check and its user-list read (Q-136) share one budget, so a
# slow Navidrome's sign-in still answers inside the apps' 15 s; the read gets what is
# left of it, at most SIGNIN_LIST_MAX_S, and SIGNIN_REST_S is kept for the rest of
# the sign-in and the answer's way back.
SIGNIN_BUDGET_S = 10.0
SIGNIN_LIST_MAX_S = 3.0
SIGNIN_REST_S = 0.5
SIGNIN_REFUSALS_MAX = 5       # refused sign-ins per (address, username) ... (R1)
SIGNIN_REFUSALS_WINDOW = 600.0  # ... in this sliding window; the next one answers 429
SIGNIN_SALT_MIN = 6
SIGNIN_STR_MAX = 128          # username, salt, deviceId, name, platform
# What a hello whose credential is unknown or revoked is told, before close 4005.
SIGNED_OUT_FRAME = {"t": "error", "code": "signed_out",
                    "message": "Signed out of the Worbus Server."}
# How old a user's flags may get (design §6.1): re-read on that user's connect or
# lb call when older, and every this often while any socket is open. It is also
# the back-off: at most one read is ATTEMPTED per this interval, whatever its
# outcome, so a Navidrome that is down or rate-limiting the service account's
# login (R10) hears from the hub once per interval, not once per hello or lb call.
# The env override exists for the suites only.
USER_REFRESH_SECS = float(os.environ.get("HUB_USER_REFRESH_SECS", "600") or "600")
USER_REFRESH_TIMEOUT = 8.0    # each native-API call of a refresh

# --- discovery (Worbus P3, design §6.1, §6.2; PROTOCOL §3 and "Addresses") ---
# What a client may learn about this server before it holds a credential, and the
# one address the hub hands to a signed-in device. Both are read raw here and
# decided by `startup_config_refusal` (a bad value stops the hub at start), so
# the code below sees only values that passed.
INFO_PATH = "/hub/info"
HUB_NAME_RAW = os.environ.get("HUB_NAME")                # None = unset
HUB_PUBLIC_URL_RAW = os.environ.get("HUB_PUBLIC_URL")    # None or blank = unset
HUB_NAME_DEFAULT = "Worbus Server"
HUB_NAME_MAX = 40
# The side file holding the server's identity, beside HUB_STATE: not inside
# state.json, so a rollback to the project 2 hub, which rewrites that file, cannot
# drop it (design §6.1).
SERVER_ID_SUFFIX = ".server-id"
_SERVER_ID_RE = re.compile(r"[0-9a-f]{32}")
# `.env.example`'s commented placeholder for HUB_PUBLIC_URL: a copy uncommented
# as it is would hand every client an address that is not this server.
_PUBLIC_URL_EXAMPLE = "wss://hub.example.com"

# Worbus P4 (design §6.7): the release this hub belongs to, set by the server image's
# build args. `welcome.server.version` carries the display form, `0.4.0 (678af87)`;
# unset (a plain hub, a suite) means no `version` key at all. `/hub/info` never
# carries it: it says nothing a stranger's scan could use.
WORBUS_VERSION_RAW = os.environ.get("WORBUS_VERSION")
WORBUS_COMMIT_RAW = os.environ.get("WORBUS_COMMIT")


def server_version(version: Optional[str], commit: Optional[str]) -> Optional[str]:
    """`0.4.0 (678af87)` from WORBUS_VERSION and WORBUS_COMMIT, or None when the
    version is unset or blank. The commit is cut to its 7-character short form; with
    no commit the version stands alone."""
    v = (version or "").strip()
    if not v:
        return None
    c = (commit or "").strip()[:7]
    return f"{v} ({c})" if c else v


SERVER_VERSION = server_version(WORBUS_VERSION_RAW, WORBUS_COMMIT_RAW)

# AudioMuse-AI core (Tier 2) — proxied over this same port so clients never hold
# the AudioMuse token or the Navidrome password. Unset URL = proxy disabled.
AUDIOMUSE_URL = os.environ.get("AUDIOMUSE_URL", "").rstrip("/")
AUDIOMUSE_TOKEN = os.environ.get("AUDIOMUSE_TOKEN", "")

# lb-bot (library-gap intelligence) — proxied for the same reasons plus one more:
# its Flask API has no authentication at all and binds 0.0.0.0:8899, so it can
# never be exposed directly. Unset URL = proxy disabled, clients hide the feature.
LBBOT_URL = os.environ.get("LBBOT_URL", "").rstrip("/")
# Where a PERSON opens lb-bot's own web UI — advertised to clients as `webUrl`
# (in `welcome.lb`, the `lb` frame and /lb/status) so a screen that has to hand
# the user over to lb-bot's workspace can link straight to it. Defaults to
# LBBOT_URL, which on a LAN setup is the same address; set it when people reach
# lb-bot through something else (a reverse proxy, a hostname). It is only a
# link: nothing is proxied through it and it grants nothing the hub token does
# not already reach on the same network. A LOOPBACK LBBOT_URL is never offered
# (Worbus P4, design §6.4): inside the Worbus Server container lb-bot is
# http://127.0.0.1:8899, which opens nothing on a phone, so with LBBOT_WEB_URL
# unset the hub sends "" and each client builds the link from its own server
# address (home network only).
LBBOT_WEB_URL = os.environ.get("LBBOT_WEB_URL", "").rstrip("/")

# yt-dlp preview sidecar — turns "what does this album I don't own sound like"
# into a playable track. The hub proxies its CONTROL plane only (/preview/resolve,
# /preview/status): ordinary buffered JSON, which is exactly what HttpProxy is for.
# The AUDIO never enters this process; clients fetch it from the sidecar directly.
# The reason is measured, not stylistic — see the comment on PreviewProxy.
PREVIEW_URL = os.environ.get("PREVIEW_URL", "").rstrip("/")
# The address a CLIENT can reach the sidecar's /stream on, which is not the same
# thing as the address the HUB reaches it on: PREVIEW_URL is typically an internal
# Docker hostname. Unset means previews still play for a client that can route to
# PREVIEW_URL itself, but a Chromecast cannot — so the hub advertises
# `previewCastable: false` and both clients refuse a cast transfer while an `ext:`
# track is queued, rather than letting the speaker play silence.
PREVIEW_PUBLIC_URL = os.environ.get("PREVIEW_PUBLIC_URL", "").rstrip("/")
# The stream-URL capability secret, shared with the sidecar and DELIBERATELY NOT
# HUB_TOKEN. A Chromecast fetches streamUrl itself and sends no headers, so the
# credential has to live in the URL — and HUB_TOKEN is the whole administrative
# surface of this hub, which must never appear in one. This secret authorises
# exactly one thing: reading one `ext:` id's audio until `exp`.
PREVIEW_SECRET = os.environ.get("PREVIEW_SECRET", "")
PREVIEW_TTL = int(os.environ.get("PREVIEW_TTL", str(6 * 3600)))

DEBUG = os.environ.get("HUB_DEBUG", "").lower() in ("1", "true", "yes")

# How long a bridge's reachability verdict stays authoritative. Bridges re-assert
# every DEVICE_STATE_INTERVAL (30 s, client-side); past this the last verdict is
# treated as unknown rather than kept asserting a speaker is up or down forever.
REACHABLE_TTL_MS = 90_000

PING_INTERVAL = 10  # seconds (matches Feishin's heartbeat)
PING_TIMEOUT = 10
RELEASE_TIMEOUT = 1.5  # seconds to wait for an old device to hand off
# Seconds to wait for a transfer target to confirm it actually started the queue.
# Generous on purpose: a Chromecast bridge may have to connect, LAUNCH the receiver
# app and fetch the first bytes. Shorter than the ~22 s a failed cast load can take,
# which is precisely the window this exists to close.
LOAD_TIMEOUT = 10.0
PROGRESS_THROTTLE = 1.0  # seconds between fanned-out progress broadcasts
INTENT_GRACE = 2.0  # seconds during which receiver reports can't contradict a
                    # fresh user play/pause intent (guards against stale
                    # in-flight 1 Hz reports flipping the state back)
# The command echo (PROTOCOL §5.2-5.3). A receiver advertising the cap "cmdEcho" gets
# a `seq` on every directive that changes what its next report says, and names the
# last one it has carried out in `report.applied`. A report is then judged by that
# number instead of by INTENT_GRACE: the clock guessed how long a receiver needs,
# and was wrong both ways (it believed a late stale sample and distrusted an early
# true one). The clock stays for every device without the cap.
ECHO_CAP = "cmdEcho"
ECHO_CMDS = frozenset({"load", "play", "pause", "seek", "jump", "queueChanged", "clear"})
# A receiver that never confirms a directive must not be distrusted for ever. Once
# the OLDEST unconfirmed one is this old the device goes back to the INTENT_GRACE
# rule until it catches up. A guard against a receiver that breaks its contract,
# not the mechanism: both clients can hold a pause behind a load for ~8.5 s.
ECHO_BACKSTOP = 12.0
# What this hub understands beyond the base protocol, advertised in `welcome` so a
# client can tell a hub that will echo, and will ack, from one that silently
# ignores the cap and the `cid`. The last two matter the same way: an older hub
# reads `act:volume` with a `target` as "the ACTIVE device's volume" and answers
# `act:sleepTimer` with `bad_action`, so a client sends neither without them.
# `station` (§18): the station engine, `session.stationId`, `setQueue.stationId`
# and the `station` frame. Without it a client runs its own radio and autoplay.
# `stationEdits` (§18.2): a `character` or `stop` signal with `apply` edits the
# bound station's queue here, for every device; without it each client edits the
# rows it fetched itself.
# `playOrder` (W1, decision D1): under shuffle the PLAYING device owns play order.
# A device with the cap of the same name publishes `shuffle` + `order` with its
# `setQueue`, and this hub steps that order; see PLAY_ORDER_CAP.
# `wishlistKind` (gaps asks): the hub forwards the wishlist add's `kind`. An older
# hub drops it, so a gaps ask would reach lb-bot as an album ask and download a
# whole album the library already partly owns; without it a client offers no gaps ask.
HUB_FEATURES = ["cmdEcho", "actAck", "volumeTarget", "sleepTimer", "station",
                "stationEdits", "playOrder", "wishlistKind", "outsideCovers"]
# "I publish my play order and adopt yours." Between this hub and a device that
# says so: its `act:setQueue` carries `shuffle` + `order` (a permutation of that
# frame's rows, in play order; null when not shuffled), which replace the session's
# while it is the active device (or is promoted by that act), and every `load`,
# `queueChanged` and `setShuffle` it is sent carries the session's `shuffle` +
# `order`, which it adopts verbatim. `_do` adds them, nowhere else. A device without
# the cap (0.7.0, the cast bridges) gets today's frames and today's hub-made order.
PLAY_ORDER_CAP = "playOrder"
PLAY_ORDER_CMDS = frozenset({"load", "queueChanged", "setShuffle"})
# "I apply `do:setVolume` while I am not the playing device." Only a device that
# says so on its current connection is sent one while idle (PROTOCOL §5.1): to
# anything else the directive would be a level recorded here and applied nowhere.
IDLE_VOLUME_CAP = "idleVolume"
# The sleep timer (PROTOCOL §5.1): one for the whole session, held here, so it is
# the same timer on every device and runs out whether or not the device that set
# it is still awake. A day is the most it is set for.
SLEEP_MINUTES_MAX = 1440
# How long one of its minutes lasts. 60 everywhere but in a test, which cannot
# wait a minute per case.
SLEEP_MINUTE_S = float(os.environ.get("HUB_SLEEP_MINUTE_S", "60") or "60")
# Acknowledged acts (PROTOCOL §5.1, §5.4). An act carrying `cid` is answered with
# an `ack` to its sender. Never `id`: eight actions use that for a track, a saved
# queue or a mix.
CID_MAX = 64
# The acts that change the session. While a transfer is being carried out they are
# HELD (PROTOCOL §7): applied in the middle of one they are sent to the device
# being abandoned and then overwritten when the handoff commits, which is an act
# accepted and then undone.
HELD_ACTIONS = frozenset({"setQueue", "enqueue", "clear", "remove", "move", "play",
                          "pause", "playpause", "next", "previous", "jump", "seek",
                          "repeat", "shuffle"})
# Of those, the ones a handoff can simply carry: the load it sends takes a play
# state and a position, so the new device never starts what was already stopped.
FOLDED_ACTIONS = frozenset({"play", "pause", "playpause", "seek"})
MIRROR_DEBOUNCE = 2.5  # seconds to coalesce rapid savePlayQueue mirror writes
SAVED_QUEUES_MAX = 20  # rolling saved-queue history cap (matches both clients)
# "Mixed for You" — persistent regenerating recipes (PROTOCOL §17). A saved queue
# stores a RESULT; a mix stores a RECIPE, and each client regenerates it with the
# engine it has. Since §18 (2026-10-16) the hub has one: a `station` recipe, and on
# a client with stations `similar`/`fingerprint`/`adaptive` too, play through a
# station computed here. The hub still stores the recipe only, never its result.
MIXES_MAX = 30  # cap, evicted by updatedAt exactly like saved queues
# The generator each recipe names. A client that meets an unknown kind hides the
# row rather than guessing, so this list is additive-only.
MIX_KINDS = ("similar", "fingerprint", "adaptive", "genre", "artist", "station")
# AudioMuse's three Mood Flow characters, the legacy names of the station
# characters (§17.1, §18): a mix carries `character` and this name beside it.
MIX_MOODS = ("EchoMatch", "SteadyVibes", "TransitionMaestro")
MIX_SEED_IDS_MAX = 8  # a custom radio's artists (P5)
MIX_COUNT_MAX = 500  # a recipe asks for a queue, not a library dump
SQ_PROGRESS_THROTTLE = 5.0  # seconds between cursor writes to the current saved-queue record
TOMBSTONE_MAX = 200  # remembered saved-queue deletions (so a client re-sync can't resurrect)
SAVED_QUEUE_SONGS_MAX = 1000  # per-record track cap for CLIENT-SUPPLIED history (syncSavedQueues)
# Reload ceiling. Records the hub built itself from a live queue are uncapped (the session
# queue is), so re-reading state.json must not truncate one — this is only a sanity bound.
SAVED_QUEUE_SONGS_HARD_MAX = 20000
SQ_STR_MAX = 512  # longest accepted string field inside a client-supplied saved-queue record
POSITION_SAVE_THROTTLE = 10.0  # seconds between state writes driven by position-only reports
# state.json is rewritten whole, unsynced, on every session broadcast — fine for
# what clients re-push or the hub rebuilds (saved queues, session, devices,
# lbIndex), not for the two collections that exist nowhere else: `mixes` and the
# `deletedSavedQueues` tombstones. A second copy of the file is therefore kept
# beside it and fsynced, rewritten only when one of those two changes. Same
# format as state.json, so `_load` reads either; an older hub ignores it.
STATE_BACKUP_SUFFIX = ".bak"
STATE_BACKUP_FLUSH_TIMEOUT = 3.0  # seconds a graceful stop waits for a backup in flight
# Worbus P2 (design §6.3): every user but the primary one (HUB_ND_USER) keeps their
# station side files in this directory beside state.json, as `<key>.history` and
# `<key>.stations`. The primary user's stay at today's `<HUB_STATE>.history` /
# `.stations`, so a rollback to a hub without user spaces finds them.
USERS_DIR_SUFFIX = ".users"
# Worbus P2 R37: a user Navidrome no longer has is archived, never deleted and never
# handed to the next holder of the name. Their space goes to state.json's
# `archivedUsers` under `<key>@<unix time>`, and their station side files move into
# this directory beside state.json, under that archive key's stem (a directory of
# its own, so an archive can never collide with a live user named `bob@1762...`).
ARCHIVE_DIR_SUFFIX = ".archive"

# --- proxy tuning (shared by the AudioMuse and lb-bot proxies) ---
PROXY_MAX_INFLIGHT = 4      # concurrent upstream calls PER PROXY (each of the three
                            # proxies has its own pool); a hung core must not eat the
                            # default thread pool and stall the 1 Hz progress fan-out
# A second, small pool for the routes a client POLLS (`/lb/album/status`,
# `/lb/fills`, `/lb/gap`) and for cancels. The default pool is first-come with
# no priority, so four `/lb/album/sources` fan-outs — up to 150 s each — held
# every slot and every status poll behind them queued until the handshake
# deadline dropped the socket with no answer at all. A poll must never wait on
# a search.
PROXY_FAST_INFLIGHT = 2
# A third pool, ONE slot, for the index mirror's sync pulls (`/lb/index/*`).
# Not the default pool, where a pull would queue behind 150 s source searches;
# not `fast`, where a client pulling its mirror from zero — dozens of 2 MB pages
# back to back — would starve the status polls that pool exists to protect.
# One slot because the pulls are sequential per client anyway and lb-bot reads
# every page under one lock; a second device pulling at the same moment waits
# (or is told `busy` and backs off with its cursor untouched), which is cheaper
# than two page reads contending for that lock.
PROXY_SYNC_INFLIGHT = 1
# How long a request may wait for a slot before the hub answers 503 `busy`
# itself. Waiting past the handshake deadline is the one outcome a client can
# do nothing with; a 503 it can show. Applies to the `fast` and `sync` pools.
PROXY_QUEUE_TIMEOUT_FAST = float(os.environ.get("PROXY_QUEUE_TIMEOUT_FAST", "10"))
PROXY_TIMEOUT = 20          # seconds per upstream socket op (urllib has one knob for
                            # connect+read); Tier 2 is in-memory lookups, so fail fast
PROXY_SLOW_TIMEOUT = 45     # for routes that are known to sit on a rate-limited third
                            # party (lb-bot's MusicBrainz-backed album lookups)
PROXY_SEARCH_TIMEOUT = 150  # for /lb/album/sources alone: it BLOCKS on a live
                            # Soulseek search while slskd fans out to peers and
                            # waits on them. Measured at 45.4s for one release
                            # group and documented in both clients as 30-90s, so
                            # PROXY_SLOW_TIMEOUT was not merely tight, it was
                            # below the median -- and a timeout here reads to the
                            # user as "lb-bot is busy", sending them to look at a
                            # service that is healthy and still searching.
                            # NOT /lb/gap/search: that starts a background task
                            # and returns at once, and its own long timeout is
                            # about contending for lb-bot's _review_lock.
PROXY_CACHE_TTL = 60.0      # shared result cache — both clients asking the same
                            # question cost one upstream call
PROXY_CACHE_TTL_LONG = 6 * 3600.0  # for effectively immutable upstream answers (a
                            # release's tracklist and editions do not change)
LB_ATTENTION_TTL = 20.0     # /lb/attention and /lb/activity (§15.6): lb-bot builds
                            # its gap view to answer (~1 s), every client asks on
                            # welcome and on fill frames, and a count 20 s old is fine
# Worbus P1, GET /lb/artist/discography while its `scan.state` is `running`: kept
# this long, so a page's 3 s poll (Navic) still sees the counts move while many
# polling clients cost lb-bot one read. And after a 2xx Scan now, for this long
# none of its answers is cached: lb-bot may answer the next GET before its scan
# says `running`, and that "no scan" must not stand for a minute.
LB_SCAN_RUNNING_TTL = 2.0
LB_SCAN_FRESH_WINDOW = 10.0
LB_SCREEN_ERROR_KEYS = ("error", "code", "down", "busy")   # what a failed screen read forwards
# Entries, across every route of one proxy — not bytes. 64 was sized for
# surfaces that ask one question per page open; a Discover screen asks several,
# and rotates the artist it seeds its similar-artists row from, so each rotation
# is a fresh key. Eviction drops the soonest-to-expire first, which means the
# 60s entries absorb the churn and the 6h ones (album/similar, album/releases,
# meta/*) survive it — but only while there is room for them at all.
PROXY_CACHE_MAX = 128
# Query params that mean "do not answer this from a cache". The client is
# explicitly asking for a re-fetch, and a cache hit is the precise thing it is
# trying to get past. lb-bot's own `?refresh=1` escape hatch was unreachable
# through the proxy twice over: `_filtered_params` drops any param a route does
# not list, and merely whitelisting it would not have been enough either — see
# the cache-key note in `HttpProxy.call`.
PROXY_NO_CACHE_PARAMS = ("refresh",)

PROXY_MAX_BODY = 256 * 1024        # largest client request body accepted
PROXY_MAX_RESPONSE = 4 * 1024 * 1024

# The hub's own view of whether lb-bot is up, carried in `welcome` so a client
# can gate its lb-bot surfaces without first awaiting a `/lb/status` round trip.
LB_PROBE_INTERVAL = 60.0
# Worbus P2 R20: a non-primary caller's write (any lb route but a GET) is
# forwarded only when lb-bot proved it reads the X-Worbus-* headers within this
# many seconds (an answer carrying `X-Worbus-Identity: 1`, or a health read
# saying `identity: 1`); otherwise one health read runs first. The per-answer
# proof of R17 comes AFTER the call, too late for a write that an older lb-bot,
# swapped in a moment ago, has already run as an admin. The env override exists
# for the suites only.
LB_IDENTITY_PROOF_MAX_S = float(os.environ.get("HUB_LB_IDENTITY_PROOF_MAX_S", "10") or "10")
# The hub's own probe asks `/api/health`, which answers in milliseconds, so it
# gets a short deadline of its own rather than PROXY_TIMEOUT: an lb-bot that
# HANGS must read as down within seconds, not after 20. Only the health call is
# bounded this tightly — the `/api/summary` fallback for an older lb-bot is a
# genuinely heavy read and keeps the route's own timeout.
LB_PROBE_TIMEOUT = 4.0
# B-298: the least time between two identical `lb` frames a relayed 409
# `downloads_off` sends one space (`LbProxy._downloads_off_seen`).
LB_TELL_MIN_INTERVAL = 2.0
# The least a route's 404 fallback is given when the first call used up (nearly) all
# of the route's timeout (`HttpProxy._fetch_with`).
FALLBACK_MIN_TIMEOUT = 1.0
# Until the first probe has answered, a `welcome` waits up to this long for it.
# Without it, a client reconnecting the instant a restarted hub is listening
# reads `available: false` from a probe that simply has not answered yet — and
# hides every lb-bot feature on a healthy lb-bot. The WELCOME waits, not the
# listener: the proxies and the health port answer from the first moment, and
# once the first verdict is in the wait costs nothing. Bounded, so an lb-bot
# that hangs delays a first handshake by seconds rather than holding it.
LB_PROBE_STARTUP_WAIT = 3.0
# `lbIndex` is only a hint — clients pull on every `welcome` regardless — and a
# bulk build pushes every 2 s, so persisting each one would rewrite state.json
# (every saved queue in it) at that rate. Leading edge, like the position saves,
# plus one trailing save this long after the last throttled push, so a crash
# never leaves an older push on disk for good (lb-bot does not resend a head
# that did not move). Written at once: a new epoch, and the bar appearing,
# ending or reaching 0 (Worbus P1), the states a restarted hub must not lose.
# A graceful stop flushes the rest. The variable exists for the tests; leave it.
LB_INDEX_SAVE_THROTTLE = float(os.environ.get("HUB_LB_INDEX_SAVE_S", "10") or "10")

# --- stations (PROTOCOL §18): radio and autoplay, computed here ---
# The play history the stations keep (the last STATION_HISTORY_MAX plays from the
# last STATION_HISTORY_DAYS days) lives in its own file beside state.json. "0"
# keeps it in memory only: the stations still avoid what was played, until a
# restart forgets it.
STATION_HISTORY_ON = os.environ.get("HUB_STATION_HISTORY", "1").strip().lower() not in (
    "0", "false", "no", "off")
# The characters (§18.1). Their order is the old MoodCharacter order (EchoMatch,
# SteadyVibes, TransitionMaestro), so a preference stored as an ordinal keeps its
# meaning, and their words are the catalogue both clients render.
STATION_CHARACTERS = ("close", "balanced", "explore")
STATION_DEFAULT_CHARACTER = "balanced"
STATION_LEGACY = {"close": "EchoMatch", "balanced": "SteadyVibes",
                  "explore": "TransitionMaestro"}
STATION_FROM_LEGACY = {v: k for k, v in STATION_LEGACY.items()}
STATION_CATALOGUE = (
    {"id": "close", "label": "Familiar", "legacy": "EchoMatch",
     "description": "Stays right next to what you started with."},
    {"id": "balanced", "label": "Blend", "legacy": "SteadyVibes",
     "description": "Near what you started with, with room to move."},
    {"id": "explore", "label": "Discover", "legacy": "TransitionMaestro",
     "description": "Wanders further, steered by what you skip and like."},
)
STATION_MAX = 8                       # stations held at once, least recently used evicted
STATION_IDLE_MS = 24 * 3600 * 1000    # a station unused this long is dropped
STATION_SERVED_MAX = 2000             # served ids a station remembers (oldest dropped)
STATION_TRAIL_MAX = 20                # artist keys kept for the spacing rule
# One request's budget, end to end. Under Feishin's 15 s IPC timeout and Navic's
# 20 s; what is found by then is answered with `partial: true`.
STATION_BUDGET_S = 12.0
MOOD_LATE_S = 2.0                     # a start whose mood list lands with less budget left
                                      # than this answers 409 `building`, not a thin station
STATION_CALL_TIMEOUT = 8.0            # one AudioMuse or Navidrome call
STATION_COMPUTING_MAX = 2             # stations computing at once
STATION_CALLS_PER_REQUEST = 2         # upstream calls in flight for one request
# The stations' own slots at AudioMuse, apart from SONIC's four: however busy the
# stations are, an older client's /sonic/* call never queues behind them.
STATION_UPSTREAM_INFLIGHT = 2
STATION_PROBE_INTERVAL = 600.0        # the tiers are re-probed this often...
STATION_PROBE_RETRY = 15.0            # ...and this long after a call failed
STATION_PROBE_STARTUP_WAIT = 3.0      # a probe route waits this long for the first verdict
# AudioMuse answers a seed's nearest list the same way every time (it caches per
# seed), so a list is fetched once and walked by cursor: re-asking never yields new
# rows. Cached in SONIC's cache for this long.
STATION_LIST_TTL = 1800.0
# Those lists are cached by the engine, parsed, and NOT in SONIC's shared cache,
# which is bounded by entries rather than bytes (a 2000-row list is ~860 KB raw).
# This bounds the rows held across every list.
STATION_LIST_CACHE_ROWS = 20_000
# The depths a nearest list is fetched at. A ceiling is rounded up to one of these,
# so a station widening from 150 to 225 to 338 asks AudioMuse twice, not three times.
# 2000 rows measured 810 KB on the live AudioMuse (2026-10-16), under PROXY_MAX_RESPONSE.
STATION_LIST_DEPTHS = (150, 200, 400, 1000, 2000)
STATION_WIDEN = 1.5                   # the ladder's rank-ceiling step
STATION_DRIFT_CEILING = 200           # Explore: rank in a played-through track's own list
STATION_DRIFT_SOURCES = 5             # the last N played-through tracks drift from
STATION_TIER1_MAX = 500               # deepest Navidrome similar list asked for
STATION_ALCHEMY_N = 100
STATION_SIMILAR_ARTISTS_N = 8
STATION_SEED_ARTISTS = 2              # seed artists Explore asks similar artists for
STATION_COOL_MS = 2 * 3600 * 1000     # an artist skipped enough is cooled this long
STATION_SKIP_TTL_MS = 2 * 3600 * 1000 # a skip stays in the alchemy subtract set this long
STATION_FINGERPRINT_N = 100
STATION_MIX_ANCHORS = 5               # Your mix: at most this many of the top rows
# A custom radio (P5) shares these among up to 8 artists: clamp(12 / artists, 1, 5)
# songs each. AudioMuse answers a 400-row list in a median 189 ms (measured
# 2026-10-20), so twelve anchors stay inside the budget.
STATION_SEEDS_MAX = 12
# Artist variety (§18.1 `variety`): how often one artist may come back. Medium is
# the character's own numbers, and what an absent value means.
STATION_VARIETIES = ("low", "medium", "high")
# The count route (§18.1): its own slots, so a pick screen counting never holds a
# `start` back, and never more than this many counts computing at once.
STATION_COUNT_INFLIGHT = 2
STATION_COUNT_WIDEN_BELOW = 30        # a count under this also reports `reach` (the client's "runs out quickly")
STATION_EXCLUDE_MAX = 1000
STATION_HISTORY_MAX = 2000
STATION_HISTORY_DAYS = 14
STATION_HISTORY_RELAXED_DAYS = 3      # the ladder's history rung
STATION_HISTORY_FLUSH_S = 30.0        # the history file is written at most this often
STATION_HISTORY_SUFFIX = ".history"
# The stations themselves, in a file of their own beside state.json and written on
# the same schedule as the history: state.json is rewritten whole on every session
# broadcast, and 8 stations of 2000 served tracks would make each of those a
# megabyte. A crash loses at most this long of a station's served set; the bound
# station's queue is excluded from its answers whatever the file says.
STATION_STATE_SUFFIX = ".stations"
STATION_HISTORY_REPEAT_MS = 30 * 60 * 1000  # one id again within this is the same play
# Judging the track just left (§18.3).
STATION_PLAYED_FRACTION = 0.85        # played through at 85 % ...
STATION_PLAYED_TAIL_MS = 15_000       # ... or with under 15 s to go
STATION_SKIP_MS = 30_000              # a skip: a step forward before min(30 s, 40 %)
STATION_SKIP_FRACTION = 0.40
STATION_PLAY_FRACTION = 0.50          # a play, for the history: 50 % ...
STATION_PLAY_MS = 240_000             # ... or 4 min
# The six features AudioMuse carries in `other_features`. Compressed (every value
# sits near 0.6 on the live library), so they ORDER a batch for smooth transitions
# and never gate one: a feature gate let Lana Del Rey -> OsamaSon through.
STATION_FEATURES = ("danceable", "aggressive", "happy", "party", "relaxed", "sad")

# Moods (PROTOCOL §18.5, P7): the catalogue both clients draw, and the CLAP prompts
# behind it. A mood's name alone is the wrong search for most moods (the 2026-10-19
# spike: 7 of 13 one-word searches came back half hip-hop); four short prompts that
# describe the SOUND, merged one rank at a time with at most 3 songs per artist,
# met the owner's ear. `prompts` are the four the owner rated: merged, they are the
# mood's list for the queue's chips, autoplay and the radio filter. A Home tile is
# ONE of them alone (the prompt of the same position, or the tile's own `prompt`),
# so a tile can be reworded here without moving any rated list. Ids are wire ids;
# a tile id is unique within its mood, a title across the whole catalogue (Home's
# "saved queues from these mixes" matches a queue on its name).
#
# `maxSeconds` is the owner's length ruling, applied by the client to its own
# durations (AudioMuse's stop at 600 s); null = no limit. `depth` is how far into a
# tile's list a mix draws from: the character of sleep and focus fades after ~200.
MOODS_VERSION = "2026-10-20"
MOODS: tuple[dict, ...] = (
    {"id": "relax", "label": "Relax", "group": "home", "filter": True, "maxSeconds": 480,
     "prompts": ("relaxed acoustic guitar folk", "chillout downtempo electronic smooth",
                 "smooth jazz piano relaxed slow", "mellow indie female vocal slow-paced"),
     "tiles": ({"id": "acoustic", "title": "Acoustic evenings", "hue": (32, 12)},
               {"id": "mellow-beats", "title": "Mellow beats", "hue": (190, 230)},
               {"id": "piano-jazz", "title": "Piano and jazz", "hue": (265, 300)},
               {"id": "indie", "title": "Laid-back indie", "hue": (140, 175)})},
    {"id": "sleep", "label": "Sleep", "group": "home", "filter": False, "maxSeconds": None,
     "depth": 200,
     "prompts": ("ambient slow instrumental dreamy", "piano slow relaxed soft",
                 "ethereal ambient pads quiet", "lullaby acoustic whispered slow-paced"),
     "tiles": ({"id": "ambient", "title": "Dreamy ambient", "hue": (235, 270)},
               {"id": "piano", "title": "Soft piano", "hue": (205, 185)},
               {"id": "pads", "title": "Ethereal pads", "hue": (285, 320)},
               {"id": "lullabies", "title": "Lullabies", "hue": (250, 215)})},
    {"id": "romance", "label": "Romance", "group": "home", "filter": False, "maxSeconds": 480,
     "prompts": ("romantic r&b smooth slow-paced", "sexy soul male vocal slow",
                 "romantic jazz ballad female vocal", "beautiful acoustic love song"),
     "tiles": ({"id": "rnb", "title": "Slow R&B", "hue": (330, 290)},
               {"id": "soul", "title": "Soul", "hue": (10, 345)},
               {"id": "jazz", "title": "Jazz ballads", "hue": (275, 245)},
               {"id": "acoustic", "title": "Acoustic love songs", "hue": (350, 25)})},
    {"id": "sad", "label": "Sad", "group": "home", "filter": True, "maxSeconds": 480,
     "prompts": ("slow minor-key piano ballad, sparse and mournful",
                 "quiet fragile indie folk with hushed heartbroken vocals",
                 "bleak slow downtempo electronic, lonely and desolate",
                 "mournful strings and cello, slow and tragic"),
     "tiles": ({"id": "piano", "title": "Piano ballads", "hue": (220, 250)},
               {"id": "folk", "title": "Hushed folk", "hue": (195, 160)},
               {"id": "electronic", "title": "Lonely electronic", "hue": (255, 285)},
               {"id": "strings", "title": "Strings and cello", "hue": (235, 205)})},
    {"id": "energize", "label": "Energize", "group": "home", "filter": True,
     "maxSeconds": None,
     "prompts": ("energetic rock fast-paced electric guitar",
                 "energetic electronic dance fast tempo",
                 "energetic hip-hop aggressive confident", "excited pop danceable upbeat"),
     "tiles": ({"id": "guitars", "title": "Guitars up", "hue": (8, 35)},
               {"id": "dance", "title": "Dance", "hue": (300, 330)},
               {"id": "hip-hop", "title": "Hip-hop energy", "hue": (25, 55)},
               {"id": "pop", "title": "Pop energy", "hue": (335, 5)})},
    {"id": "feel-good", "label": "Feel good", "group": "home", "filter": True,
     "maxSeconds": 480,
     "prompts": ("bright cheerful pop with handclaps and a bouncy beat",
                 "sunny soul and funk groove with brass and a bouncy bassline",
                 "jangly guitar pop with sing-along harmonies, bright and carefree",
                 "joyful disco and dance-pop with strings and a steady clap"),
     "tiles": ({"id": "pop", "title": "Bright pop", "hue": (45, 15)},
               {"id": "soul-funk", "title": "Soul and funk", "hue": (25, 350)},
               {"id": "guitars", "title": "Jangly guitars", "hue": (95, 60)},
               {"id": "disco", "title": "Disco and dance-pop", "hue": (315, 345)})},
    {"id": "party", "label": "Party", "group": "home", "filter": False, "maxSeconds": 480,
     "prompts": ("party dance club house fast-paced", "party hip-hop trap heavy bass",
                 "party disco funk danceable", "party pop dance energetic"),
     # Tile 4 is not "party pop dance energetic": alone, that prompt shares 67 % of
     # its 300 songs with tile 1 (measured 2026-10-20). The merged list keeps the
     # rated prompt; only the tile is reworded.
     "tiles": ({"id": "house", "title": "House", "hue": (280, 315)},
               {"id": "hip-hop", "title": "Hip-hop and trap", "hue": (0, 30)},
               {"id": "disco-funk", "title": "Disco and funk", "hue": (40, 320)},
               {"id": "pop", "title": "Pop anthems", "hue": (325, 355),
                "prompt": "upbeat pop party anthems with a singalong chorus"})},
    {"id": "workout", "label": "Workout", "group": "home", "filter": False,
     "maxSeconds": None,
     "prompts": ("aggressive electronic fast tempo heavy bass",
                 "hard rock fast-paced distorted guitar",
                 "aggressive hip-hop heavy bass fast", "drum and bass fast-paced energetic"),
     "tiles": ({"id": "electronic", "title": "Heavy electronic", "hue": (350, 20)},
               {"id": "rock", "title": "Hard rock", "hue": (15, 40)},
               {"id": "hip-hop", "title": "Hard hip-hop", "hue": (0, 330)},
               {"id": "dnb", "title": "Drum and bass", "hue": (165, 195)})},
    {"id": "commute", "label": "Commute", "group": "home", "filter": False,
     "maxSeconds": 480,
     "prompts": ("mid-tempo indie rock smooth", "smooth pop mid-tempo easygoing",
                 "chillout electronic medium tempo", "groovy soul mid-tempo relaxed"),
     "tiles": ({"id": "indie", "title": "Indie rock", "hue": (200, 170)},
               {"id": "pop", "title": "Easy pop", "hue": (30, 55)},
               {"id": "electronic", "title": "Chill electronic", "hue": (215, 250)},
               {"id": "soul", "title": "Groovy soul", "hue": (20, 345)})},
    {"id": "focus", "label": "Focus", "group": "home", "filter": True, "maxSeconds": None,
     "depth": 200,
     "prompts": ("instrumental ambient electronic steady", "instrumental piano minimal calm",
                 "lo-fi hip-hop instrumental mellow", "instrumental post-rock classical calm"),
     "tiles": ({"id": "ambient", "title": "Ambient electronic", "hue": (185, 215)},
               {"id": "piano", "title": "Minimal piano", "hue": (225, 200)},
               {"id": "lo-fi", "title": "Lo-fi beats", "hue": (260, 30)},
               {"id": "post-rock", "title": "Post-rock and classical", "hue": (150, 120)})},
    # YouTube's three that the owner kept: the queue's chips and the radio's filter
    # only, no Home tile.
    {"id": "pump-up", "label": "Pump-up", "group": "extra", "filter": True,
     "maxSeconds": None,
     "prompts": ("triumphant stadium rock anthem with big guitars and a shouted chorus",
                 "hard hitting hip hop with heavy bass, confident and aggressive",
                 "huge cinematic electronic build with epic drums and a drop",
                 "fast punk and hard rock with a driving beat and shouting")},
    {"id": "upbeat", "label": "Upbeat", "group": "extra", "filter": True, "maxSeconds": 480,
     "prompts": ("happy upbeat fast-paced pop", "upbeat funk groovy",
                 "upbeat indie rock bright guitar", "energetic danceable disco")},
    {"id": "downbeat", "label": "Downbeat", "group": "extra", "filter": True,
     "maxSeconds": 480,
     "prompts": ("slow-paced dark moody electronic", "melancholic slow acoustic",
                 "sad slow-paced alternative male vocal", "dark trip-hop slow moody")},
)
MOOD_BY_ID: dict[str, dict] = {m["id"]: m for m in MOODS}
MOOD_DEPTH_DEFAULT = 300              # a tile's draw comes from its first 300 songs
MOOD_LIST_RAW = 600                   # rows asked of each prompt (1,192-1,721 per mood merged)
MOOD_ARTIST_CAP = 3                   # songs per artist in any one list
MOOD_GATE_DEPTH = 1000                # the merged list kept for the engine and the chips
MOOD_FOR_SONG_RANK = 600              # a queue chip: the song within this of the mood's list
MOOD_FOR_SONG_MAX = 3
MOOD_TTL = 6 * 3600.0                 # a list is rebuilt this often (served stale meanwhile)
# A build that failed is tried again no sooner than this. Overridable for the tests.
MOOD_RETRY = float(os.environ.get("HUB_MOOD_RETRY_S", "60") or "60")
MOOD_CALL_TIMEOUT = 20.0              # one CLAP search (0.9 s cold measured, 2.2 s first)
MOOD_STATS_TTL = 600.0                # CLAP's "loaded" is re-asked at most this often...
MOOD_STATS_RETRY = 15.0               # ...or this soon after AudioMuse did not answer
MOOD_ANCHOR = "mood:"                 # a mood station's one, virtual, anchor (§18.5)


def log(*a: Any) -> None:
    print(f"[{time.strftime('%H:%M:%S')}]", *a, flush=True)


def dlog(*a: Any) -> None:
    """Verbose diagnostic log, gated behind HUB_DEBUG (chatty at 1 Hz)."""
    if DEBUG:
        log(*a)


# --------------------------------------------------------------------------- #
# Coercion helpers for client-supplied data
#
# Everything a client sends is untrusted JSON, but saved-queue records are the one
# payload the hub *stores and re-broadcasts verbatim*: a bad value doesn't just fail
# one act, it lands in state.json and then breaks every later _save(). Hence coerce
# on the way in rather than validating at the point of use.
# --------------------------------------------------------------------------- #
def _as_int(v: Any, default: int = 0, lo: Optional[int] = None,
            hi: Optional[int] = None) -> int:
    try:
        n = int(v)
    except (TypeError, ValueError, OverflowError):  # OverflowError: Infinity
        n = default
    if lo is not None and n < lo:
        n = lo
    if hi is not None and n > hi:
        n = hi
    return n


def _as_str(v: Any, max_len: int = SQ_STR_MAX) -> Optional[str]:
    """A string or None — never a number/dict/list that would surprise a client renderer."""
    if not isinstance(v, str):
        return None
    return v[:max_len]


# What a device says it is (`hello.device.kind`, PROTOCOL §3.1): the icon a picker
# draws. The hub never interprets it, so the vocabulary can grow without a hub
# release; only the shape is checked, because the value is stored and re-sent to
# every client on every `devices` frame.
_KIND_RE = re.compile(r"[a-z]{1,16}")


def _as_kind(v: Any) -> Optional[str]:
    """A device kind (1 to 16 lowercase letters), or None for anything else."""
    return v if isinstance(v, str) and _KIND_RE.fullmatch(v) else None


def _as_level(v: Any) -> Optional[int]:
    """A volume level a device reported, clamped to 0..100, or None if it is not
    a number. None and never a default: a report that cannot be read must leave
    the row as it was, not set it to something."""
    if isinstance(v, bool) or not isinstance(v, (int, float)):
        return None
    try:
        return max(0, min(100, round(v)))
    except (ValueError, OverflowError):  # NaN and Infinity, which json.loads accepts
        return None


# --------------------------------------------------------------------------- #
# State file: reading it defensively, and the fsynced backup beside it
# --------------------------------------------------------------------------- #
def _read_state_file(path: str) -> tuple[str, Optional[dict]]:
    """Read one state file. Returns `(status, data)`, status being one of
    `ok`, `missing`, `empty` (zero bytes or whitespace) or `corrupt`.

    `empty` and `corrupt` are kept apart on purpose. An empty file carries nothing
    worth keeping — every subprocess suite starts from a zero-byte temp file —
    while a corrupt one may be the only copy of something, so the caller sets it
    aside instead of letting the next save overwrite it.
    """
    try:
        with open(path, "rb") as f:
            raw = f.read()
    except FileNotFoundError:
        return "missing", None
    except OSError as e:
        log(f"cannot read {path}:", e)
        return "corrupt", None
    if not raw.strip():
        return "empty", None
    try:
        data = json.loads(raw.decode("utf-8"))
    except Exception as e:  # noqa: BLE001 — bad UTF-8, bad JSON, absurd nesting
        log(f"cannot parse {path}:", e)
        return "corrupt", None
    if not isinstance(data, dict):
        log(f"cannot use {path}: top level is {type(data).__name__}, not an object")
        return "corrupt", None
    return "ok", data


def _set_aside_state_file(path: str) -> Optional[str]:
    """Rename an unreadable state file to `<path>.corrupt-<UTC timestamp>` so its
    bytes survive the next save. Returns the new name, or None if the rename failed."""
    stamp = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime())
    target = f"{path}.corrupt-{stamp}"
    n = 1
    while os.path.exists(target):  # two set-asides inside one second
        n += 1
        target = f"{path}.corrupt-{stamp}-{n}"
    try:
        os.replace(path, target)
    except OSError as e:
        log(f"could not set {path} aside:", e)
        return None
    return target


def _durable_signature(mixes: Any, tombstones: Any) -> Optional[str]:
    """A comparable fingerprint of the part of the state nothing else can restore.

    Takes the two collections rather than a Hub so the same function fingerprints
    the live state and a parsed backup file. None means "cannot tell", which never
    equals a real signature — so an unreadable backup is simply rewritten.
    """
    try:
        return json.dumps([mixes or [], sorted((tombstones or {}).items())],
                          sort_keys=True)
    except Exception:  # noqa: BLE001 — a hand-edited backup with the wrong shapes
        return None


def _durable_signature_of(data: Any) -> Optional[str]:
    """`_durable_signature` of a whole state.json payload, live or a parsed backup:
    the primary user's mixes and tombstones at the top level, and every other
    user's under `users` (theirs exist nowhere else either). A payload whose other
    users hold none signs exactly as a file from before user spaces does, so the
    first boot on this build does not rewrite a good backup."""
    if not isinstance(data, dict):
        return None
    sig = _durable_signature_users(data)
    if sig is None:
        return None
    # R37: an archived space's mixes and tombstones exist nowhere else either (they
    # left `users` when it was archived): the archive's keys join the signature, so
    # the backup is rewritten when a user is archived. Empty, nothing changes.
    archived = data.get("archivedUsers")
    if isinstance(archived, dict) and archived:
        sig = json.dumps([sig, {"archived": sorted(str(k) for k in archived)}])
    auth = data.get("deviceAuth")
    if not auth:
        return sig
    # The device credentials (hashes only) too: a secret cannot be re-derived, so a
    # restore from a backup older than a sign-in would sign that device out (H1
    # review, Minor 1). Empty, the signature is P1's.
    try:
        rows = sorted((str(h), str(r.get("user")), str(r.get("deviceId")))
                      for h, r in auth.items() if isinstance(r, dict))
        return json.dumps([sig, rows])
    except Exception:  # noqa: BLE001 — a hand-edited backup with the wrong shapes
        return None


def _durable_signature_users(data: dict) -> Optional[str]:
    """`_durable_signature_of` without the device credentials."""
    base = _durable_signature(data.get("mixes"), data.get("deletedSavedQueues"))
    users = data.get("users")
    if not users:
        return base
    if base is None or not isinstance(users, dict):
        return None
    parts = []
    for key in sorted(users, key=str):
        u = users[key]
        if not isinstance(u, dict) or not (u.get("mixes") or u.get("deletedSavedQueues")):
            continue
        sig = _durable_signature(u.get("mixes"), u.get("deletedSavedQueues"))
        if sig is None:
            return None
        parts.append([str(key), sig])
    return json.dumps([base, parts]) if parts else base


def _write_state_backup_blocking(path: str, payload: str) -> None:
    """Write the backup durably: own temp name, fsync, rename, fsync the directory.

    Blocking — called through `asyncio.to_thread`, or directly at boot before
    anything is being served. Its temp file is not state.json's, so this never
    races `_save()`'s own unsynced write.
    """
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        f.write(payload)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, path)
    # The rename is only durable once the directory is. Best-effort: the production
    # volume is a FUSE share, where fsync on a directory can simply be refused.
    try:
        dir_fd = os.open(os.path.dirname(path) or ".", os.O_RDONLY)
        try:
            os.fsync(dir_fd)
        finally:
            os.close(dir_fd)
    except OSError:
        pass


# --------------------------------------------------------------------------- #
# State model
# --------------------------------------------------------------------------- #
@dataclass
class Session:
    rev: int = 0
    active_device_id: Optional[str] = None
    queue: list[dict] = field(default_factory=list)  # list of Track dicts (id, title, ...)
    index: int = 0                                    # current item, pre-shuffle order
    order: Optional[list[int]] = None                 # shuffled play order; None = sequential
    position_ms: int = 0
    is_playing: bool = False
    repeat: str = "none"                              # none | all | one
    shuffle: bool = False
    updated_at: int = 0
    # Identity of the saved-queue history record this live session corresponds to.
    # None = a transient/legacy queue not tracked in history. Set by setQueue.
    saved_queue_id: Optional[str] = None
    source_kind: str = "manual"                       # album|playlist|radio|moodFlow|journey|manual
    source_name: Optional[str] = None
    # The station this queue continues as (PROTOCOL §18.2): set by setQueue's
    # `stationId` or a station `start` with `bindSession`, cleared by a setQueue
    # without one and by `clear`. What lets the hub hear the station's skips.
    station_id: Optional[str] = None
    # Bumped on EVERY assignment to active_device_id, so "is the slot still where I
    # left it" is answerable. The device id alone can't answer it: A -> B -> A leaves
    # the same id with a different meaning, and a timed-out transfer to A that only
    # compared ids would roll back the *later* transfer that legitimately won A back.
    # Runtime only — a restart clears the active slot anyway (see _load).
    active_gen: int = 0

    def set_active(self, device_id: Optional[str]) -> int:
        """Assign the active slot and return the generation that assignment created."""
        self.active_device_id = device_id
        self.active_gen += 1
        return self.active_gen

    def snapshot(self) -> dict:
        return {
            "rev": self.rev,
            "activeDeviceId": self.active_device_id,
            "queue": self.queue,
            "index": self.index,
            "order": self.order,
            "positionMs": self.position_ms,
            "isPlaying": self.is_playing,
            "repeat": self.repeat,
            "shuffle": self.shuffle,
            "updatedAt": self.updated_at,
            "savedQueueId": self.saved_queue_id,
            "sourceKind": self.source_kind,
            "sourceName": self.source_name,
            "stationId": self.station_id,
        }

    def bump(self) -> None:
        # Every change to the session passes here, so this is where the order is
        # made to fit the queue and the mode it travels with.
        self.ensure_order()
        self.rev += 1
        self.updated_at = int(time.time() * 1000)

    def rebuild_order(self) -> None:
        """A fresh shuffle of the queue's rows with the current row first (null when
        not shuffled or nothing is queued)."""
        n = len(self.queue)
        if not self.shuffle or n == 0:
            self.order = None
            return
        cur = self.index if 0 <= self.index < n else 0
        rest = [i for i in range(n) if i != cur]
        random.shuffle(rest)
        self.order = [cur] + rest

    def ensure_order(self) -> None:
        """Under shuffle, `order` is always a permutation of the queue's rows; with
        shuffle off it is null (design §1). An order that does not fit (none after a
        `clear` and an enqueue, none in an old state.json, a corrupt one) is replaced
        by a current-first one, so the hub never steps queue order while the session
        says shuffle, and never sends `shuffle: true, order: null`."""
        if not self.shuffle or not self.queue:
            self.order = None
        elif not _is_order(self.order, len(self.queue)):
            self.rebuild_order()


def _is_order(order: Any, n: int) -> bool:
    """A permutation of range(n): every row of the queue exactly once."""
    return (isinstance(order, list) and len(order) == n
            and all(type(v) is int for v in order) and sorted(order) == list(range(n)))


@dataclass
class Device:
    id: str
    name: str = "Unknown"
    platform: str = "unknown"
    caps: list[str] = field(default_factory=lambda: ["controller"])
    # What the device says it is (see _as_kind); None = it never said. Persisted,
    # so a row keeps its icon while the device is offline and across a restart.
    kind: Optional[str] = None
    # PRESENCE: a WebSocket claiming this id is attached right now. For a bridged
    # Chromecast that is the BRIDGE's socket — it says nothing about the speaker.
    online: bool = False
    # What the device last said its level is (`deviceState.volume`), else what it
    # was last told (`act:volume`). Always an int: a client reads a null as 100.
    volume: int = 100
    last_seen: int = 0
    ws: Any = None                       # live websocket, not persisted
    release_future: Any = None           # set during a transfer handoff
    load_future: Any = None              # set while awaiting a transfer's `loaded` ack
    # Which transfer each of those futures belongs to (PROTOCOL §7.2). Without this,
    # correlation is by device alone: a `loaded` delayed past its own transfer's
    # timeout satisfies the NEXT transfer to the same device, and the hub calls a
    # load good on the strength of a reply to a question it stopped asking.
    release_tid: Optional[str] = None
    load_tid: Optional[str] = None
    # REACHABILITY: the bridge's own verdict on the physical device behind it.
    # None = unknown / not applicable (every ordinary client, which IS its own
    # hardware). False = the bridge is connected but the speaker did not answer.
    reachable: Optional[bool] = None
    reachable_at: int = 0                # when `reachable` was last asserted
    app_running: Optional[bool] = None   # receiver app up (cast bridges only)
    bridged_by: Optional[str] = None     # device id of the client holding this bridge
    # The command echo (see ECHO_CAP). All of it is per connection: cleared where
    # `welcome` is written, which is also where the receiver zeroes `applied`.
    # `echo_need`: seq of the last stamped directive sent since `welcome`; a report
    # with a smaller `applied` was read before that directive took effect.
    echo_need: int = 0
    # (seq, monotonic time) of each stamped directive not yet confirmed, oldest
    # first. Only the head matters: it is what the backstop clock runs from.
    echo_sent: Any = field(default_factory=deque)
    echo_backstop: bool = False          # ECHO_BACKSTOP expired; old rule until caught up
    echo_timer: Any = None               # the pending backstop callback, if any
    # `rev` of the newest session snapshot written to this socket (`welcome` or
    # `session`). It is what an `ack` reports, so that "the ack names a session
    # you already hold" is true by construction and not by timing.
    session_rev_sent: int = 0
    # The load future a `loaded{ok:false}` resolved. Set from that frame until the
    # transfer's waiter has rolled the slot back: reports in between describe a
    # player that failed to start and must not be mirrored into the session.
    load_refused: Any = None

    def effective_reachable(self, now_ms: Optional[int] = None) -> Optional[bool]:
        """`reachable`, demoted to unknown once the asserting bridge goes quiet.

        A verdict is only as good as the bridge that keeps renewing it: a bridge
        that stops sending `deviceState` (crashed, wedged, mid-teardown) must not
        leave a speaker permanently marked up — or permanently marked down.
        """
        if self.reachable is None:
            return None
        now = now_ms if now_ms is not None else int(time.time() * 1000)
        if now - self.reachable_at > REACHABLE_TTL_MS:
            return None
        return self.reachable

    def transferable(self, now_ms: Optional[int] = None) -> bool:
        """Can this device be handed the session right now?

        Unknown reachability is permissive — that is every ordinary client, and a
        bridge that hasn't reported yet deserves the benefit of the doubt.
        """
        return self.online and self.effective_reachable(now_ms) is not False

    def info(self, active_id: Optional[str], now_ms: Optional[int] = None) -> dict:
        now = now_ms if now_ms is not None else int(time.time() * 1000)
        return {
            "id": self.id,
            "name": self.name,
            "platform": self.platform,
            "kind": self.kind,
            "caps": self.caps,
            "online": self.online,
            "isActive": self.id == active_id,
            "lastSeen": self.last_seen,
            "volume": self.volume,
            # PROTOCOL §12.2: presence and reachability are different questions.
            "reachable": self.effective_reachable(now),
            "appRunning": self.app_running,
            "bridgedBy": self.bridged_by,
        }


@dataclass
class SleepTimer:
    minutes: int                # as asked for; relayed so a client can show "30 min"
    set_by: Optional[str]       # device id of whoever set it
    # The end twice over. `ends_at` is wall-clock ms and is what the state file
    # holds, because only a wall clock means anything to the next process.
    # `deadline` is monotonic and is what the countdown runs on, so a clock step
    # on the host neither fires the timer early nor stretches it.
    ends_at: int
    deadline: float

    def remaining_ms(self) -> int:
        return max(0, int((self.deadline - time.monotonic()) * 1000))


# --------------------------------------------------------------------------- #
# Navidrome savePlayQueue mirror (best-effort, optional)
# --------------------------------------------------------------------------- #
# --------------------------------------------------------------------------- #
# B-554: no upstream call follows a redirect
#
# Every call the hub makes goes to a service it is configured with (Navidrome,
# lb-bot, AudioMuse) and carries a secret or the caller's identity: the Subsonic
# `t`/`s` pair, HUB_ND_PASS's token, a Navidrome JWT, lb-bot's bearer. urllib's
# default opener follows a 3xx and keeps those headers and the query, so a
# service behind a proxy that redirects handed another host all of them. One
# opener, used by every call, never follows: `redirect_request` answers None and
# urllib raises the 3xx as an HTTPError. A source guard (tools/test_no_redirects.py)
# fails on any call that bypasses it.
# --------------------------------------------------------------------------- #
class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):  # noqa: ANN001
        return None


_UPSTREAM_OPENER = urllib.request.build_opener(_NoRedirect)

_REDIRECT_CODES = (301, 302, 303, 307, 308)   # a 300 or 304 is not a redirect to refuse
REDIRECT_LOG_EVERY = 600.0           # one refusal line per service and origin per 10 minutes
REDIRECT_LOG_MAX = 256               # entries kept; the origin is the upstream's to choose
_REDIRECT_LOGGED: dict[tuple[str, str], float] = {}
_REDIRECT_LOCK = threading.Lock()


def _redirect_origin(url: str, location) -> str:
    """Where a redirect points, as `scheme://host[:port]` (a relative Location
    resolved against the request's URL; no user, path or query), or "no address" /
    "an unreadable address". The one thing a log line says of it (lb-bot's rule)."""
    if not isinstance(location, str) or not location.strip():
        return "no address"
    try:
        target = urllib.parse.urlsplit(urllib.parse.urljoin(url, location.strip()))
        host = target.hostname or ""
        port = f":{target.port}" if target.port else ""
    except ValueError:
        return "an unreadable address"
    if not (target.scheme and host):
        return "an unreadable address"
    host = f"[{host}]" if ":" in host else host
    return f"{target.scheme}://{host}{port}"


def _note_redirect(service: str, url: str, e: urllib.error.HTTPError) -> None:
    """Log that `service` answered a 3xx the hub did not follow: the status and the
    origin it points at, nothing else (never the query, a header or a body), once
    per service and origin per REDIRECT_LOG_EVERY."""
    origin = _redirect_origin(url, e.headers.get("Location") if e.headers else None)
    key, now = (service, origin), time.monotonic()
    with _REDIRECT_LOCK:
        last = _REDIRECT_LOGGED.get(key)
        if last is not None and now - last < REDIRECT_LOG_EVERY:
            return
        for k in [k for k, t in _REDIRECT_LOGGED.items() if now - t >= REDIRECT_LOG_EVERY]:
            del _REDIRECT_LOGGED[k]
        while len(_REDIRECT_LOGGED) >= REDIRECT_LOG_MAX:
            del _REDIRECT_LOGGED[next(iter(_REDIRECT_LOGGED))]
        _REDIRECT_LOGGED[key] = now
    log(f"{service} answered HTTP {e.code} pointing to {origin}; the Worbus Server follows "
        f"no redirect, so the service's address must be set to the address it ends at")



def _nd_auth_params() -> dict:
    salt = hashlib.md5(os.urandom(16)).hexdigest()[:12]
    token = hashlib.md5((ND_PASS + salt).encode()).hexdigest()
    return {"u": ND_USER, "t": token, "s": salt, "v": "1.16.1", "c": "worbus-hub", "f": "json"}


def _nd_save_play_queue_blocking(ids: list[str], current: Optional[str], position_ms: int) -> None:
    if not (MIRROR_PLAYQUEUE and NAVIDROME_URL and ND_USER and ND_PASS and ids):
        return
    params = _nd_auth_params()
    # Subsonic savePlayQueue takes repeated id params + current + position
    query = [(k, v) for k, v in params.items()]
    query += [("id", i) for i in ids]
    if current:
        query.append(("current", current))
    query.append(("position", str(int(position_ms))))
    url = f"{NAVIDROME_URL}/rest/savePlayQueue.view?" + urllib.parse.urlencode(query)
    try:
        with _UPSTREAM_OPENER.open(url, timeout=8) as r:
            r.read()
    except urllib.error.HTTPError as e:
        if e.code in _REDIRECT_CODES:
            _note_redirect("Navidrome", url, e)
        else:
            log("savePlayQueue mirror failed:", e)
    except Exception as e:  # noqa: BLE001 — mirror is best-effort
        log("savePlayQueue mirror failed:", e)


# --------------------------------------------------------------------------- #
# Device sign-in (Worbus P2, design §6.2)
# --------------------------------------------------------------------------- #
@dataclass(frozen=True)
class Caller:
    """Who an HTTP request or a socket acts for. `legacy`: the shared HUB_TOKEN,
    which is the primary user (design §6.2)."""
    user: str
    admin: bool
    primary: bool
    legacy: bool = False

    def wire(self) -> dict:
        """`welcome.user` and the `user` frame."""
        return {"name": self.user, "admin": self.admin, "primary": self.primary}


# The caller of the HTTP request being answered, for a proxy whose `call` needs it
# (the stations pick the caller's space; lb-bot learns who is calling, H5). Set by
# HttpProxy.handle around `call`; each request is its own task, so it never leaks
# into another request.
_CALLER: contextvars.ContextVar[Optional[Caller]] = contextvars.ContextVar(
    "hub_caller", default=None)


def _secret_hash(secret: str) -> str:
    """What the hub keeps of a device secret: sha256, hex. Never the secret."""
    return hashlib.sha256(secret.encode("utf-8")).hexdigest()


def _nd_check_signin_blocking(username: str, salt: str, token: str) -> tuple[str, Optional[dict]]:
    """Ask the hub's own Navidrome whether `token`/`salt` is `username`'s pair: the
    user's own `getUser`, authenticated as that user (design §6.2; R10: a user may
    read themselves, admin or not). Returns ("ok", {username, adminRole}),
    ("redirect", None) when Navidrome answered a 3xx, which is not followed (B-554),
    ("refused", None) when Navidrome answered and said no (code 40, 50, any
    `failed`, or a record for somebody else), or ("unreachable", None) when it did
    not answer as Navidrome: refused connection, timeout, a 5xx, a body that is not
    a Subsonic response.

    Nothing about the request is logged: the URL carries the pair."""
    query = urllib.parse.urlencode({"username": username, "u": username, "t": token,
                                    "s": salt, "v": "1.16.1", "c": "worbus-hub", "f": "json"})
    url = f"{NAVIDROME_URL}/rest/getUser.view?{query}"
    try:
        with _UPSTREAM_OPENER.open(url, timeout=SIGNIN_ND_TIMEOUT) as r:
            raw = r.read(256 * 1024)
    except urllib.error.HTTPError as e:
        if e.code in _REDIRECT_CODES:
            _note_redirect("Navidrome", url, e)     # B-554: the URL's query is never logged
            return "redirect", None
        return "unreachable", None
    except Exception:  # noqa: BLE001 — refused, reset, timeout, DNS, an HTTP error
        # status (Navidrome answers its refusals 200 with `failed`): not an answer
        return "unreachable", None
    try:
        sub = json.loads(raw.decode("utf-8"))["subsonic-response"]
    except Exception:  # noqa: BLE001 — not Navidrome (a proxy's page, a wrong URL)
        return "unreachable", None
    if not isinstance(sub, dict):
        return "unreachable", None
    if sub.get("status") != "ok":
        return "refused", None
    user = sub.get("user")
    name = user.get("username") if isinstance(user, dict) else None
    if not isinstance(name, str) or _space_key(name) != _space_key(username):
        return "refused", None
    return "ok", {"username": name, "adminRole": user.get("adminRole") is True}


def _nd_native_blocking(method: str, path: str, body: Optional[dict] = None,
                        jwt: Optional[str] = None) -> tuple[str, Any, Optional[int]]:
    """One call to Navidrome's native API (R10). Returns (status, payload, total):
    "ok" with the parsed JSON; "unauthorized" (401), "forbidden" (403), "limited"
    (429); "unreachable" for anything else (refused, timeout, 5xx, not JSON).
    `total` is a 200's `X-Total-Count` as an integer, else None: Navidrome's REST
    API states how many rows exist, and a list shorter than that is one page of
    it (R21). Nothing is logged here: the login body carries HUB_ND_PASS, the
    list call a JWT."""
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(f"{NAVIDROME_URL}{path}", data=data, method=method)
    if data is not None:
        req.add_header("Content-Type", "application/json")
    if jwt:
        req.add_header("x-nd-authorization", f"Bearer {jwt}")
    total: Optional[int] = None
    try:
        with _UPSTREAM_OPENER.open(req, timeout=USER_REFRESH_TIMEOUT) as r:
            raw = r.read(4 * 1024 * 1024)
            count = (r.headers.get("X-Total-Count") or "").strip()
            total = int(count) if count.isdigit() else None
    except urllib.error.HTTPError as e:
        if e.code in _REDIRECT_CODES:
            _note_redirect("Navidrome", req.full_url, e)
        return {401: "unauthorized", 403: "forbidden", 429: "limited"}.get(
            e.code, "unreachable"), None, None
    except Exception:  # noqa: BLE001 — refused, reset, timeout
        return "unreachable", None, None
    try:
        return "ok", json.loads(raw.decode("utf-8")), total
    except Exception:  # noqa: BLE001
        return "unreachable", None, None


# --------------------------------------------------------------------------- #
# Upstream proxies  (designs: ../DESIGN-hub-audiomuse-proxy.md,
#                             ../DESIGN-lbbot-client-integration.md)
#
# Plain HTTP served on the WebSocket port, so the clients reach these services
# through the one component that is already authenticated and remotely reachable.
# They stop holding upstream base URLs, upstream tokens and (on the fingerprint
# call) the Navidrome password.
#
# These are WHITELISTS, not forwarders: HUB_TOKEN is on every device, so a
# pass-through proxy would hand it AudioMuse's analysis/clustering/embedding
# admin endpoints — or, worse, every write endpoint of lb-bot's unauthenticated
# API. Unknown path or method → 404 with no upstream call; unknown parameters are
# dropped rather than relayed.
# --------------------------------------------------------------------------- #
#   (method, hub path) -> upstream method/path + what may be forwarded
#     params:    allowed query parameters (GET)
#     body:      allowed top-level JSON body keys (POST)
#     path_args: keys lifted out of params/body and interpolated into `path`
#                (for upstream routes that put an id in the URL)
#     nd:        send HUB_ND_USER/HUB_ND_PASS (only the fingerprint route needs them):
#                upstream as a POST with a JSON body (`_nd_body`), never in a URL
#     cache:     cacheable; `ttl` overrides PROXY_CACHE_TTL
#     timeout:   overrides PROXY_TIMEOUT for a known-slow upstream
#     pool:      "default" (absent), "fast" or "sync" — see PROXY_*_INFLIGHT
#     pool_when: {param name: pool}; a request carrying that query param takes
#                that pool instead of `pool` (a route cheap for one query only)
#     invalidates:  routes whose cached answers a 2xx answer of this route drops
#     invalidates_on_answer: the same, but on ANY answer below 500 (a 404 counts;
#                a 5xx and the hub's own errors do not) — for polled job routes
#     fresh_window: seconds after such a 2xx in which the `invalidates` routes'
#                answers are read but not cached (HttpProxy._fresh_until)
#     live_while_scanning: (lb-bot) an answer whose `scan.state` is `running` is
#                kept only LB_SCAN_RUNNING_TTL (LbProxy._cache_ttl)
#     skip_partial: (lb-bot) an answer whose JSON body says `"partial": true` is
#                not cached (LbProxy._cache_ttl), so a re-ask reaches lb-bot
#     coalesce: False opts a GET out of sharing an identical in-flight call;
#                absent means it shares one (see HttpProxy.call)
#     fallback:  an upstream path retried once when `path` answers 404 — an
#                upstream older than the route it is asked for
SONIC_ROUTES: dict[tuple[str, str], dict] = {
    ("GET", "/sonic/fingerprint"): {
        "method": "GET", "path": "/api/sonic_fingerprint/generate",
        "params": ("n",), "nd": True, "cache": True,
    },
    ("POST", "/sonic/alchemy"): {
        "method": "POST", "path": "/api/alchemy",
        "body": ("items", "n", "temperature", "subtract_distance"),
        # NOT cached: alchemy is stochastic (temperature) and Mood Flow re-asks with
        # the same add/subtract sets as a session goes on — serving a cached mix would
        # top the queue up with the exact tracks it just added.
        "cache": False,
    },
    ("POST", "/sonic/clap/search"): {
        "method": "POST", "path": "/api/clap/search",
        "body": ("query", "limit"), "cache": True,
    },
    ("GET", "/sonic/clap/stats"): {
        "method": "GET", "path": "/api/clap/stats",
        "params": (), "cache": True, "probe": True,
    },
    ("GET", "/sonic/score"): {
        # B-137: current AudioMuse serves the score at /external/get_score and
        # answers /get_score 404 (measured 2026-10-16); the old path stays as the
        # fallback for an AudioMuse older than the move.
        "method": "GET", "path": "/external/get_score", "fallback": "/get_score",
        "params": ("id",), "cache": True,
    },
}

# The station engine's own way to AudioMuse (PROTOCOL §18). NOT routes: no client
# can name one, because `HttpProxy.handle` looks a path up in SONIC_ROUTES and
# nowhere else, and their route keys are not paths. They are called through
# `SONIC.call`, so a station uses §14's coalescing, cache and status handling
# instead of opening a second way in — but in a pool of its own ("station",
# STATION_UPSTREAM_INFLIGHT slots), so station load cannot starve older clients.
#
# `similar_tracks` with `radius_similarity=false&eliminate_duplicates=false` is a
# nearest-first list with distances, and the same list every time for a seed
# (AudioMuse caches per seed), so it is cached long and walked by cursor. Alchemy
# is stochastic and never cached. `score` is where a seed's own title, artist and
# features come from; `/get_score` is its path on an AudioMuse older than B-137.
SONIC_INTERNAL: dict[str, tuple[tuple[str, str], dict]] = {
    "similar_tracks": (("GET", "station:similar_tracks"), {
        # Not cached here: the engine keeps the parsed rows (STATION_LIST_CACHE_ROWS).
        # Still coalesced, so two stations on one anchor cost one call.
        "method": "GET", "path": "/api/similar_tracks",
        "params": ("item_id", "n", "eliminate_duplicates", "radius_similarity",
                   "mood_similarity"),
        "cache": False, "timeout": STATION_CALL_TIMEOUT, "pool": "station",
    }),
    "alchemy": (("POST", "station:alchemy"), {
        "method": "POST", "path": "/api/alchemy",
        "body": ("items", "n", "temperature", "subtract_distance"),
        "cache": False, "timeout": STATION_CALL_TIMEOUT, "pool": "station",
    }),
    "fingerprint": (("GET", "station:fingerprint"), {
        "method": "GET", "path": "/api/sonic_fingerprint/generate",
        "params": ("n",), "nd": True, "cache": True, "timeout": STATION_CALL_TIMEOUT,
        "pool": "station",
    }),
    "similar_artists": (("GET", "station:similar_artists"), {
        "method": "GET", "path": "/api/similar_artists",
        "params": ("artist", "artist_id", "n", "include_component_matches"),
        "cache": True, "ttl": STATION_LIST_TTL, "timeout": STATION_CALL_TIMEOUT,
        "pool": "station",
    }),
    "score": (("GET", "station:score"), {
        "method": "GET", "path": "/external/get_score", "fallback": "/get_score",
        "params": ("id",), "cache": True, "ttl": PROXY_CACHE_TTL_LONG,
        "timeout": STATION_CALL_TIMEOUT, "pool": "station",
    }),
    # The moods' searches (§18.5): one prompt, up to MOOD_LIST_RAW rows. Not cached
    # here, MoodService keeps the merged lists; in the station pool, one at a time.
    "clap_search": (("POST", "mood:clap_search"), {
        "method": "POST", "path": "/api/clap/search", "body": ("query", "limit"),
        "cache": False, "timeout": MOOD_CALL_TIMEOUT, "pool": "station",
    }),
}

# lb-bot's library-gap intelligence. Read-mostly; the writes are all things the
# clients offer explicitly — index an artist, download an album, allow mp3 for one
# album, and (below) act on ONE partly-owned album's gap. Everything else lb-bot
# exposes — the placement/match workspace, delete-file, trash, prefs, the beets
# import paths — stays off the wire, which is the entire point of a whitelist in
# front of an API with no auth.
#
# Two notes that decide the TTLs. `artist/discography` GET is an instant SQLite
# read, so a short TTL is right and a stale answer is cheap. `album/releases`,
# `album/tracklist` and `album/similar` sit on rate-limited MusicBrainz /
# ListenBrainz calls and return effectively immutable data — a long TTL and a
# longer timeout. `album/status` is the download-progress poll: never cached.
#
# The `gap/*` group fills the holes in an album the library already partly has.
# Every one of them is scoped to a single review group whose id the client got
# from an `incomplete` discography row — lb-bot's discography scan builds the
# review group as it goes, so that id is a live handle. Two things stay out on
# purpose: `/api/gaps` with no id (the whole-library list, unbounded, and no
# client needs it — the id always arrives via the discography row), and
# `/api/gaps/<id>/duplicate-files`.
# Q-017c/Q-018: the gap view's projection. The GET poll carries it at the top level;
# every POST that answers with lb-bot's gap view nests it under `gap`, so those
# routes share the same rules behind a `gap.` prefix.
GAP_STRIP_RULES: tuple[tuple[str, str], ...] = (
    ("sources", "files"), ("sources", "filesTruncated"),
    ("tracks", "placeFolder"), ("tracks", "placeFile"), ("tracks", "manualPick"),
)
GAP_REPLY_STRIP_RULES: tuple[tuple[str, str], ...] = tuple(
    (f"gap.{k}", f) for k, f in GAP_STRIP_RULES)

LB_ROUTES: dict[tuple[str, str], dict] = {
    ("GET", "/lb/status"): {
        # The liveness probe. `/api/health` is lb-bot's cheap dedicated route;
        # `/api/summary`, which this used to ride on, builds the whole Fill-gaps
        # workspace view to answer "are you there". The fallback is for an lb-bot
        # deployed before `/api/health` existed: it answers that path 404, and
        # without the retry a hub deployed first would call a healthy lb-bot down.
        "method": "GET", "path": "/api/health", "fallback": "/api/summary",
        "params": (), "cache": True, "probe": True,
    },
    ("GET", "/lb/index/changes"): {
        # The index mirror's pull: every artist and tombstone with a seq above
        # `since`, a page at a time (contract: PLAN-lbbot-index-mirror §1).
        #
        # Never cached and never coalesced, for one reason: a client pulls
        # because it was just told the head moved. A cached page, or a read it
        # joined that set off before the write, answers with the OLD head, and
        # the client then sits one push behind until the next trigger — the
        # precise staleness the mirror exists to remove. Each pull is ~100 B
        # when there is nothing new, so sharing buys nothing worth that.
        "method": "GET", "path": "/api/index/changes",
        "params": ("since", "epoch"), "cache": False, "coalesce": False,
    },
    ("GET", "/lb/index/keys"): {
        # Every `{key, seq}` lb-bot holds — the drift check's ground truth, read
        # when a pull's count or seq sum disagrees with the client's mirror.
        # Uncached and uncoalesced for the same reason as the pull.
        "method": "GET", "path": "/api/index/keys",
        "params": (), "cache": False, "coalesce": False,
    },
    ("GET", "/lb/artist/discography"): {
        # Worbus P1: the answer carries the artist's scan state with counts
        # (`scan: {state, done, total}`, any scan, the background worker's too)
        # and `unresolved`. A page polls it every few seconds while a scan runs,
        # and a 60 s cached copy froze those counts and, right after Scan now,
        # still said "no scan". So an answer whose scan is `running` is kept
        # only LB_SCAN_RUNNING_TTL (`live_while_scanning`, LbProxy._cache_ttl):
        # many polling clients share one upstream read, and the counts still
        # move between two polls. The POST below drops the cached read and opens
        # a window in which no answer is cached at all. Upstream it is one
        # SQLite read.
        "method": "GET", "path": "/api/artist/discography",
        "params": ("nd_id", "mbid"), "cache": True, "live_while_scanning": True,
    },
    ("POST", "/lb/artist/discography"): {
        # Scan now. `fresh_window` (set below, with `invalidates`): lb-bot may
        # answer the GET right after this 2xx before its scan says `running`,
        # and a cached "no scan" would then stand for a minute; for
        # LB_SCAN_FRESH_WINDOW after it, the GETs it invalidates are read but
        # not cached (HttpProxy._fresh_until).
        "method": "POST", "path": "/api/artist/discography",
        "body": ("mbid", "name", "nd_id", "external"), "cache": False,
    },
    ("POST", "/lb/artist/release"): {
        # Add or refresh ONE release-group in an artist's stored index.
        #
        # Without it the smallest unit of refresh is a whole artist, at one
        # MusicBrainz request per second per release-group — which is what a
        # release newer than the stored index otherwise costs to make visible.
        # A stored discography is served immediately even when stale, by design,
        # so a brand-new album is simply absent from it, and every Fresh row
        # leads to an artist page that does not list the album it came from.
        #
        # Not cached: it is a write, and its answer is the row it just stored.
        #
        # `title`/`artist`/`type`/`year` are the caller's own metadata, used
        # upstream ONLY when MusicBrainz doesn't answer. lb-bot caches a
        # transient failure for five minutes per exact query string and returns
        # {} inside that window without asking again, so one 503 was a hard 502
        # on that album for everyone who asked next — with nothing the user
        # could do. Every caller reaches here from a row that already names the
        # release, which is the same escape hatch album/sources and
        # album/download carry. Dropping them here would silently disarm it.
        "method": "POST", "path": "/api/artist/release",
        "body": ("rgid", "mbid", "nd_id", "name", "external",
                 "title", "artist", "type", "year"), "cache": False,
    },
    ("GET", "/lb/overrides"): {
        # I-019: the user's artist-MBID overrides, one row per Navidrome artist id,
        # plus `toCheck`, the "matches to check" list. That list is not a plain
        # SQLite read: the handler also reads Navidrome's artist list and groups
        # the index, and it depends on scan results. Cached at the default TTL and
        # flushed by the POSTs that change it (the user's own set/remove never reads
        # back a stale map), by /lb/notify (LB_LIBRARY_ROUTES), by the two polled
        # job routes (album/override, artist/merge) and by an index push
        # (LB_INDEX_INVALIDATES), so a scan
        # that just landed does not leave an artist listed as unmatched. A second
        # client sees another's change within the TTL or on its next refresh.
        "method": "GET", "path": "/api/overrides",
        "params": (), "cache": True,
    },
    ("POST", "/lb/artist/override"): {
        # Set (or replace) the override. PROXY_SLOW_TIMEOUT because lb-bot
        # validates the MBID against MusicBrainz behind its one-request-a-second
        # lock, so a set can queue behind a running discography scan; the default
        # 20 s would turn a healthy wait into a hub 504 `busy` (a hub timeout is a
        # 504, distinct from lb-bot's own 502 with `retryable`, passed through).
        # Never cached. Error statuses (400/404/409/502) pass through untouched.
        "method": "POST", "path": "/api/artist/override",
        "body": ("nd_id", "mbid", "name"), "cache": False,
        "timeout": PROXY_SLOW_TIMEOUT,
    },
    ("POST", "/lb/artist/override/remove"): {
        # Same slow-timeout reasoning: lb-bot runs a strict MusicBrainz name search
        # before deleting (the rescan it kicks off is a background task, not part of
        # the reply), and it can be refused 409 while a fill is in flight.
        "method": "POST", "path": "/api/artist/override/remove",
        "body": ("nd_id",), "cache": False,
        "timeout": PROXY_SLOW_TIMEOUT,
    },
    # ---- I-022 / I-023: album release override, cover, artist name merge ----
    ("GET", "/lb/album/override"): {
        # The album as tagged now + its override row. A client POLLS this after an
        # apply or a remove (by `id`, since the album id it started from is dead;
        # a 404 `no_override` is how a remove is seen to finish), so it is never
        # cached. The `?id=` poll rides the fast pool (`pool_when`, below) so a
        # status poll does not queue behind a slow MusicBrainz route; `?album_id=`
        # does not. Local reads on lb-bot: default timeout.
        "method": "GET", "path": "/api/album/override",
        "params": ("album_id", "id"), "cache": False,
        # Only the `?id=` poll is a local read. `?album_id=` is an album read from
        # Navidrome that can cost a MusicBrainz request, so it takes the default
        # pool like every other such read. Every answer it passes through (200 and
        # 404 alike: a 404 `no_override` is a finished remove) flushes
        # /lb/overrides, which no notice announces after a failed or removed job.
        "pool_when": {"id": "fast"}, "invalidates_on_answer": {("GET", "/lb/overrides")},
    },
    ("GET", "/lb/album/covers"): {
        # Cover Art Archive candidates for a release / release group. Cached long
        # like `album/releases`: the Archive changes rarely and a picker reopens it.
        # PROXY_SLOW_TIMEOUT because a cold call is a MusicBrainz lookup (1 req/s
        # lock) plus an Archive fetch; the 502 `retryable` it can answer is not cached.
        "method": "GET", "path": "/api/album/covers",
        "params": ("rgid", "release_mbid"), "cache": True,
        "ttl": PROXY_CACHE_TTL_LONG, "timeout": PROXY_SLOW_TIMEOUT,
    },
    ("POST", "/lb/album/override/preview"): {
        # Writes nothing, but matches every file against the release's tracklist,
        # which is a MusicBrainz fetch behind its lock: PROXY_SLOW_TIMEOUT. Never
        # cached (the answer follows the files on disk).
        "method": "POST", "path": "/api/album/override/preview",
        "body": ("album_id", "release_mbid"), "cache": False,
        "timeout": PROXY_SLOW_TIMEOUT,
    },
    ("POST", "/lb/album/override"): {
        # Apply. Answers at once (the retag runs in the background) but validates
        # the release against MusicBrainz first, hence PROXY_SLOW_TIMEOUT. `force`
        # is a JSON boolean; the body filter passes values through untouched.
        # 409 `poor_match` carries `matched`/`total`, passed through with the status.
        "method": "POST", "path": "/api/album/override",
        "body": ("album_id", "release_mbid", "cover_url", "force"), "cache": False,
        "timeout": PROXY_SLOW_TIMEOUT,
    },
    ("POST", "/lb/album/cover"): {
        # Cover alone; synchronous on lb-bot, which fetches the image from the
        # Archive before it answers, so PROXY_SLOW_TIMEOUT.
        "method": "POST", "path": "/api/album/cover",
        "body": ("album_id", "cover_url"), "cache": False,
        "timeout": PROXY_SLOW_TIMEOUT,
    },
    ("POST", "/lb/album/override/remove"): {
        # Undo. The restore runs in the background, but lb-bot first stats every
        # file on record (its reach check) on disks that may be spun down, so the
        # default 20 s could 504 an undo that is already running and that no
        # client then follows: PROXY_SLOW_TIMEOUT.
        "method": "POST", "path": "/api/album/override/remove",
        "body": ("id",), "cache": False,
        "timeout": PROXY_SLOW_TIMEOUT,
    },
    ("GET", "/lb/artist/merge/preview"): {
        # Counts the variant spelling's albums and files; resolves both artists'
        # effective MBID, which can be a MusicBrainz lookup: PROXY_SLOW_TIMEOUT.
        "method": "GET", "path": "/api/artist/merge/preview",
        "params": ("nd_id", "from_nd_id"), "cache": False,
        "timeout": PROXY_SLOW_TIMEOUT,
    },
    ("POST", "/lb/artist/merge"): {
        # The retag runs in the background, but lb-bot PLANS the whole merge
        # before it answers (one getAlbum per album, a tag read per file), so the
        # default timeout could 504 a merge that is already running and that no
        # client then follows: PROXY_SLOW_TIMEOUT.
        "method": "POST", "path": "/api/artist/merge",
        "body": ("nd_id", "from_nd_id"), "cache": False,
        "timeout": PROXY_SLOW_TIMEOUT,
    },
    ("GET", "/lb/artist/merge"): {
        # Merge row, POLLED until `merged`/`failed` (and until 404 `no_merge`
        # after an undo): never cached, fast pool (assigned below).
        "method": "GET", "path": "/api/artist/merge",
        "params": ("id",), "cache": False,
        # Same flush as album/override: 200 and 404 (`no_merge` = undo finished).
        "invalidates_on_answer": {("GET", "/lb/overrides")},
    },
    ("POST", "/lb/artist/merge/undo"): {
        # Same as album/override/remove: lb-bot stats every file before it answers.
        "method": "POST", "path": "/api/artist/merge/undo",
        "body": ("id",), "cache": False,
        "timeout": PROXY_SLOW_TIMEOUT,
    },
    ("GET", "/lb/listening/status"): {
        # I-006: the ListenBrainz mirror's state (off / importing / ready / error)
        # and import progress. It is polled while the first backfill runs, so it
        # is never cached (a cached "importing 40 of 900" would stall the bar) and
        # rides the fast pool with the other polls (assigned below), where a
        # saturated default pool cannot starve the progress readout.
        "method": "GET", "path": "/api/listening/status",
        "params": (), "cache": False,
    },
    ("GET", "/lb/listening/summary"): {
        # The My Listening screen in one body. Local SQLite on lb-bot's side, well
        # inside PROXY_TIMEOUT, so no slow timeout. NOT cached, and the reason is
        # that the hub cannot see the thing the answer depends on: lb-bot fills its
        # listens mirror in the background (a first import of ~180 pages, then a
        # pull every 10 minutes), and a client re-reading the summary the moment
        # the import finishes would be handed the body cached MID-import and show
        # partial totals as if final. lb-bot memoizes the aggregation itself, keyed
        # so it is always consistent with the mirror, and re-joins ownership per
        # answer, so a hub copy buys nothing worth that risk. (Not in
        # LB_LIBRARY_ROUTES for the same reason: an uncached route has nothing to
        # flush.) `coalesce: False` closes the other half of the same window: a read
        # that arrives while an identical one is upstream would JOIN it and get a
        # body computed before the import ended; the client re-reads on a timer
        # while importing and again the moment it ends. `tz` is a client-sent IANA
        # name (lb-bot's container runs in UTC) and is forwarded as sent.
        "method": "GET", "path": "/api/listening/summary",
        "params": ("period", "tz"), "cache": False, "coalesce": False,
    },
    ("GET", "/lb/listening/unowned"): {
        # "Most played but not in your library". NOT cached, for the summary's
        # reason: the rows are computed from a mirror that fills in the background
        # and from library ownership, neither of which the hub can observe, and
        # lb-bot already memoizes the aggregation consistently on its own side.
        # `coalesce: False` for the summary's reason: joining an in-flight read is
        # the same stale-by-minutes answer, just shared.
        "method": "GET", "path": "/api/listening/unowned",
        "params": ("period", "kind", "limit"), "cache": False, "coalesce": False,
    },
    ("GET", "/lb/listening/recent"): {
        # The recent-plays list, paged by `before`. Never cached: the first page
        # is the one a user reloads to see their latest listen, and every page key
        # carries a different `before` so a cache would only hold dead pages.
        "method": "GET", "path": "/api/listening/recent",
        "params": ("before", "limit"), "cache": False,
    },
    ("POST", "/lb/listening/sync"): {
        # "Sync now". lb-bot only asks its worker to pull and answers at once, so
        # the default timeout is plenty. No body keys: it takes no input.
        "method": "POST", "path": "/api/listening/sync",
        "body": (), "cache": False,
    },
    ("GET", "/lb/fresh-releases"): {
        # `limit` is not a nicety. Unbounded, this route answers with the entire
        # site-wide ListenBrainz window, which runs past PROXY_MAX_RESPONSE — and
        # a truncated body used to be served as a 200, so both clients showed an
        # empty tab with nothing anywhere saying why.
        #
        # PROXY_SLOW_TIMEOUT for the same reason its rate-limited siblings have
        # it: a cold call here is a ListenBrainz fetch (3 attempts, 25 s read
        # timeout each) plus a full Navidrome artist listing plus a SQLite pass
        # under lb-bot's index lock. One slow ListenBrainz attempt alone outlasts
        # the default 20 s, and the 502 that produced was indistinguishable from
        # lb-bot being down.
        "method": "GET", "path": "/api/fresh-releases",
        "params": ("days", "limit"), "cache": True,
        "timeout": PROXY_SLOW_TIMEOUT,
    },
    ("GET", "/lb/album/releases"): {
        "method": "GET", "path": "/api/album/releases",
        "params": ("rgid",), "cache": True,
        "ttl": PROXY_CACHE_TTL_LONG, "timeout": PROXY_SLOW_TIMEOUT,
    },
    ("GET", "/lb/album/tracklist"): {
        "method": "GET", "path": "/api/album/tracklist",
        "params": ("release_mbid", "album_ids", "group_id"), "cache": True,
        "ttl": PROXY_CACHE_TTL_LONG, "timeout": PROXY_SLOW_TIMEOUT,
    },
    ("GET", "/lb/album/similar"): {
        "method": "GET", "path": "/api/album/similar",
        "params": ("artist_mbid", "artist_name", "rgid", "limit"), "cache": True,
        "ttl": PROXY_CACHE_TTL_LONG, "timeout": PROXY_SLOW_TIMEOUT,
    },
    ("GET", "/lb/meta/artist"): {
        # Editorial "About": full Wikipedia text with its CC-BY-SA attribution,
        # the Wikidata one-liner, band members / side projects, external links.
        #
        # PROXY_SLOW_TIMEOUT because a cold call is a MusicBrainz request
        # (behind lb-bot's global 1 req/sec lock, so it can queue behind a
        # running discography scan) plus two Wikimedia requests. A warm one is
        # a SQLite read.
        #
        # PROXY_CACHE_TTL_LONG: encyclopaedia text is the definition of an
        # effectively immutable upstream answer, and lb-bot caches it for 30
        # days behind this anyway.
        "method": "GET", "path": "/api/meta/artist",
        "params": ("mbid", "name", "refresh"), "cache": True,
        "ttl": PROXY_CACHE_TTL_LONG, "timeout": PROXY_SLOW_TIMEOUT,
    },
    ("GET", "/lb/meta/album"): {
        # Same chain on a release-group, plus release credits (producer,
        # engineer, writer). `release_mbid` is optional and only saves the
        # canonical-release resolution.
        #
        # lb-bot caps paragraphs and credits server-side so this cannot reach
        # PROXY_MAX_RESPONSE — a long article otherwise would, and an oversize
        # body is answered 502 tooLarge, which is correct but user-visible.
        "method": "GET", "path": "/api/meta/album",
        "params": ("rgid", "release_mbid", "refresh"), "cache": True,
        "ttl": PROXY_CACHE_TTL_LONG, "timeout": PROXY_SLOW_TIMEOUT,
    },
    ("GET", "/lb/album/lookup"): {
        # MusicBrainz album search, the other half of the "reach outside the
        # library" pair. Unlike its artist sibling this answer carries ownership
        # per candidate (`releaseOwned` + `releaseAlbumId`), which is why it is
        # also in LB_LIBRARY_ROUTES below: a fill changes who owns what, and a
        # frozen badge is a row that offers to fetch a record already on disk.
        "method": "GET", "path": "/api/album/lookup",
        "params": ("q",), "cache": True, "timeout": PROXY_SLOW_TIMEOUT,
    },
    ("GET", "/lb/artist/lookup"): {
        # MusicBrainz artist search, so a client's own search can offer a "Not
        # in your library" section that routes to the existing `mb:<mbid>`
        # external artist page. Short TTL, not PROXY_CACHE_TTL_LONG: the answer
        # is a search ranking, not an entity.
        #
        # `images` (search-browse H1) asks lb-bot to add a Deezer `imageUrl` to
        # each candidate; opt-in upstream, so the key is part of the cache key.
        "method": "GET", "path": "/api/artist/lookup",
        "params": ("q", "images"), "cache": True, "timeout": PROXY_SLOW_TIMEOUT,
    },
    ("GET", "/lb/artist/pictures"): {
        # Deezer photos for artists Navidrome has no picture of, asked by exact
        # name (`names`, newline-joined, at most 20; lb-bot answers 400 past
        # that). A picture does not change when a fill lands, so this is cached
        # six hours and is NOT in LB_LIBRARY_ROUTES. A partial answer
        # (`partial: true`) is NOT cached (`skip_partial`): the client's re-ask of
        # the same list must reach lb-bot, whose own cache completes it.
        "method": "GET", "path": "/api/artist/pictures",
        "params": ("names",), "cache": True, "ttl": PROXY_CACHE_TTL_LONG,
        "timeout": PROXY_SLOW_TIMEOUT, "skip_partial": True,
    },
    ("GET", "/lb/artist/similar"): {
        # "Fans also like", including the artists you do NOT own — the Discover
        # row's whole point. lb-bot marks ownership on each row rather than
        # filtering on it, unlike /lb/album/similar, which is deliberately a
        # shelf of what you already have.
        #
        # Short TTL, not PROXY_CACHE_TTL_LONG, and the reason is the opposite of
        # the usual one. The expensive half — the ListenBrainz Labs + Last.fm
        # merge — is already cached upstream for 24 hours, so a long TTL here
        # would buy almost nothing; what it WOULD do is freeze the `owned` and
        # `indexed` badges, which are recomputed per call and are the only part
        # of the answer that moves. The hub's job on this route is just to
        # collapse two clients asking at once.
        "method": "GET", "path": "/api/artist/similar",
        "params": ("mbid", "name", "limit", "images"), "cache": True,
        "timeout": PROXY_SLOW_TIMEOUT,
    },
    ("GET", "/lb/artist/related"): {
        # Deezer as a THIRD similarity source, beside ListenBrainz Labs and
        # Last.fm. Deliberately its own route rather than more rows on
        # `/lb/artist/similar`: the merge there is a ranking the other two agree
        # on, and folding a third provider into it would change every existing
        # row's position for the sake of adding some. A client that wants both
        # asks for both and says which is which.
        #
        # Same short TTL as its sibling and for the same reason: the expensive
        # half is cached upstream, and the `owned`/`indexed` marking — the only
        # part that moves — is recomputed per call. Hence also in
        # LB_LIBRARY_ROUTES.
        "method": "GET", "path": "/api/artist/related",
        "params": ("mbid", "name", "limit"), "cache": True,
        "timeout": PROXY_SLOW_TIMEOUT,
    },
    ("GET", "/lb/deezer/chart"): {
        # Deezer's global chart, ownership-marked. Free and unauthenticated
        # upstream, so the only cost is the name→MBID resolution lb-bot does to
        # mark it — which is why the TTL is six hours and not sixty seconds.
        #
        # In LB_LIBRARY_ROUTES anyway: a six-hour cache of a row that says "you
        # don't own this" outlives the fill that makes it false, and a stale
        # badge on a Discover row is a tile that offers to fetch a record
        # already on disk. The chart itself barely moves; the badges do.
        #
        # `genre` narrows it to one of Deezer's own genre ids ("0" = global). It
        # MUST be on this list: a parameter the whitelist does not name is dropped
        # silently, so every genre would answer with the global chart and nothing
        # would say why. The cache key is built from the forwarded query, so the
        # genres do not collide.
        "method": "GET", "path": "/api/deezer/chart",
        "params": ("limit", "genre"), "cache": True,
        "ttl": PROXY_CACHE_TTL_LONG, "timeout": PROXY_SLOW_TIMEOUT,
    },
    # ---- Discovery stage 2: three ListenBrainz reads (PROTOCOL §15) ----
    ("GET", "/lb/artist/popularity"): {
        # How much ListenBrainz's users play each of an artist's release groups
        # (`total_listen_count`), in ListenBrainz's order, with a `popular` mark on
        # the top three plain Albums. An artist ListenBrainz does not know answers
        # 200 `{"known": false, "albums": []}`, which is an answer like any other.
        #
        # In LB_LIBRARY_ROUTES (B-498): the rows carry no ownership, but lb-bot
        # decides `popular` from what the index holds (a top album it does not
        # know as a plain album is left unlabelled), so an artist's scan or a
        # landing changes the answer, and an hour-old copy served the old labels
        # after the scan. The hour is for the quiet case: it saves the hub-to-lb-bot hop.
        "method": "GET", "path": "/api/artist/popularity",
        "params": ("mbid",), "cache": True, "ttl": 3600,
        "error_keys": LB_SCREEN_ERROR_KEYS,
    },
    ("GET", "/lb/charts/listenbrainz"): {
        # ListenBrainz's sitewide top release groups and artists for a week, month
        # or year, ownership-marked by release-group id (`releaseOwned`,
        # `releaseAlbumId`; artists by MBID). While ListenBrainz computes a range it
        # answers 204 and lb-bot says `ready: false` with empty lists.
        #
        # Ten minutes, and in LB_LIBRARY_ROUTES: the chart barely moves, the
        # ownership badges do, and a stale one is a tile offering a record already
        # on disk. `range` and `limit` MUST be named here or every range answers
        # with the default week (an unlisted parameter is dropped silently).
        "method": "GET", "path": "/api/charts/listenbrainz",
        "params": ("range", "limit"), "cache": True, "ttl": 600,
        # Two ListenBrainz reads (albums, artists) of up to 10 s each at lb-bot:
        # the Deezer chart's timeout, not the 20 s default.
        "timeout": PROXY_SLOW_TIMEOUT,
        # Not kept while `ready` is false: LbProxy._cache_ttl.
        "error_keys": LB_SCREEN_ERROR_KEYS,
    },
    ("GET", "/lb/playlists/missing"): {
        # The albums the review's playlist scan named that the library lacks, with
        # the playlists that named them (primary user only: lb-bot refuses anyone
        # else, and the refusal passes through `error_keys`). A scan, a landing or
        # a hidden group all change it, so 60 s and in LB_ATTENTION_ROUTES (a
        # terminal fill push and `/lb/notify` drop it). No parameters: the caller
        # is the hub's `X-Worbus-*` headers, never a query value.
        "method": "GET", "path": "/api/playlists/missing",
        "params": (), "cache": True, "ttl": 60,
        "error_keys": LB_SCREEN_ERROR_KEYS,
    },
    ("GET", "/lb/deezer/editorial"): {
        # Deezer's own editorial selections — the same shape and the same rules
        # as the chart above.
        "method": "GET", "path": "/api/deezer/editorial",
        "params": ("limit", "genre"), "cache": True,
        "ttl": PROXY_CACHE_TTL_LONG, "timeout": PROXY_SLOW_TIMEOUT,
    },
    ("GET", "/lb/deezer/genres"): {
        # The genre ids the two rows above accept. Deliberately NOT in
        # LB_LIBRARY_ROUTES, unlike its siblings: it carries no ownership badge, so
        # a landed fill cannot falsify it and there is nothing for a fill to
        # invalidate. Long cache — Deezer's genre list barely moves.
        "method": "GET", "path": "/api/deezer/genres",
        "params": (), "cache": True,
        "ttl": PROXY_CACHE_TTL_LONG, "timeout": PROXY_SLOW_TIMEOUT,
    },
    ("POST", "/lb/resolve-link"): {
        # A pasted streaming URL (Spotify/Deezer/Apple/YT-Music/Tidal/Qobuz/
        # MusicBrainz) → the MBIDs behind it, so "share this to the app" lands on
        # a real album page. Not cached: it is a one-shot the user initiated, and
        # the answer carries a `confidence` that a client renders — caching would
        # only help somebody pasting the same link twice.
        #
        # Slow because several providers resolve by SEARCHING MusicBrainz for
        # artist+title scraped from the URL or its page title, which sits on
        # lb-bot's global 1 req/sec lock.
        "method": "POST", "path": "/api/resolve-link",
        "body": ("url",), "cache": False, "timeout": PROXY_SLOW_TIMEOUT,
    },
    ("GET", "/lb/wishlist"): {
        # "I still want this" — the persisted home for a `no_source` failure,
        # which deliberately never auto-retries.
        #
        # Never cached and never coalesced, for anyone (non-admin asks, Ruling 10,
        # PROTOCOL §15): lb-bot shapes the answer by the caller's NAME — a
        # non-admin's own `asked`/`declined` rows and notes, and on every row,
        # an admin's included, the caller's own `mine` and `askedAt` — while the
        # cache key and the in-flight key carry the class, never the name. lb-bot
        # answers it with one SQLite read. So it is also absent from every
        # invalidation set: nothing of it is ever held to drop.
        "method": "GET", "path": "/api/wishlist",
        "params": (), "cache": False, "coalesce": False,
    },
    ("POST", "/lb/wishlist"): {
        "method": "POST", "path": "/api/wishlist",
        # `kind` ("album", the default, or "gaps": fill the missing tracks of an
        # owned album) is lb-bot's to validate; the hub forwards it and drops any
        # other key, and sends none when the client sent none.
        "body": ("rgid", "artist", "title", "kind"), "cache": False,
    },
    ("POST", "/lb/wishlist/remove"): {
        "method": "POST", "path": "/api/wishlist/remove",
        "body": ("rgid",), "cache": False,
    },
    ("POST", "/lb/wishlist/decide"): {
        # An admin approves or declines a non-admin's ask (PROTOCOL §15). lb-bot's
        # access table refuses a non-admin (403 `admin_only`); the hub forwards
        # and decides nothing by role.
        "method": "POST", "path": "/api/wishlist/decide",
        "body": ("rgid", "decision", "note"), "cache": False,
    },
    ("GET", "/lb/follows"): {
        # Follow an artist (PROTOCOL §15 "Follows"): the caller's own follows, the
        # releases the watcher recorded for them and the server's adding state.
        #
        # Never cached and never coalesced, for anyone: lb-bot shapes the answer by
        # the caller's NAME (a user's own follows, their own wishlist marks), while
        # the cache key and the in-flight key carry the class, never the name. It
        # takes no parameters (a `user` is never forwarded) and answers with one
        # SQLite read, so it rides the fast pool and does not queue behind a 150 s
        # source search. Absent from every invalidation set: nothing of it is held.
        "method": "GET", "path": "/api/follows",
        "params": (), "cache": False, "coalesce": False,
    },
    ("POST", "/lb/follows"): {
        # Creates a follow, or updates only the keys given. `types` is a list and
        # is forwarded as sent; lb-bot validates it (400 `bad_types`), the 500
        # limit (409 `follows_limit`) and the rest; the hub decides nothing.
        "method": "POST", "path": "/api/follows",
        "body": ("mbid", "name", "types", "auto"), "cache": False,
    },
    ("POST", "/lb/follows/remove"): {
        "method": "POST", "path": "/api/follows/remove",
        "body": ("mbid",), "cache": False,
    },
    ("GET", "/lb/album/sources"): {
        # Ranked slskd folders for a release-group, so a client can show what it is
        # about to download instead of taking lb-bot's top pick on faith. Coverage
        # here is matched against the canonical MusicBrainz tracklist, not a file
        # count, which is what makes "a folder with enough files in it" stop
        # reading as a complete match for a completely different album.
        #
        # Deliberately NOT stripped, unlike `/lb/gap`. That one is polled every 5s,
        # so the peer file listings are pure weight; this is a one-shot read the
        # user asked for, and the per-file `matchedTo` rows are the actual evidence
        # they are judging. Different cost profile, different rule — don't
        # "unify" the two.
        #
        # A live slskd search fanning out to peers: slow, and worth a short cache
        # so re-opening the sheet doesn't start another one.
        #
        # `release_mbid`/`artist`/`album`/`total` are the caller's own resolution
        # of the release-group, forwarded so lb-bot can skip re-asking
        # MusicBrainz. Its resolver caches a transient failure for five minutes
        # and answers {} without retrying inside that window, which made one 503
        # a hard 400 on that album for everyone who asked next. The client got
        # these values from /lb/album/releases, so they cost nothing and no new
        # route is involved.
        #
        # `refresh` is the client's "Search again" (B-256): lb-bot answers from
        # the list it kept until `refresh=1` asks it to search afresh. Unlisted,
        # `_filtered_params` dropped it before PROXY_NO_CACHE_PARAMS was read,
        # so the 60 s cache answered and lb-bot never heard the request.
        "method": "GET", "path": "/api/album/sources",
        "params": ("rgid", "release_mbid", "artist", "album", "total", "refresh"),
        "cache": True,
        # A live slskd fan-out, not a MusicBrainz hop — see PROXY_SEARCH_TIMEOUT.
        "timeout": PROXY_SEARCH_TIMEOUT,
    },
    ("POST", "/lb/album/download"): {
        # `release_mbid` + its metadata: the edition the user actually picked,
        # which also spares lb-bot a resolve that may be inside its MusicBrainz
        # failure cooldown. See /lb/album/sources above.
        "method": "POST", "path": "/api/album/download",
        # `excludeUsers`: "try another source" — the peers that already failed or
        # crawled for this album, so re-ranking cannot hand the fill straight back.
        # `allowMp3`: the whole-album counterpart of a gap group's opt-in. A
        # `format_rejected` fill had `mp3WouldHelp` on the wire and no route
        # that could act on it, because `/lb/album/allow-mp3` needs a group.
        # `allFiles` (B-084): "Download all files in this folder" on a picked
        # source — a JSON boolean the body filter passes through untouched. Without
        # it here the hub drops the key silently and lb-bot downloads the album's
        # tracks only; the client learns that from the `allFiles` echo in the answer.
        # `overruleNames` ("Download it anyway", PROTOCOL §15.5): the person's word
        # that a folder whose files are named as other versions is wanted anyway.
        # Passed as sent (lb-bot takes JSON `true` only); unlisted, the hub would
        # drop it and the answer's echo would be absent, which the apps read as
        # "this server did not take the request".
        "body": ("rgid", "release_mbid", "artist", "title", "total_tracks",
                 "sourceUsername", "sourceFolder", "quality", "excludeUsers",
                 "allowMp3", "allFiles", "overruleNames"),
        "cache": False,
        "timeout": PROXY_SLOW_TIMEOUT,
    },
    ("POST", "/lb/album/cancel"): {
        # Stop one album fill wherever it has got to (searching, queued or
        # transferring) and record it as a retryable `cancelled` failure. Before
        # this the only cancel was slskd's own UI, which lb-bot misread as a
        # transfer failure and re-queued from another peer.
        "method": "POST", "path": "/api/album/cancel",
        "body": ("release_mbid",), "cache": False,
    },
    ("GET", "/lb/album/status"): {
        "method": "GET", "path": "/api/album/status",
        "params": ("release_mbid", "rgid"), "cache": False,
    },
    ("GET", "/lb/fills"): {
        # Every fill a client watches, in one read: `albums` keyed by release
        # mbid and `gaps` keyed by review-group id, plus `serverTime`. A Download
        # Center with eight rows used to poll eight times per tick; now one, on
        # the fast pool, so it never queues behind a source search.
        #
        # `coalesce: False` (B-233): a client counts a progress read only when it
        # was SENT after an action's answer arrived (fetch, auto, cancel). Joining
        # an identical read already upstream — typically its own poll sent before
        # the tap — hands it a body lb-bot computed before the action, and the
        # watch settles on the state the action replaced. Same reason as the
        # listening summary's; the poll is one call per client per tick anyway.
        "method": "GET", "path": "/api/fills",
        "params": ("release_mbids", "group_ids"), "cache": False, "coalesce": False,
    },
    ("POST", "/lb/album/allow-mp3"): {
        # lb-bot puts the group id in the URL; the clients send it in the body so
        # the hub route table can stay a table of exact paths.
        "method": "POST", "path": "/api/gaps/{group_id}/allow-mp3",
        "path_args": ("group_id",), "body": ("group_id", "allow"), "cache": False,
        "strip": GAP_REPLY_STRIP_RULES,
    },
    ("GET", "/lb/gap"): {
        # The gap progress poll — never cached, same reasoning as album/status.
        #
        # `strip` is why this route is affordable: lb-bot embeds each source's
        # entire peer file listing, ten sources to a page, which is hundreds of KB
        # on a path a phone polls every 5s into a cache bounded by entry count
        # rather than bytes. The clients' picker shows per-source summaries
        # (peer, format, bitrate, coverage, flags, score), never the filenames, so
        # dropping them here also keeps other people's file paths off the device.
        # `coalesce: False` for `/lb/fills`' reason (B-233): a read sent after
        # an action's answer must be computed after it, not joined to the poll
        # that left before it.
        "method": "GET", "path": "/api/gaps/{group_id}",
        "path_args": ("group_id",), "params": ("group_id", "sourcePage"),
        "cache": False, "coalesce": False, "timeout": PROXY_SLOW_TIMEOUT,
        # `tracks[].placeFolder`/`placeFile` are lb-bot HOST paths (an absolute
        # `/downloads/<folder>` path and a peer's raw filename) — its own SPA
        # reads them directly, not through the hub, and no client code needs
        # them (Q-017c). `tracks[].manualPick` is lb-bot's record of the file
        # picked by hand for a track, and its `filename` is a peer's raw slskd
        # path; no client reads any key of it, so the whole object goes (Q-043).
        "strip": GAP_STRIP_RULES,
    },
    ("GET", "/lb/gap/source-files"): {
        # One source's real folder listing, each file tagged with the track it
        # would fill. This is the counterpart to `strip` on `/lb/gap`: the poll
        # can't afford these, but the user still has to be able to answer "does
        # this peer actually have my 17 missing tracks, or 12 from a different
        # pressing" — so they are fetched once, on demand, when a source is
        # opened. Upstream expands the peer's directory for real, so it is slow.
        "method": "GET", "path": "/api/groups/{group_id}/sources/{source_index}/files",
        "path_args": ("group_id", "source_index"),
        "params": ("group_id", "source_index"), "cache": True,
        "timeout": PROXY_SLOW_TIMEOUT,
    },
    ("POST", "/lb/gap/search"): {
        # Find sources WITHOUT enqueuing any — the review step. `auto` does this
        # and then commits to the top pick; splitting them is what lets a client
        # show the candidates first, which matters more here than for a whole
        # album: these tracks land inside a record the user already owns, so a
        # different pressing contaminates rather than merely disappoints.
        # Answers with a task id the clients ignore, same as `auto`.
        #
        # The long timeout is not about the search — that is a background task and
        # the POST returns at once. It is about `_review_lock`: a search already in
        # flight holds it in bursts, so a second press blocks in the handler, and on
        # the default 20s that surfaced as a bare 502 for what is really "busy".
        "method": "POST", "path": "/api/groups/{group_id}/sources",
        "path_args": ("group_id",), "body": ("group_id", "force"), "cache": False,
        "timeout": PROXY_SLOW_TIMEOUT,
    },
    ("POST", "/lb/gap/auto"): {
        # Search, rank and enqueue the best source in one shot. Answers with a task
        # id the clients discard: the GET above carries `sourceTask` precisely so
        # nobody needs /api/tasks, which is not whitelisted and must stay that way.
        "method": "POST", "path": "/api/gaps/{group_id}/auto",
        "path_args": ("group_id",), "body": ("group_id",), "cache": False,
        "strip": GAP_REPLY_STRIP_RULES,
    },
    ("POST", "/lb/gap/fetch"): {
        "method": "POST", "path": "/api/gaps/{group_id}/fetch",
        "path_args": ("group_id",), "body": ("group_id", "sourceId"), "cache": False,
        "strip": GAP_REPLY_STRIP_RULES,
    },
    ("POST", "/lb/gap/cancel"): {
        "method": "POST", "path": "/api/gaps/{group_id}/cancel",
        "path_args": ("group_id",), "body": ("group_id",), "cache": False,
        "strip": GAP_REPLY_STRIP_RULES,
    },
    ("POST", "/lb/gap/rescan"): {
        # Re-reads the album from Navidrome and walks its folder for files
        # Navidrome hasn't indexed — slow enough to need the long timeout.
        "method": "POST", "path": "/api/gaps/{group_id}/rescan",
        "path_args": ("group_id",), "body": ("group_id",), "cache": False,
        "strip": GAP_REPLY_STRIP_RULES,
        "timeout": PROXY_SLOW_TIMEOUT,
    },
    # ---- P6: the phone's Needs attention and Source history (§15.6) ----
    # `error_keys` (both routes): a non-200 answer is cut down to those keys (HttpProxy._narrow_error).
    # `error` and `code` are lb-bot's; `down` and `busy` are the flags the hub's own 502/504 carry.
    ("GET", "/lb/attention"): {
        # lb-bot's own "to fix" (failed gaps + failed requests + folders waiting to
        # be filed) with the rows behind it, capped at 50 albums and 50 folders.
        # Read-only, and no write route comes with it: filing a folder retags and
        # moves files, so a client links to lb-bot's web UI for that instead.
        #
        # Cached 20 s and coalesced because lb-bot answers it from the same gap
        # view `/api/summary` builds (about a second on a 3,000-group library), and
        # every client asks on welcome, on a fill frame and when a page opens. The
        # cache is dropped by a terminal fill push and by `/lb/notify`
        # (LB_ATTENTION_ROUTES), so the read a failed fill triggers is not the
        # answer from before it failed. Fast pool: a screen's read must not queue
        # behind a 150 s source search.
        #
        # `strip` is belt and braces: lb-bot's answer is an allowlist already, and
        # a folder's `name`/`path` (host paths) must never reach a phone even from
        # an lb-bot that got that wrong.
        "method": "GET", "path": "/api/attention",
        "params": (), "cache": True, "ttl": LB_ATTENTION_TTL,
        "strip": (("folders", "name"), ("folders", "path"),
                  ("folders", "identifyError"), ("folders", "coverUrl")),
        "error_keys": LB_SCREEN_ERROR_KEYS,
    },
    ("GET", "/lb/activity"): {
        # Every request lb-bot's fill ledger still holds (at most 200, terminal rows
        # kept 6 to 24 h there) and the file-level transfers (at most 100). Same
        # cache, pool and flush as attention. The transfer rows lose any peer
        # filename or path lb-bot might have left on them.
        "method": "GET", "path": "/api/activity",
        "params": (), "cache": True, "ttl": LB_ATTENTION_TTL,
        "strip": (("transfers", "filename"), ("transfers", "path"),
                  ("transfers", "title")),
        "error_keys": LB_SCREEN_ERROR_KEYS,
    },
    ("GET", "/lb/clip"): {
        # Clips, stage A (design §3): is there a 30-second clip of this track, and
        # which one. Not cached: lb-bot already keeps a find (a day; a miss an
        # hour) and knows an outage from a miss, so a hub copy adds only
        # staleness. Documented in PROTOCOL §19. The five identity params (the
        # release group, the release, the recording, the disc and position) are
        # optional and not validated here: lb-bot ignores a malformed one.
        "method": "GET", "path": "/api/clip",
        "params": ("artist", "title", "album", "durationMs",
                   "rgid", "release", "recording", "disc", "position"),
        "cache": False,
        "error_keys": LB_SCREEN_ERROR_KEYS,
    },
    ("GET", "/lb/clip/audio"): {
        # The clip's bytes, `audio/mpeg`, about half a megabyte: a whole body under
        # PROXY_MAX_RESPONSE, passed through as `_proxy_upstream_blocking` read it
        # and with the upstream's Content-Type. Not cached: the cache is bounded by
        # entries, not bytes. The route takes an id, never an address.
        "method": "GET", "path": "/api/clip/audio",
        "params": ("id",), "cache": False,
        "error_keys": LB_SCREEN_ERROR_KEYS,
    },
}

# The preview sidecar's CONTROL plane, and only that. There is no `/preview/stream`
# entry here and there must never be one — see PreviewProxy for the measurements.
PREVIEW_ROUTES: dict[tuple[str, str], dict] = {
    ("GET", "/preview/resolve"): {
        # artist+title (+album, +durationMs to reject a bad match) → one
        # queue-track-shaped object, or `{}` for "no preview found". `{}` is a
        # legitimate 200, never an error: same rule as lb-bot's strict=False
        # metadata chain, and a client renders it as "no preview", not a failure.
        #
        # `sign` is the one place a proxy rewrites a body instead of passing it
        # through. See PreviewProxy.call.
        #
        # Slow: a cold resolve is a search plus an extractor run on a third-party
        # site. Cached long — an `ext:` id is stable for a given track, and the
        # signature is minted AFTER the cache, so a cached hit still carries a
        # fresh `exp`.
        "method": "GET", "path": "/resolve",
        "params": ("artist", "title", "album", "durationMs"), "cache": True,
        "ttl": PROXY_CACHE_TTL_LONG, "timeout": PROXY_SLOW_TIMEOUT,
        "sign": True,
    },
    ("GET", "/preview/status"): {
        # The liveness probe, mirroring /lb/status. Carries `previewCastable`,
        # which is not a health fact but a configuration one: without
        # PREVIEW_PUBLIC_URL a Chromecast cannot fetch the audio, and a client
        # has to know that BEFORE it offers the transfer rather than discovering
        # it as silence at the speaker.
        "method": "GET", "path": "/status",
        "params": (), "cache": True, "probe": True,
    },
}

# Covers are deliberately absent. lb-bot's /api/cover/<id> serves *Navidrome*
# art keyed on a Navidrome album id — no use for a release the library does not
# have — and the art for unowned releases is a public Cover Art Archive URL the
# clients fetch directly. Proxying images would also put multi-megabyte bodies
# into a cache bounded by entry count, not bytes.

# The polled and the cancelling routes take the small fast pool (see
# PROXY_FAST_INFLIGHT); everything else shares the default one.
for _fast in (("GET", "/lb/album/status"), ("GET", "/lb/fills"), ("GET", "/lb/gap"),
              ("GET", "/lb/listening/status"), ("GET", "/lb/artist/merge"),
              ("GET", "/lb/attention"), ("GET", "/lb/activity"),
              ("GET", "/lb/playlists/missing"), ("GET", "/lb/follows"),
              ("POST", "/lb/album/cancel"), ("POST", "/lb/gap/cancel")):
    LB_ROUTES[_fast]["pool"] = "fast"
# The index mirror's pulls take their own one-slot pool (PROXY_SYNC_INFLIGHT).
for _sync in (("GET", "/lb/index/changes"), ("GET", "/lb/index/keys")):
    LB_ROUTES[_sync]["pool"] = "sync"
# Writes that make their own cached read stale. `/lb/notify` covers a landing;
# these cover the user's own action, which no landing announces.
# A wishlist write moves To fix's `counts.asks` (an ask added, approved,
# declined or withdrawn), which `/lb/attention` carries. (The wishlist read itself
# is never cached: nothing of it to drop.)
for _wish in (("POST", "/lb/wishlist"), ("POST", "/lb/wishlist/remove"),
              ("POST", "/lb/wishlist/decide")):
    LB_ROUTES[_wish]["invalidates"] = {("GET", "/lb/attention")}
# Follow an artist: lb-bot's Fresh cut keeps every followed artist's rows (whoever
# follows them), so a follow or an unfollow moves the answer. A 4xx flushes nothing.
for _fol in (("POST", "/lb/follows"), ("POST", "/lb/follows/remove")):
    LB_ROUTES[_fol]["invalidates"] = {("GET", "/lb/fresh-releases")}
LB_ROUTES[("POST", "/lb/artist/release")]["invalidates"] = {("GET", "/lb/artist/discography")}
# Worbus P1: Scan now. The page's next read must say "scanning", not hand back
# the cached "never scanned" it opened with (a scan writes the index only when
# it ends, so no index push clears that copy meanwhile).
LB_ROUTES[("POST", "/lb/artist/discography")]["invalidates"] = {("GET", "/lb/artist/discography")}
LB_ROUTES[("POST", "/lb/artist/discography")]["fresh_window"] = LB_SCAN_FRESH_WINDOW
# I-019: an override changes which MBID the discography is read under, and the
# set starts a rescan; both the map and the cached discography are stale at once.
for _ovr in (("POST", "/lb/artist/override"), ("POST", "/lb/artist/override/remove")):
    LB_ROUTES[_ovr]["invalidates"] = {("GET", "/lb/overrides"),
                                      ("GET", "/lb/artist/discography")}
# I-022 / I-023: an album retag, a cover change and an artist merge change the
# override/merge lists and what the discography reads as owned. `preview` writes
# nothing and flushes nothing.
for _alb in (("POST", "/lb/album/override"), ("POST", "/lb/album/cover"),
             ("POST", "/lb/album/override/remove"), ("POST", "/lb/artist/merge"),
             ("POST", "/lb/artist/merge/undo")):
    LB_ROUTES[_alb]["invalidates"] = {("GET", "/lb/overrides"),
                                      ("GET", "/lb/artist/discography")}

_PATH_ARG_RE = re.compile(r"^[A-Za-z0-9_.:-]{1,64}$")


def _url_for_log(url: str) -> str:
    """An upstream URL as a log line may show it: scheme, host and path, never the
    query (B-136). The query is where the credentials go — `navidrome_password` on
    the fingerprint route, Subsonic's `t`/`s` token pair on every Navidrome call —
    and a timeout line used to print all of it."""
    return url.split("?", 1)[0]


def _proxy_upstream_blocking(method: str, url: str, body: Optional[bytes],
                             token: str, timeout: float,
                             label: str) -> tuple[int, bytes, str]:
    """One upstream call, off the event loop (same shape as the savePlayQueue mirror).

    Upstream status codes are passed through (503 cold index, 404 unanalyzed track,
    400 feature disabled) so the clients' existing fail-soft branches keep working.
    """
    req = urllib.request.Request(url, data=body, method=method)
    req.add_header("Accept", "application/json")
    if token:
        req.add_header("Authorization", f"Bearer {token}")
    if body is not None:
        req.add_header("Content-Type", "application/json")
    # The caller's identity for lb-bot (X-Worbus-*), set by the proxy for this
    # call (`_UPSTREAM_HEADERS`; `asyncio.to_thread` carries it into this thread).
    # Values are bytes, put on the wire as they are: the stdlib client would latin-1
    # encode a str and refuse a non-Latin name (R11).
    for name, value in _UPSTREAM_HEADERS.get().items():
        req.add_header(name, value)
    # Worbus P2 R17: whether the upstream itself answered, and with
    # `X-Worbus-Identity: 1`, for the proxy that asked (`_UPSTREAM_PROOF`, a dict
    # per call; None when nobody asked).
    proof = _UPSTREAM_PROOF.get()
    try:
        with _UPSTREAM_OPENER.open(req, timeout=timeout) as r:
            if proof is not None:
                _note_proof(proof, r.headers)
            # One byte past the cap, so "exactly at the limit" and "over it" are
            # distinguishable. `read(PROXY_MAX_RESPONSE)` alone TRUNCATES SILENTLY:
            # the status stays 200 and the body is a half-finished JSON document,
            # which every client then fails to parse and reports as "couldn't
            # reach the service" — a corrupt success is worse than a clean error,
            # and this was invisible on every route until lb-bot's fresh-releases
            # feed grew past 4 MB and took both clients' tabs down with it.
            raw = r.read(PROXY_MAX_RESPONSE + 1)
            if len(raw) > PROXY_MAX_RESPONSE:
                log(f"{label} proxy: upstream body exceeded {PROXY_MAX_RESPONSE} bytes")
                return (502, json.dumps({
                    "error": f"{label} response exceeded the {PROXY_MAX_RESPONSE}-byte "
                             "proxy limit", "tooLarge": True}).encode(),
                        "application/json")
            return (r.status, raw,
                    r.headers.get("Content-Type") or "application/json")
    except urllib.error.HTTPError as e:
        if e.code in _REDIRECT_CODES:
            # I1: a redirect's body can echo the target URL with its query (a
            # Subsonic t/s, a token), and its headers are another host's. None of
            # it goes on: a 502 `down`, which the clients already read as "can't
            # reach", in the hub's own words.
            _note_redirect(label, url, e)
            return (502, json.dumps({
                "error": f"{label} answered with a redirect, which the Worbus Server "
                         "does not follow", "down": True, "redirect": True}).encode(),
                    "application/json")
        if proof is not None:
            _note_proof(proof, e.headers)
        try:
            payload = e.read(PROXY_MAX_RESPONSE)
        except Exception:  # noqa: BLE001
            payload = b""
        return e.code, payload, e.headers.get("Content-Type") or "application/json"
    except Exception as e:  # noqa: BLE001 — never raise into the WS loop
        # "Slow" and "down" used to be the same 502, so a client could only say
        # "lb-bot is busy or unreachable" — a message that sends the user to
        # look at a service that is healthy and still searching.
        reason = getattr(e, "reason", e)
        if (isinstance(e, TimeoutError) or isinstance(reason, TimeoutError)
                or "timed out" in str(e).lower()):
            log(f"{label} proxy: upstream timed out after {timeout}s: {_url_for_log(url)}")
            return (504, json.dumps({"error": f"{label} timed out", "busy": True}).encode(),
                    "application/json")
        log(f"{label} proxy: upstream failed:", e)
        return (502, json.dumps({"error": f"{label} unreachable", "down": True}).encode(),
                "application/json")


# Extra headers for the upstream call being made (LbProxy: the caller's identity).
_UPSTREAM_HEADERS: contextvars.ContextVar[dict] = contextvars.ContextVar(
    "hub_upstream_headers", default={})
# Worbus P2 R17: a fresh dict per proxied call, which `_proxy_upstream_blocking`
# fills from the response it got (`_note_proof`): "answered" (the upstream itself
# answered, a success or an HTTP error, as opposed to the hub's own 502 `down` or
# 504 `busy`) and "identity" (the answer carried `X-Worbus-Identity: 1`, which
# lb-bot puts on every /api answer since this round). A contextvar so the
# six-argument helper the suites patch keeps its signature; `asyncio.to_thread`
# hands the same dict to the worker thread.
_UPSTREAM_PROOF: contextvars.ContextVar[Optional[dict]] = contextvars.ContextVar(
    "hub_upstream_proof", default=None)


def _note_proof(proof: dict, headers: Any) -> None:
    proof["answered"] = True
    value = headers.get("X-Worbus-Identity") if headers is not None else None
    proof["identity"] = (value or "").strip() == "1"

LBBOT_TOO_OLD = {"code": "lbbot_too_old",
                 "error": "This Worbus Server's lb-bot is too old for signed-in users."}


def _identity_headers(caller: Optional[Caller]) -> dict:
    """The three X-Worbus-* headers for `caller`, always together (design §6.4):
    the canonical name as UTF-8 bytes (R11), the admin and primary flags as 1|0.
    Empty with no caller (the hub's own probe), which lb-bot reads as today's
    service caller."""
    if caller is None:
        return {}
    return {"X-Worbus-User": caller.user.encode("utf-8"),
            "X-Worbus-Admin": b"1" if caller.admin else b"0",
            "X-Worbus-Primary": b"1" if caller.primary else b"0"}


def _bearer(headers: Any) -> str:
    auth = (headers.get("Authorization") or "") if headers is not None else ""
    return auth[7:] if auth.startswith("Bearer ") else ""


def _request_caller(headers: Any) -> Optional[Caller]:
    """The caller an HTTP request's bearer names, or None (401). Through the hub
    when one is running (`Hub.caller`); with none (a suite driving a proxy on its
    own) only today's shared token is known, as the primary user."""
    hub = HUB_INSTANCE
    fn = getattr(hub, "caller", None)
    if callable(fn):
        return fn(headers)
    if ACCEPT_SHARED_TOKEN and hmac.compare_digest(_bearer(headers).encode(), TOKEN.encode()):
        return Caller(user=_space_key(ND_USER), admin=True, primary=True, legacy=True)
    return None


# A report's `moveCause` (PROTOCOL §5.3): how the device arrived at the index it
# reports. Sticky per index: a device sends it on every report at that index, and
# the hub reads it only on the report that moves `session.index`, so a moving report
# dropped whole (cmdEcho, applied < need) loses nothing. Any other value is read as
# absent, so a later device's new word is judged as an older device's report is, by
# position.
MOVE_CAUSES = frozenset({"user", "end", "error"})


def _move_cause(msg: dict) -> Optional[str]:
    cause = msg.get("moveCause")
    return cause if isinstance(cause, str) and cause in MOVE_CAUSES else None


def _upstream_method(spec: dict) -> str:
    """The method the upstream is called with: `spec["method"]`, except that a route
    marked `nd` is always a POST (its body carries the service account, `_nd_body`)."""
    return "POST" if spec.get("nd") else spec["method"]


# Fix round 2 (review minor 2): what a route marked `nd` answers when AudioMuse
# refuses its POST, i.e. it predates the POST body the hub sends the account in.
# Named like LBBOT_TOO_OLD. Never retried as a GET: that puts the account in a URL.
AUDIOMUSE_MIN_VERSION = "3.7.1"
AUDIOMUSE_TOO_OLD = {"code": "audiomuse_too_old", "need": AUDIOMUSE_MIN_VERSION,
                     "error": "This Worbus Server's AudioMuse is too old for the listening "
                              f"fingerprint: it needs AudioMuse {AUDIOMUSE_MIN_VERSION} or later."}
_ND_N_RE = re.compile(r"[0-9]{1,6}")


def _audiomuse_refused_post(status: int, data: bytes) -> bool:
    """An answer that says AudioMuse will not take the POST at all: 405 (Flask's
    method check), or a 400/415 whose body is not a JSON object (Flask's own HTML
    page, not an error of AudioMuse's route code, which answers JSON)."""
    if status == 405:
        return True
    if status not in (400, 415):
        return False
    try:
        return not isinstance(json.loads(data or b""), dict)
    except Exception:  # noqa: BLE001 — not JSON
        return True


def _nd_body(params: list[tuple[str, str]]) -> Optional[dict]:
    """The JSON body of a route marked `nd` (AudioMuse's fingerprint): the route's
    params (`n` as an int when it is one) plus HUB_ND_USER / HUB_ND_PASS as
    `navidrome_user` / `navidrome_password`, the names AudioMuse reads from a GET
    query or, since at least 3.7.1, a POST body. The core reads that account's
    Navidrome play history; the hub holds it already (savePlayQueue mirror), and
    clients never send it. In a URL it lands in AudioMuse's access log and any
    proxy's (the hub half of B-359). None when `n` is not 1-6 ASCII digits (the
    caller answers 400): `str.isdigit` also passes `²` and full-width digits."""
    out: dict = {}
    for k, v in params:
        if k == "n":
            if not _ND_N_RE.fullmatch(v):
                return None
            out[k] = int(v)
        else:
            out[k] = v
    if ND_USER and ND_PASS:
        out["navidrome_user"] = ND_USER
        out["navidrome_password"] = ND_PASS
    return out


def _single_flight(inflight: dict, key: Any, work: Any) -> Any:
    """Join the call `key` already in flight, or start `work()` as one. Returns an
    awaitable of its result.

    The shared work runs as its own task, which no caller owns: every caller, the
    first included, awaits it shielded. The first caller used to run it inline and
    hand whatever ended it to everyone who joined, so ITS cancellation (a handshake
    deadline, a client hanging up) became every follower's answer (B-241). Now a
    caller's cancellation ends only that caller's wait; the work finishes and its
    result (or its own error) reaches whoever is still waiting. The task context is
    the first caller's (its `_CALLER`), which is why the key must carry anything an
    answer varies by. `work` is a zero-argument callable returning a coroutine.

    The task never ends in an exception: it returns `(ok, value_or_error, tb)` and
    each waiter re-raises the error with the work's own traceback. A failure nobody waits for any more is then silent
    on every Python: on 3.13+ `asyncio.shield` itself logs "exception in shielded
    future" for an inner task that fails after its outer was cancelled, whatever a
    done callback retrieves (3.12, the images' Python, does not). A cancellation of
    the task itself (shutdown) still reaches its waiters as one."""
    task = inflight.get(key)
    if task is None or task.done():
        async def run() -> tuple:
            try:
                return True, await work(), None
            except Exception as e:  # noqa: BLE001 — handed to every waiter
                return False, e, e.__traceback__
        task = asyncio.ensure_future(run())
        inflight[key] = task

        def _done(t: "asyncio.Future", key: Any = key) -> None:
            if inflight.get(key) is t:
                inflight.pop(key, None)
        task.add_done_callback(_done)
    return _single_flight_wait(task)


async def _single_flight_wait(task: "asyncio.Future") -> Any:
    ok, value, tb = await asyncio.shield(task)
    if ok:
        return value
    # The work's own traceback each time: a bare re-raise of the one shared
    # exception appended every earlier waiter's frame to it.
    raise value.with_traceback(tb)


class HttpProxy:
    """Route table + auth + concurrency cap + shared result cache.

    One instance per upstream. Subclasses supply the URL prefix they answer for,
    the upstream base URL, and (optionally) an upstream bearer token and a probe
    response — everything else is identical between them.
    """

    prefix = ""                                  # e.g. "/sonic"
    label = "proxy"
    # LbProxy: the caller's flags are refreshed on its calls, sent to the upstream
    # as X-Worbus-* headers, and its role class keys the cache and in-flight calls.
    caller_aware = False
    routes: dict[tuple[str, str], dict] = {}

    def __init__(self) -> None:
        self._pools = {"default": asyncio.Semaphore(PROXY_MAX_INFLIGHT),
                       "fast": asyncio.Semaphore(PROXY_FAST_INFLIGHT),
                       "sync": asyncio.Semaphore(PROXY_SYNC_INFLIGHT)}
        self._cache: dict[str, tuple[float, int, bytes, str]] = {}
        # One invalidation generation PER ROUTE, not one for the proxy. A read
        # caches its answer only if its own route's generation did not move
        # while it was upstream. A single proxy-wide counter meant any
        # invalidation voided every read in flight: during a bulk index build
        # lb-bot pushes `/lb/index` every 2 s, and that push (which drops only
        # the discography cache) stopped every cacheable answer slower than
        # 2 s from ever being cached — `/lb/album/sources` (45-150 s) and the
        # six-hour MusicBrainz routes above all.
        self._cache_gen: dict[tuple[str, str], int] = {}
        # Per route: until when (monotonic) its answers are read but not cached,
        # because a write with a `fresh_window` just made lb-bot's next answers
        # unreliable for a moment (Worbus P1: Scan now). See `_cache_ttl`.
        self._fresh_until: dict[tuple[str, str], float] = {}
        # Identical GETs in flight at once share one upstream call. Two devices
        # opening the same source sheet used to start two slskd searches; the
        # cache only ever helped the second caller once the first had returned.
        # See `_single_flight`: no caller owns the shared call.
        self._inflight: dict[str, asyncio.Future] = {}

    # ----- per-upstream ---------------------------------------------------- #
    @property
    def upstream(self) -> str:
        raise NotImplementedError

    @property
    def upstream_token(self) -> str:
        return ""

    @property
    def enabled(self) -> bool:
        # An empty HUB_TOKEN already means "accept any client"; refusing to run the
        # proxy in that state is what stops it becoming an open relay upstream.
        return bool(self.upstream and TOKEN)

    @property
    def disabled_reason(self) -> str:
        return ("upstream URL is unset" if not self.upstream
                else "HUB_TOKEN is empty (refusing to run as an open relay)")

    def disabled_probe(self, route: tuple[str, str]) -> Optional[tuple]:
        """Answer for the liveness probe while the proxy is off, so clients learn
        the feature is unconfigured instead of reading an error."""
        spec = self.routes.get(route)
        if spec and spec.get("probe"):
            return _http_json(200, {"configured": False, "upstreamReachable": False})
        return None

    def augment(self, spec: dict, status: int, data: bytes) -> tuple[int, bytes, str]:
        return status, data, "application/json"

    def _cache_ttl(self, route: tuple[str, str], spec: dict,
                   data: bytes) -> Optional[float]:
        """How long this 200 answer of a cached route is kept, or None for not at
        all: the route's `ttl` (else PROXY_CACHE_TTL), except inside a write's
        `fresh_window` (`_fresh_until`), when nothing is. `LbProxy` shortens a
        discography whose scan is still running."""
        if time.monotonic() < self._fresh_until.get(route, 0.0):
            return None
        return spec.get("ttl", PROXY_CACHE_TTL)

    def _answer_refusal(self, upstream_status: int,
                        proof: dict) -> Optional[tuple[int, bytes, str]]:
        """Hook: an upstream answer the caller must not be served, replaced by
        this refusal (not cached, not augmented), or None. `LbProxy`: R17."""
        return None

    def _may_cache(self, proof: dict) -> bool:
        """Hook: whether this upstream answer may be cached at all (on top of the
        route's own rules). `LbProxy`: a non-primary class needs R17's proof."""
        return True

    def _note_upstream_result(self, upstream_status: int, data: bytes) -> None:
        """Hook for a subclass to react to a proxied call's raw outcome, on EVERY
        route — not just the probe's own. No-op here; `LbProxy` overrides it for
        B-005 (a failed call on any lb-bot route should be reflected by the next
        `/lb/status`, not just the probe route's own next call)."""
        return

    @staticmethod
    def _narrow_error(spec: dict, status: int, data: bytes) -> bytes:
        """The second lock on a screen route's failure (`spec["error_keys"]`): lb-bot's
        500 body is `str(e)`, which can carry a path, a trace or a token, and `_strip`
        runs on a 200 only. A non-200 answer keeps just those keys, `error` cut at
        200 characters and `code` at 64, `down`/`busy` only as booleans; anything else
        (not JSON, a list, neither a string `error` nor a string `code`) becomes
        `{"error": "lb-bot answered <status>"}`. A body with a string `code` and no
        `error` is kept as that code (Worbus P1: lb-bot behind its login answers
        401 `{"code": "signin_required"}` and 403 `{"code": "admin_only"}`, and a
        client must read the code, not a generic error). A body that already is
        that shape is returned byte for byte, so a 404 with no `code` stays what
        the clients' "older lb-bot" rule reads."""
        keys = spec.get("error_keys")
        if not keys or status == 200:
            return data
        plain = json.dumps({"error": f"lb-bot answered {status}"}).encode()
        try:
            payload = json.loads(data)
        except Exception:  # noqa: BLE001 — not JSON
            return plain
        if not isinstance(payload, dict) or not (
                isinstance(payload.get("error"), str)
                or ("code" in keys and isinstance(payload.get("code"), str))):
            return plain
        out = {}
        for k in keys:
            v = payload.get(k)
            if k in ("down", "busy"):
                keep = isinstance(v, bool)      # the hub's own 502/504 flags, nothing else
            else:
                keep = isinstance(v, (str, int, float, bool))
            if keep:
                out[k] = v[:64] if k == "code" and isinstance(v, str) else v
        if isinstance(payload.get("error"), str):
            out["error"] = payload["error"][:200]
        else:
            out.pop("error", None)   # a non-string `error` beside a string `code`
        return data if out == payload else json.dumps(out).encode()

    @staticmethod
    def _strip(spec: dict, status: int, data: bytes) -> bytes:
        """Drop fields the clients never render from a successful response.

        Not a security control — the whitelist is that. It is a projection:
        bandwidth (`sources.files`) and path hygiene (`placeFolder`/`placeFile`,
        `manualPick`), for an upstream view shaped for a local web UI that carries a
        payload nobody on a phone wants. Each rule is (list_key, field): the field
        is removed from every object in that list. `list_key` is a top-level key or
        a dotted path (`"gap.tracks"`) for views nested in a POST reply; a missing
        or non-dict intermediate leaves the rule a no-op. Anything unexpected
        (a non-200, a non-JSON body, a shape that doesn't match) passes through
        untouched, because a projection failing must never fail the request.
        """
        rules = spec.get("strip") or ()
        if not rules or status != 200:
            return data
        try:
            payload = json.loads(data)
            if not isinstance(payload, dict):
                return data
            for list_key, field in rules:
                node: object = payload
                for part in list_key.split("."):
                    node = node.get(part) if isinstance(node, dict) else None
                for row in node if isinstance(node, list) else []:
                    if isinstance(row, dict):
                        row.pop(field, None)
            return json.dumps(payload).encode()
        except Exception:  # noqa: BLE001 — never fail a request over a projection
            return data

    # ----- cache ----------------------------------------------------------- #
    def _cache_get(self, key: str) -> Optional[tuple[int, bytes, str]]:
        hit = self._cache.get(key)
        if hit is None:
            return None
        expiry, status, body, ctype = hit
        if expiry < time.monotonic():
            del self._cache[key]
            return None
        return status, body, ctype

    def _cache_put(self, key: str, status: int, body: bytes, ctype: str,
                   ttl: float = PROXY_CACHE_TTL) -> None:
        # Only cache successes — a cold-index 503 must not stick for a minute.
        if status != 200:
            return
        if len(self._cache) >= PROXY_CACHE_MAX:
            for old in sorted(self._cache, key=lambda k: self._cache[k][0])[:PROXY_CACHE_MAX // 4]:
                del self._cache[old]
        self._cache[key] = (time.monotonic() + ttl, status, body, ctype)

    def invalidate(self, routes: set[tuple[str, str]],
                   void_in_flight: bool = True) -> int:
        """Drop every cached answer for these routes, and void the ones in flight.

        The generation bump is the half that matters under load: a read that went
        upstream a moment BEFORE the invalidation returns the old answer a moment
        AFTER it, and caching that would re-arm the very staleness this clears.
        Bumped for exactly these routes: a read of any other route in flight
        across this call has nothing stale about it and still caches.
        `void_in_flight=False` skips the bump, for a route whose answer is built
        from the state the caller just changed (`LbProxy._set_available`).
        """
        for r in routes if void_in_flight else ():
            r = tuple(r)
            self._cache_gen[r] = self._cache_gen.get(r, 0) + 1
        wanted = [list(r) for r in routes]
        if void_in_flight:
            # A read sent after this call must not JOIN a coalesced read that set
            # off before it: the bump stops that answer being cached, not being
            # shared (review finding 5). Its waiters keep their task; the entry
            # only stops new callers joining (`_single_flight`'s `_done` checks
            # the entry is still its own before popping it).
            for key in [k for k in self._inflight if self._key_route(k) in wanted]:
                del self._inflight[key]
        dropped = 0
        for key in list(self._cache):
            if self._key_route(key) in wanted:
                del self._cache[key]
                dropped += 1
        return dropped

    @staticmethod
    def _key_route(key: str) -> Optional[list]:
        """A cache or in-flight key's route, `[method, path]`, or None."""
        try:
            parts = json.loads(key)
        except Exception:  # noqa: BLE001
            return None
        return parts[0] if isinstance(parts, list) and parts else None

    @staticmethod
    def _key_class(key: str) -> Optional[list]:
        """A cache key's caller class: its last element when that is the
        `[admin, primary]` pair `call` appends for a caller, else None (a
        caller-less key, or one that is not JSON)."""
        try:
            parts = json.loads(key)
        except Exception:  # noqa: BLE001
            return None
        last = parts[-1] if isinstance(parts, list) and len(parts) == 5 else None
        if (isinstance(last, list) and len(last) == 2
                and all(isinstance(x, bool) for x in last)):
            return last
        return None

    def invalidate_classes(self, keep: Callable[[Optional[list]], bool]) -> int:
        """Drop every cached answer whose caller class (`_key_class`) `keep` does
        not keep, on every route. No generation is bumped: a read in flight is
        not voided (Q-135: an lb-bot identity change, `LbProxy._set_available`,
        drops the non-primary classes' answers only). Returns how many went."""
        dropped = 0
        for key in list(self._cache):
            if not keep(self._key_class(key)):
                del self._cache[key]
                dropped += 1
        return dropped

    # ----- request handling ------------------------------------------------ #
    @staticmethod
    def _filtered_params(spec: dict, query: str) -> list[tuple[str, str]]:
        allowed = spec.get("params") or ()
        # A route marked `nd` gets the service account in its upstream POST body
        # (`_nd_body`, at the upstream call), never here: these params become a URL.
        return [(k, v) for k, v in urllib.parse.parse_qsl(query, keep_blank_values=False)
                if k in allowed]

    @staticmethod
    def _upstream_path(spec: dict, params: list[tuple[str, str]],
                       body: Optional[dict]) -> Optional[str]:
        """Fill `{name}` placeholders in the upstream path from params/body.

        The value goes into a URL path, so it is validated rather than escaped:
        an id that isn't a plain token is a client bug or an attempt to walk out
        of the whitelisted route, and both deserve a 400, not a best-effort quote.
        Consumed keys are removed so they aren't also forwarded as data.
        """
        path = spec["path"]
        for name in spec.get("path_args") or ():
            value = ""
            if body is not None and name in body:
                value = str(body.pop(name) or "")
            else:
                hit = next((v for k, v in params if k == name), "")
                value = str(hit or "")
                params[:] = [(k, v) for k, v in params if k != name]
            if not _PATH_ARG_RE.match(value):
                return None
            path = path.replace("{" + name + "}", value)
        return path

    @staticmethod
    def _filtered_body(spec: dict, raw: bytes) -> Optional[dict]:
        """Whitelist the client's JSON body. None = malformed (→ 400)."""
        allowed = spec.get("body") or ()
        try:
            data = json.loads(raw or b"{}")
        except Exception:  # noqa: BLE001
            return None
        if not isinstance(data, dict):
            return None
        out = {k: v for k, v in data.items() if k in allowed}
        items = out.get("items")
        if isinstance(items, list):
            # Alchemy items are the only nested structure we forward; keep it to the
            # three fields the API defines rather than relaying arbitrary objects.
            out["items"] = [{k: v for k, v in it.items() if k in ("op", "id", "type")}
                            for it in items if isinstance(it, dict)]
        return out

    async def call(self, route: tuple[str, str], spec: dict,
                   params: list[tuple[str, str]],
                   body: Optional[dict]) -> tuple[int, bytes, str]:
        upstream_path = self._upstream_path(spec, params, body)
        if upstream_path is None:
            return 400, b'{"error":"invalid path parameter"}', "application/json"

        # The cache key deliberately IGNORES PROXY_NO_CACHE_PARAMS. `refresh=1` is
        # not a different resource; it is the same one with an instruction about
        # how to fetch it. Keying on it would hand a refresh its own cache slot,
        # so the stale copy every ordinary caller reads would survive the refresh
        # completely untouched — on the meta routes, for the six hours of
        # PROXY_CACHE_TTL_LONG. Sharing the key instead means the fresh answer is
        # stored where the next ordinary call will find it, which is what a user
        # pressing refresh actually means.
        cache_params = sorted((k, v) for k, v in params
                              if k not in PROXY_NO_CACHE_PARAMS)
        key_parts: list = [route, upstream_path, cache_params, body]
        if self.caller_aware:
            # The caller's class (admin, primary), never its name: four variants
            # at most per entry (design §6.4). Every route, so an answer lb-bot
            # shapes by role (fills, Fresh's artistPlays, Scan now's limits)
            # never crosses roles from the cache or a coalesced call. An answer
            # shaped by the NAME (the wishlist: each caller's own `mine`,
            # `askedAt` and asks) must be a route with `cache: False` and
            # `coalesce: False`, as `/lb/wishlist` is.
            # A call with no caller (the hub's own, or a suite driving the proxy)
            # keeps the classless key it always had.
            # Every CLIENT request reaches here through `handle`, which sets
            # `_CALLER` first; the probe calls `_fetch` directly. Keep it so: a
            # caller-less lb call sends no X-Worbus-* headers, which lb-bot reads
            # as its admin service caller, and its answer is cached under the
            # classless key. Never route a client's request here without a caller
            # (review Minor 7).
            caller = _CALLER.get()
            if caller is not None:
                key_parts.append([caller.admin, caller.primary])
        key = json.dumps(key_parts, sort_keys=True, default=str)
        refresh = any(k in PROXY_NO_CACHE_PARAMS and v not in ("", "0", "false")
                      for k, v in params)
        if spec.get("cache") and not refresh:
            hit = self._cache_get(key)
            if hit is not None:
                return hit

        # `coalesce: False` is the index mirror's sync routes and the listening
        # summary / unowned reads: a caller that joins a read which set off before
        # a write (or before the listens import ended) gets the earlier answer.
        coalesce = (spec["method"] == "GET" and not refresh
                    and spec.get("coalesce", True))
        if not coalesce:
            return await self._call_upstream(route, spec, upstream_path, params,
                                             body, key)
        return await _single_flight(
            self._inflight, key,
            lambda: self._call_upstream(route, spec, upstream_path, params, body, key))

    async def _call_upstream(self, route: tuple[str, str], spec: dict,
                             upstream_path: str, params: list[tuple[str, str]],
                             body: Optional[dict], key: str) -> tuple[int, bytes, str]:
        gen = self._cache_gen.get(route, 0)
        if spec.get("nd"):
            # Asked as a GET with `?n=`, sent upstream as a POST whose body carries
            # the params and the service account (`_nd_body`): never in a URL.
            nd = _nd_body(params)
            if nd is None:
                return (400, json.dumps({"code": "bad_request",
                                         "error": "n must be a whole number from 0 to "
                                                  "999999"}).encode(), "application/json")
            params, body = [], nd
        url = self.upstream + upstream_path
        # nd creds are injected here, not logged: keep them out of the cache key too.
        if params:
            url += "?" + urllib.parse.urlencode(params)
        payload = json.dumps(body).encode() if body is not None else None

        pool = spec.get("pool", "default")
        # A route whose cost depends on which query it was given (see
        # `pool_when`: param name -> pool).
        for name, named_pool in (spec.get("pool_when") or {}).items():
            if any(k == name for k, _v in params):
                pool = named_pool
        sem = self._pools[pool]
        queue_timeout = (PROXY_QUEUE_TIMEOUT_FAST if pool in ("fast", "sync")
                         else spec.get("timeout", PROXY_TIMEOUT))
        try:
            await asyncio.wait_for(sem.acquire(), timeout=queue_timeout)
        except asyncio.TimeoutError:
            log(f"{self.label} proxy: no {pool} slot within {queue_timeout}s for "
                f"{_url_for_log(url)}")
            return (503, json.dumps({"error": f"{self.label} proxy busy",
                                     "busy": True}).encode(), "application/json")
        proof: dict = {}
        proof_token = _UPSTREAM_PROOF.set(proof)
        try:
            status, data, ctype = await self._fetch(spec, upstream_path, params, payload)
        finally:
            _UPSTREAM_PROOF.reset(proof_token)
            sem.release()
        if spec.get("nd") and _audiomuse_refused_post(status, data):
            if not getattr(self, "_too_old_logged", False):
                self._too_old_logged = True
                log(f"{self.label}: {upstream_path} refused the hub's POST ({status}); the "
                    f"fingerprint needs AudioMuse {AUDIOMUSE_MIN_VERSION} or later")
            status, data, ctype = (503, json.dumps(AUDIOMUSE_TOO_OLD).encode(),
                                   "application/json")

        # Captured BEFORE augment: the probe route rewrites any upstream status
        # into a 200 verdict, and caching that verdict froze "unreachable" for a
        # minute after lb-bot came back (and "reachable" for a minute after it
        # went away). Only an upstream success is worth remembering.
        upstream_status = status
        self._note_upstream_result(upstream_status, data)
        # Before augment, the cache and the write's invalidation: an answer this
        # caller may not have is never stored, relayed or acted on (R17).
        refused = self._answer_refusal(upstream_status, proof)
        if refused is not None:
            return refused
        if spec.get("probe"):
            status, data, ctype = self.augment(spec, status, data)
        data = self._strip(spec, status, data)
        data = self._narrow_error(spec, status, data)
        if (spec.get("cache") and gen == self._cache_gen.get(route, 0)
                and upstream_status == 200 and self._may_cache(proof)):
            ttl = self._cache_ttl(route, spec, data)
            if ttl is not None:
                self._cache_put(key, status, data, ctype, ttl)
        # A write that succeeded makes its own read stale: adding to the wishlist
        # answered the list without the row for up to a minute.
        if 200 <= status < 300 and spec.get("invalidates"):
            self.invalidate(set(spec["invalidates"]))
            if spec.get("fresh_window"):
                until = time.monotonic() + spec["fresh_window"]
                for r in spec["invalidates"]:
                    r = tuple(r)
                    self._fresh_until[r] = max(self._fresh_until.get(r, 0.0), until)
        # A polled job route: any answer the lb-bot gave (not its 5xx, not the
        # hub's own error) means the job's list may have moved.
        if status < 500 and spec.get("invalidates_on_answer"):
            self.invalidate(set(spec["invalidates_on_answer"]))
        return status, data, ctype

    async def _fetch(self, spec: dict, upstream_path: str,
                     params: list[tuple[str, str]],
                     payload: Optional[bytes],
                     timeout: Optional[float] = None) -> tuple[int, bytes, str]:
        """The upstream call itself, off the event loop, plus the route's 404
        fallback. Takes no slot: the caller holds one, or — the hub's own
        liveness probe — deliberately does not need one. `timeout` overrides the
        route's for the first call only; the fallback keeps the route's own."""
        query = ("?" + urllib.parse.urlencode(params)) if params else ""
        timeout_route = spec.get("timeout", PROXY_TIMEOUT)
        ident = _identity_headers(_CALLER.get()) if self.caller_aware else {}
        token = _UPSTREAM_HEADERS.set(ident)
        try:
            return await self._fetch_with(spec, upstream_path, query, payload,
                                          timeout, timeout_route)
        finally:
            _UPSTREAM_HEADERS.reset(token)

    async def _fetch_with(self, spec: dict, upstream_path: str, query: str,
                          payload: Optional[bytes], timeout: Optional[float],
                          timeout_route: float) -> tuple[int, bytes, str]:
        started = time.monotonic()
        method = _upstream_method(spec)
        result = await asyncio.to_thread(
            _proxy_upstream_blocking, method, self.upstream + upstream_path + query,
            payload, self.upstream_token,
            timeout if timeout is not None else timeout_route, self.label)
        if result[0] == 404 and spec.get("fallback"):
            # The upstream is older than the route: ask the one it has. Once,
            # and only on a 404 — a 5xx or a timeout is an answer about the
            # service, not about the route, and retrying it would only double
            # the wait before the client hears it. It gets what is LEFT of the
            # route's timeout (at least FALLBACK_MIN_TIMEOUT), not a second one.
            # That bounds a call by about the route timeout plus that floor only
            # for an upstream that answers: the clock also counts the wait for an
            # executor thread (which can leave the fallback just the floor), and
            # urllib's timeout bounds each socket operation, not the whole call, so
            # an upstream that drips can outlast it (as before this rule).
            left = timeout_route - (time.monotonic() - started)
            result = await asyncio.to_thread(
                _proxy_upstream_blocking, method,
                self.upstream + spec["fallback"] + query,
                payload, self.upstream_token, max(FALLBACK_MIN_TIMEOUT, left), self.label)
        return result

    def refuse_caller(self, caller: Caller) -> Optional[tuple]:
        """A refusal for this caller before any route is called, or None."""
        return None

    async def handle(self, protocol: Any, raw_path: str,
                     headers: Any, method: str) -> Optional[tuple]:
        """Return an (status, headers, body) triple to answer as plain HTTP, or None
        to let the request continue into the WebSocket handshake."""
        path, _, query = raw_path.partition("?")
        path = path.rstrip("/") or "/"
        if path != self.prefix and not path.startswith(self.prefix + "/"):
            return None  # not ours — the next proxy, or the WS handshake, proceeds

        if not self.enabled:
            # The probe still answers, so clients learn the feature is off instead
            # of erroring. Anything else is a clean 503 they can fail soft on.
            probe = self.disabled_probe((method, path))
            if probe is not None:
                return probe
            return _http_json(503, {"error": f"{self.label} proxy disabled: "
                                             f"{self.disabled_reason}"})

        # Every client route's one auth check (Worbus P2): a device secret is its
        # user; the legacy HUB_TOKEN is the primary user while the switch is on.
        caller = _request_caller(headers)
        if caller is None:
            return _http_json(401, {"error": "unauthorized"})
        if self.caller_aware:
            # An lb call reads the caller's rights: their flags are re-read in the
            # background when older than USER_REFRESH_SECS (design §6.1).
            refresh = getattr(HUB_INSTANCE, "refresh_if_stale", None)
            if callable(refresh):
                refresh(_space_key(caller.user))

        spec = self.routes.get((method, path))
        if spec is None:
            return _http_json(404, {"error": "unknown route"})
        refused = self.refuse_caller(caller)
        if refused is not None:
            return refused
        if spec.get("nd") and not caller.primary:
            # A route that sends HUB_ND_USER's credentials upstream reads the
            # primary user's listening (the Sonic Fingerprint): theirs alone.
            return _http_json(403, {"code": "primary_only",
                                    "error": "This is the primary user's listening."})

        body: Optional[dict] = None
        if spec["method"] == "POST":
            raw = await _read_body(protocol, headers)
            if raw is None:
                return _http_json(400, {"error": "request body too large or unreadable"})
            body = self._filtered_body(spec, raw)
            if body is None:
                return _http_json(400, {"error": "malformed JSON body"})

        params = self._filtered_params(spec, query)
        token = _CALLER.set(caller)
        try:
            status, data, ctype = await self.call((method, path), spec, params, body)
        except Exception as e:  # noqa: BLE001 — a proxy fault must not kill the socket
            log(f"{self.label} proxy failed:", e)
            return _http_json(502, {"error": "proxy failure"})
        finally:
            _CALLER.reset(token)
        dlog(f"{self.label.upper()} {method} {path} -> {status} ({len(data)}B)")
        return _http_response(status, data, ctype)


class SonicProxy(HttpProxy):
    """AudioMuse-AI Tier 2 (design: ../DESIGN-hub-audiomuse-proxy.md)."""

    prefix = "/sonic"
    label = "audiomuse"
    routes = SONIC_ROUTES

    def __init__(self) -> None:
        super().__init__()
        # The station engine's calls (SONIC_INTERNAL), kept off the default pool.
        self._pools["station"] = asyncio.Semaphore(STATION_UPSTREAM_INFLIGHT)

    @property
    def upstream(self) -> str:
        return AUDIOMUSE_URL

    @property
    def upstream_token(self) -> str:
        return AUDIOMUSE_TOKEN

    @property
    def disabled_reason(self) -> str:
        return ("AUDIOMUSE_URL is unset" if not AUDIOMUSE_URL
                else "HUB_TOKEN is empty (refusing to run as an open relay)")

    def augment(self, spec: dict, status: int, data: bytes) -> tuple[int, bytes, str]:
        """`/sonic/clap/stats` doubles as the Tier-2 liveness probe: pass the upstream
        stats through, plus the hub's own view, so both clients agree on Tier-2 state
        from one source. Always 200 — 'unreachable' is an answer, not an error."""
        stats: dict = {}
        if status == 200:
            try:
                parsed = json.loads(data or b"{}")
                if isinstance(parsed, dict):
                    stats = parsed
            except Exception:  # noqa: BLE001
                stats = {}
        stats["configured"] = True
        stats["upstreamReachable"] = status == 200
        return 200, json.dumps(stats).encode(), "application/json"


# Worbus P1: lb-bot's downloads mode, as its `/api/health` reports it. "on" iff
# lb-bot has an slskd API key; fixed for lb-bot's process life. Read only from a
# 200 body no larger than this (the probe's `/api/summary` fallback on an older
# lb-bot can be megabytes and never carries the field; it is not parsed on the
# event loop for nothing).
LB_DOWNLOADS_VALUES = ("on", "off")
# How often the hub may say, in its log, that lb-bot refused its token (401).
# lb-bot's `/api/health` stays open behind its login, so the probe reads such an
# lb-bot as available while every proxied route answers 401: without this line
# the only symptom is clients failing route by route.
LB_REFUSED_LOG_INTERVAL = 600.0
LB_HEALTH_PARSE_MAX = 64 * 1024
_LB_KEEP = object()   # `_set_available`'s "leave `downloads` as it is"


def _lb_health_body(data: bytes) -> Optional[dict]:
    """A health body as an object, or None: empty, too large, not JSON, not an
    object."""
    if not data or len(data) > LB_HEALTH_PARSE_MAX:
        return None
    try:
        payload = json.loads(data)
    except Exception:  # noqa: BLE001
        return None
    return payload if isinstance(payload, dict) else None


def _lb_identity_of(data: bytes) -> bool:
    """Whether a health body says lb-bot reads the hub's X-Worbus-* headers
    (`identity: 1`, Worbus P2). Absent or anything else: an older lb-bot."""
    value = (_lb_health_body(data) or {}).get("identity")
    return value is True or (isinstance(value, int) and not isinstance(value, bool)
                             and value == 1)


_LB_BUILD_MAX = 128


def _lb_build_of(data: bytes) -> Optional[str]:
    """lb-bot's revision from a health body (`build`, B-095), or None: absent
    (an older lb-bot), not a string, empty or longer than _LB_BUILD_MAX."""
    value = (_lb_health_body(data) or {}).get("build")
    return value if isinstance(value, str) and 0 < len(value) <= _LB_BUILD_MAX else None


def _lb_code_of(data: bytes) -> Optional[str]:
    """An lb-bot error body's string `code`, or None (not JSON, not an object,
    no string code)."""
    if not data or len(data) > 4096:
        return None
    try:
        payload = json.loads(data)
    except Exception:  # noqa: BLE001
        return None
    code = payload.get("code") if isinstance(payload, dict) else None
    return code if isinstance(code, str) else None


def _lb_downloads_of(data: bytes) -> Optional[str]:
    """`"on"`/`"off"` from a health body, or None: absent, not a string, any
    other value, not JSON, not an object, or too large. None means "this lb-bot
    did not say", which is what an older lb-bot says, and clients read the key's
    absence as "on"."""
    value = (_lb_health_body(data) or {}).get("downloads")
    return value if isinstance(value, str) and value in LB_DOWNLOADS_VALUES else None


# lb-bot's `missingConfig`: the names of the settings a stranger's server needs
# that are empty. Logged by the hub when it changes, never relayed. Names only:
# an entry that is not an environment variable's name is dropped, so a value
# can never reach the log through it.
_LB_CONFIG_NAME_RE = re.compile(r"^[A-Z][A-Z0-9_]{0,63}$")
_LB_MISSING_CONFIG_MAX = 16


def _lb_missing_config_of(data: bytes) -> Optional[tuple]:
    """The names from a health body's `missingConfig`, sorted, or None when the
    body has no such list (an older lb-bot)."""
    value = (_lb_health_body(data) or {}).get("missingConfig")
    if not isinstance(value, list):
        return None
    return tuple(sorted({v for v in value[:_LB_MISSING_CONFIG_MAX]
                         if isinstance(v, str) and _LB_CONFIG_NAME_RE.match(v)}))


def _is_loopback_url(url: str) -> bool:
    """True when `url`'s host is loopback: `localhost`, 127.0.0.0/8 or ::1."""
    try:
        host = (urllib.parse.urlsplit(url).hostname or "").lower()
    except ValueError:
        return False
    if host == "localhost":
        return True
    try:
        return ipaddress.ip_address(host).is_loopback
    except ValueError:
        return False


class LbProxy(HttpProxy):
    """lb-bot library-gap intelligence (design: ../DESIGN-lbbot-client-integration.md)."""

    caller_aware = True
    prefix = "/lb"
    label = "lbbot"
    routes = LB_ROUTES

    def __init__(self) -> None:
        super().__init__()
        # The hub's own verdict on lb-bot, for `welcome.lb` and the `lb` frame.
        # Moved by the 60 s probe, by every `/lb/status` answer that reached
        # lb-bot, and to True by any authenticated inbound push — lb-bot talking
        # to us is proof enough. Only ever through `_set_available`.
        self.available = False
        # lb-bot's downloads mode from the last 200 health answer, or None when
        # that answer did not carry a valid one (an older lb-bot). Kept while
        # lb-bot is unreachable: the mode is fixed for lb-bot's process, and an
        # inbound push that marks it alive again after a restart must not
        # advertise "on" (absent) to clients until the next probe.
        self.downloads: Optional[str] = None
        # lb-bot reads the X-Worbus-* headers (its /api/health says `identity: 1`).
        # False until a health answer says so: an older lb-bot would treat every
        # caller as the hub's admin, so until then only the primary user passes
        # (design §6.4, "An older lb-bot").
        self.identity = False
        # When (monotonic) lb-bot last proved it reads the X-Worbus-* headers: a
        # 200 health saying `identity: 1`, or any answer carrying
        # `X-Worbus-Identity: 1` (R17). A non-primary write needs one younger than
        # LB_IDENTITY_PROOF_MAX_S (R20). -inf while unproved.
        self._proof_at = -math.inf
        # The one health read scheduled outside the 60 s loop (`_probe_soon`).
        self._probe_task: Optional[asyncio.Task] = None
        # lb-bot's `missingConfig` as last logged (`_note_missing_config`).
        self._missing_config: Optional[tuple] = None
        self._refused_logged_at = -math.inf
        self._probed = asyncio.Event()
        self._announcing: set[asyncio.Task] = set()
        # B-298's tells (`_downloads_off_seen`), per space key: the one pending, and
        # the last frame sent with when, so a client looping on a 409 does not send
        # every device of its space one identical frame per request.
        self._tells: dict[str, asyncio.Task] = {}
        self._told: dict[str, tuple[float, dict]] = {}
        # lb-bot's revision (health `build`) as last read; _LB_KEEP until a 200
        # health answer is read. Kept while lb-bot is away, so a deploy (down,
        # then up with another build) is seen when it comes back (Ruling 20).
        self._build: Any = _LB_KEEP

    @property
    def upstream(self) -> str:
        return LBBOT_URL

    @property
    def upstream_token(self) -> str:
        """The hub is lb-bot's trusted service caller (Worbus P1): every call,
        the probe included, carries `Authorization: Bearer <HUB_TOKEN>`. It is
        the one shared secret, the same value lb-bot already sends the hub as
        `LB_BOT_HUB_TOKEN` on its pushes, so a stranger sets one secret, not two.
        lb-bot behind its login answers 401 to a call without it; an older
        lb-bot ignores the header. Never logged: `_proxy_upstream_blocking`
        puts it in a header only, and `_url_for_log` prints no headers."""
        return TOKEN

    @property
    def disabled_reason(self) -> str:
        return ("LBBOT_URL is unset" if not LBBOT_URL
                else "HUB_TOKEN is empty (refusing to run as an open relay)")

    def advertised_routes(self) -> list[str]:
        """What this hub can actually proxy — one list, served by `/lb/status` and
        by `welcome.lb`, so the two can never disagree about a route.

        A client ships independently of the hub and the hub is a long-running
        process, so "my client is newer than the hub it is talking to" is a
        permanent condition, not an edge case — and without this it surfaces as a
        button that does nothing, because a 404 from an unknown route is a
        perfectly ordinary HTTP response. Advertising the list lets a client say
        which feature its hub is too old for.

        Empty while the proxy is off: it can proxy nothing then, and that is also
        what `/lb/status` says in `disabled_probe`, so `welcome.lb` and the probe
        agree in that state too.
        """
        if not self.enabled:
            return []
        return sorted(f"{method} {path}" for method, path in self.routes)

    def disabled_probe(self, route: tuple[str, str]) -> Optional[tuple]:
        # The base class's answer plus `routes`, so a client reads the same
        # object from `/lb/status` and `welcome.lb` whether lb-bot is on or off.
        spec = self.routes.get(route)
        if spec and spec.get("probe"):
            return _http_json(200, {"configured": False, "upstreamReachable": False,
                                    "routes": self.advertised_routes(),
                                    "webUrl": self.web_url()})
        return None

    def refuse_caller(self, caller: Caller) -> Optional[tuple]:
        """While lb-bot has no `identity`, everyone but the primary user (and the
        legacy token, which is the primary user) gets 503 lbbot_too_old, admins
        included: an older lb-bot would serve them listening and Fresh's
        artistPlays, and treat them all as admins."""
        if caller.primary or self.identity:
            return None
        return _http_json(503, dict(LBBOT_TOO_OLD))

    @staticmethod
    def _too_old() -> tuple[int, bytes, str]:
        return 503, json.dumps(LBBOT_TOO_OLD).encode(), "application/json"

    def _answer_refusal(self, upstream_status: int,
                        proof: dict) -> Optional[tuple[int, bytes, str]]:
        """R17: identity is proved per answer. lb-bot puts `X-Worbus-Identity: 1`
        on every /api answer; an answer without it comes from an older lb-bot,
        whatever the last health read said (one swapped in since, F-W2). Then:
          - a non-primary caller gets 503 lbbot_too_old instead of the answer
            (an older lb-bot answered it as an admin and the primary user);
          - `identity` goes false (an `lb` frame says so), every lb cache entry
            of a non-primary class is dropped (Q-135) and a health read runs at
            once (`_identity_lost`).
        The primary user's answer is served either way, as with any older
        lb-bot. The hub's own 502/504 (`answered` unset: lb-bot never answered)
        proves nothing and is relayed as before; it is never a 200."""
        if proof.get("identity"):
            # A proof refreshes R20's clock only while `identity` holds: once it
            # was dropped, only a health read sets it again (R17).
            if self.identity:
                self._proof_at = time.monotonic()
            return None
        caller = _CALLER.get()
        guarded = caller is not None and not caller.primary
        if not proof.get("answered"):
            if guarded and upstream_status < 500:
                # Not the hub's own error, yet no proof (a stand-in upstream in a
                # suite): fail closed.
                return self._too_old()
            return None
        if guarded or self.identity:
            self._identity_lost()
        return self._too_old() if guarded else None

    def _may_cache(self, proof: dict) -> bool:
        """An answer cached under a non-primary class must carry R17's proof, so
        one from an older lb-bot is never stored for other users of that class,
        even if `_answer_refusal` is reordered one day."""
        caller = _CALLER.get()
        return caller is None or caller.primary or bool(proof.get("identity"))

    def _identity_lost(self) -> None:
        """lb-bot answered without `X-Worbus-Identity`: treat it as an older
        lb-bot until a health read says otherwise (R17). `_set_available` drops
        `identity` (and broadcasts the `lb` frame) and every cached lb answer of
        a non-primary class (Q-135)."""
        if self.identity:
            log("lbbot answered without X-Worbus-Identity: an older lb-bot; signed-in "
                "users other than the primary user are refused until a health read "
                "says identity: 1")
        self._set_available(self.available, identity=False)
        self._proof_at = -math.inf
        self._probe_soon()

    async def _write_gate(self) -> Optional[tuple[int, bytes, str]]:
        """R20: before a non-primary caller's write, a proof younger than
        LB_IDENTITY_PROOF_MAX_S, else one health read (single-flight) first.
        None lets the write go; else the answer instead of forwarding it: 503
        lbbot_too_old, or the hub's 502 `down` when the read found lb-bot gone
        (a network problem must not read as an old lb-bot)."""
        if self.identity and time.monotonic() - self._proof_at < LB_IDENTITY_PROOF_MAX_S:
            return None
        task = self._probe_soon()
        if task is not None:
            await asyncio.shield(task)
        if self.identity and time.monotonic() - self._proof_at < LB_IDENTITY_PROOF_MAX_S:
            return None
        if not self.available:
            return (502, json.dumps({"error": f"{self.label} unreachable",
                                     "down": True}).encode(), "application/json")
        return self._too_old()

    async def _call_upstream(self, route: tuple[str, str], spec: dict,
                             upstream_path: str, params: list[tuple[str, str]],
                             body: Optional[dict], key: str) -> tuple[int, bytes, str]:
        caller = _CALLER.get()
        if caller is not None and not caller.primary and spec["method"] != "GET":
            refused = await self._write_gate()
            if refused is not None:
                return refused
        return await super()._call_upstream(route, spec, upstream_path, params,
                                            body, key)

    def welcome_info(self) -> dict:
        """`welcome.lb` and the `lb` frame: the probe's answer, without a client
        having to ask for it."""
        info = {"available": bool(self.enabled and self.available),
                "routes": self.advertised_routes(),
                "webUrl": self.web_url()}
        # Worbus P2: present only when lb-bot's health reported it.
        if self.enabled and self.identity:
            info["identity"] = True
        # Worbus P1: present only when lb-bot's health reported it. Absent is an
        # older lb-bot or hub, and every client reads that as "on".
        if self.enabled and self.downloads is not None:
            info["downloads"] = self.downloads
        return info

    def web_url(self) -> str:
        """lb-bot's web UI for a person to open, or "" while the proxy is off.

        LBBOT_WEB_URL when set, else the upstream the hub itself reaches — the
        same address on a LAN install — unless that upstream is loopback (the
        Worbus Server container's 127.0.0.1:8899), which is never offered: ""
        then, and the client builds the link (PROTOCOL §15, design §6.4). Only
        ever an http(s) URL: a client opens it in a browser, so anything else is
        not passed on."""
        if not self.enabled:
            return ""
        if LBBOT_WEB_URL:
            url = LBBOT_WEB_URL
        elif _is_loopback_url(self.upstream):
            # Worbus P4: the container's internal address; a client builds its own.
            return ""
        else:
            url = self.upstream
        return url if url.startswith(("http://", "https://")) else ""

    def _set_available(self, value: bool, downloads: Any = _LB_KEEP,
                       identity: Any = _LB_KEEP) -> None:
        """The one way the verdict moves, and the one broadcaster of `t: "lb"`.
        A CHANGE of `welcome_info()` is broadcast (ruling R18): `welcome.lb` is a
        connect-time snapshot, and a client that trusts it and stops probing
        would otherwise never hear lb-bot come up or go away, or (Worbus P1) its
        downloads mode appear or change, while it stays connected. An unchanged
        object sends nothing: the probe runs every 60 s and most of its answers
        are "same as before".

        `downloads` is "on", "off" or None (the health answer had no valid
        value); left out, it keeps what it was, which is what every caller does
        that did not read a 200 health body.

        Scheduled rather than awaited because `augment` and the inbound handlers
        call this synchronously; the frame is built NOW, so two quick flips
        still reach clients in the order they happened.
        """
        value = bool(value)
        before = self.welcome_info()
        was, old_downloads, old_identity = self.available, self.downloads, self.identity
        self.available = value
        if downloads is not _LB_KEEP:
            self.downloads = downloads
        if identity is not _LB_KEEP:
            self.identity = bool(identity)
        if not value:
            # Worbus P2 (F-W2): whatever lb-bot comes back must prove itself again;
            # an older one swapped in while it was away would otherwise inherit the
            # last one's `identity` until the next probe.
            self.identity = False
        if not self.identity:
            self._proof_at = -math.inf
        if value and self.identity != old_identity:
            # lb-bot answers and its identity changed (an older lb-bot was swapped
            # in, or a new one replaced it): no answer cached for a non-primary
            # class on either side of the change is served across it. The primary
            # user's and the hub's own (caller-less) answers stay (Q-135): lb-bot
            # answers them as the primary user whatever its identity, and an
            # older one was always allowed to serve them. A non-primary read in
            # flight across the change is not voided here: one answered without
            # the proof is refused and never cached (`_answer_refusal`,
            # `_may_cache`), and `refuse_caller` stops new ones while `identity`
            # is false.
            self.invalidate_classes(lambda cls: cls is None or cls[1])
        if value and not was and identity is _LB_KEEP:
            # Became available without reading a health body (lb-bot's push,
            # `mark_alive`): read it now rather than at the next 60 s tick, so a
            # new lb-bot's `identity` is known in one read (F-W1, R17).
            self._probe_soon()
        after = self.welcome_info()
        if after == before:
            return
        # `/lb/status` answers the same object: its cached copy (60 s) must not
        # go on contradicting the frame below (e.g. the probe saw `downloads`
        # change, or lb-bot come back, before a client's next status read). A
        # status read in flight is not voided: its `augment` runs this same
        # verdict through here before it builds the answer it caches, so that
        # answer always agrees with `welcome_info()` when it is stored.
        self.invalidate({("GET", "/lb/status")}, void_in_flight=False)
        if value != was:
            log(f"lbbot {'available' if value else 'UNAVAILABLE'} (hub verdict changed)")
        if self.downloads != old_downloads:
            log(f"lbbot downloads: {old_downloads or 'not reported'} -> "
                f"{self.downloads or 'not reported'}")
        hub = HUB_INSTANCE
        if hub is None:
            return
        frame = {"t": "lb", **after}
        try:
            task = asyncio.get_running_loop().create_task(hub._broadcast(frame))  # noqa: SLF001
        except RuntimeError:  # no loop (an import-time caller): nobody to tell
            return
        self._announcing.add(task)
        task.add_done_callback(self._announcing.discard)

    def _note_health(self, status: int, data: bytes) -> None:
        """A health answer (the probe's own, or a client's `/lb/status` read that
        went upstream): a 200 is lb-bot up and states its downloads mode; any
        other status is lb-bot unreachable and says nothing about the mode."""
        if status == 200:
            identity = _lb_identity_of(data)
            self._set_available(True, _lb_downloads_of(data), identity)
            if identity:
                self._proof_at = time.monotonic()
            self._note_missing_config(_lb_missing_config_of(data))
            self._note_build(_lb_build_of(data))
        else:
            self._set_available(False)

    def _note_build(self, build: Optional[str]) -> None:
        """Ruling 20: a health answer naming another lb-bot revision than the last
        one (a deploy; an older lb-bot without `build` counts as one too) drops
        EVERY cached lb answer, the primary user's and the hub's own included, and
        voids the reads in flight: a new lb-bot may answer in a new shape, and the
        6 h routes would otherwise keep the old one. An identity change alone drops
        the non-primary classes' answers only (`_set_available`, Q-135). The first
        health answer only records the revision."""
        old, self._build = self._build, build
        if old is _LB_KEEP or old == build:
            return
        dropped = len(self._cache)
        self.invalidate(set(self.routes))
        log(f"lbbot revision changed: every cached lb answer dropped ({dropped})")

    def _note_missing_config(self, names: Optional[tuple]) -> None:
        """Log lb-bot's `missingConfig` once each time it changes (Worbus P1): a
        stranger's lb-bot runs with settings missing and says which, and the hub's
        log is where the person setting up both reads first. Names only; never on
        the wire. An answer without the list (an older lb-bot) logs nothing, and
        an lb-bot reporting nothing missing from the start logs nothing either."""
        if names is None or names == self._missing_config:
            return
        old, self._missing_config = self._missing_config, names
        if names:
            log("lbbot reports required settings missing: " + ", ".join(names))
        elif old:
            log("lbbot reports its required settings all present")

    def mark_alive(self) -> None:
        """An authenticated inbound push from lb-bot: it is up, whatever the last
        probe said. Only ever moves the verdict to True — the probe is what
        notices lb-bot going away."""
        if self.enabled:
            self._set_available(True)

    def _cache_ttl(self, route: tuple[str, str], spec: dict,
                   data: bytes) -> Optional[float]:
        """A route marked `live_while_scanning` keeps an answer whose
        `scan.state` is `running` only LB_SCAN_RUNNING_TTL (Worbus P1: Scan now's
        counts move, and many polling clients still share one upstream read).
        The substring test comes first so an ordinary discography is not parsed
        twice."""
        ttl = super()._cache_ttl(route, spec, data)
        if ttl is not None and route == ("GET", "/lb/charts/listenbrainz") \
                and b'"ready"' in data:
            # lb-bot turns ListenBrainz's 204 ("still computing") into a 200 with
            # `ready: false` and empty lists, and promises its next call asks
            # again. A hub copy for ttl 600 would break that promise.
            try:
                payload = json.loads(data)
            except Exception:  # noqa: BLE001 — not JSON: cache as before
                payload = None
            if isinstance(payload, dict) and payload.get("ready") is False:
                return None
        if ttl is not None and spec.get("skip_partial") and b'"partial"' in data:
            try:
                payload = json.loads(data)
            except Exception:  # noqa: BLE001 — not JSON: cache as before
                payload = None
            if isinstance(payload, dict) and payload.get("partial") is True:
                return None
        if (ttl is None or not spec.get("live_while_scanning")
                or b'"running"' not in data):
            return ttl
        try:
            payload = json.loads(data)
        except Exception:  # noqa: BLE001 — not JSON: cache as before
            return ttl
        scan = payload.get("scan") if isinstance(payload, dict) else None
        if isinstance(scan, dict) and scan.get("state") == "running":
            return min(ttl, LB_SCAN_RUNNING_TTL)
        return ttl

    def _note_upstream_result(self, upstream_status: int, data: bytes) -> None:
        """B-005: a proxied call that reached the hub but not lb-bot says
        something about `/lb/status`'s cached answer. Without this, `/lb/status`
        kept answering `upstreamReachable: true` for up to PROXY_CACHE_TTL (60 s)
        after lb-bot died: its own cached answer from before the crash was still
        fresh, and nothing invalidated it just because some OTHER route failed
        meanwhile.

        Only `_proxy_upstream_blocking`'s 502 `down` (connection refused /
        unreachable) flips the hub's cross-cutting verdict at once, broadcasting
        `t:"lb"` to every connected client, same as a probe tick. A 504 `busy`
        (a socket op timed out) is a healthy lb-bot still working — a
        rate-limited MusicBrainz hop, a 150 s source search — and flipping the
        verdict on it blanked every client's lb-bot layer until the next probe
        tick (ruling R18; the busy-vs-down split of `_proxy_upstream_blocking`
        and `probe()`). Both drop `/lb/status`'s own cache entry, so its very
        next call is forced upstream and answers from lb-bot, not from memory.

        Checks the `down`/`busy` flag, not just the status code: a 502 also covers
        `tooLarge` (lb-bot answered fine, its body was just oversize) — not a
        reachability signal, and must not flip the verdict or drop the cache.

        Worbus P1: a 401 is lb-bot behind its login refusing the hub's bearer,
        i.e. its `LB_BOT_HUB_TOKEN` is not this `HUB_TOKEN`. The 401 is relayed to
        the client as it came; the hub says why in its log, at most once per
        `LB_REFUSED_LOG_INTERVAL`, naming the setting and never the value.
        """
        if upstream_status == 409 and _lb_code_of(data) == "downloads_off":
            self._downloads_off_seen()
            return
        if upstream_status == 401:
            now = time.monotonic()
            if now - self._refused_logged_at >= LB_REFUSED_LOG_INTERVAL:
                self._refused_logged_at = now
                log("lbbot refused the hub's call (401): lb-bot's LB_BOT_HUB_TOKEN must "
                    "be this hub's HUB_TOKEN")
            return
        if upstream_status not in (502, 504):
            return
        try:
            payload = json.loads(data or b"{}")
        except Exception:  # noqa: BLE001
            payload = {}
        if not isinstance(payload, dict):
            return
        if payload.get("down"):
            self._set_available(False)
        elif not payload.get("busy"):
            return
        self.invalidate({("GET", "/lb/status")})

    def _downloads_off_seen(self) -> None:
        """B-298: lb-bot just refused a download as `downloads_off`, and the client
        that asked now shows downloads off (§15.7). The hub's own view moves only
        at its 60 s probe, so an lb-bot restarted off and then on between two
        probes was no change to it: nothing ever told that client "on" again. So
        probe at once (single-flight with any probe running), and tell the asking
        caller's space what lb-bot says whether or not the view changed. A change
        is already broadcast to everyone by `_set_available`; then nothing more
        is sent."""
        caller = _CALLER.get()
        hub = HUB_INSTANCE
        key = _space_key(caller.user) if caller is not None else ""
        pending = self._tells.get(key)
        if pending is not None and not pending.done():
            # One tell per space at a time: the pending one answers this 409 too
            # (its probe is the one this would have joined).
            return
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            return
        before = self.welcome_info()

        async def tell() -> None:
            probe = self._probe_soon()
            if probe is not None:
                try:
                    await asyncio.shield(probe)
                except Exception:  # noqa: BLE001 — the probe logs its own failure
                    pass
            after = self.welcome_info()
            space = hub.spaces.get(key) if hub is not None and key else None
            if after != before or space is None:
                return
            frame = {"t": "lb", **after}
            now = time.monotonic()
            last = self._told.get(key)
            if last is not None and last[1] == frame and now - last[0] < LB_TELL_MIN_INTERVAL:
                # The same frame reached every device of this space a moment ago
                # (a device that connected since read it in its welcome).
                return
            self._told[key] = (now, frame)
            await hub._broadcast_space(space, frame)  # noqa: SLF001

        task = loop.create_task(tell())
        self._tells[key] = task
        self._announcing.add(task)
        task.add_done_callback(self._announcing.discard)

        def _forget(t: asyncio.Task, key: str = key) -> None:
            if self._tells.get(key) is t:
                self._tells.pop(key, None)
        task.add_done_callback(_forget)

    def augment(self, spec: dict, status: int, data: bytes) -> tuple[int, bytes, str]:
        """`/lb/status` is the liveness probe, and only the reachability verdict is
        passed on — neither `/api/health`'s body nor (on an older lb-bot) the
        summary's, a large object about the Fill-gaps workspace no client renders.
        `routes` is `advertised_routes()`. Worbus P1: plus `downloads`, exactly
        as `welcome.lb` carries it (present only when lb-bot's health said).
        """
        self._note_health(status, data)
        answer = {
            "configured": True,
            "upstreamReachable": status == 200,
            "routes": self.advertised_routes(),
            "webUrl": self.web_url(),
        }
        if self.downloads is not None:
            answer["downloads"] = self.downloads
        return 200, json.dumps(answer).encode(), "application/json"

    async def probe(self) -> bool:
        """The hub's own liveness check: the `/lb/status` upstream and its 404
        fallback, but no cache and NO pool slot. Through the default pool it would
        queue behind four source searches and time out into a 503 — and a probe
        that cannot tell "busy" from "down" would mark a healthy lb-bot
        unavailable to every client that connects meanwhile."""
        if not self.enabled:
            self._set_available(False)
            return False
        spec = self.routes[("GET", "/lb/status")]
        try:
            status, data, _ctype = await self._fetch(spec, spec["path"], [], None,
                                                     timeout=LB_PROBE_TIMEOUT)
            self._note_health(status, data)
        except Exception as e:  # noqa: BLE001 — a probe must never kill its loop
            log("lbbot probe failed:", e)
            self._set_available(False)
        finally:
            self._probed.set()
        return self.available

    def _probe_soon(self) -> Optional[asyncio.Task]:
        """One health read now, single-flight: the running one if there is one.
        In an empty context, so it carries no caller's X-Worbus-* headers (the
        probe is the hub's own service call). None with no running loop."""
        task = self._probe_task
        if task is not None and not task.done():
            return task
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            return None
        task = loop.create_task(self.probe(), context=contextvars.Context())
        self._probe_task = task
        return task

    async def probe_loop(self) -> None:
        while True:
            await self.probe()
            await asyncio.sleep(LB_PROBE_INTERVAL)

    async def wait_first_probe(self, timeout: float) -> None:
        """Return once the first probe has a verdict, or after `timeout`.

        A wait that expires ENDS the waiting for everyone: `_probed` is set, so
        the next welcome goes straight out. Otherwise every handshake during a
        hanging first probe would pay the full `timeout` again. Whatever the
        late probe decides then reaches those clients as an `lb` frame.
        """
        if not self.enabled or self._probed.is_set():
            return
        try:
            await asyncio.wait_for(self._probed.wait(), timeout)
        except asyncio.TimeoutError:
            self._probed.set()
            log(f"lbbot probe: no verdict within {timeout}s; welcomes say "
                "unavailable until it answers")


def preview_sign(track_id: str, exp: int) -> str:
    """The stream-URL capability signature: HMAC-SHA256(PREVIEW_SECRET, id\\nexp).

    Newline-separated rather than concatenated so the two fields cannot be slid
    past each other — `ext:yt:a` + `1` and `ext:yt:a1` + `` would otherwise sign
    the same bytes.
    """
    return hmac.new(PREVIEW_SECRET.encode(),
                    f"{track_id}\n{exp}".encode(), hashlib.sha256).hexdigest()


def preview_stream_url(track_id: str) -> str:
    """A capability URL for one `ext:` id, good for PREVIEW_TTL seconds.

    Falls back to PREVIEW_URL when PREVIEW_PUBLIC_URL is unset. That URL is
    typically an internal Docker hostname, so it works only for a client on the
    same network and never for a Chromecast — which is exactly the state
    `previewCastable: false` announces.
    """
    exp = int(time.time()) + PREVIEW_TTL
    base = PREVIEW_PUBLIC_URL or PREVIEW_URL
    query = urllib.parse.urlencode(
        {"id": track_id, "exp": exp, "sig": preview_sign(track_id, exp)})
    return f"{base}/stream?{query}"


class PreviewProxy(HttpProxy):
    """The preview sidecar's control plane (PROTOCOL §16).

    **The hub does not stream, and that is a decision, not an omission.** The
    obvious design — a third route here that relays the audio — is not
    implementable on this transport, and the reasons are structural:

      * `HttpProxy.handle` ends in `_http_response`, whose body is a single
        `bytes`. `process_request`'s return is coerced through `AbortHandshake`
        into a buffered body with a library-computed `Content-Length`
        (`websockets/legacy/server.py:233`) — there is no chunk-by-chunk path.
      * `PROXY_MAX_RESPONSE` is 4 MB. A three-minute preview is larger.
      * `PROXY_MAX_INFLIGHT` is 4 per proxy, so one playing stream would hold a
        quarter of the preview proxy's slots for its whole duration.
      * Serving media here at all would mean writing to `self.transport` by hand
        and raising `BrokenPipeError` to suppress the library's own write — and
        even then `open_timeout` (the handshake deadline, ~165 s) truncates the
        body mid-stream. That is the exact failure this stack was just bitten by
        on the slow lb-bot routes.

    So the sidecar is the media origin and the hub keeps the control plane,
    which is ordinary buffered JSON and fits this class perfectly. The sidecar
    had to be a separate process anyway — a broken extractor must not be able to
    take the session relay down with it — so serving its own bytes costs nothing.
    """

    prefix = "/preview"
    label = "preview"
    routes = PREVIEW_ROUTES

    @property
    def upstream(self) -> str:
        return PREVIEW_URL

    @property
    def enabled(self) -> bool:
        # PREVIEW_SECRET is part of "enabled", unlike the other two proxies'
        # tokens: without it every streamUrl the hub mints signs with an empty
        # key, the sidecar refuses all of them, and the feature fails at the
        # point of playback rather than at the point of configuration.
        return bool(PREVIEW_URL and TOKEN and PREVIEW_SECRET)

    @property
    def disabled_reason(self) -> str:
        if not PREVIEW_URL:
            return "PREVIEW_URL is unset"
        if not TOKEN:
            return "HUB_TOKEN is empty (refusing to run as an open relay)"
        return "PREVIEW_SECRET is unset (stream URLs would be unsignable)"

    def disabled_probe(self, route: tuple[str, str]) -> Optional[tuple]:
        # Same contract as the base class, plus the castability flag — a client
        # reads one object whether the feature is on or off.
        spec = self.routes.get(route)
        if spec and spec.get("probe"):
            return _http_json(200, {"configured": False, "upstreamReachable": False,
                                    "previewCastable": False})
        return None

    def augment(self, spec: dict, status: int, data: bytes) -> tuple[int, bytes, str]:
        """`/preview/status` is the liveness probe, mirroring `LbProxy.augment`.

        `previewCastable` is the hub's own answer, not the sidecar's: only this
        process knows whether it was given a publicly reachable address to sign
        stream URLs against.

        `extractorBlocked` is the sidecar's, passed through. It exists because
        "the extractor is being refused" and "nothing matched" are otherwise the
        same thing to a client — both are an empty resolve against a process that
        reports itself healthy — so the whole feature can be dead while every
        probe says fine. It is additive: a client that does not read it behaves
        exactly as before.
        """
        out = {
            "configured": True,
            "upstreamReachable": status == 200,
            "previewCastable": bool(PREVIEW_PUBLIC_URL),
        }
        if status == 200:
            try:
                parsed = json.loads(data or b"{}")
                if isinstance(parsed, dict):
                    for key in ("extractorBlocked", "cookies"):
                        if key in parsed:
                            out[key] = bool(parsed[key])
            except Exception:  # noqa: BLE001 — a probe must not fail on a body
                pass
        return 200, json.dumps(out).encode(), "application/json"

    @staticmethod
    def _sign_body(data: bytes) -> bytes:
        """Rewrite a resolve answer's `streamUrl` into a signed capability URL.

        The sidecar returns a bare `ext:` id and no URL at all, so PREVIEW_SECRET
        never has to be handed to a client and the capability cannot be minted by
        anything but these two processes.

        Anything unexpected passes through untouched, on the same rule as
        `_strip`: a transform failing must never fail the request. `{}` — "no
        preview found" — has no id and is returned unchanged.
        """
        try:
            payload = json.loads(data or b"{}")
        except Exception:  # noqa: BLE001
            return data
        if not isinstance(payload, dict):
            return data
        track_id = payload.get("id")
        if not isinstance(track_id, str) or not track_id.startswith("ext:"):
            return data
        payload["streamUrl"] = preview_stream_url(track_id)
        return json.dumps(payload).encode()

    async def call(self, route: tuple[str, str], spec: dict,
                   params: list[tuple[str, str]],
                   body: Optional[dict]) -> tuple[int, bytes, str]:
        """Pass through, then sign.

        This is the one place a proxy in this file transforms a body rather than
        relaying it, which is against the house rule, so: it happens here, AFTER
        `super().call`, precisely because that is after the cache. A resolution is
        cached for six hours (an `ext:` id is stable) but a signature is only good
        for PREVIEW_TTL — signing before the cache would store the *signature*
        too, and every cache hit past the TTL would serve a URL the sidecar
        rejects. Cache the identity, mint the capability per answer.
        """
        status, data, ctype = await super().call(route, spec, params, body)
        if spec.get("sign") and status == 200:
            data = self._sign_body(data)
        return status, data, ctype


def _http_response(status: int, body: bytes, ctype: str) -> tuple:
    try:
        code = http.HTTPStatus(status)
    except ValueError:
        code = http.HTTPStatus.BAD_GATEWAY
    return code, [("Content-Type", ctype), ("Connection", "close")], body


def _http_json(status: int, payload: dict) -> tuple:
    return _http_response(status, json.dumps(payload).encode(), "application/json")


# --------------------------------------------------------------------------- #
# Covers of albums the library lacks (PROTOCOL §20)
#
# The clients with a browser's abilities fetch these from the Cover Art Archive
# themselves. The PS5 app cannot: it has no TLS. So the hub hands it the picture,
# by the release group's MusicBrainz id and nothing else: the caller names no
# address, and the hub sends nothing of the caller's. Kept apart from HttpProxy,
# whose cache is bounded by entries, not bytes, and which never leaves the
# configured services.
#
# The archive answers with redirects into archive.org's storage. `_UPSTREAM_OPENER`
# follows none, so each hop is taken here, and only within archive.org.
# --------------------------------------------------------------------------- #
COVER_ART_URL = os.environ.get("COVER_ART_URL", "https://coverartarchive.org").rstrip("/")
COVER_MAX_BYTES = 2 * 1024 * 1024
COVER_CACHE_BYTES = 32 * 1024 * 1024
COVER_MISS_TTL = 6 * 3600.0        # "no cover" is asked again after this
COVER_MAX_KEPT = 2000              # covers and misses together
COVER_MAX_HOPS = 5
COVER_INFLIGHT = 4
COVER_HOP_TIMEOUT = 15             # seconds per socket operation
COVER_TIMEOUT = 45                 # for one request, its wait for a slot included
_COVER_PREFIX = "/cover/release-group/"
_MBID_RE = re.compile(r"^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$")


def _cover_next(url: str, location: Optional[str]) -> Optional[str]:
    """Where a redirect from `url` may be followed to, or None: the archive's own
    origin, or archive.org and its storage hosts, always over HTTPS."""
    if not location:
        return None
    try:
        to = urllib.parse.urljoin(url, location)
        parts = urllib.parse.urlsplit(to)
        own = urllib.parse.urlsplit(COVER_ART_URL)
        if (parts.scheme, parts.netloc) == (own.scheme, own.netloc):
            return to
        host = parts.hostname or ""
        if parts.scheme not in ("http", "https") or parts.username is not None:
            return None
        if parts.port not in (None, 80 if parts.scheme == "http" else 443):
            return None
    except ValueError:
        return None
    if host != "archive.org" and not host.endswith(".archive.org"):
        return None
    return urllib.parse.urlunsplit(("https", host, parts.path, parts.query, ""))


def _cover_fetch_blocking(rgid: str) -> tuple[int, bytes, str]:
    """One cover from the archive, off the event loop: 200 with the picture, 404
    where there is none, 502 for everything else."""
    def failed(why: str) -> tuple[int, bytes, str]:
        log(f"cover {rgid}: {why}")
        return 502, b'{"error": "the Cover Art Archive did not answer"}', "application/json"

    url = f"{COVER_ART_URL}/release-group/{rgid}/front-500"
    for _ in range(COVER_MAX_HOPS):
        req = urllib.request.Request(url, headers={"User-Agent": "worbus-hub", "Accept": "image/*"})
        try:
            with _UPSTREAM_OPENER.open(req, timeout=COVER_HOP_TIMEOUT) as r:
                data = r.read(COVER_MAX_BYTES + 1)
        except urllib.error.HTTPError as e:
            e.close()
            if e.code == 404:
                return 404, b'{"error": "no cover"}', "application/json"
            to = _cover_next(url, e.headers.get("Location")) if e.code in _REDIRECT_CODES else None
            if to is None:
                return failed(f"status {e.code} from {_url_for_log(url)}")
            url = to
            continue
        except Exception as e:  # noqa: BLE001 (any fault of the network is an outage)
            return failed(type(e).__name__)
        if len(data) > COVER_MAX_BYTES:
            return failed("the picture is too large")
        if data.startswith(b"\xff\xd8\xff"):
            return 200, data, "image/jpeg"
        if data.startswith(b"\x89PNG\r\n\x1a\n"):
            return 200, data, "image/png"
        return failed("the answer is no picture")
    return failed("too many redirects")


class CoverStore:
    """Fetched covers in memory, the last used at the end; one fetch per cover."""

    def __init__(self) -> None:
        self._kept: OrderedDict[str, tuple[int, float, bytes, str]] = OrderedDict()
        self._bytes = 0
        self._running: dict[str, asyncio.Task] = {}
        self._slots = asyncio.Semaphore(COVER_INFLIGHT)

    async def get(self, rgid: str) -> tuple[int, bytes, str]:
        kept = self._kept.get(rgid)
        if kept is not None and time.monotonic() < kept[1]:
            self._kept.move_to_end(rgid)
            return kept[0], kept[2], kept[3]
        task = self._running.get(rgid)
        if task is None:
            task = asyncio.create_task(self._fetch(rgid))
            self._running[rgid] = task
            task.add_done_callback(lambda _: self._running.pop(rgid, None))
        # Shielded: a client that leaves does not end it for the others.
        return await asyncio.wait_for(asyncio.shield(task), COVER_TIMEOUT)

    async def _fetch(self, rgid: str) -> tuple[int, bytes, str]:
        async with self._slots:
            status, data, ctype = await asyncio.to_thread(_cover_fetch_blocking, rgid)
        if status in (200, 404):
            self._keep(rgid, status, data, ctype)
        return status, data, ctype

    def _keep(self, rgid: str, status: int, data: bytes, ctype: str) -> None:
        old = self._kept.pop(rgid, None)
        self._bytes += len(data) - (len(old[2]) if old else 0)
        until = float("inf") if status == 200 else time.monotonic() + COVER_MISS_TTL
        self._kept[rgid] = (status, until, data, ctype)
        while self._kept and (self._bytes > COVER_CACHE_BYTES or len(self._kept) > COVER_MAX_KEPT):
            _, (_, _, gone, _) = self._kept.popitem(last=False)
            self._bytes -= len(gone)


COVERS = CoverStore()


async def _handle_cover(protocol: Any, raw_path: str, headers: Any, method: str) -> Optional[tuple]:
    """`GET /cover/release-group/<rgid>`; None for every other path."""
    path = raw_path.partition("?")[0]
    if not path.startswith(_COVER_PREFIX):
        return None
    if method != "GET":
        return _http_json(405, {"error": "method not allowed"})
    if _request_caller(headers) is None:
        return _http_json(401, {"error": "unauthorized"})
    rgid = path[len(_COVER_PREFIX):].lower()
    if not _MBID_RE.match(rgid):
        return _http_json(400, {"error": "not a MusicBrainz release group id"})
    try:
        return _http_response(*await COVERS.get(rgid))
    except asyncio.TimeoutError:
        return _http_json(504, {"error": "the Cover Art Archive took too long"})


async def _read_body(protocol: Any, headers: Any) -> Optional[bytes]:
    """Read a Content-Length body off the connection.

    `websockets` reads only the request line + headers before handing control to
    process_request (a WS handshake has no body), so the POST body is still sitting
    in the protocol's StreamReader.
    """
    try:
        length = int(headers.get("Content-Length") or 0)
    except (TypeError, ValueError):
        return b""
    if length <= 0:
        return b""
    if length > PROXY_MAX_BODY:
        return None
    try:
        raw = await asyncio.wait_for(protocol.reader.readexactly(length), timeout=10)
    except Exception:  # noqa: BLE001
        # Forwarding `{}` here sent a cancel or a download to lb-bot with an
        # empty body, which it answered with a 400 the client could not explain.
        protocol.body_consumed = True
        return None
    protocol.body_consumed = True
    return raw


async def _drain_body(protocol: Any, headers: Any) -> None:
    """Swallow an unread request body before answering.

    Answering a POST without reading its body (401/404/405) closes the socket while
    the client is still writing, which surfaces on the client as a connection reset
    instead of the status we meant to send.
    """
    if getattr(protocol, "body_consumed", False):
        return
    try:
        length = min(int(headers.get("Content-Length") or 0), PROXY_MAX_BODY)
    except (TypeError, ValueError):
        return
    if length <= 0:
        return
    try:
        await asyncio.wait_for(protocol.reader.readexactly(length), timeout=5)
    except Exception:  # noqa: BLE001
        pass
    protocol.body_consumed = True


# --------------------------------------------------------------------------- #
# Stations (PROTOCOL §18): radio and autoplay, generated by the hub
#
# A station is a seed plus a character. The hub keeps what it served, what was
# skipped and liked, and a play history across sessions, and answers "the next N
# tracks" from AudioMuse (Tier 2) or Navidrome's similar-songs agent (Tier 1). It
# holds no queue: the clients put what it answers into theirs.
#
# The gate is AudioMuse's own neighbourhood. A candidate must sit within a rank
# ceiling of an anchor's nearest list (an anchor is a seed track, or a liked one).
# Nothing else admits a track — not alchemy, not a similar artist, not a feature
# distance — so every source only chooses among what the gate already holds, and a
# station never walks from what it last played (the walk that took Lana Del Rey to
# OsamaSon). Explore alone may take a second hop: a track within 200 of the list of
# a track it served AND that was then played through.
# --------------------------------------------------------------------------- #
@dataclass(frozen=True)
class _StationTuning:
    """One character's numbers (PROTOCOL §18.3's table)."""
    ceiling: int          # gate: rank in an anchor's nearest list
    ceiling_max: int      # where the widening ladder stops raising it
    alchemy_every: int    # 0 = never, 1 = every batch, 2 = every other batch
    temperature: float    # alchemy's
    alchemy_recent: int   # played-through tracks (Explore: or liked) added to alchemy
    artist_cap: int       # at most this many tracks by one artist in any 10
    seed_artist_cap: int  # the same for the seed's own artist
    artist_gap: int       # at least this many other tracks between two by one artist
    like_anchors: int     # likes that become anchors, at most
    skips_to_cool: int    # skips of one artist that cool it for STATION_COOL_MS
    drift: bool           # played-through tracks' neighbours are a source
    artists: bool         # similar artists' tracks are a source


STATION_TUNING: dict[str, _StationTuning] = {
    "close": _StationTuning(ceiling=150, ceiling_max=1000, alchemy_every=0,
                            temperature=0.0, alchemy_recent=0, artist_cap=2,
                            seed_artist_cap=3, artist_gap=3, like_anchors=2,
                            skips_to_cool=2, drift=False, artists=False),
    "balanced": _StationTuning(ceiling=400, ceiling_max=1000, alchemy_every=2,
                               temperature=0.3, alchemy_recent=3, artist_cap=2,
                               seed_artist_cap=2, artist_gap=4, like_anchors=4,
                               skips_to_cool=2, drift=False, artists=False),
    "explore": _StationTuning(ceiling=1000, ceiling_max=2000, alchemy_every=1,
                              temperature=0.8, alchemy_recent=5, artist_cap=1,
                              seed_artist_cap=1, artist_gap=8, like_anchors=6,
                              skips_to_cool=1, drift=True, artists=True),
}

def _with_variety(tune: _StationTuning, variety: Optional[str]) -> _StationTuning:
    """A character's numbers under one station's Artist variety (P5 call 3).

    Low: one more by an artist in any 10 (at most 3) and two fewer between them (at
    least 1). High: one per artist in any 10 and at least 8 between. Medium, or no
    value, is the character itself. The ceiling never moves: variety changes how
    the pool is spaced out, not what is in it, so it is not a count key.
    """
    if variety == "low":
        return dataclasses.replace(
            tune, artist_cap=min(3, tune.artist_cap + 1),
            seed_artist_cap=min(3, max(tune.seed_artist_cap, tune.artist_cap + 1)),
            artist_gap=max(1, tune.artist_gap - 2))
    if variety == "high":
        return dataclasses.replace(tune, artist_cap=1, seed_artist_cap=1,
                                   artist_gap=max(8, tune.artist_gap))
    return tune


STATION_ROUTES: dict[tuple[str, str], dict] = {
    # The probe and the shared catalogue: always 200, so both clients render the
    # same words whether or not this hub can compute a station.
    ("GET", "/sonic/station/characters"): {"method": "GET", "params": (), "probe": True},
    # Every body key a route reads is listed: HttpProxy drops the rest silently.
    ("POST", "/sonic/station/start"): {
        "method": "POST",
        "body": ("seed", "character", "count", "exclude", "bindSession", "deviceId",
                 "origin", "variety", "mood", "moodFilter"),
    },
    # Read-only: how many songs a seed set could draw from. Creates no station.
    ("POST", "/sonic/station/count"): {"method": "POST",
                                       "body": ("seed", "character", "moodFilter")},
    ("POST", "/sonic/station/next"): {
        "method": "POST",
        "body": ("stationId", "after", "count", "exclude", "deviceId"),
    },
    ("POST", "/sonic/station/signal"): {
        "method": "POST", "body": ("stationId", "trackId", "kind", "value", "apply"),
    },
}

# What this hub's routes take beyond §18's first version, so a client draws a control
# only when the hub behind it obeys it (P5): the count route, the Artist variety
# values, and the filters a custom radio may name. `moods` and the "mood" filter
# (P7, §18.5) are added by the probe itself while the mood service is available.
_STATION_FEATURES_PROBE = {"count": True, "varieties": list(STATION_VARIETIES),
                           "filters": [], "moods": False}

_STATION_ID_RE = re.compile(r"^[A-Za-z0-9_.:-]{1,128}$")
_STATION_SIGNALS = ("like", "unlike", "dislike", "skip", "played", "character", "stop",
                    "mood")
# Why a station was started (§18.1): "radio" — the user asked for it, and it keeps
# going with autoplay off — or "continue" — autoplay continued a queue, and it stops
# when autoplay is turned off. Anything else is "radio".
_STATION_ORIGINS = ("radio", "continue")
# A queue edit (§18.2 `apply`) never touches the playing track, and not the next
# one either while the playing one has less than this left (it may be decoding).
STATION_EDIT_TAIL_MS = 20_000


def _now_ms() -> int:
    return int(time.time() * 1000)


def _station_kv(raw: Any) -> list[tuple[str, float]]:
    """AudioMuse's `mood_vector` / `other_features`, in their order.

    A "k:v,k:v" STRING on the live server (measured 2026-10-16), an object on
    some builds. Anything unreadable is skipped rather than failing the row.
    """
    out: list[tuple[str, float]] = []
    if isinstance(raw, dict):
        items: Any = raw.items()
    elif isinstance(raw, str):
        items = (part.rsplit(":", 1) for part in raw.split(",") if ":" in part)
    else:
        return out
    for k, v in items:
        try:
            out.append((str(k).strip(), float(v)))
        except (TypeError, ValueError):
            continue
    return out


def _station_features(raw: Any) -> Optional[tuple[float, ...]]:
    kv = dict(_station_kv(raw))
    if not all(f in kv for f in STATION_FEATURES):
        return None
    return tuple(kv[f] for f in STATION_FEATURES)


# An artist credit split into acts, the rule both clients already use for "same
# artist": `&`, `+`, `,`, `feat.`, `with`, `vs`, `x` — never `/` (AC/DC). The hub
# also splits on `•` ("Phoebe Bridgers • Phoebe Bridgers, Christian Lee Hutson",
# B-176) and on a SPACED ` - ` ("Lana Del Rey - Nikki Lane", Q-120), never on an
# unspaced hyphen (Jay-Z, Run-DMC); the clients' rule may still lack those two.
# The key is the first act, lowercased, punctuation dropped.
_ARTIST_SEP_RE = re.compile(
    r"\s*[,&+;•]\s*|\s+-\s+|\s+(?:feat\.?|ft\.?|featuring|with|vs\.?|x)\s+", re.I)


def _station_artist_key(name: Any) -> str:
    if not isinstance(name, str) or not name.strip():
        return ""
    first = _ARTIST_SEP_RE.split(name.strip(), maxsplit=1)[0]
    key = re.sub(r"[^\w]+", " ", first.lower()).strip()
    return key or name.strip().lower()


# A version of a song is the same song for "played in the last 14 days": the
# remaster, the live take, the one with a guest. Brackets go whole; a dash tail
# goes when it says remaster or live; a feat. tail goes; punctuation goes. A
# leading "Live" ("Live Forever") is the title and stays.
_TITLE_BRACKET_RE = re.compile(r"[(\[{（【][^)\]}）】]*[)\]}）】]")
_TITLE_FEAT_RE = re.compile(r"\s+(?:feat\.?|ft\.?|featuring)\s.*$", re.I)
_TITLE_TAIL_RE = re.compile(r"\s+[-–—/|]\s+.*\b(?:remaster(?:ed)?|live)\b.*$", re.I)


def _station_title(title: Any) -> str:
    if not isinstance(title, str):
        return ""
    t = title.lower()
    t = _TITLE_BRACKET_RE.sub(" ", t)
    t = _TITLE_FEAT_RE.sub("", t)
    t = _TITLE_TAIL_RE.sub("", t)
    t = re.sub(r"[^\w\s]", " ", t)
    t = re.sub(r"\s+", " ", t).strip()
    return t or title.strip().lower()


def _station_title_key(title: Any, artist: Any) -> str:
    """Title + primary artist, hashed: what the history and a station's served set
    compare, and all they store of a title — a log or a copied state file then
    holds no song names."""
    raw = f"{_station_title(title)}\x1f{_station_artist_key(artist)}"
    return hashlib.blake2b(raw.encode("utf-8"), digest_size=8).hexdigest()


def _station_row(raw: Any) -> Optional[dict]:
    """An AudioMuse row (`item_id`, `author`) or a Navidrome song (`id`, `artist`),
    reduced to what a station decides with."""
    if not isinstance(raw, dict):
        return None
    tid = raw.get("item_id") or raw.get("id")
    if not isinstance(tid, str) or not _STATION_ID_RE.match(tid):
        return None
    title = _as_str(raw.get("title")) or ""
    artist = _as_str(raw.get("author") or raw.get("artist")) or ""
    tags = _station_kv(raw.get("mood_vector"))
    try:
        dist: Optional[float] = float(raw["distance"])
    except (KeyError, TypeError, ValueError):
        dist = None
    return {
        "id": tid, "title": title, "artist": artist,
        "album": _as_str(raw.get("album")) or "",
        "feats": _station_features(raw.get("other_features")),
        "tag": (tags[0][0] if tags else
                (_as_str(raw.get("top_genre")) or _as_str(raw.get("genre")) or "")),
        "ak": _station_artist_key(artist), "tk": _station_title_key(title, artist),
        "dist": dist,
    }


def _station_change(a: Optional[Any], b: Optional[Any]) -> float:
    """Mean change over the six features; 1.0 (the most there is) when either
    side has none, so a row without features is placed last, never first."""
    if not a or not b or len(a) != len(b):
        return 1.0
    return sum(abs(x - y) for x, y in zip(a, b)) / len(a)


def _station_depth(ceiling: int) -> int:
    for d in STATION_LIST_DEPTHS:
        if ceiling <= d:
            return d
    return STATION_LIST_DEPTHS[-1]


def _write_text_atomic(path: str, payload: str) -> None:
    # The directory too: another user's side files are in `<HUB_STATE>.users/`,
    # which the first write of the first such user creates.
    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        f.write(payload)
    os.replace(tmp, path)


@dataclass
class Station:
    """One station. Everything here but the runtime sets is persisted in
    <state>.stations (PROTOCOL §18.4), so a restart keeps it."""
    id: str
    seed: dict                       # as answered: {kind, ids?, name?}
    name: str
    character: str
    created_at: int
    used_at: int
    engine: str = "tier2"
    origin: str = "radio"            # radio | continue (_STATION_ORIGINS)
    variety: str = "medium"          # Artist variety (STATION_VARIETIES), P5
    # P7 (§18.5): a mood as the station's SOURCE (its gate is the mood's merged list,
    # cut at the character's ceiling) or, for a custom radio, a FILTER on its own
    # pool (the mood's first MOOD_GATE_DEPTH). Never both.
    mood: Optional[str] = None
    mood_filter: Optional[str] = None
    seq: int = 0                     # tracks served, ever
    rev: int = 0                     # moved by every signal and character change
    exhausted: bool = False
    # Autoplay turned Off, on any device (§18.1 `stop`): `next` serves nothing until
    # a `character` signal starts it again. Shared, because the station is.
    stopped: bool = False
    seed_ids: list = field(default_factory=list)    # never served
    # The anchors' own rows: a seed's (from AudioMuse's score or Navidrome's
    # getSong), or for Your mix the fingerprint's top rows, which ARE servable.
    # {id, title, artist, album, ak, tk, feats, mix}
    anchor_meta: list = field(default_factory=list)
    likes: list = field(default_factory=list)       # liked ids, oldest first
    served: list = field(default_factory=list)      # [id, tk, ak, hop], in order
    trail: list = field(default_factory=list)       # artist keys, oldest first
    last_feats: Optional[list] = None               # the last track's six features
    played: list = field(default_factory=list)      # played-through ids, newest last
    skips: list = field(default_factory=list)       # [id, at]: alchemy's subtract set
    artist_skips: dict = field(default_factory=dict)  # artist key -> [at, ...]
    cooldown: dict = field(default_factory=dict)    # artist key -> until (ms)
    cursors: dict = field(default_factory=dict)     # anchor id -> rows walked past
    # The occurrences already counted as a skip or a play-through, so a retried
    # signal or an index flipping back and forth counts once: "q:<savedQueueId>:
    # <index>:<id>" for the session's, "<kind>:<id>" for a signal's.
    judged: list = field(default_factory=list)
    batches: int = 0
    last_batch: Optional[dict] = None               # {device, after, tracks}
    # runtime only
    served_ids: set = field(default_factory=set, repr=False)
    served_keys: set = field(default_factory=set, repr=False)
    hops: dict = field(default_factory=dict, repr=False)
    announced: Optional[tuple] = field(default=None, repr=False)

    def index(self) -> None:
        self.served_ids = {r[0] for r in self.served}
        self.served_keys = {r[1] for r in self.served if r[1]}
        self.hops = {r[0]: r[3] for r in self.served}

    def tune(self) -> _StationTuning:
        """The character's numbers under this station's Artist variety."""
        return _with_variety(STATION_TUNING[self.character], self.variety)

    def base_anchors(self) -> list[str]:
        return [m["id"] for m in self.anchor_meta]

    def anchors(self) -> list[str]:
        """The seed's (or Your mix's) anchors, then the likes the character allows."""
        tune = self.tune()
        base = self.base_anchors()
        extra = [i for i in self.likes if i not in base][:tune.like_anchors]
        return base + extra

    def knows(self, track_id: str) -> bool:
        return (track_id in self.served_ids or track_id in self.seed_ids
                or any(m["id"] == track_id for m in self.anchor_meta))

    def track_key(self, track_id: str) -> str:
        for r in self.served:
            if r[0] == track_id:
                return r[1]
        for m in self.anchor_meta:
            if m["id"] == track_id:
                return m.get("tk") or ""
        return ""

    def artist_of(self, track_id: str) -> str:
        for r in reversed(self.served):
            if r[0] == track_id:
                return r[2]
        for m in self.anchor_meta:
            if m["id"] == track_id:
                return m.get("ak") or ""
        return ""

    def frame(self) -> dict:
        return {"t": "station", "stationId": self.id, "seq": self.seq, "rev": self.rev,
                "character": self.character, "exhausted": self.exhausted,
                "stopped": self.stopped, "name": self.name, "origin": self.origin,
                "variety": self.variety, "mood": self.mood, "moodFilter": self.mood_filter,
                # The seed too (≤12 ids and a name), so a device that adopted this
                # station from the session can start it again as itself if the hub
                # loses it (B-139), not as a new continuation of whatever plays.
                "seed": self.seed}

    def to_state(self) -> dict:
        return {
            "id": self.id, "seed": self.seed, "name": self.name,
            "character": self.character, "createdAt": self.created_at,
            "usedAt": self.used_at, "engine": self.engine, "origin": self.origin,
            "variety": self.variety, "mood": self.mood, "moodFilter": self.mood_filter,
            "seq": self.seq,
            "rev": self.rev, "exhausted": self.exhausted, "stopped": self.stopped,
            "seedIds": self.seed_ids,
            "anchorMeta": self.anchor_meta, "likes": self.likes, "served": self.served,
            "trail": self.trail, "lastFeats": self.last_feats, "played": self.played,
            "skips": self.skips, "artistSkips": self.artist_skips,
            "cooldown": self.cooldown, "cursors": self.cursors, "judged": self.judged,
            "batches": self.batches,
            "lastBatch": self.last_batch,
        }

    @classmethod
    def from_state(cls, d: Any) -> Optional["Station"]:
        """A persisted station, or None if it cannot be trusted. Every field is
        coerced: this is read back from a file a person may have edited."""
        if not isinstance(d, dict):
            return None
        sid = _as_str(d.get("id"), 64)
        character = d.get("character")
        seed = d.get("seed")
        if not sid or character not in STATION_CHARACTERS or not isinstance(seed, dict):
            return None

        def strs(v: Any, cap: int) -> list:
            return [x for x in (v if isinstance(v, list) else [])
                    if isinstance(x, str) and _STATION_ID_RE.match(x)][-cap:]

        meta = []
        for m in d.get("anchorMeta") or []:
            if isinstance(m, dict) and isinstance(m.get("id"), str):
                feats = m.get("feats")
                meta.append({
                    "id": m["id"], "title": _as_str(m.get("title")) or "",
                    "artist": _as_str(m.get("artist")) or "",
                    "album": _as_str(m.get("album")) or "",
                    "ak": _as_str(m.get("ak")) or "", "tk": _as_str(m.get("tk"), 32) or "",
                    "feats": list(feats) if isinstance(feats, list)
                    and len(feats) == len(STATION_FEATURES) else None,
                    "mix": bool(m.get("mix")),
                })
        served = []
        for r in d.get("served") or []:
            if (isinstance(r, list) and len(r) == 4 and isinstance(r[0], str)
                    and isinstance(r[1], str) and isinstance(r[2], str)):
                served.append([r[0], r[1], r[2], 2 if r[3] == 2 else 1])
        last = d.get("lastBatch")
        if not (isinstance(last, dict) and isinstance(last.get("tracks"), list)):
            last = None
        feats = d.get("lastFeats")
        st = cls(
            id=sid, seed=seed, name=_as_str(d.get("name")) or "Radio",
            character=character, created_at=_as_int(d.get("createdAt"), _now_ms(), 0),
            used_at=_as_int(d.get("usedAt"), _now_ms(), 0),
            engine="tier1" if d.get("engine") == "tier1" else "tier2",
            origin="continue" if d.get("origin") == "continue" else "radio",
            variety=d.get("variety") if d.get("variety") in STATION_VARIETIES else "medium",
            mood=d.get("mood") if d.get("mood") in MOOD_BY_ID else None,
            mood_filter=(d.get("moodFilter") if d.get("moodFilter") in MOOD_BY_ID
                         and d.get("mood") not in MOOD_BY_ID else None),
            seq=_as_int(d.get("seq"), 0, 0), rev=_as_int(d.get("rev"), 0, 0),
            exhausted=bool(d.get("exhausted")), stopped=d.get("stopped") is True,
            seed_ids=strs(d.get("seedIds"), STATION_SEEDS_MAX), anchor_meta=meta,
            likes=strs(d.get("likes"), 50), served=served[-STATION_SERVED_MAX:],
            trail=[a for a in (d.get("trail") or []) if isinstance(a, str)][-STATION_TRAIL_MAX:],
            last_feats=list(feats) if isinstance(feats, list)
            and len(feats) == len(STATION_FEATURES) else None,
            played=strs(d.get("played"), 20),
            skips=[s for s in (d.get("skips") or []) if isinstance(s, list) and len(s) == 2
                   and isinstance(s[0], str)][-40:],
            artist_skips={k: [_as_int(t) for t in v if isinstance(t, (int, float))]
                          for k, v in (d.get("artistSkips") or {}).items()
                          if isinstance(k, str) and isinstance(v, list)},
            cooldown={k: _as_int(v) for k, v in (d.get("cooldown") or {}).items()
                      if isinstance(k, str) and isinstance(v, (int, float))},
            judged=[k for k in (d.get("judged") or []) if isinstance(k, str)][-400:],
            cursors={k: _as_int(v, 0, 0) for k, v in (d.get("cursors") or {}).items()
                     if isinstance(k, str)},
            batches=_as_int(d.get("batches"), 0, 0), last_batch=last,
        )
        st.index()
        return st


class _SideFile:
    """A JSON file beside state.json that the stations keep for themselves (the
    play history, the stations): rewritten whole, at most every `interval` s, and
    at once on a graceful stop.

    Every write goes through one lock and carries a generation, so a write still
    running in a worker thread when the stop arrives finishes first, and an older
    payload can never land after a newer one.
    """

    def __init__(self, path: str, build: Any, interval: float, enabled: bool = True) -> None:
        self.path = path
        self.build = build
        self.interval = interval
        self.enabled = enabled
        self._dirty = False
        self._task: Optional[asyncio.Task] = None
        self._written_at = -interval
        self._io = threading.Lock()
        self._gen = 0
        self._disk_gen = 0

    def touch(self) -> None:
        if not self.enabled:
            return
        self._dirty = True
        if self._task is not None and not self._task.done():
            return
        try:
            self._task = asyncio.get_running_loop().create_task(self._writer())
        except RuntimeError:
            self.flush()  # no loop: a tool driving the engine

    def _payload(self) -> tuple[int, str]:
        self._gen += 1
        return self._gen, json.dumps(self.build())

    def _write(self, gen: int, payload: str) -> None:
        with self._io:
            if gen <= self._disk_gen:
                return
            _write_text_atomic(self.path, payload)
            self._disk_gen = gen

    async def _writer(self) -> None:
        try:
            while self._dirty:
                wait = self._written_at + self.interval - time.monotonic()
                if wait > 0:
                    await asyncio.sleep(wait)
                self._dirty = False
                gen, payload = self._payload()
                try:
                    await asyncio.to_thread(self._write, gen, payload)
                except Exception as e:  # noqa: BLE001 — retried on the next change
                    log(f"could not write {os.path.basename(self.path)}:", e)
                self._written_at = time.monotonic()
        finally:
            self._task = None

    def flush(self) -> None:
        """Write now, after any write in flight (it holds the lock)."""
        if not self.enabled:
            return
        pending = self._task is not None and not self._task.done()
        if pending:
            self._task.cancel()
        if not (self._dirty or pending):
            return
        self._dirty = False
        try:
            gen, payload = self._payload()
            self._write(gen, payload)
        except Exception as e:  # noqa: BLE001
            log(f"could not write {os.path.basename(self.path)}:", e)


def _history_entry(p: Any) -> Optional[list]:
    """One play from the history file, or None: a finite time, an id of the shape
    a song id has, and a hex key. Whatever else a file holds is dropped, never
    raised: this is read while the hub starts."""
    if not (isinstance(p, list) and len(p) == 3):
        return None
    tid, key, at = p
    if not (isinstance(tid, str) and _STATION_ID_RE.match(tid)):
        return None
    if not (isinstance(key, str) and len(key) <= 32
            and all(c in "0123456789abcdef" for c in key)):
        return None
    if isinstance(at, bool) or not isinstance(at, (int, float)) or not math.isfinite(at):
        return None
    at = int(at)
    if not 0 < at < 2 ** 53:
        return None
    return [tid, key, at]


class _StationBatch:
    """One request's working state: its deadline, its share of the upstream calls,
    what failed, and the lists it has fetched (so the ladder asks for each once)."""

    def __init__(self, deadline: float) -> None:
        self.deadline = deadline
        self.sem = asyncio.Semaphore(STATION_CALLS_PER_REQUEST)
        self.failed = False        # a source failed: the answer is partial
        self.timed_out = False     # the budget ran out: the answer is partial
        self.lists: dict[tuple[str, int], Optional[list]] = {}
        self.t1_lists: dict[tuple[str, int], Optional[list]] = {}
        self.unknown: set[str] = set()   # ids a tier said it does not hold
        self.found: set[str] = set()     # ids a tier answered rows for
        self.alchemy: Optional[list] = None
        self.alchemy_done = False
        self.artist_ids: Optional[list] = None
        self.tier2_failed = False        # every anchor list failed at AudioMuse
        self.tier1_failed = False
        self.engine = "tier2"
        self.rungs: list[str] = []
        # What `_compute` chose, for `_commit` to write into the station.
        self.picked_meta: list[tuple[dict, int]] = []
        self.trail: Optional[list] = None
        self.prev: Optional[list] = None
        self.levels_done = False   # every rung of the ladder ran

    def left(self) -> float:
        return self.deadline - time.monotonic()


class _StationShared:
    """What every user's StationEngine shares, held once by the Hub (design §6.3):
    the parsed-list caches, the upstream semaphores, the tier probe and its
    verdicts, and the mood builds. None of it carries anything per user: the
    nearest lists and Navidrome rows are library facts, and the semaphores bound
    the hub's calls whichever user asked."""

    def __init__(self) -> None:
        # Parsed nearest lists: (item, depth) -> (expiry, rows). Rows are shared
        # between stations; the total is bounded by STATION_LIST_CACHE_ROWS.
        self._lists: dict[tuple[str, int], tuple[float, list]] = {}
        self._auth_logged = False
        self._computing = asyncio.Semaphore(STATION_COMPUTING_MAX)
        self._counting = asyncio.Semaphore(STATION_COUNT_INFLIGHT)
        self._nd_sem = asyncio.Semaphore(STATION_CALLS_PER_REQUEST)
        # The tiers' last verdicts (None = never asked) and whether Navidrome
        # offers AudioMuse's sonic similarity (`getSonicSimilarTracks`).
        self.tier2_ok: Optional[bool] = None
        self.tier1_ok: Optional[bool] = None
        self.sonic: Optional[bool] = None
        self._probed = asyncio.Event()
        self._probe_at = 0.0
        self._probe_soon: Optional[asyncio.TimerHandle] = None
        self._probe_lock = asyncio.Lock()
        self._t1_cache: dict[tuple[str, str], tuple[float, list]] = {}
        self._bg: set = set()
        # mood id -> the one `MoodService.merged` build asks are waiting on.
        self._mood_builds: dict[str, asyncio.Future] = {}


def _shared_attr(name: str) -> property:
    """A StationEngine attribute that is a view of its `_StationShared`: read and
    written there, so every user's engine sees one cache, one probe verdict."""
    return property(lambda self: getattr(self.shared, name),
                    lambda self, value: setattr(self.shared, name, value))


class StationEngine:
    """One user's stations and play history, and the two tiers they are computed
    from.

    Per user (Worbus P2, design §6.3): `stations`, `history`, their side files,
    `_binding` and the per-station locks; a station's likes, skips and cooldown
    live in the station. It reads the session, and broadcasts, through `space`
    (that user's UserSpace) and never anything hub-wide. Shared (`shared`, the
    hub's `_StationShared`): the caches, semaphores and the tier probe, reached
    through the attribute views below under their old names.

    `space` is anything with `session`, `_save`, `_spawn`, `_broadcast`,
    `_broadcast_session` (and optionally `moods`); the suites drive the engine
    with a stub of exactly that. Reached by clients only through StationProxy.
    """

    _lists = _shared_attr("_lists")
    _auth_logged = _shared_attr("_auth_logged")
    _computing = _shared_attr("_computing")
    _counting = _shared_attr("_counting")
    _nd_sem = _shared_attr("_nd_sem")
    tier2_ok = _shared_attr("tier2_ok")
    tier1_ok = _shared_attr("tier1_ok")
    sonic = _shared_attr("sonic")
    _probed = _shared_attr("_probed")
    _probe_at = _shared_attr("_probe_at")
    _probe_soon = _shared_attr("_probe_soon")
    _probe_lock = _shared_attr("_probe_lock")
    _t1_cache = _shared_attr("_t1_cache")
    _bg = _shared_attr("_bg")
    _mood_builds = _shared_attr("_mood_builds")

    def __init__(self, space: Any, shared: Optional[_StationShared] = None,
                 side_base: Optional[str] = None, load: bool = True) -> None:
        self.space = space
        self.shared = shared if shared is not None else _StationShared()
        # The primary user's side files are today's `<HUB_STATE>.history` and
        # `.stations`; another user's `<HUB_STATE>.users/<key>.*` (_space_side_base).
        base = STATE_PATH if side_base is None else side_base
        self.stations: dict[str, Station] = {}
        # The play history: [id, title key, at ms], oldest first. Ids and hashed
        # keys only, never in health, welcome or a log line (§18.4).
        self.history: list[list] = []
        self._history_file = _SideFile(base + STATION_HISTORY_SUFFIX,
                                       lambda: {"v": 1, "plays": self.history},
                                       STATION_HISTORY_FLUSH_S, STATION_HISTORY_ON)
        self._stations_file = _SideFile(base + STATION_STATE_SUFFIX,
                                        lambda: {"v": 1, "stations": self.to_state()},
                                        STATION_HISTORY_FLUSH_S)
        self._locks: dict[str, asyncio.Lock] = {}
        # saved queue id -> the station binding it while its frame goes out, before
        # `session.stationId` names it: a second start must meet the binding then too.
        self._binding: dict[str, str] = {}
        # `load=False` (R37): the files at this name are a deleted user's that could
        # not be moved aside; they are in the archive, and this engine overwrites them.
        if load:
            self._load_history()
            self._load_stations()

    # ----- configuration ---------------------------------------------------- #
    @staticmethod
    def tier1_configured() -> bool:
        return bool(NAVIDROME_URL and ND_USER and ND_PASS)

    @staticmethod
    def tier2_configured() -> bool:
        return bool(AUDIOMUSE_URL)

    def engine_name(self) -> Optional[str]:
        if self.tier2_configured() and self.tier2_ok:
            return "tier2"
        if self.tier1_configured() and self.tier1_ok:
            return "tier1"
        return None

    # ----- persistence ------------------------------------------------------ #
    def load_state(self, rows: Any) -> None:
        """Boot: the persisted stations, minus the expired, the newest STATION_MAX.
        Runs before the session is validated against them, so it drops nothing
        through `_drop` (which would announce an unbinding nobody can hear). A
        station that cannot be read is skipped, never raised."""
        now = _now_ms()
        loaded = []
        for raw in rows if isinstance(rows, list) else []:
            try:
                st = Station.from_state(raw)
            except Exception as e:  # noqa: BLE001 — a hand-edited file, NaN, ...
                log("station: skipped an unreadable station:", e)
                continue
            if st is not None and now - st.used_at < STATION_IDLE_MS:
                loaded.append(st)
        loaded.sort(key=lambda st: st.used_at, reverse=True)
        self.stations = {st.id: st for st in loaded[:STATION_MAX]}

    def to_state(self) -> list[dict]:
        return [st.to_state() for st in self.stations.values()]

    def _load_stations(self) -> None:
        status, data = _read_state_file(self._stations_file.path)
        if status == "corrupt":
            _set_aside_state_file(self._stations_file.path)
        if status == "ok":
            self.load_state(data.get("stations"))

    def _load_history(self) -> None:
        if not STATION_HISTORY_ON:
            return
        path = self._history_file.path
        status, data = _read_state_file(path)
        if status != "ok":
            if status == "corrupt":
                _set_aside_state_file(path)
            return
        plays = data.get("plays")
        for p in plays if isinstance(plays, list) else []:
            entry = _history_entry(p)
            if entry is not None:
                self.history.append(entry)
        self._prune_history()
        log(f"station history: {len(self.history)} plays loaded")

    def _prune_history(self) -> None:
        cutoff = _now_ms() - STATION_HISTORY_DAYS * 86_400_000
        self.history = [p for p in self.history if p[2] >= cutoff][-STATION_HISTORY_MAX:]

    def _history_add(self, track_id: str, key: str) -> None:
        now = _now_ms()
        for p in reversed(self.history[-50:]):
            if p[0] == track_id and now - p[2] < STATION_HISTORY_REPEAT_MS:
                p[2] = now     # the same play, heard again or re-judged
                break
        else:
            self.history.append([track_id, key, now])
        self._prune_history()
        self._history_touch()

    def _history_sets(self, days: int, now: int) -> tuple[set, set]:
        cutoff = now - days * 86_400_000
        ids, keys = set(), set()
        for tid, key, at in self.history:
            if at >= cutoff:
                ids.add(tid)
                if key:
                    keys.add(key)
        return ids, keys

    def _history_touch(self) -> None:
        self._history_file.touch()

    def _stations_touch(self) -> None:
        self._stations_file.touch()

    def persist_now(self) -> None:
        """Write both side files now, changed or not (a primary-user move, R15)."""
        for f in (self._history_file, self._stations_file):
            f._dirty = True  # noqa: SLF001 — same module
            f.flush()

    def close(self) -> None:
        """Graceful stop: the history and the stations are written now, not up to
        30 s from now, each after any write of its own still in flight."""
        self._history_file.flush()
        self._stations_file.flush()
        if self._probe_soon is not None:
            self._probe_soon.cancel()

    # ----- the station set ------------------------------------------------- #
    def _mint_id(self) -> str:
        return f"st_{_now_ms()}_{os.urandom(2).hex()}"

    def _lock(self, sid: str) -> asyncio.Lock:
        lock = self._locks.get(sid)
        if lock is None:
            lock = self._locks[sid] = asyncio.Lock()
        return lock

    def get(self, sid: Any) -> Optional[Station]:
        self._sweep()
        return self.stations.get(sid) if isinstance(sid, str) else None

    def bound(self) -> Optional[Station]:
        sid = self.space.session.station_id
        return self.stations.get(sid) if sid else None

    def _drop(self, sid: str, why: str) -> None:
        self.stations.pop(sid, None)
        self._stations_touch()
        lock = self._locks.get(sid)
        if lock is not None and not lock.locked():
            self._locks.pop(sid, None)
        dlog(f"station {sid} dropped ({why})")
        if self.space.session.station_id == sid:
            # The queue it belonged to no longer continues as anything.
            self.space.session.station_id = None
            self.space.session.bump()
            self.space._spawn(self.space._broadcast_session())  # noqa: SLF001 — same module

    def _sweep(self) -> None:
        now = _now_ms()
        for sid, st in list(self.stations.items()):
            if now - st.used_at >= STATION_IDLE_MS and not self._lock(sid).locked():
                self._drop(sid, "idle")

    def _evict(self) -> None:
        if len(self.stations) <= STATION_MAX:
            return
        bound = self.space.session.station_id
        victims = sorted((st for st in self.stations.values() if st.id != bound),
                         key=lambda st: st.used_at)
        for st in victims[:len(self.stations) - STATION_MAX]:
            self._drop(st.id, "evicted")

    def welcome_station(self) -> Optional[dict]:
        st = self.bound()
        if st is None:
            return None
        frame = st.frame()
        frame.pop("t")
        frame.update(name=st.name, seed=st.seed)
        return frame

    async def _announce(self, st: Station) -> None:
        sig = (st.seq, st.rev, st.character, st.exhausted, st.stopped)
        if st.announced == sig or st.id not in self.stations:
            return
        st.announced = sig
        await self.space._broadcast(st.frame())  # noqa: SLF001 — same module

    @staticmethod
    async def _acquire(lock: Any, deadline: float) -> bool:
        """Wait for a lock or a slot, but not past the request's budget, which runs
        from the request's arrival: two stations computing must not make a third
        request outlast the clients' own timeout (Feishin 15 s) while it queues."""
        try:
            await asyncio.wait_for(lock.acquire(), max(0.0, deadline - time.monotonic()))
            return True
        except asyncio.TimeoutError:
            return False

    def _bump(self, st: Station) -> None:
        st.rev += 1
        st.exhausted = False   # a signal or a new character: the answer may differ
        st.used_at = _now_ms()

    # ----- the two tiers --------------------------------------------------- #
    def _note_tier2(self, ok: bool) -> None:
        self.tier2_ok = ok
        if not ok:
            self._schedule_probe()

    def _note_tier1(self, ok: bool) -> None:
        self.tier1_ok = ok
        if not ok:
            self._schedule_probe()

    def _schedule_probe(self) -> None:
        if self._probe_soon is not None:
            return
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            return

        def fire() -> None:
            self._probe_soon = None
            self.space._spawn(self.probe())  # noqa: SLF001 — same module
        self._probe_soon = loop.call_later(STATION_PROBE_RETRY, fire)

    async def _await_bounded(self, coro: Any, b: Optional[_StationBatch]) -> Optional[Any]:
        """Run one upstream call inside the request's budget. A call still running
        when the budget is spent is NOT cancelled: it finishes in the background
        and lands in SONIC's cache, where the next batch finds it, and a cancel
        would also fail every other request coalesced onto it."""
        task = asyncio.ensure_future(coro)
        if b is None:
            return await task
        left = b.left()
        if left <= 0:
            task.cancel()
            b.timed_out = True
            return None
        done, _pending = await asyncio.wait({task}, timeout=left)
        if not done:
            b.timed_out = True
            self._bg.add(task)
            task.add_done_callback(self._bg.discard)
            return None
        return task.result()

    async def _merged_within(self, mood_id: str, b: Optional[_StationBatch] = None,
                             limit_s: Optional[float] = None) -> Optional[list]:
        """A mood's merged list, waited for no longer than the request's budget (§18.5).
        None = not had in time or not at all; when it ran out of time `b.timed_out` is
        set. With no batch the wait is `limit_s`, else STATION_BUDGET_S, read now.

        The build is NOT cancelled when the wait ends: it finishes in the background
        and is in the mood service's memory for the next ask. A cancel would raise
        CancelledError into every request coalesced on one of its searches. Asks for
        one mood share one build, so a burst of timed-out asks adds no tasks."""
        svc = self._moods()
        if svc is None:
            return None
        fut = self._mood_builds.get(mood_id)
        if fut is None or fut.done():
            fut = asyncio.ensure_future(svc.merged(mood_id))
            self._mood_builds[mood_id] = fut

            def landed(f: asyncio.Future, mid: str = mood_id) -> None:
                if self._mood_builds.get(mid) is f:
                    del self._mood_builds[mid]
                if not f.cancelled():
                    f.exception()   # retrieved, so an ask that gave up is not logged
            fut.add_done_callback(landed)
        if b is not None:
            left = max(0.0, b.left())
            if limit_s is not None:
                left = min(left, limit_s)
        else:
            left = STATION_BUDGET_S if limit_s is None else limit_s
        done, _pending = await asyncio.wait({fut}, timeout=left)
        if not done:
            if b is not None:
                b.timed_out = True
            return None
        return fut.result()

    @staticmethod
    def _tier2_verdict(status: int, raw: bytes) -> Optional[bool]:
        """What one AudioMuse answer says about AudioMuse: True reachable, False
        not, None nothing.

        - None: no answer at all (status 0, the request's budget ran out first), or
          the hub's OWN 503 `busy` — no slot free in the station pool. That is this
          hub being busy, a failed source for one request, and says nothing about
          AudioMuse: read as "unreachable" it sent every station to Tier 1.
        - False: the hub could not reach it (502 `down`), or it did not answer in
          time (504 `busy`, a timed-out call); or it refused the hub's token (401,
          403), which no retry mends.
        - True: anything else, a 500 from AudioMuse included: AudioMuse answering,
          about one route.
        """
        if status == 0:
            return None
        try:
            own = json.loads(raw or b"{}")
        except Exception:  # noqa: BLE001
            own = {}
        own = own if isinstance(own, dict) else {}
        if status == 503 and own.get("busy"):
            return None
        if status in (502, 504) and (own.get("down") or own.get("busy")):
            return False
        if status in (401, 403):
            return False
        return True

    async def _am(self, name: str, params: Optional[dict], body: Optional[dict],
                  b: Optional[_StationBatch]) -> tuple[int, Any]:
        """One AudioMuse call through SONIC. Returns (status, parsed JSON or None);
        status 0 = the budget ran out first. Anything but a 200 whose body parses
        is a failed source for the batch; whether it also says AudioMuse is
        unreachable is `_tier2_verdict`'s question. A 404 is an answer (the item is
        not in AudioMuse's index), and the callers that expect one clear it."""
        route, spec = SONIC_INTERNAL[name]
        query = urllib.parse.urlencode(params or {})
        plist = HttpProxy._filtered_params(spec, query)  # an `nd` route's account goes in its body
        async with (b.sem if b is not None else _NullAsync()):
            result = await self._await_bounded(SONIC.call(route, spec, plist, body), b)
        if result is None:
            return 0, None
        status, raw, _ctype = result
        verdict = self._tier2_verdict(status, raw)
        if status in (401, 403):
            if not self._auth_logged:
                # Once per spell, and never the token itself.
                self._auth_logged = True
                log(f"station: AudioMuse refused the hub's AUDIOMUSE_TOKEN ({status}); "
                    "stations use Tier 1 (Navidrome) until it is accepted")
        elif verdict:
            self._auth_logged = False
        if verdict is not None:
            self._note_tier2(verdict)
        data = None
        if status == 200:
            try:
                data = json.loads(raw or b"null")
            except Exception:  # noqa: BLE001 — a body that is not JSON is a failed source
                status = 502
        if status != 200 and status != 404 and b is not None:
            b.failed = True
        return status, data

    async def _nd(self, method: str, params: dict,
                  b: Optional[_StationBatch]) -> tuple[str, Optional[dict]]:
        """One Navidrome call: ("ok", payload) | ("missing", None) | ("failed", None).
        Never `getRandomSongs`: no path in the engine fills with random songs."""
        if not self.tier1_configured():
            return "failed", None
        q = {**_nd_auth_params(), **params}
        url = f"{NAVIDROME_URL}/rest/{method}?" + urllib.parse.urlencode(q)
        async with (b.sem if b is not None else _NullAsync()):
            async with self._nd_sem:
                result = await self._await_bounded(asyncio.to_thread(
                    _proxy_upstream_blocking, "GET", url, None, "",
                    STATION_CALL_TIMEOUT, "navidrome"), b)
        if result is None:
            return "failed", None
        status, raw, _ctype = result
        resp = None
        if status == 200:
            try:
                resp = (json.loads(raw) or {}).get("subsonic-response")
            except Exception:  # noqa: BLE001
                resp = None
        if not isinstance(resp, dict):
            self._note_tier1(False)
            if b is not None:
                b.failed = True
            return "failed", None
        self._note_tier1(True)
        if resp.get("status") == "ok":
            return "ok", resp
        err = resp.get("error") or {}
        if isinstance(err, dict) and err.get("code") == 70:   # "data not found"
            return "missing", None
        if b is not None:
            b.failed = True
        return "failed", None

    async def probe(self) -> None:
        """Ask each configured tier whether it answers. Any answer below 500 is
        one: a probe id AudioMuse does not hold is answered 404, which is AudioMuse
        answering."""
        async with self._probe_lock:
            self._probe_at = time.monotonic()
            if self.tier2_configured():
                # An id AudioMuse cannot hold: answered 404 at once, and on a route
                # with no 404 fallback, so one probe is one call. Its verdict is
                # `_am`'s, like any call's: a 500 is AudioMuse answering, a refused
                # connection or a timeout is not, and that schedules the re-probe.
                await self._am("similar_tracks", {
                    "item_id": "station-probe", "n": 1, "radius_similarity": "false",
                    "eliminate_duplicates": "false"}, None, None)
            if self.tier1_configured():
                outcome, payload = await self._nd("getOpenSubsonicExtensions", {}, None)
                self.tier1_ok = outcome == "ok"
                if outcome == "ok":
                    names = [e.get("name") for e in payload.get("openSubsonicExtensions") or []
                             if isinstance(e, dict)]
                    self.sonic = "sonicSimilarity" in names
            self._probed.set()

    async def probe_loop(self) -> None:
        while True:
            try:
                await self.probe()
            except Exception as e:  # noqa: BLE001 — a probe must never kill its loop
                log("station probe failed:", e)
                self._probed.set()
            await asyncio.sleep(STATION_PROBE_INTERVAL)

    # ----- the lists -------------------------------------------------------- #
    def _list_cached(self, item_id: str, depth: int) -> Optional[list]:
        now = time.monotonic()
        for d in STATION_LIST_DEPTHS:          # this depth, or a deeper list's prefix
            if d < depth:
                continue
            hit = self._lists.get((item_id, d))
            if hit is not None and hit[0] > now:
                return hit[1][:depth]
        return None

    def _list_put(self, item_id: str, depth: int, rows: list) -> None:
        now = time.monotonic()
        for k in [k for k, v in self._lists.items() if v[0] <= now]:
            del self._lists[k]
        total = sum(len(v[1]) for v in self._lists.values())
        for k in sorted(self._lists, key=lambda k: self._lists[k][0]):
            if total + len(rows) <= STATION_LIST_CACHE_ROWS:
                break
            total -= len(self._lists.pop(k)[1])
        self._lists[(item_id, depth)] = (now + STATION_LIST_TTL, rows)

    async def _nearest(self, item_id: str, depth: int, b: _StationBatch) -> Optional[list]:
        """An item's nearest list at `depth`: rows nearest first. None = the call
        failed (and the batch is partial); [] = AudioMuse holds no such item, or has
        nothing near it, which is what makes a seed unknown."""
        for (iid, d), rows in b.lists.items():   # a deeper list already in hand
            if iid == item_id and d >= depth and rows is not None:
                return rows[:depth]
        key = (item_id, depth)
        if key in b.lists:
            return b.lists[key]
        if item_id.startswith(MOOD_ANCHOR):
            # A mood station's one anchor (§18.5): its "nearest list" is the mood's merged
            # list, held by the mood service in memory. None = it cannot be had, and the
            # batch is partial: never a fall back to the seed's neighbours.
            mood_rows = await self._merged_within(item_id[len(MOOD_ANCHOR):], b)
            if mood_rows is None:
                b.failed = True
            b.lists[key] = mood_rows[:depth] if mood_rows is not None else None
            return b.lists[key]
        rows: Optional[list] = self._list_cached(item_id, depth)
        if rows is None:
            status, data = await self._am("similar_tracks", {
                "item_id": item_id, "n": depth, "radius_similarity": "false",
                "eliminate_duplicates": "false"}, None, b)
            if status == 200 and isinstance(data, list):
                rows = [r for r in (_station_row(x) for x in data) if r is not None]
                self._list_put(item_id, depth, rows)
            elif status == 404:
                rows = []
            else:
                b.failed = True   # 401, 429, a 200 that is not a list, a 5xx, a timeout
        if rows is not None:
            (b.found if rows else b.unknown).add(item_id)
        b.lists[key] = rows
        return rows

    async def _tier1_list(self, item_id: str, n: int, b: _StationBatch) -> Optional[list]:
        """Navidrome's similar songs for an item, asked once at STATION_TIER1_MAX and
        cut to `n` for each rung, so the ladder never asks again for a longer list."""
        n = max(1, min(n, STATION_TIER1_MAX))
        key = (item_id, STATION_TIER1_MAX)
        if key in b.t1_lists:
            rows = b.t1_lists[key]
            return rows[:n] if rows is not None else None
        if self.sonic is None:
            outcome, payload = await self._nd("getOpenSubsonicExtensions", {}, b)
            if outcome == "ok":
                self.sonic = "sonicSimilarity" in [
                    e.get("name") for e in payload.get("openSubsonicExtensions") or []
                    if isinstance(e, dict)]
        method = "getSonicSimilarTracks" if self.sonic else "getSimilarSongs2"
        ck = (method, item_id)
        hit = self._t1_cache.get(ck)
        rows: Optional[list]
        if hit is not None and hit[0] > time.monotonic():
            rows = hit[1]
        else:
            outcome, payload = await self._nd(method, {"id": item_id,
                                                       "count": STATION_TIER1_MAX}, b)
            if outcome == "ok":
                if self.sonic:
                    entries = [m.get("entry") for m in payload.get("sonicMatch") or []
                               if isinstance(m, dict)]
                else:
                    entries = (payload.get("similarSongs2") or {}).get("song") or []
                rows = [r for r in (_station_row(x) for x in entries if isinstance(x, dict))
                        if r is not None]
                if len(self._t1_cache) >= 64:
                    for old in sorted(self._t1_cache,
                                      key=lambda k: self._t1_cache[k][0])[:16]:
                        del self._t1_cache[old]
                self._t1_cache[ck] = (time.monotonic() + STATION_LIST_TTL, rows)
            elif outcome == "missing":
                rows = []
            else:
                rows = None
                b.tier1_failed = True
        if rows is not None:
            # An empty answer is "no neighbours": with AudioMuse's 404 it makes a
            # seed unknown, so the client falls back instead of an empty station.
            (b.found if rows else b.unknown).add(item_id)
        b.t1_lists[key] = rows
        return rows[:n] if rows is not None else None

    async def _gather(self, coros: list) -> list:
        """Run calls together; each already takes a slot of the request's two."""
        return list(await asyncio.gather(*coros)) if coros else []

    # ----- candidates ------------------------------------------------------- #
    @staticmethod
    def _round_robin(lists: list[list]) -> list:
        out, i = [], 0
        while True:
            moved = False
            for lst in lists:
                if i < len(lst):
                    out.append(lst[i])
                    moved = True
            if not moved:
                return out
            i += 1

    @staticmethod
    def _interleave(sources: list[list]) -> list:
        """One stream from several sources, one from each in turn, first sighting
        of an id kept."""
        seen, out = set(), []
        for c in StationEngine._round_robin(sources):
            if c[0]["id"] not in seen:
                seen.add(c[0]["id"])
                out.append(c)
        return out

    async def _tier2_stream(self, st: Station, tune: _StationTuning, ceiling: int,
                            b: _StationBatch) -> Optional[list]:
        """Every candidate the gate admits at this ceiling, best first, as
        (row, why, rank, hop). None = every anchor list failed."""
        depth = _station_depth(ceiling)
        # A mood station gates on the mood alone; its own anchors still feed alchemy
        # and the spacing, cooling and history rules.
        anchors = [MOOD_ANCHOR + st.mood] if st.mood else st.anchors()
        lists = await self._gather([self._nearest(a, depth, b) for a in anchors])
        answered = [(a, rows) for a, rows in zip(anchors, lists) if rows is not None]
        if not answered:
            return None
        gate: dict[str, tuple[int, dict]] = {}
        near_lists = []
        for a, rows in answered:
            start = min(st.cursors.get(a, 0), len(rows))
            near = []
            for i, r in enumerate(rows[:ceiling]):
                rank = i + 1
                if r["id"] not in gate or rank < gate[r["id"]][0]:
                    gate[r["id"]] = (rank, r)
                if i >= start:
                    near.append((r, "near", rank, 1))
            near_lists.append(near)
        near_stream = self._round_robin(near_lists)
        # Your mix: the fingerprint's own top rows are tracks to play, first.
        mix = [({**m, "dist": 0.0}, "near", 0, 1) for m in st.anchor_meta
               if m.get("mix") and (not st.mood or m["id"] in gate)]
        sources: list[list] = [mix + near_stream]

        drift_gate: dict[str, tuple[int, dict]] = {}
        drift_stream: list = []
        if tune.drift and not st.mood:
            src = [p for p in reversed(st.played) if st.hops.get(p) == 1]
            src = src[:STATION_DRIFT_SOURCES]
            dl = await self._gather([self._nearest(p, STATION_DRIFT_CEILING, b) for p in src])
            per = []
            for rows in dl:
                one = []
                for i, r in enumerate((rows or [])[:STATION_DRIFT_CEILING]):
                    if r["id"] not in drift_gate or i + 1 < drift_gate[r["id"]][0]:
                        drift_gate[r["id"]] = (i + 1, r)
                    one.append((r, "drift", i + 1, 2))
                per.append(one)
            drift_stream = self._round_robin(per)

        def admit(tid: str, why: str) -> Optional[tuple]:
            if tid in gate:
                rank, row = gate[tid]
                return (row, why, rank, 1)
            if tid in drift_gate:
                rank, row = drift_gate[tid]
                return (row, why, rank, 2)
            return None

        use_alchemy = tune.alchemy_every == 1 or (
            tune.alchemy_every == 2 and st.batches % 2 == 1)
        if use_alchemy and not b.alchemy_done:
            b.alchemy_done = True
            b.alchemy = await self._alchemy(st, tune, b)
        blend = []
        for r in b.alchemy or []:
            c = admit(r["id"], "blend")
            if c is not None:
                blend.append(c)
        if blend:
            sources.append(blend)
        if drift_stream:
            sources.append(drift_stream)
        if tune.artists:
            if b.artist_ids is None:
                b.artist_ids = await self._similar_artist_ids(st, b)
            arts = [c for c in (admit(t, "artist") for t in b.artist_ids) if c is not None]
            if arts:
                sources.append(arts)
        return self._interleave(sources)

    async def _alchemy(self, st: Station, tune: _StationTuning,
                       b: _StationBatch) -> list:
        recent = [p for p in reversed(st.played)]
        if st.character == "explore":
            recent = [i for i in reversed(st.likes)] + recent
        adds, seen = [], set()
        for i in st.anchors() + recent[:tune.alchemy_recent]:
            if i not in seen:
                seen.add(i)
                adds.append({"op": "add", "id": i, "type": "song"})
        now = _now_ms()
        subs = [{"op": "subtract", "id": s[0], "type": "song"} for s in st.skips
                if now - _as_int(s[1]) < STATION_SKIP_TTL_MS and s[0] not in seen][-10:]
        status, data = await self._am("alchemy", None, {
            "items": adds + subs, "n": STATION_ALCHEMY_N,
            "temperature": tune.temperature}, b)
        rows = (data or {}).get("results") if isinstance(data, dict) else None
        if status != 200 or not isinstance(rows, list):
            b.failed = True   # alchemy answers every add set; anything else failed
        return [r for r in (_station_row(x) for x in rows or []) if r is not None]

    async def _similar_artist_ids(self, st: Station, b: _StationBatch) -> list:
        names = []
        for m in st.anchor_meta:
            name = m.get("artist") or ""
            if name and name not in names:
                names.append(name)
        out: list[str] = []
        for name in names[:STATION_SEED_ARTISTS]:
            status, data = await self._am("similar_artists", {
                "artist": name, "n": STATION_SIMILAR_ARTISTS_N,
                "include_component_matches": "true"}, None, b)
            if status == 200 and not isinstance(data, list):
                b.failed = True
            for a in data if isinstance(data, list) else []:
                for cm in (a.get("component_matches") or []) if isinstance(a, dict) else []:
                    for song in (cm.get("artist2_representative_songs") or []) \
                            if isinstance(cm, dict) else []:
                        tid = song.get("item_id") if isinstance(song, dict) else None
                        if isinstance(tid, str) and tid not in out:
                            out.append(tid)
        return out

    async def _tier1_stream(self, st: Station, ceiling: int,
                            b: _StationBatch) -> Optional[list]:
        """Navidrome's similar songs per anchor, gated by rank alone (no features
        to compare): None = every anchor failed."""
        n = min(ceiling, STATION_TIER1_MAX)
        anchors = st.anchors()
        lists = await self._gather([self._tier1_list(a, n, b) for a in anchors])
        answered = [rows for rows in lists if rows is not None]
        if not answered:
            return None
        per = [[(r, "tier1", i + 1, 1) for i, r in enumerate(rows[:n])] for rows in answered]
        mix = [({**m, "dist": 0.0}, "tier1", 0, 1) for m in st.anchor_meta if m.get("mix")]
        return self._interleave([mix + self._round_robin(per)])

    # ----- one batch --------------------------------------------------------- #
    def _levels(self, tune: _StationTuning, tier1_primary: bool,
                mood: bool = False) -> list[tuple[str, int, int]]:
        """The widening ladder (§18.3) as (rung, ceiling, history days). The first
        is the lists walked to the character's ceiling; then the ceiling ×1.5 up to
        its maximum; then the history window down to 3 days; then Tier 1. The
        played-through-neighbours and similar-artists rungs are Explore's sources
        from the first rung on; on Close and Balanced they could only offer what
        the anchor gate already holds, so they add no rung of their own.

        The one ladder: a station walks it (`_compute`, with its own `tune()` and
        `mood`), and `count` reads its top for `reach` (B-178)."""
        top = tune.ceiling_max if not tier1_primary else min(tune.ceiling_max,
                                                             STATION_TIER1_MAX)
        ceiling = min(tune.ceiling, top)
        out = [("lists", ceiling, STATION_HISTORY_DAYS)]
        while ceiling < top:
            ceiling = min(top, int(math.ceil(ceiling * STATION_WIDEN)))
            out.append((f"ceiling {ceiling}", ceiling, STATION_HISTORY_DAYS))
        out.append(("history 3d", ceiling, STATION_HISTORY_RELAXED_DAYS))
        # Navidrome's similar songs know no mood: a mood station has no Tier 1 rung.
        if not tier1_primary and self.tier1_configured() and not mood:
            out.append(("tier1", ceiling, STATION_HISTORY_RELAXED_DAYS))
        return out

    async def _compute(self, st: Station, count: int, exclude: set,
                       b: _StationBatch, debug: bool = False) -> list[dict]:
        """Choose up to `count` tracks. Writes nothing to the station: `_commit`
        does, once the request is sure to be answered."""
        tune = st.tune()
        now = _now_ms()
        hard_ids = set(exclude) | st.served_ids | set(st.seed_ids) | self._bound_queue_ids(st)
        seed_keys = {m["tk"] for m in st.anchor_meta if not m.get("mix") and m.get("tk")}
        hard_keys = st.served_keys | seed_keys
        cooled = {ak for ak, until in st.cooldown.items() if until > now}
        seed_aks = {m["ak"] for m in st.anchor_meta if m.get("ak") and not m.get("mix")}
        trail = list(st.trail)
        prev = st.last_feats
        picked: list[tuple] = []
        picked_ids: set = set()
        picked_keys: set = set()

        def artist_ok(ak: str) -> bool:
            if not ak:
                return True
            if ak in trail[-tune.artist_gap:]:
                return False
            cap = tune.seed_artist_cap if ak in seed_aks else tune.artist_cap
            return trail[-9:].count(ak) < cap

        # AudioMuse unset, or known unreachable since its last call: Navidrome
        # answers this batch. The latter is a failed source, so `partial`; the
        # re-probe that follows a failure brings Tier 2 back.
        tier1_primary = not self.tier2_configured() or (
            self.tier2_ok is False and self.tier1_configured())
        if self.tier2_configured() and tier1_primary:
            b.failed = True
            b.tier2_failed = True
        b.engine = "tier1" if tier1_primary else "tier2"
        # A mood (§18.5) needs AudioMuse: without it the batch is partial and empty,
        # never the station's neighbours unfiltered.
        mood_filter: Optional[set] = None
        if st.mood or st.mood_filter:
            svc = self._moods()
            if tier1_primary or svc is None:
                b.failed = True
                return []
            if st.mood_filter:
                filter_rows = await self._merged_within(st.mood_filter, b)
                if filter_rows is None:
                    b.failed = True
                    return []
                mood_filter = {r["id"] for r in filter_rows}
        levels = self._levels(tune, tier1_primary, bool(st.mood))
        li = 0
        while li < len(levels) and len(picked) < count and b.left() > 0:
            rung, ceiling, days = levels[li]
            li += 1
            tier1 = rung == "tier1" or tier1_primary
            if not tier1 and li > 1 and all(a in b.unknown for a in st.anchors()):
                continue  # AudioMuse holds none of the anchors: deeper asks the same
            b.rungs.append(rung)
            if tier1:
                stream = await self._tier1_stream(st, ceiling, b)
            else:
                stream = await self._tier2_stream(st, tune, ceiling, b)
            if stream is None:
                b.failed = True
                if tier1:
                    b.tier1_failed = True
                    if tier1_primary:
                        break   # nothing is left to ask
                    continue
                if li == 1:
                    # Every anchor list failed at AudioMuse: this batch comes from
                    # Navidrome, and the answer says so (engine tier1, partial).
                    # Not for a mood station: Navidrome knows no mood.
                    b.tier2_failed = True
                    if not self.tier1_configured() or st.mood:
                        break
                    tier1_primary = True
                    b.engine = "tier1"
                    levels, li = self._levels(tune, True, bool(st.mood)), 0
                continue
            hist_ids, hist_keys = self._history_sets(days, now)

            def passes(c: tuple) -> bool:
                r = c[0]
                return (r["id"] not in hard_ids and r["id"] not in picked_ids
                        and r["id"] not in hist_ids
                        and not (r["tk"] and (r["tk"] in hard_keys or r["tk"] in picked_keys
                                              or r["tk"] in hist_keys))
                        and r["ak"] not in cooled
                        and (mood_filter is None or r["id"] in mood_filter))

            def take(c: tuple) -> None:
                nonlocal prev
                r = c[0]
                picked.append(c + (rung,))
                picked_ids.add(r["id"])
                if r["tk"]:
                    picked_keys.add(r["tk"])
                trail.append(r["ak"])
                if r["feats"]:
                    prev = list(r["feats"])

            eligible = (c for c in stream if passes(c))
            if st.character == "close":
                # Nearest first: the stream's own order, a track held back only
                # until its artist is far enough behind.
                waiting: list[tuple] = []
                while len(picked) < count:
                    ready = next((w for w in waiting if artist_ok(w[0]["ak"])), None)
                    if ready is not None:
                        waiting.remove(ready)
                        take(ready)
                        continue
                    c = next(eligible, None)
                    if c is None:
                        break
                    if artist_ok(c[0]["ak"]):
                        take(c)
                    else:
                        waiting.append(c)
            else:
                # Smooth: among the next few the gate admits, the one whose six
                # features change least from the track before it.
                window: list[tuple] = []
                spent = False
                width = max(6, 2 * (count - len(picked)))
                while len(picked) < count:
                    while not spent and len(window) < width:
                        c = next(eligible, None)
                        if c is None:
                            spent = True
                        else:
                            window.append(c)
                    ok = [c for c in window if artist_ok(c[0]["ak"])]
                    if not ok:
                        if spent or width > 400:
                            break
                        width += 8
                        continue
                    # Your mix's own top rows (rank 0) lead, as a radio's seed does.
                    best = next((c for c in ok if c[2] == 0), None) or min(
                        ok, key=lambda c: _station_change(prev, c[0]["feats"]))
                    window.remove(best)
                    take(best)
        out = []
        for row, why, rank, hop, rung in picked:
            t = {"id": row["id"], "title": row["title"], "artist": row["artist"],
                 "album": row["album"], "why": why, "rank": rank}
            if debug:
                t["_debug"] = {"tag": row.get("tag"), "hop": hop, "rung": rung,
                               "dist": row.get("dist"), "ak": row["ak"], "tk": row["tk"],
                               "feats": row.get("feats")}
            out.append(t)
        b.picked_meta = [(c[0], c[3]) for c in picked]
        b.trail = trail
        b.prev = prev
        b.levels_done = li >= len(levels)
        if len(picked) < count and not b.levels_done and b.left() <= 0:
            # The ladder stopped for the budget, not for want of tracks.
            b.timed_out = True
        return out

    def _bound_queue_ids(self, st: Station) -> set:
        s = self.space.session
        if s.station_id != st.id:
            return set()
        return {t.get("id") for t in s.queue if isinstance(t, dict) and t.get("id")}

    def _commit(self, st: Station, tracks: list[dict], b: _StationBatch,
                device: Optional[str], after: int, rev_at_start: int) -> tuple[bool, bool]:
        """Write a computed batch into the station. Returns (exhausted, partial)."""
        for row, hop in b.picked_meta:
            st.served.append([row["id"], row["tk"], row["ak"], hop])
        st.served = st.served[-STATION_SERVED_MAX:]
        st.index()
        if b.trail is not None:
            st.trail = b.trail[-STATION_TRAIL_MAX:]
        if b.prev:
            st.last_feats = list(b.prev)
        st.seq += len(tracks)
        st.batches += 1
        st.engine = b.engine
        st.used_at = _now_ms()
        partial = b.failed or b.timed_out
        # `exhausted` is an answer, not a failure: every rung answered and none had
        # anything left that fits. A rung that failed, or a budget that ran out, is
        # `partial` and never this.
        exhausted = not tracks and not partial and b.levels_done
        if st.rev == rev_at_start:
            st.exhausted = exhausted
        st.last_batch = {"device": device, "after": after, "tracks": tracks}
        # The cursors: past every row at the front of an anchor's list that can
        # never be served again (served, or a seed), so the next walk starts there.
        done = st.served_ids | set(st.seed_ids)
        for (iid, _depth), rows in b.lists.items():
            if rows is None or iid not in st.anchors():
                continue
            i = st.cursors.get(iid, 0)
            while i < len(rows) and rows[i]["id"] in done:
                i += 1
            st.cursors[iid] = i
        return exhausted, partial

    # ----- moods (§18.5) -------------------------------------------------- #
    def _moods(self) -> Optional["MoodService"]:
        return getattr(self.space, "moods", None)

    def moods_usable(self) -> bool:
        """A mood can steer a station now: the mood service says AudioMuse and CLAP are
        there, and AudioMuse is not known to be down (Tier 1 knows no mood)."""
        svc = self._moods()
        return bool(svc is not None and svc.available() and self.tier2_configured()
                    and self.tier2_ok is not False)

    @staticmethod
    def _parse_mood(raw: Any) -> tuple[bool, Optional[str]]:
        """(valid, mood id or None). Absent, null and "" are no mood."""
        if raw is None or raw == "":
            return True, None
        if isinstance(raw, str) and raw in MOOD_BY_ID:
            return True, raw
        return False, None

    async def _mood_ready(self, mood_id: str, b: _StationBatch) -> bool:
        """The mood can be steered by now: usable, and its merged list is built (or is
        built by this ask) inside the request's budget. If the budget ran out
        `b.timed_out` says so, and the build goes on."""
        return self.moods_usable() and await self._merged_within(mood_id, b) is not None

    def _mood_unavailable(self, b: _StationBatch) -> dict:
        """The 409 body: `building` only when the list was not built in time (§18.5)."""
        body = dict(self._MOOD_UNAVAILABLE)
        if b.timed_out:
            body["building"] = True
        return body

    _BAD_MOOD = {"code": "bad_mood", "error": "mood must be a mood id of /sonic/mood/catalogue"}
    _MOOD_UNAVAILABLE = {"code": "mood_unavailable",
                         "error": "moods need AudioMuse's CLAP search, which is not there now"}

    # ----- routes ------------------------------------------------------------ #
    async def route(self, path: str, body: dict) -> tuple[int, dict]:
        if path == "/sonic/station/characters":
            return 200, await self.characters()
        if path == "/sonic/station/start":
            return await self.start(body)
        if path == "/sonic/station/next":
            return await self.next(body)
        if path == "/sonic/station/signal":
            return await self.signal(body)
        if path == "/sonic/station/count":
            return await self.count(body)
        return 404, {"error": "unknown route"}

    async def characters(self) -> dict:
        if not self._probed.is_set():
            try:
                await asyncio.wait_for(self._probed.wait(), STATION_PROBE_STARTUP_WAIT)
            except asyncio.TimeoutError:
                pass
        engine = self.engine_name()
        svc = self._moods()
        if svc is not None:
            await svc.refresh_stats()
        moods = bool(svc is not None and svc.available())
        return {"configured": True, "available": engine is not None, "engine": engine,
                "default": STATION_DEFAULT_CHARACTER,
                "characters": [dict(c) for c in STATION_CATALOGUE],
                **_STATION_FEATURES_PROBE,
                "moods": moods, "filters": ["mood"] if moods else []}

    @staticmethod
    def _parse_seed(raw: Any) -> Optional[dict]:
        if not isinstance(raw, dict):
            return None
        kind = raw.get("kind")
        if kind == "yourMix":
            return {"kind": "yourMix"}
        if kind not in ("track", "tracks"):
            return None
        ids = raw.get("ids")
        cap = 1 if kind == "track" else STATION_SEEDS_MAX
        # The length first, before any per-id work: a 256 KB body of short ids
        # checked one by one held the event loop for seconds.
        if not isinstance(ids, list) or not 0 < len(ids) <= cap:
            return None
        clean: list[str] = []
        for i in ids:
            if not isinstance(i, str) or not _STATION_ID_RE.match(i):
                return None
            if i not in clean:          # at most STATION_SEEDS_MAX long
                clean.append(i)
        seed = {"kind": kind, "ids": clean}
        name = _as_str(raw.get("name"), 200)
        if name and name.strip():
            seed["name"] = name.strip()
        return seed

    @staticmethod
    def _parse_exclude(raw: Any) -> set:
        """Up to STATION_EXCLUDE_MAX ids, cut before any per-id work."""
        if not isinstance(raw, list):
            return set()
        return {i for i in raw[:STATION_EXCLUDE_MAX] if isinstance(i, str) and len(i) <= 128}

    async def _seed_meta(self, ids: list, b: _StationBatch) -> list[dict]:
        """Each seed's own row, for its title key, its artist and its features."""
        async def one(i: str) -> dict:
            row = None
            if self.tier2_configured() and self.tier2_ok is not False:
                status, data = await self._am("score", {"id": i}, None, b)
                row = _station_row(data) if status == 200 else None
            if row is None and self.tier1_configured() and (
                    not self.tier2_configured() or self.tier2_ok is False):
                outcome, payload = await self._nd("getSong", {"id": i}, b)
                if outcome == "ok":
                    row = _station_row(payload.get("song"))
                elif outcome == "missing":
                    b.unknown.add(i)
            row = row or {"id": i, "title": "", "artist": "", "album": "", "ak": "",
                          "tk": "", "feats": None}
            return {"id": i, "title": row["title"], "artist": row["artist"],
                    "album": row["album"], "ak": row["ak"],
                    "tk": row["tk"] if row["title"] else "",
                    "feats": list(row["feats"]) if row.get("feats") else None,
                    "mix": False}
        return list(await asyncio.gather(*(one(i) for i in ids)))

    async def _mix_anchors(self, b: _StationBatch) -> tuple[str, list]:
        """Your mix: the Sonic Fingerprint of HUB_ND_USER. Its first rows, at
        distance 0, are that user's own most-played tracks."""
        if not self.tier2_configured():
            return "unavailable", []
        status, data = await self._am("fingerprint", {"n": STATION_FINGERPRINT_N}, None, b)
        if status != 200 or not isinstance(data, list):
            # Only "AudioMuse has nothing for this user" is an answer; a refused
            # token, a timeout or a 5xx means Your mix cannot be computed now.
            return ("empty" if status == 404 else "unavailable"), []
        rows = [r for r in (_station_row(x) for x in data) if r is not None]
        top = [r for r in rows if r["dist"] is not None and r["dist"] <= 1e-9]
        top = (top or rows[:3])[:STATION_MIX_ANCHORS]
        return "ok", [{"id": r["id"], "title": r["title"], "artist": r["artist"],
                       "album": r["album"], "ak": r["ak"], "tk": r["tk"],
                       "feats": list(r["feats"]) if r["feats"] else None, "mix": True}
                      for r in top]

    def _answer(self, st: Station, tracks: list, exhausted: bool, partial: bool) -> dict:
        return {"stationId": st.id, "seq": st.seq, "rev": st.rev,
                "character": st.character, "engine": st.engine, "origin": st.origin,
                "tracks": tracks, "exhausted": exhausted, "partial": partial,
                "stopped": st.stopped, "mood": st.mood, "moodFilter": st.mood_filter}

    def _stopped_answer(self, st: Station) -> dict:
        """`next` on a stopped station: nothing, and not because nothing is left."""
        return {**self._answer(st, [], False, False), "servedElsewhere": False}

    async def start(self, body: dict, debug: bool = False) -> tuple[int, dict]:
        seed = self._parse_seed(body.get("seed"))
        if seed is None:
            return 400, {"code": "bad_seed", "error": "seed must be track, tracks or yourMix"}
        if seed["kind"] == "yourMix" and not getattr(self.space, "primary", True):
            # Your mix is the Sonic Fingerprint of HUB_ND_USER (design §6.3).
            return 403, {"code": "primary_only", "error": "Your mix is the primary user's."}
        character = body.get("character")
        if character is None:
            character = STATION_DEFAULT_CHARACTER
        if character not in STATION_CHARACTERS:
            return 400, {"code": "bad_character",
                         "error": f"character must be one of {list(STATION_CHARACTERS)}"}
        variety = body.get("variety")
        if variety is None:
            variety = "medium"
        if variety not in STATION_VARIETIES:
            return 400, {"code": "bad_variety",
                         "error": f"variety must be one of {list(STATION_VARIETIES)}"}
        ok_m, mood = self._parse_mood(body.get("mood"))
        ok_f, mood_filter = self._parse_mood(body.get("moodFilter"))
        if not ok_m or not ok_f or (mood and mood_filter):
            return 400, dict(self._BAD_MOOD)
        # The request's budget runs from here: the mood's list, then the ladder.
        deadline = time.monotonic() + STATION_BUDGET_S
        b = _StationBatch(deadline)
        if (mood or mood_filter) and not await self._mood_ready(mood or mood_filter, b):
            return 409, self._mood_unavailable(b)
        if (mood or mood_filter) and b.left() < MOOD_LATE_S:
            # The list landed with almost none of the budget left (§18.4): a ladder
            # with that little time makes a thin `partial` station, or fails every tier
            # and answers 503. The list is in memory now: the next ask is served whole.
            return 409, {**self._MOOD_UNAVAILABLE, "building": True}
        count = _as_int(body.get("count"), 20, 1, 50)
        exclude = self._parse_exclude(body.get("exclude"))
        device = _as_str(body.get("deviceId"), 128)
        bind = _as_str(body.get("bindSession"), 128)
        origin = body.get("origin") if body.get("origin") in _STATION_ORIGINS else "radio"
        self._sweep()

        def bound_conflict() -> Optional[tuple[int, dict]]:
            s = self.space.session
            if not bind or bind != s.saved_queue_id:
                return None
            held = self._binding.get(bind)
            if held is None and s.station_id in self.stations:
                held = s.station_id
            if held is not None:
                return 409, {"code": "session_bound", "stationId": held}
            return None

        conflict = bound_conflict()
        if conflict is not None:
            return conflict
        if bind and bind == self.space.session.saved_queue_id:
            # The queue this station is about to continue: nothing in it is new.
            exclude |= {t.get("id") for t in self.space.session.queue
                        if isinstance(t, dict) and isinstance(t.get("id"), str)}
        now = _now_ms()
        st = Station(id=self._mint_id(), seed=seed, name="", character=character,
                     created_at=now, used_at=now, origin=origin, variety=variety,
                     mood=mood, mood_filter=mood_filter)
        if not await self._acquire(self._computing, deadline):
            return 503, {"fallback": True, "busy": True,
                         "error": "the hub is computing two stations already"}
        try:
            if seed["kind"] == "yourMix":
                outcome, anchors = await self._mix_anchors(b)
                if outcome == "unavailable":
                    return 503, {"fallback": True, "error": "no tier can compute Your mix"}
                if not anchors:
                    return 404, {"code": "seed_unknown",
                                 "error": "AudioMuse has no fingerprint for this user"}
                st.anchor_meta = anchors
            else:
                st.seed_ids = list(seed["ids"])
                st.anchor_meta = await self._seed_meta(st.seed_ids, b)
                st.trail = [m["ak"] for m in st.anchor_meta if m["ak"]][-STATION_TRAIL_MAX:]
                feats = [m["feats"] for m in st.anchor_meta if m["feats"]]
                st.last_feats = feats[-1] if feats else None
            st.index()
            tracks = await self._compute(st, count, exclude, b, debug)
            if seed["kind"] != "yourMix":
                if all(i in b.unknown and i not in b.found for i in st.seed_ids):
                    return 404, {"code": "seed_unknown",
                                 "error": "no tier holds the seed track"}
            no_tier2 = not self.tier2_configured() or b.tier2_failed
            no_tier1 = not self.tier1_configured() or b.tier1_failed
            if not tracks and no_tier2 and no_tier1:
                return 503, {"fallback": True, "error": "no tier answered"}
            st.name = self._name(st)
            exhausted, partial = self._commit(st, tracks, b, device, 0, st.rev)
        finally:
            self._computing.release()
        conflict = bound_conflict()
        if conflict is not None:
            # Another device's start bound the session while this one computed:
            # both continue that station, so this one is never stored.
            return conflict
        self.stations[st.id] = st
        self._evict()
        self._stations_touch()
        s = self.space.session
        bound = bool(bind and bind == s.saved_queue_id and st.id in self.stations)
        # The station frame first: a client must never meet a `session.stationId`
        # naming a station whose frame it has not been sent. The binding is claimed
        # before that await, or a start arriving during it would bind too.
        if bound:
            self._binding[bind] = st.id
        try:
            await self._announce(st)
        finally:
            if bound:
                self._binding.pop(bind, None)
        if bound:
            s.station_id = st.id
            s.bump()
            await self.space._broadcast_session()  # noqa: SLF001 — same module
        # (A bindSession naming another queue is not an error: `bound: false`.)
        dlog(f"station {st.id} started: {seed['kind']}, {character}, {len(tracks)} tracks, "
             f"engine {st.engine}, rungs {b.rungs}")
        answer = {**self._answer(st, tracks, exhausted, partial), "name": st.name,
                  "seed": st.seed, "bound": bound, "variety": st.variety}
        answer.update(mood=st.mood, moodFilter=st.mood_filter)
        if debug:
            answer["_debug"] = {"rungs": b.rungs, "failed": b.failed,
                                "timedOut": b.timed_out}
        return 200, answer

    async def count(self, body: dict) -> tuple[int, dict]:
        """How many songs a seed set could draw from (§18.1 `count`, P5): the union
        of the seeds' nearest lists cut at the character's ceiling, the seeds
        themselves left out, BEFORE the 14-day play filter and the spacing rule. So
        it is a pool, not a queue length, and Artist variety does not change it.

        Read-only: no station is made, nothing is recorded. The lists come from the
        engine's cache, which a `start` from the same seeds then finds warm."""
        seed = self._parse_seed(body.get("seed"))
        if seed is None or seed["kind"] == "yourMix":
            return 400, {"code": "bad_seed", "error": "seed must be track or tracks"}
        character = body.get("character")
        if character is None:
            character = STATION_DEFAULT_CHARACTER
        if character not in STATION_CHARACTERS:
            return 400, {"code": "bad_character",
                         "error": f"character must be one of {list(STATION_CHARACTERS)}"}
        ok_f, mood_filter = self._parse_mood(body.get("moodFilter"))
        if not ok_f:
            return 400, dict(self._BAD_MOOD)
        deadline = time.monotonic() + STATION_BUDGET_S
        b = _StationBatch(deadline)
        filter_ids: Optional[set] = None
        if mood_filter:
            rows = await self._merged_within(mood_filter, b) if self.moods_usable() else None
            if rows is None:
                return 409, self._mood_unavailable(b)
            filter_ids = {r["id"] for r in rows}
        ids = seed["ids"]
        tune = STATION_TUNING[character]
        if not await self._acquire(self._counting, deadline):
            return 503, {"fallback": True, "busy": True,
                         "error": "the hub is counting two seed sets already"}
        try:
            tier1 = not self.tier2_configured() or (
                self.tier2_ok is False and self.tier1_configured())
            lists: list[Optional[list]] = []
            if not tier1:
                depth = _station_depth(tune.ceiling)
                lists = await self._gather([self._nearest(i, depth, b) for i in ids])
                lists = [r[:tune.ceiling] if r is not None else None for r in lists]
                if all(r is None for r in lists) and self.tier1_configured():
                    tier1 = True     # every list failed at AudioMuse: ask Navidrome
            if tier1:
                if self.tier2_configured():
                    b.failed = True  # AudioMuse is a source this answer lacks
                b.unknown.clear()
                b.found.clear()
                n = min(tune.ceiling, STATION_TIER1_MAX)
                lists = await self._gather([self._tier1_list(i, n, b) for i in ids])

            def pool_of(ls: list) -> set:
                got = {r["id"] for rows in ls if rows for r in rows} - set(ids)
                return got & filter_ids if filter_ids is not None else got

            # `reach` (§18.1): the pool at the top of the ladder a station of this
            # seed would widen through, read off `_levels` itself, not re-derived
            # (B-178). Asked only when the first ceiling's count is small; a roomy
            # radio costs nothing more. The deeper lists are fetched once per seed
            # (the first ceiling's lists are a prefix of them).
            wide: Optional[list] = None
            if len(pool_of(lists)) < STATION_COUNT_WIDEN_BELOW:
                top = max(c for _r, c, _d in self._levels(tune, tier1))
                if tier1:
                    wide = await self._gather([self._tier1_list(i, top, b) for i in ids])
                elif top > tune.ceiling:
                    deep = _station_depth(top)
                    wide = await self._gather([self._nearest(i, deep, b) for i in ids])
                    wide = [r[:top] if r is not None else None for r in wide]
        finally:
            self._counting.release()
        unknown = [i for i, rows in zip(ids, lists) if rows is not None and not rows]
        answered = [rows for rows in lists if rows]
        if len(unknown) == len(ids):
            return 404, {"code": "seed_unknown",
                         "error": "no tier holds any of the seed tracks"}
        if not answered:
            return 503, {"fallback": True, "error": "no tier answered"}
        if filter_ids is not None and tier1:
            # AudioMuse fell over during the count: a filtered count is not had.
            return 409, dict(self._MOOD_UNAVAILABLE)
        pool = pool_of(answered)
        reach = len(pool)
        if wide is not None:
            # A seed whose deeper list failed keeps its first-ceiling list.
            both = [w if w is not None else lst for w, lst in zip(wide, lists)]
            reach = max(reach, len(pool_of(both)))
        return 200, {"count": len(pool), "reach": reach, "character": character,
                     "moodFilter": mood_filter,
                     "engine": "tier1" if tier1 else "tier2", "anchors": len(answered),
                     "unknown": unknown, "partial": b.failed or b.timed_out}

    def _name(self, st: Station) -> str:
        if st.seed.get("kind") == "yourMix":
            return "Your mix"
        name = st.seed.get("name") or next(
            (m["title"] for m in st.anchor_meta if m.get("title")), "")
        return f"{name} radio" if name else "Radio"

    async def next(self, body: dict, debug: bool = False) -> tuple[int, dict]:
        st = self.get(body.get("stationId"))
        if st is None:
            return 404, {"code": "station_unknown", "error": "no such station"}
        after = body.get("after")
        if isinstance(after, bool) or not isinstance(after, int) or after < 0:
            return 400, {"code": "bad_after", "error": "after must be the seq last applied"}
        count = _as_int(body.get("count"), 5, 1, 25)
        exclude = self._parse_exclude(body.get("exclude"))
        device = _as_str(body.get("deviceId"), 128)
        if st.stopped:
            st.used_at = _now_ms()
            return 200, self._stopped_answer(st)
        deadline = time.monotonic() + STATION_BUDGET_S
        lock = self._lock(st.id)
        if not await self._acquire(lock, deadline):
            # Another request's batch for this station is still being computed.
            return 200, {**self._answer(st, [], st.exhausted, True),
                         "servedElsewhere": False}
        try:
            if st.id not in self.stations:
                return 404, {"code": "station_unknown", "error": "no such station"}
            st.used_at = _now_ms()
            if st.stopped:   # stopped while this request waited for the lock
                return 200, self._stopped_answer(st)
            last = st.last_batch or {}
            if after != st.seq and after == last.get("after") and device == last.get("device"):
                # A retry of the batch this device was last given.
                return 200, {**self._answer(st, list(last.get("tracks") or []),
                                            st.exhausted, False),
                             "servedElsewhere": False}
            if after < st.seq:
                # Someone already topped this station up past `after`.
                return 200, {**self._answer(st, [], st.exhausted, False),
                             "servedElsewhere": True}
            if after > st.seq:
                log(f"station {st.id}: after {after} is past seq {st.seq}; "
                    "answered as a new batch")
            rev = st.rev
            if not await self._acquire(self._computing, deadline):
                return 200, {**self._answer(st, [], st.exhausted, True),
                             "servedElsewhere": False}
            try:
                b = _StationBatch(deadline)
                tracks = await self._compute(st, count, exclude, b, debug)
                if st.stopped:
                    # Stopped while this batch was computed: it is not served.
                    return 200, self._stopped_answer(st)
                exhausted, partial = self._commit(st, tracks, b, device, st.seq, rev)
            finally:
                self._computing.release()
        finally:
            lock.release()
        self._stations_touch()
        await self._announce(st)
        answer = {**self._answer(st, tracks, exhausted, partial), "servedElsewhere": False}
        if debug:
            answer["_debug"] = {"rungs": b.rungs, "failed": b.failed,
                                "timedOut": b.timed_out}
        return 200, answer

    async def signal(self, body: dict) -> tuple[int, dict]:
        st = self.get(body.get("stationId"))
        if st is None:
            return 404, {"code": "station_unknown", "error": "no such station"}
        kind = body.get("kind")
        if kind not in _STATION_SIGNALS:
            return 400, {"code": "bad_signal",
                         "error": f"kind must be one of {list(_STATION_SIGNALS)}"}
        if kind == "stop":
            # Autoplay Off, from any device. trackId and value are not read.
            if not st.stopped:
                st.stopped = True
                self._bump(st)
                self._changed(st)
            return 200, await self._maybe_edit(st, kind, body)
        if kind == "mood":
            # §18.5: the mood becomes the station's source ("" = All, its own anchors
            # again). A filtered radio's identity is its filter: no mood on top of it.
            ok, mood = self._parse_mood(body.get("value"))
            if not ok or st.mood_filter is not None:
                return 400, dict(self._BAD_MOOD)
            mb = _StationBatch(time.monotonic() + STATION_BUDGET_S)
            if mood is not None and not await self._mood_ready(mood, mb):
                return 409, self._mood_unavailable(mb)
            # Like a character, a mood starts a stopped station again.
            if mood != st.mood or st.stopped:
                st.mood = mood
                st.stopped = False
                self._bump(st)
                self._changed(st)
            return 200, await self._maybe_edit(st, kind, body)
        if kind == "character":
            value = body.get("value")
            if value not in STATION_CHARACTERS:
                return 400, {"code": "bad_character",
                             "error": f"value must be one of {list(STATION_CHARACTERS)}"}
            # A character starts a stopped station again, even its own character.
            if value != st.character or st.stopped:
                st.character = value
                st.stopped = False
                self._bump(st)
                self._changed(st)
            return 200, await self._maybe_edit(st, kind, body)
        tid = body.get("trackId")
        if kind in ("skip", "played") and self.space.session.station_id == st.id:
            # The hub hears this station's queue itself (§18.3).
            return 200, {"rev": st.rev, "applied": False, "ignored": "session"}
        if not isinstance(tid, str) or not st.knows(tid):
            return 200, {"rev": st.rev, "applied": False, "ignored": "unknown_track"}
        changed = False
        if kind == "like":
            if tid not in st.likes:
                st.likes.append(tid)
                changed = True
        elif kind == "unlike":
            if tid in st.likes:
                st.likes.remove(tid)
                changed = True
        elif kind == "dislike":
            if tid in st.likes:
                st.likes.remove(tid)
                changed = True
            if self._judge(st, f"dislike:{tid}"):
                self._skip(st, tid, weight=st.tune().skips_to_cool)
                changed = True
        elif kind == "skip":
            if self._judge(st, f"skip:{tid}"):
                self._skip(st, tid)
                changed = True
        elif kind == "played":
            if self._judge(st, f"played:{tid}"):
                self._played(st, tid)
                self._history_add(tid, st.track_key(tid))
                changed = True
        if changed:
            self._bump(st)
            self._changed(st)
        return 200, {"rev": st.rev, "applied": True}

    # ----- editing the bound station's queue (§18.2 `apply`) ---------------- #
    async def _maybe_edit(self, st: Station, kind: str, body: dict) -> dict:
        """The answer to a `character`, `mood` or `stop` signal, and the queue edit it asks
        for. Without `apply`, or for a station the session is not bound to, exactly
        the old answer: the signal alone."""
        answer: dict = {"rev": st.rev, "applied": True}
        if body.get("apply") is not True or self.space.session.station_id != st.id:
            return answer
        try:
            answer.update(await self._edit_queue(st, kind))
        except Exception as e:  # noqa: BLE001 — the signal applied; the edit is extra
            log("station: queue edit failed:", e)
            answer.update(edited=False, reason="error")
        answer["rev"] = st.rev
        return answer

    def _edit_plan(self, st: Station) -> Optional[tuple[int, list[int]]]:
        """Where the bound queue may be edited, against the session as it is now:
        (cut, removed). `cut` is a position in PLAY order: the playing track's + 1,
        or + 2 while it has under STATION_EDIT_TAIL_MS left (or no known length),
        since the next one may already be decoding. `removed` are the raw indices,
        in play order, of every row from the cut on that this station served; a
        row it never served (the user's own) stays."""
        s = self.space.session
        if s.station_id != st.id or not s.queue:
            return None
        order = self.space._play_order()  # noqa: SLF001 — same module
        try:
            pos = order.index(s.index)
        except ValueError:
            pos = 0
        cur = s.queue[s.index] if 0 <= s.index < len(s.queue) else None
        dur = _as_int(cur.get("durationMs"), 0, 0) if isinstance(cur, dict) else 0
        near_end = dur <= 0 or dur - s.position_ms < STATION_EDIT_TAIL_MS
        cut = pos + (2 if near_end else 1)
        removed = [order[k] for k in range(cut, len(order))
                   if isinstance(s.queue[order[k]], dict)
                   and s.queue[order[k]].get("id") in st.served_ids]
        return cut, removed

    async def _track_dicts(self, tracks: list[dict], b: _StationBatch) -> list[dict]:
        """Queue rows for what a batch answered, in the shape clients give setQueue:
        Navidrome's getSong when Tier 1 is configured (id, title, artist, album,
        albumId, durationMs, coverArtId), the answer's own row otherwise or when
        getSong fails, and serverId copied from a queue track that carries one."""
        server_id = next((t.get("serverId") for t in self.space.session.queue
                          if isinstance(t, dict) and isinstance(t.get("serverId"), str)),
                         None)

        async def one(t: dict) -> dict:
            row = {"id": t["id"], "title": t.get("title") or "",
                   "artist": t.get("artist") or "", "album": t.get("album") or ""}
            if self.tier1_configured():
                outcome, payload = await self._nd("getSong", {"id": t["id"]}, b)
                song = (payload or {}).get("song") if outcome == "ok" else None
                if isinstance(song, dict):
                    row = {"id": t["id"], "title": _as_str(song.get("title")) or row["title"],
                           "artist": _as_str(song.get("artist")) or row["artist"],
                           "album": _as_str(song.get("album")) or row["album"]}
                    for k_out, k_in in (("albumId", "albumId"), ("coverArtId", "coverArt")):
                        v = _as_str(song.get(k_in))
                        if v:
                            row[k_out] = v
                    dur = song.get("duration")
                    if isinstance(dur, (int, float)) and not isinstance(dur, bool) \
                            and math.isfinite(dur) and dur > 0:
                        row["durationMs"] = int(dur * 1000)
            if server_id:
                row["serverId"] = server_id
            return row
        return list(await asyncio.gather(*(one(t) for t in tracks)))

    async def _edit_queue(self, st: Station, kind: str) -> dict:
        """§18.2: edit the bound queue for a character change or a stop, for every
        device at once. Station rows from the cut on go; a character change puts
        a new batch where the first of them was. One session mutation, computed
        against the session as it is when the batch is ready, sent to the playing
        device as `queueChanged` (never `load`: it keeps playing)."""
        sp = self.space
        if sp._drain_task is not None:  # noqa: SLF001 — acts are held for a transfer
            return {"edited": False, "reason": "transfer"}
        deadline = time.monotonic() + STATION_BUDGET_S
        lock = self._lock(st.id)
        if not await self._acquire(lock, deadline):
            return {"edited": False, "reason": "busy"}
        try:
            plan = self._edit_plan(st)
            if plan is None:
                return {"edited": False, "reason": "unbound" if sp.session.queue
                        else "empty"}
            tracks: list[dict] = []
            b: Optional[_StationBatch] = None
            if kind in ("character", "mood") and not st.stopped:
                _cut, removed = plan
                gone = set(removed)
                keep = {t.get("id") for i, t in enumerate(sp.session.queue)
                        if i not in gone and isinstance(t, dict)}
                count = max(5, min(len(removed), 10))
                if not await self._acquire(self._computing, deadline):
                    return {"edited": False, "reason": "busy"}
                try:
                    b = _StationBatch(deadline)
                    tracks = await self._compute(st, count, keep, b)
                    rows = await self._track_dicts(tracks, b)
                finally:
                    self._computing.release()
            else:
                rows = []
            # The awaits above let the session move: judge it again as it is now.
            if sp._drain_task is not None:  # noqa: SLF001
                return {"edited": False, "reason": "transfer"}
            plan = self._edit_plan(st)
            if plan is None:
                return {"edited": False, "reason": "unbound"}
            cut, removed = plan
            s = sp.session
            gone = set(removed)
            present = {t.get("id") for i, t in enumerate(s.queue)
                       if i not in gone and isinstance(t, dict)}
            keep_new = [i for i, r in enumerate(rows) if r["id"] not in present]
            rows = [rows[i] for i in keep_new]
            if b is not None:
                b.picked_meta = [b.picked_meta[i] for i in keep_new
                                 if i < len(b.picked_meta)]
                tracks = [tracks[i] for i in keep_new]
                self._commit(st, tracks, b, None, st.seq, st.rev)
                self._stations_touch()
            if not removed and not rows:
                return {"edited": {"removed": 0, "added": 0, "from": cut}}
            at = self._apply_edit(cut, removed, rows)
            s.bump()
            sp._sync_current_saved_queue()  # noqa: SLF001 — the record follows the queue
            await sp._do(sp._dev(s.active_device_id), "queueChanged",  # noqa: SLF001
                          tracks=s.queue, index=s.index)
            await sp._broadcast_session()  # noqa: SLF001
            await sp._broadcast_saved_queues()  # noqa: SLF001
            await self._announce(st)
            log(f"station {st.id}: {kind} edited the queue at play position {at}: "
                f"{len(removed)} out, {len(rows)} in")
            return {"edited": {"removed": len(removed), "added": len(rows), "from": at}}
        finally:
            lock.release()

    def _apply_edit(self, cut: int, removed: list[int], rows: list[dict]) -> int:
        """The one session mutation: drop `removed`, put `rows` in. Returns the play
        position the inserted rows start at (the cut when nothing is inserted).
        Without shuffle they go where the first removed row was, or at the end when
        none was; with shuffle they are appended to the queue and placed in play
        order right after the cut (or at its end when none was removed)."""
        s = self.space.session
        gone = set(removed)
        shuffled = s.order is not None and len(s.order) == len(s.queue)
        remap: dict[int, int] = {}
        queue: list = []
        for i, t in enumerate(s.queue):
            if i not in gone:
                remap[i] = len(queue)
                queue.append(t)
        index = remap.get(s.index, 0)
        if shuffled:
            order = [remap[v] for v in s.order if v in remap]
            base = len(queue)
            queue.extend(rows)
            at = min(cut, len(order)) if removed else len(order)
            order[at:at] = list(range(base, base + len(rows)))
            s.order = order
        else:
            # Every removed row lies after the playing one, so the first of them
            # keeps its raw position once the rest are gone.
            at = min(removed) if removed else len(queue)
            at = min(at, len(queue))
            queue[at:at] = rows
        s.queue = queue
        s.index = index
        return at

    def _changed(self, st: Station) -> None:
        self._stations_touch()
        self.space._spawn(self._announce(st))  # noqa: SLF001 — same module

    @staticmethod
    def _judge(st: Station, key: str) -> bool:
        """Record that occurrence `key` was counted; False if it already was."""
        if key in st.judged:
            return False
        st.judged.append(key)
        st.judged = st.judged[-400:]
        return True

    def _skip(self, st: Station, tid: str, weight: int = 1) -> None:
        now = _now_ms()
        st.skips = [s for s in st.skips if now - _as_int(s[1]) < STATION_SKIP_TTL_MS]
        st.skips.append([tid, now])
        ak = st.artist_of(tid)
        if not ak:
            return
        times = [t for t in st.artist_skips.get(ak, []) if now - t < STATION_COOL_MS]
        times += [now] * weight
        st.artist_skips[ak] = times[-10:]
        if len(times) >= st.tune().skips_to_cool:
            st.cooldown[ak] = now + STATION_COOL_MS
        st.cooldown = {k: v for k, v in st.cooldown.items() if v > now}

    @staticmethod
    def _played(st: Station, tid: str) -> None:
        if tid in st.played:
            st.played.remove(tid)
        st.played.append(tid)
        st.played = st.played[-20:]

    # ----- the session's half (§18.3) ---------------------------------------- #
    def departure(self, track: Any, verdict: Optional[str], is_play: bool,
                  steer: bool, occurrence: str = "") -> None:
        """The hub judged the track the session just left. Every play feeds the
        history; a skip or a play-through steers the bound station, when it is a
        track that station served or seeded, once per `occurrence` (the queue
        position it was judged at)."""
        if not isinstance(track, dict):
            return
        tid = track.get("id")
        if not isinstance(tid, str) or not _STATION_ID_RE.match(tid):
            return   # a queue track is whatever a client sent; only song ids go on
        if is_play:
            self._history_add(tid, _station_title_key(track.get("title"),
                                                      track.get("artist")))
        if not steer or verdict not in ("played", "skip"):
            return
        st = self.bound()
        if st is None or not st.knows(tid):
            return
        if not self._judge(st, f"q:{occurrence}:{tid}"):
            return   # the same position again: an index that flipped back and forth
        if verdict == "played":
            self._played(st, tid)
        else:
            self._skip(st, tid)
        self._bump(st)
        self._changed(st)


class _NullAsync:
    """`async with` that holds nothing."""

    async def __aenter__(self) -> None:
        return None

    async def __aexit__(self, *exc: Any) -> None:
        return None


class StationProxy(HttpProxy):
    """`/sonic/station/*` (PROTOCOL §18.1). Uses the base class for auth, the body
    read and the body-key whitelist; answers from the hub's StationEngine instead
    of forwarding. Must sit BEFORE SonicProxy in PROXIES: SonicProxy claims every
    `/sonic/*` path and answers 404 for the ones it does not know."""

    prefix = "/sonic/station"
    label = "station"
    routes = STATION_ROUTES

    @property
    def upstream(self) -> str:
        return AUDIOMUSE_URL or NAVIDROME_URL

    @property
    def enabled(self) -> bool:
        return bool(TOKEN and (AUDIOMUSE_URL or StationEngine.tier1_configured()))

    @property
    def disabled_reason(self) -> str:
        if not TOKEN:
            return "HUB_TOKEN is empty (refusing to run as an open relay)"
        return "neither AUDIOMUSE_URL nor NAVIDROME_URL + HUB_ND_USER + HUB_ND_PASS is set"

    def disabled_probe(self, route: tuple[str, str]) -> Optional[tuple]:
        spec = self.routes.get(route)
        if spec is None:
            return None
        if spec.get("probe"):
            return _http_json(200, {"configured": False, "available": False,
                                    "engine": None, "default": STATION_DEFAULT_CHARACTER,
                                    "characters": [dict(c) for c in STATION_CATALOGUE],
                                    **_STATION_FEATURES_PROBE})
        # The client's own fallback runs; nothing here is an error to show.
        return _http_json(503, {"fallback": True,
                                "error": f"stations disabled: {self.disabled_reason}"})

    async def call(self, route: tuple[str, str], spec: dict,
                   params: list[tuple[str, str]],
                   body: Optional[dict]) -> tuple[int, bytes, str]:
        hub = HUB_INSTANCE
        if hub is None:
            return 503, json.dumps({"fallback": True, "error": "hub starting"}).encode(), \
                "application/json"
        # The caller's own stations: a device secret's user, the legacy token's
        # primary user (design §6.3). `space_for` only ever sees a name Navidrome
        # confirmed at sign-in, or the primary user (R16).
        caller = _CALLER.get()
        space = (hub.primary_space if caller is None or caller.primary
                 else hub.space_for(caller.user))
        status, payload = await space.stations.route(route[1], body or {})
        return status, json.dumps(payload).encode(), "application/json"


# --------------------------------------------------------------------------- #
# Moods (PROTOCOL §18.5): the catalogue, a tile's list, and which moods fit a song
# --------------------------------------------------------------------------- #
_MOOD_ID_RE = re.compile(r"^[a-z0-9-]{1,32}$")


def _mood_prompt(mood: dict, position: int) -> str:
    tile = mood["tiles"][position]
    return tile.get("prompt") or mood["prompts"][position]


def _mood_merge(lists: list[list[dict]], cap: int = MOOD_ARTIST_CAP) -> list[dict]:
    """Several ranked lists as one: one rank at a time across them, the first
    sighting of an id kept, at most `cap` rows per artist key (an empty key is
    never capped). Rows are `_station_row`'s."""
    seen: set = set()
    per_artist: dict[str, int] = {}
    out: list[dict] = []
    for r in StationEngine._round_robin(lists):
        if r["id"] in seen:
            continue
        seen.add(r["id"])
        ak = r.get("ak") or ""
        if ak:
            if per_artist.get(ak, 0) >= cap:
                continue
            per_artist[ak] = per_artist.get(ak, 0) + 1
        out.append(r)
    return out


def _clap_rows(data: Any) -> Optional[list]:
    """A CLAP search answer's rows: `{"results": [...]}` on AudioMuse 3.6, a bare
    list on some builds. None = neither."""
    if isinstance(data, dict):
        data = data.get("results")
    if not isinstance(data, list):
        return None
    return [r for r in (_station_row(x) for x in data) if r is not None]


class MoodService:
    """The moods' lists, built from AudioMuse's CLAP search and kept in memory.

    A search is one prompt, asked once per MOOD_TTL, one at a time (the station
    pool's two slots are shared with the stations), and single-flight: callers
    asking for a prompt already in flight wait for that call. A stale list is
    served while it is rebuilt. A mood's merged list exists only when all four of
    its searches answered: three of four is never stored or served.
    """

    def __init__(self, hub: Optional["Hub"] = None) -> None:
        self.hub = hub
        self._sem = asyncio.Semaphore(1)
        self._inflight: dict[str, asyncio.Future] = {}
        # prompt -> (monotonic built at, parsed rows)
        self._searches: dict[str, tuple[float, list]] = {}
        # mood -> (the four searches' built-at stamps, rows, {id: rank})
        self._merged: dict[str, tuple[tuple, list, dict]] = {}
        self._failed_at: dict[str, float] = {}
        self._stats_ok: Optional[bool] = None
        self._stats_at = -math.inf
        self._stats_task: Optional[asyncio.Task] = None
        self._build_task: Optional[asyncio.Task] = None
        self._refresh: set[str] = set()
        self._bg: set = set()

    # ----- availability ----------------------------------------------------- #
    @staticmethod
    def configured() -> bool:
        return bool(AUDIOMUSE_URL)

    def available(self) -> bool:
        """AudioMuse answered and its CLAP index is loaded (the last verdict)."""
        return self.configured() and self._stats_ok is True

    def ready(self) -> bool:
        return all(m["id"] in self._merged for m in MOODS)

    async def _ask_stats(self) -> None:
        spec = SONIC_ROUTES[("GET", "/sonic/clap/stats")]
        ok = False
        try:
            status, raw, _ct = await SONIC.call(("GET", "/sonic/clap/stats"), spec, [], None)
            stats = json.loads(raw or b"{}") if status == 200 else {}
            stats = stats if isinstance(stats, dict) else {}
            ok = bool(stats.get("upstreamReachable") and stats.get("clap_enabled")
                      and (stats.get("loaded") or _as_int(stats.get("song_count")) > 0))
            reached = bool(stats.get("upstreamReachable"))
        except Exception as e:  # noqa: BLE001 — a probe never raises into a route
            log("moods: clap stats failed:", e)
            reached = False
        self._stats_ok = ok
        # Unreachable is asked again soon; an answer (loaded or not) in ten minutes.
        self._stats_at = time.monotonic() - (MOOD_STATS_TTL - MOOD_STATS_RETRY
                                             if not reached else 0.0)

    async def refresh_stats(self, wait: float = STATION_PROBE_STARTUP_WAIT) -> None:
        """Re-ask CLAP's stats when the verdict is older than MOOD_STATS_TTL, and
        wait for the answer at most `wait` s (the probe route must not hang on a
        hung AudioMuse; the answer lands for the next call)."""
        if not self.configured():
            return
        if time.monotonic() - self._stats_at < MOOD_STATS_TTL:
            return
        if self._stats_task is None or self._stats_task.done():
            self._stats_task = asyncio.ensure_future(self._ask_stats())
        try:
            await asyncio.wait_for(asyncio.shield(self._stats_task), wait)
        except asyncio.TimeoutError:
            pass

    def _note_failure(self, status: int, raw: bytes) -> None:
        if StationEngine._tier2_verdict(status, raw) is False:
            self._stats_ok = False
            self._stats_at = -math.inf   # the next catalogue asks again

    # ----- searches --------------------------------------------------------- #
    async def _fetch(self, prompt: str) -> Optional[list]:
        """One search, single-flight per prompt (`_single_flight`: a caller's
        cancellation never ends the search). Stored only on a 200 with rows."""
        return await _single_flight(self._inflight, prompt,
                                    lambda: self._search_once(prompt))

    async def _search_once(self, prompt: str) -> Optional[list]:
        rows: Optional[list] = None
        route, spec = SONIC_INTERNAL["clap_search"]
        async with self._sem:
            status, raw, _ct = await SONIC.call(
                route, spec, [], {"query": prompt, "limit": MOOD_LIST_RAW})
        if status == 200:
            try:
                rows = _clap_rows(json.loads(raw or b"null"))
            except Exception:  # noqa: BLE001 — not JSON: a failed search
                rows = None
            if rows is not None and not rows:
                # A 200 with nothing in it (CLAP index still loading, a prompt
                # it could not embed) is not an answer: stored, it would make
                # an empty "ready" mood and a station with no songs.
                rows = None
                dlog("moods: a search answered no rows")
        if rows is None:
            self._note_failure(status, raw)
            dlog(f"moods: a search failed ({status})")
        else:
            self._searches[prompt] = (time.monotonic(), rows)
        return rows

    async def _search(self, prompt: str) -> Optional[list]:
        hit = self._searches.get(prompt)
        if hit is None:
            return await self._fetch(prompt)
        if time.monotonic() - hit[0] >= MOOD_TTL and prompt not in self._refresh:
            self._refresh.add(prompt)
            task = asyncio.ensure_future(self._fetch(prompt))
            self._bg.add(task)
            task.add_done_callback(lambda t, p=prompt: (self._bg.discard(t),
                                                        self._refresh.discard(p)))
        return hit[1]

    # ----- the lists -------------------------------------------------------- #
    async def tile(self, mood_id: str, variant_id: str) -> Optional[list[str]]:
        """A tile's songs: its one prompt's rows, at most 3 per artist, the first
        `depth`. None = the search failed."""
        mood = MOOD_BY_ID[mood_id]
        pos = next(i for i, t in enumerate(mood["tiles"]) if t["id"] == variant_id)
        rows = await self._search(_mood_prompt(mood, pos))
        if rows is None:
            return None
        depth = mood.get("depth", MOOD_DEPTH_DEFAULT)
        return [r["id"] for r in _mood_merge([rows])[:depth]]

    def _stamp(self, mood: dict) -> tuple:
        return tuple(self._searches.get(p, (None,))[0] for p in mood["prompts"])

    async def merged(self, mood_id: str) -> Optional[list[dict]]:
        """A mood's merged list, its first MOOD_GATE_DEPTH rows. None = it cannot be
        had: an unknown mood, a search that failed, or a failure less than
        MOOD_RETRY ago with nothing built before it."""
        mood = MOOD_BY_ID.get(mood_id)
        if mood is None:
            return None
        cached = self._merged.get(mood_id)
        if cached is not None and cached[0] == self._stamp(mood):
            for p in mood["prompts"]:
                await self._search(p)    # a stale search starts its rebuild
            return cached[1]
        failed = self._failed_at.get(mood_id)
        if cached is None and failed is not None and time.monotonic() - failed < MOOD_RETRY:
            return None
        lists = []
        for p in mood["prompts"]:
            rows = await self._search(p)
            if rows is None:
                self._failed_at[mood_id] = time.monotonic()
                return cached[1] if cached is not None else None
            lists.append(rows)
        rows = _mood_merge(lists)[:MOOD_GATE_DEPTH]
        self._merged[mood_id] = (self._stamp(mood), rows,
                                 {r["id"]: i + 1 for i, r in enumerate(rows)})
        self._failed_at.pop(mood_id, None)
        return rows

    def merged_now(self, mood_id: str) -> Optional[dict]:
        """The merged list's ranks if it is built, without asking anything."""
        cached = self._merged.get(mood_id)
        return cached[2] if cached is not None else None

    async def build_all(self, refresh: bool = False) -> bool:
        """Every mood's merged list; True when all 13 are built. `refresh` asks
        every prompt again first (the TTL run), keeping the old rows on a failure."""
        if refresh:
            for m in MOODS:
                for p in m["prompts"]:
                    await self._fetch(p)
        for m in MOODS:
            await self.merged(m["id"])
        return self.ready()

    def ensure_building(self) -> None:
        if not self.available():
            return
        if self._build_task is not None and not self._build_task.done():
            return
        # A mood that failed less than MOOD_RETRY ago is skipped by `merged`.
        self._build_task = asyncio.ensure_future(self.build_all())

    async def warm_loop(self) -> None:
        """Build all 13 after the stations' first probe, again at the TTL, and a
        minute after a build that failed."""
        hub = self.hub
        if hub is not None:
            try:
                await asyncio.wait_for(hub.station_shared._probed.wait(), 30)  # noqa: SLF001
            except asyncio.TimeoutError:
                pass
        refresh = False
        while True:
            try:
                await self.refresh_stats()
                ok = False
                # No search of an AudioMuse whose CLAP index is not there: asked again later.
                if self.available():
                    self._build_task = asyncio.ensure_future(self.build_all(refresh))
                    ok = await self._build_task
                if ok:
                    log(f"moods: {len(MOODS)} lists built")
            except Exception as e:  # noqa: BLE001 — a build must never kill its loop
                log("moods: build failed:", e)
                ok = False
            refresh = ok
            await asyncio.sleep(MOOD_TTL if ok else MOOD_RETRY)

    async def for_song(self, song_id: str) -> tuple[bool, list[tuple[str, int]]]:
        if not self.ready():
            self.ensure_building()
            return False, []
        hits = []
        for m in MOODS:
            rank = self._merged[m["id"]][2].get(song_id)
            if rank is not None and rank <= MOOD_FOR_SONG_RANK:
                hits.append((m["id"], rank))
        hits.sort(key=lambda h: h[1])
        return True, hits[:MOOD_FOR_SONG_MAX]

    # ----- routes ----------------------------------------------------------- #
    @staticmethod
    def catalogue_moods() -> list[dict]:
        out = []
        for m in MOODS:
            out.append({
                "id": m["id"], "label": m["label"], "group": m["group"],
                "filter": bool(m["filter"]), "maxSeconds": m["maxSeconds"],
                "depth": m.get("depth", MOOD_DEPTH_DEFAULT),
                "variants": [{"id": t["id"], "title": t["title"], "hue": list(t["hue"])}
                             for t in m.get("tiles") or ()],
            })
        return out

    async def catalogue(self) -> dict:
        await self.refresh_stats()
        return {"configured": self.configured(), "available": self.available(),
                "ready": self.ready(), "version": MOODS_VERSION,
                "moods": self.catalogue_moods()}

    async def route(self, path: str, body: dict) -> tuple[int, dict]:
        if path == "/sonic/mood/catalogue":
            return 200, await self.catalogue()
        if path == "/sonic/mood/list":
            mood_id, variant = body.get("mood"), body.get("variant")
            if not isinstance(mood_id, str) or not isinstance(variant, str):
                return 400, {"code": "bad_request", "error": "mood and variant are ids"}
            mood = MOOD_BY_ID.get(mood_id)
            if mood is None:
                return 404, {"code": "mood_unknown", "error": "no such mood"}
            if not any(t["id"] == variant for t in mood.get("tiles") or ()):
                return 404, {"code": "variant_unknown", "error": "no such tile"}
            ids = await self.tile(mood_id, variant)
            if ids is None:
                return 503, {"fallback": True, "error": "the mood search did not answer"}
            return 200, {"mood": mood_id, "variant": variant,
                         "depth": mood.get("depth", MOOD_DEPTH_DEFAULT),
                         "version": MOODS_VERSION, "ids": ids}
        if path == "/sonic/mood/for":
            sid = body.get("id")
            if not isinstance(sid, str) or not _STATION_ID_RE.match(sid):
                return 400, {"code": "bad_request", "error": "id is a song id"}
            ready, hits = await self.for_song(sid)
            return 200, {"ready": ready,
                         "moods": [{"id": m, "rank": r} for m, r in hits]}
        return 404, {"error": "unknown route"}


MOOD_ROUTES: dict[tuple[str, str], dict] = {
    # The probe and the catalogue: always 200 (configured / available / ready).
    ("GET", "/sonic/mood/catalogue"): {"method": "GET", "params": (), "probe": True},
    # Every body key a route reads is listed: HttpProxy drops the rest silently.
    ("POST", "/sonic/mood/list"): {"method": "POST", "body": ("mood", "variant")},
    ("POST", "/sonic/mood/for"): {"method": "POST", "body": ("id",)},
}


class MoodProxy(HttpProxy):
    """`/sonic/mood/*` (PROTOCOL §18.5), answered by the hub's MoodService. Like
    StationProxy it must sit BEFORE SonicProxy in PROXIES."""

    prefix = "/sonic/mood"
    label = "mood"
    routes = MOOD_ROUTES

    @property
    def upstream(self) -> str:
        return AUDIOMUSE_URL

    @property
    def disabled_reason(self) -> str:
        return ("AUDIOMUSE_URL is unset" if not AUDIOMUSE_URL
                else "HUB_TOKEN is empty (refusing to run as an open relay)")

    def disabled_probe(self, route: tuple[str, str]) -> Optional[tuple]:
        spec = self.routes.get(route)
        if spec is None:
            return None
        if spec.get("probe"):
            return _http_json(200, {"configured": False, "available": False,
                                    "ready": False, "version": MOODS_VERSION,
                                    "moods": MoodService.catalogue_moods()})
        return _http_json(503, {"fallback": True,
                                "error": f"moods disabled: {self.disabled_reason}"})

    async def call(self, route: tuple[str, str], spec: dict,
                   params: list[tuple[str, str]],
                   body: Optional[dict]) -> tuple[int, bytes, str]:
        hub = HUB_INSTANCE
        if hub is None:
            return 503, json.dumps({"fallback": True, "error": "hub starting"}).encode(), \
                "application/json"
        status, payload = await hub.moods.route(route[1], body or {})
        return status, json.dumps(payload).encode(), "application/json"


SONIC = SonicProxy()
LB = LbProxy()
PREVIEW = PreviewProxy()
STATION = StationProxy()
MOOD = MoodProxy()
# Each returns None for paths outside its own prefix, and the first one that
# claims a path answers it. So STATION and MOOD go before SONIC: SonicProxy claims
# every `/sonic/*` path, `/sonic/station/*` and `/sonic/mood/*` included, and 404s
# the ones it does not list.
PROXIES: tuple[HttpProxy, ...] = (STATION, MOOD, SONIC, LB, PREVIEW)

# Set once main() builds the hub, so the inbound notify handler below can reach
# the connected devices. The proxy protocol class is constructed by `websockets`
# per connection and has no other handle on it.
HUB_INSTANCE: Optional["Hub"] = None

# The one inbound path: lb-bot telling the hub an album just landed. Not a proxy
# route — nothing is forwarded — so it lives outside LB_ROUTES, and it answers
# whether or not LBBOT_URL is configured, because this direction doesn't need it.
LB_NOTIFY_PATH = "/lb/notify"
# The second inbound path: a fill moved. Its own frame (`t: "fill"`) because a
# `library` event makes every client refetch its discographies and flushes the
# hub's library caches — the right answer to a landing and the wrong one to
# "3 of 12 downloaded" or "cancelled", where nothing in the library changed.
LB_FILL_PATH = "/lb/fill"
_LB_FILL_KINDS = ("album", "gap", "wishlist")
_LB_FILL_STR = ("kind", "key", "releaseMbid", "rgid", "groupId", "state", "status",
                "artist", "album", "failureKind", "reason", "source", "taskStatus",
                "quality")
_LB_FILL_INT = ("done", "failed", "total", "percent", "bytesDone", "bytesTotal",
                "speedBps", "activeFiles", "attempts", "leftOut")
_LB_FILL_FLOAT = ("updatedAt", "serverTime", "retryAt")
_LB_FILL_BOOL = ("retryable", "mp3WouldHelp", "allowMp3", "cancellable", "verifyGaveUp",
                  "allFiles", "forceable", "overruleNames")
# Strings copied whenever the push has the key, the empty string included (the
# loop over `_LB_FILL_STR` drops an empty value). An app keeps a field's last
# said value while a frame leaves it out, so a `refusal` that has ended must be
# sayable as "": dropped, the app would keep showing the old refusal's headline.
_LB_FILL_STR_KEEP_EMPTY = ("refusal",)
# A fill that ended makes the ranked source list it was picked from stale: a
# "try another source" re-read within the 60 s TTL got the same list back,
# with the peer that had just failed still at the top.
_LB_FILL_TERMINAL = ("failed", "cancelled")
# Every state that ends a fill or waits on the user: each one moves a row between
# Source history's Running and Earlier, or the count behind the avatar (§15.6).
# An album fill names it in `state`, a gap summary in `status` (`picking`, `complete`).
_LB_FILL_SETTLED = _LB_FILL_TERMINAL + ("placed", "verified", "picking", "complete")
# A fill that BEGINS also moves what the screens count: a Retry or a new request turns
# a failed row into a live one, and a cancel ends it. Progress pushes (`downloading`,
# `placing` with a percent) arrive every few seconds and change no count, so they do
# not flush.
_LB_FILL_BEGINS = ("searching",)
# The third inbound path: lb-bot's library index moved (the mirror's live
# trigger). `t: "index"` rather than `library` for the same reason as `fill`, and
# more so — during a bulk build it arrives every 2 s, and a `library` frame at
# that rate would have every client refetch its whole library continuously.
LB_INDEX_PATH = "/lb/index"
# The caches an index push drops: the discography read, the clients' fallback
# when they have no mirror, and the override map, whose `toCheck` list depends on
# scan results (a list still showing an artist as unmatched after its scan landed
# is worse than one extra upstream read per throttled push). Named so the
# proxy-cache test invalidates exactly what the handler does.
LB_INDEX_INVALIDATES = frozenset({("GET", "/lb/artist/discography"),
                                  ("GET", "/lb/overrides")})
_LB_INDEX_EPOCH_MAX = 64
# Worbus P1: the optional `progress` an index push carries, lb-bot's first-run
# index build ({unindexed, total, current}). `current` is an artist's name, cut
# like every other relayed string; the counts must fit a 32-bit int, because
# that is what a client parses them into (a value past it would fail the whole
# `welcome` there, not just the bar).
_LB_PROGRESS_CURRENT_MAX = 200
_LB_PROGRESS_COUNT_MAX = 2**31 - 1
_LB_NOTIFY_STR_MAX = 200
_LB_NOTIFY_IDS_MAX = 16
_LB_NOTIFY_RENAME = {"release_mbid": "releaseMbid", "nd_artist_id": "ndArtistId"}

# Cached lb-bot answers a landed album makes wrong. Deliberately NOT the long-TTL
# MusicBrainz routes (editions, tracklists): a fill changes nothing about those.
# `/lb/overrides` (I-022/I-023) is there for a client that only watches: the
# album and merge lists change with a landing's retag and nothing else tells it.
# `/lb/album/lookup` is a MusicBrainz search and belongs here anyway — the
# ranking does not move, but the `releaseOwned` badge it now carries does, and
# a stale badge is a row offering to fetch a record already on disk.
#
# The Deezer rows and `/lb/artist/related` join it for that same reason and no
# other — their *content* is a chart or a similarity list that a fill does not
# move. (`/lb/wishlist`, which a landing changes too, is not here because it is
# never cached at all: non-admin asks, Ruling 10.)
LB_LIBRARY_ROUTES = {
    ("GET", "/lb/artist/discography"),
    ("GET", "/lb/album/lookup"),
    ("GET", "/lb/artist/similar"),
    ("GET", "/lb/artist/related"),
    ("GET", "/lb/deezer/chart"),
    ("GET", "/lb/deezer/editorial"),
    ("GET", "/lb/charts/listenbrainz"),
    ("GET", "/lb/artist/popularity"),
    ("GET", "/lb/fresh-releases"),
    ("GET", "/lb/status"),
    ("GET", "/lb/overrides"),
}

# P6 (§15.6): the two screen reads (and, since discovery stage 2, the weekly-playlists
# read, which a landing empties) whose answer a fill's ending or a landing makes
# wrong. Dropped by a terminal fill push (the client re-reads on that frame, and a
# 20 s-old cached count would still say the fill was running) and by `/lb/notify`.
# Not on progress pushes: they arrive every few seconds and change no count.
LB_ATTENTION_ROUTES = frozenset({("GET", "/lb/attention"), ("GET", "/lb/activity"),
                                 ("GET", "/lb/playlists/missing")})

# One discography release row, in the exact shape GET /lb/artist/discography
# returns it, so a client can patch its copy without re-reading the page.
_LB_ROW_STR = ("rgid", "title", "year", "primary_type", "effective_type",
               "status", "match_method", "group_id")
_LB_ROW_INT = ("present", "total")


def _lb_notify_row(raw: Any) -> Optional[dict]:
    if not isinstance(raw, dict):
        return None
    row: dict = {}
    for key in _LB_ROW_STR:
        value = _as_str(raw.get(key), _LB_NOTIFY_STR_MAX)
        if value is not None:
            row[key] = value
    for key in _LB_ROW_INT:
        value = raw.get(key)
        if isinstance(value, int) and not isinstance(value, bool):
            row[key] = value
    score = raw.get("match_score")
    if isinstance(score, (int, float)) and not isinstance(score, bool):
        row["match_score"] = float(score)
    for key, cap in (("secondary_types", 8), ("navidrome_album_ids", _LB_NOTIFY_IDS_MAX)):
        values = raw.get(key)
        if isinstance(values, list):
            row[key] = [v for v in (_as_str(x, 128) for x in values[:cap]) if v]
    # A row with no rgid can't be matched to anything a client holds.
    return row if row.get("rgid") else None


def _lb_fill_frame(payload: dict) -> Optional[dict]:
    """Rebuild a fill push into the `fill` frame, field by field and bounded."""
    kind = _as_str(payload.get("kind"), 16)
    if kind not in _LB_FILL_KINDS:
        return None
    frame: dict = {"t": "fill"}
    for key in _LB_FILL_STR:
        value = _as_str(payload.get(key), _LB_NOTIFY_STR_MAX)
        if value:
            frame[key] = value
    for key in _LB_FILL_STR_KEEP_EMPTY:
        value = _as_str(payload.get(key), _LB_NOTIFY_STR_MAX)
        if value is not None:
            frame[key] = value
    for key in _LB_FILL_INT:
        value = payload.get(key)
        if isinstance(value, (int, float)) and not isinstance(value, bool):
            frame[key] = int(value)
    for key in _LB_FILL_FLOAT:
        value = payload.get(key)
        if isinstance(value, (int, float)) and not isinstance(value, bool):
            frame[key] = float(value)
    for key in _LB_FILL_BOOL:
        if key in payload:
            frame[key] = bool(payload.get(key))
    ids = payload.get("ndAlbumIds")
    if isinstance(ids, list):
        clean = [v for v in (_as_str(i, 128) for i in ids[:_LB_NOTIFY_IDS_MAX]) if v]
        if clean:
            frame["ndAlbumIds"] = clean
    if not frame.get("key"):
        return None
    return frame


def _lb_index_progress(raw: Any) -> Optional[dict]:
    """`{unindexed, total, failed?, current}` or None. `unindexed` and `total` are
    ints from 0 to `_LB_PROGRESS_COUNT_MAX` (not a bool); `current` is a str cut at
    `_LB_PROGRESS_CURRENT_MAX` characters, and a missing or null one reads as
    "". Anything else, or a field missing, makes the whole progress malformed:
    None, so the hint carries none. Unknown keys are dropped: this is a shape
    filter for what reaches welcome, the frame and state.json.

    `failed` (B-332, lb-bot 1ce8641) is optional: the artists with no index row
    whose last lookup failed, which `unindexed` leaves out, so `unindexed: 0`
    with `failed > 0` is "couldn't look up N", not "done". Absent is an older
    lb-bot; a malformed one is dropped alone, since the bar's own fields stand."""
    if not isinstance(raw, dict):
        return None
    out: dict = {}
    for key in ("unindexed", "total"):
        value = raw.get(key)
        if (not isinstance(value, int) or isinstance(value, bool)
                or not 0 <= value <= _LB_PROGRESS_COUNT_MAX):
            return None
        out[key] = value
    failed = raw.get("failed")
    if (isinstance(failed, int) and not isinstance(failed, bool)
            and 0 <= failed <= _LB_PROGRESS_COUNT_MAX):
        out["failed"] = failed
    current = raw.get("current")
    if current is None:
        current = ""
    if not isinstance(current, str):
        return None
    out["current"] = current[:_LB_PROGRESS_CURRENT_MAX]
    return out


def _lb_index_hint(raw: Any) -> Optional[dict]:
    """`{seq, epoch, progress?}` or None. Used on the inbound body AND on
    state.json's copy, so a hand-edited or older file cannot put a malformed hint
    into `welcome`.

    `progress` (Worbus P1) is kept only when it is well formed
    (`_lb_index_progress`); a malformed one is dropped and the rest of the hint
    stands, never a 400, because the head it rides with is still true. The hint
    is what the LAST push said: a push without `progress` leaves none, which is
    how lb-bot ends the bar (and what an older lb-bot always sends)."""
    if not isinstance(raw, dict):
        return None
    seq, epoch = raw.get("seq"), raw.get("epoch")
    if not isinstance(seq, int) or isinstance(seq, bool) or seq < 0:
        return None
    if not isinstance(epoch, str) or not epoch or len(epoch) > _LB_INDEX_EPOCH_MAX:
        return None
    hint: dict = {"seq": seq, "epoch": epoch}
    progress = _lb_index_progress(raw.get("progress"))
    if progress is not None:
        hint["progress"] = progress
    return hint


async def _handle_lb_index(protocol: Any, raw_path: str, headers: Any,
                           method: str) -> Optional[tuple]:
    """lb-bot's index head moved: remember it and tell every client to pull.

    The frame carries no rows — a client pulls `/lb/index/changes` from its own
    cursor, so a push it missed costs nothing but latency. It does carry the
    build's `progress` when the push did (Worbus P1), and a push that only moved
    `progress`, with the head unchanged, is stored and broadcast like any other:
    that is how the Home bar moves between head changes; it invalidates nothing.
    Deliberately does NOT touch `LB_LIBRARY_ROUTES`: the caches a moved head
    drops are LB_INDEX_INVALIDATES (the discography read, the clients' fallback
    path when they have no mirror, and the override map).
    """
    path, _, _query = raw_path.partition("?")
    if (path.rstrip("/") or "/") != LB_INDEX_PATH:
        return None
    if method != "POST":
        return _http_json(405, {"error": "method not allowed"})

    auth = (headers.get("Authorization") or "") if headers is not None else ""
    supplied = auth[7:] if auth.startswith("Bearer ") else ""
    if not TOKEN or not hmac.compare_digest(supplied.encode(), TOKEN.encode()):
        return _http_json(401, {"error": "unauthorized"})
    LB.mark_alive()

    raw = await _read_body(protocol, headers)
    if raw is None:
        return _http_json(400, {"error": "request body too large or unreadable"})
    try:
        payload = json.loads(raw or b"{}")
    except Exception:  # noqa: BLE001
        return _http_json(400, {"error": "malformed JSON body"})
    hint = _lb_index_hint(payload)
    if hint is None:
        return _http_json(400, {"error": "index push needs an integer seq >= 0 and a "
                                         f"non-empty epoch of at most {_LB_INDEX_EPOCH_MAX} chars"})

    # Only a head that moved makes a cached read stale: a progress-only push
    # (same seq and epoch, every few seconds during a build) drops nothing.
    held = HUB_INSTANCE.lb_index if HUB_INSTANCE is not None else None
    if held is None or (held.get("seq"), held.get("epoch")) != (hint["seq"], hint["epoch"]):
        LB.invalidate(LB_INDEX_INVALIDATES)
    if HUB_INSTANCE is not None:
        HUB_INSTANCE.set_lb_index(hint)
        await HUB_INSTANCE._broadcast({"t": "index", **hint})  # noqa: SLF001 — same module
    dlog("LB index ->", hint)
    return _http_json(200, {"ok": True})


async def _handle_lb_fill(protocol: Any, raw_path: str, headers: Any,
                          method: str) -> Optional[tuple]:
    """Fan a fill's progress or state change out to every connected client.

    Deliberately does NOT touch `LB_LIBRARY_ROUTES`: nothing in the library
    moved. The one cache it invalidates is the ranked source list, and only
    when the fill ended.
    """
    path, _, _query = raw_path.partition("?")
    if (path.rstrip("/") or "/") != LB_FILL_PATH:
        return None
    if method != "POST":
        return _http_json(405, {"error": "method not allowed"})

    auth = (headers.get("Authorization") or "") if headers is not None else ""
    supplied = auth[7:] if auth.startswith("Bearer ") else ""
    if not TOKEN or not hmac.compare_digest(supplied.encode(), TOKEN.encode()):
        return _http_json(401, {"error": "unauthorized"})
    LB.mark_alive()

    raw = await _read_body(protocol, headers)
    if raw is None:
        return _http_json(400, {"error": "request body too large or unreadable"})
    try:
        payload = json.loads(raw or b"{}")
    except Exception:  # noqa: BLE001
        return _http_json(400, {"error": "malformed JSON body"})
    if not isinstance(payload, dict):
        return _http_json(400, {"error": "malformed JSON body"})
    frame = _lb_fill_frame(payload)
    if frame is None:
        return _http_json(400, {"error": "fill needs a known kind and a key"})

    if frame.get("kind") == "album" and frame.get("state") in _LB_FILL_TERMINAL:
        LB.invalidate({("GET", "/lb/album/sources")})
    if (frame.get("state") in _LB_FILL_SETTLED + _LB_FILL_BEGINS
            or frame.get("status") in _LB_FILL_SETTLED):
        LB.invalidate(LB_ATTENTION_ROUTES)
    if HUB_INSTANCE is not None:
        # Fills are admin actions, and a fill row names peers (design §6.3, R8):
        # admins' sockets only. Everyone hears an album land from `library`.
        await HUB_INSTANCE._broadcast_admins(frame)  # noqa: SLF001 — same module
    dlog("LB fill ->", frame)
    return _http_json(200, {"ok": True})


async def _handle_hub_auth(protocol: Any, raw_path: str, headers: Any,
                           method: str) -> Optional[tuple]:
    """GET /hub/info, POST /hub/signin and POST /hub/signout (PROTOCOL §3, design
    §6.1, §6.2)."""
    path = (raw_path.partition("?")[0].rstrip("/") or "/")
    if path not in (SIGNIN_PATH, SIGNOUT_PATH, INFO_PATH):
        return None
    hub = HUB_INSTANCE
    if path == INFO_PATH:
        # Open on purpose: a client that holds no credential asks which server this
        # is before it sends one. Whatever Authorization header came with it is not
        # read, so the bytes are the same for every caller. It reads no state.
        if method != "GET":
            return _http_json(405, {"error": "method not allowed"})
        if hub is None:
            return _http_json(503, {"error": "hub starting"})
        peer = getattr(protocol, "remote_address", None)
        dlog(f"hub/info from {str(peer[0]) if isinstance(peer, (tuple, list)) and peer else '?'}")
        return _http_json(200, hub.info_body())
    if method != "POST":
        return _http_json(405, {"error": "method not allowed"})
    if hub is None:
        return _http_json(503, {"code": "navidrome_unreachable", "error": "hub starting"})
    if path == SIGNOUT_PATH:
        status, payload = await hub.signout(headers)
        return _http_json(status, payload)
    raw = await _read_body(protocol, headers)
    try:
        body = json.loads(raw) if raw else None
    except Exception:  # noqa: BLE001 — not JSON
        body = None
    peer = getattr(protocol, "remote_address", None)
    remote = str(peer[0]) if isinstance(peer, (tuple, list)) and peer else "?"
    status, payload = await hub.signin(remote, body)
    return _http_json(status, payload)


async def _handle_lb_notify(protocol: Any, raw_path: str, headers: Any,
                            method: str) -> Optional[tuple]:
    """Fan an lb-bot library change out to every connected client.

    Same bearer as everything else, so a device token is enough to send one. That
    is deliberate and harmless: the frame carries no authority — it only tells
    clients to re-read data they can already read — and the alternative is a
    second shared secret for a notification.
    """
    path, _, _query = raw_path.partition("?")
    if (path.rstrip("/") or "/") != LB_NOTIFY_PATH:
        return None
    if method != "POST":
        return _http_json(405, {"error": "method not allowed"})

    auth = (headers.get("Authorization") or "") if headers is not None else ""
    supplied = auth[7:] if auth.startswith("Bearer ") else ""
    if not TOKEN or not hmac.compare_digest(supplied.encode(), TOKEN.encode()):
        return _http_json(401, {"error": "unauthorized"})
    LB.mark_alive()

    raw = await _read_body(protocol, headers)
    if raw is None:
        return _http_json(413, {"error": "request body too large"})
    try:
        payload = json.loads(raw or b"{}")
    except Exception:  # noqa: BLE001
        return _http_json(400, {"error": "malformed JSON body"})
    if not isinstance(payload, dict):
        return _http_json(400, {"error": "malformed JSON body"})

    # Rebuilt field by field rather than relayed: this goes straight out to every
    # client, so it carries only what the wire format promises, bounded in size.
    frame = {"t": "library", "event": "albumPlaced"}
    for key in ("event", "release_mbid", "rgid", "artist", "album", "nd_artist_id"):
        value = _as_str(payload.get(key), _LB_NOTIFY_STR_MAX)
        if value:
            frame[_LB_NOTIFY_RENAME.get(key, key)] = value
    ids = payload.get("nd_album_ids")
    if isinstance(ids, list):
        clean = [v for v in (_as_str(i, 128) for i in ids[:_LB_NOTIFY_IDS_MAX]) if v]
        if clean:
            frame["ndAlbumIds"] = clean
    row = _lb_notify_row(payload.get("row"))
    if row:
        frame["row"] = row

    # BEFORE the broadcast. Every client answers this frame by re-reading, and a
    # re-read served from a cache filled a minute ago is the old "missing" answer —
    # which is exactly what made a landed album take a minute longer to show than
    # the frame announcing it.
    LB.invalidate(LB_LIBRARY_ROUTES | LB_ATTENTION_ROUTES)

    if HUB_INSTANCE is not None:
        await HUB_INSTANCE._broadcast(frame)  # noqa: SLF001 — same module
    dlog("LB notify ->", frame)
    return _http_json(200, {"ok": True})


class Act:
    """One `act` frame on its way through the hub: who sent it, on which socket,
    and what its `ack` will say (PROTOCOL §5.4).

    The socket is kept because a `cid` belongs to a connection. An act that waited
    behind a transfer can outlive the connection it came in on, and by then its
    sender may be counting `cid`s from the start again on a new one.
    """
    __slots__ = ("dev", "ws", "msg", "cid", "ok", "code", "message", "acked", "committed")

    def __init__(self, dev: "Device", msg: dict) -> None:
        self.dev = dev
        self.ws = dev.ws
        self.msg = msg
        cid = msg.get("cid")
        self.cid: Optional[str] = cid[:CID_MAX] if isinstance(cid, str) and cid else None
        self.ok = True
        self.code: Optional[str] = None
        self.message: Optional[str] = None
        self.acked = False
        self.committed = False      # a transfer: the handoff was made

    @property
    def action(self) -> Optional[str]:
        # None for anything that is not a string: it is looked up in sets, and an
        # unhashable `action` must end as an acked `bad_action`, not as a raise in
        # the read loop that leaves a `cid` unanswered.
        a = self.msg.get("action")
        return a if isinstance(a, str) else None

    @property
    def stale(self) -> bool:
        """Its sender's connection is gone (dropped, or replaced by a newer one)."""
        return self.dev.ws is not self.ws

    def fail(self, code: str, message: str, ok: bool = False) -> None:
        self.ok, self.code, self.message = ok, code, message


# --------------------------------------------------------------------------- #
# Hub
# --------------------------------------------------------------------------- #
def _space_key(user: Any) -> str:
    """The key a user's space is filed under: Navidrome's `username`, compared
    without regard to case (design §6.1). '' for anything that is not a name."""
    return user.strip().lower() if isinstance(user, str) else ""


# The longest percent-encoded key used as a side-file stem (ruling R14). Past it the
# stem is `sha256-<hex>`: `quote` makes a non-ASCII character 6 bytes, so a 50-letter
# Cyrillic name would pass the 255-byte file-name limit with `.history.tmp`.
SIDE_STEM_MAX = 120


def _space_side_stem(key: str) -> str:
    """The file-name stem of a user's station side files: the percent-encoded key
    (a name with `/` or one that is `..` stays a plain file name; letters, digits
    and `_.-` are unchanged) when it is at most SIDE_STEM_MAX bytes, else
    `sha256-<hex of the key>`. Both are deterministic, so a restart finds them."""
    stem = urllib.parse.quote(key, safe="")
    if len(stem.encode("ascii")) <= SIDE_STEM_MAX:
        return stem
    return "sha256-" + hashlib.sha256(key.encode("utf-8")).hexdigest()


def _archive_side_base(archive_key: str) -> str:
    """Where an archived space's station side files live (R37):
    `<HUB_STATE>.archive/<stem of the archive key>` plus today's suffixes."""
    return os.path.join(STATE_PATH + ARCHIVE_DIR_SUFFIX, _space_side_stem(archive_key))


def _space_side_base(key: str) -> str:
    """Where a non-primary user's station side files live: `<HUB_STATE>.users/<stem>`
    plus today's suffixes (`.history`, `.stations`); see `_space_side_stem`."""
    return os.path.join(STATE_PATH + USERS_DIR_SUFFIX, _space_side_stem(key))


class UserSpace:
    """One Navidrome user's part of the hub (Worbus P2, design §6.3): their session
    and its active slot, their devices and sockets, saved queues and tombstones,
    mixes, stations and play history, sleep timer, and the per-session machinery
    that drives them (held acts and their drain task, the intent timers,
    `_ended_judged`, the sleep timer's sender, the play-queue mirror worker).

    Everything a frame, an act or a station touches for a user is read through the
    space it belongs to; nothing here reaches another user's space. What is the
    whole hub's (lb-bot's index hint, the state file and its backup, the command
    echo's counter, the station caches and probe, the moods) is on `self.hub`.

    The primary user's space (HUB_ND_USER) is persisted in state.json's top-level
    keys and today's station side files, so a rollback finds it as it left it;
    every other space is under `users` (Hub._state_payload).
    """

    def __init__(self, hub: "Hub", key: str, primary: bool,
                 load_side_files: bool = True) -> None:
        self.hub = hub
        self.key = key
        self.primary = primary
        # Navidrome's own id for the account this space belongs to (R38), learned at
        # the first refresh that lists the name; None until then. A refresh that
        # lists the name under another id means the account was deleted and
        # re-created: this space is archived, never handed to the new account.
        self.navidrome_id: Optional[str] = None
        self.session = Session()
        # Devices already logged for an invalid published play order (W1).
        self._bad_order_logged: set[str] = set()
        # device id -> (signature of its last bad publish, the order it was sent).
        self._bad_order_last: dict[str, tuple] = {}
        self.devices: dict[str, Device] = {}
        # Rolling saved-queue history (Continue Listening), authoritative for this user.
        # Keyed by record id; capped at SAVED_QUEUES_MAX, oldest by updatedAt evicted.
        self.saved_queues: dict[str, dict] = {}
        # Deletions remembered as {id: deletedAt} so a client that still holds the row
        # locally can't resurrect it via syncSavedQueues. Capped + persisted.
        self.deleted_saved_queues: dict[str, int] = {}
        # "Mixed for You" — recipes, not results. Keyed by id, capped at MIXES_MAX.
        #
        # NO TOMBSTONES, deliberately, and the asymmetry with saved_queues above is
        # worth stating rather than leaving to be discovered. A saved queue is
        # published concurrently by several devices — every receiver stamps the one
        # it is playing — so a delete races a re-publish and needs a tombstone to
        # win. A mix is only ever written by the user, on one device, through an
        # explicit act; nothing republishes it, so there is no race to arbitrate and
        # union-merge has nothing to merge.
        self.mixes: dict[str, dict] = {}
        self._last_sq_progress_at = 0.0  # throttle the current record's cursor writes
        self._last_position_save_at = 0.0  # throttle position-only state persistence
        self._last_progress_sent = 0.0
        self._play_intent_at = 0.0  # monotonic time of the last user play/pause intent
        self._position_intent_at = 0.0  # monotonic time of the last seek/jump/skip intent
        self._pre_intent_position = 0  # position_ms just BEFORE that seek/jump/skip
        self._index_intent_at = 0.0  # monotonic time of the last skip/jump to ANOTHER index
        self._pre_intent_index = 0  # the index that skip/jump left
        self._mirror_task: Optional[asyncio.Task] = None  # single mirror worker
        self._mirror_pending = False  # a newer snapshot is waiting to be written
        self._mirror_latest: tuple = ([], None, 0)  # (ids, current, position_ms)
        # Transfers, and every act held behind one, in arrival order. One task
        # drains it (`_drain_held`), so transfers cannot interleave; it exists
        # exactly while the space is holding acts, and is created by the transfer
        # that starts the hold. See `_on_act`.
        self._held: Any = deque()
        self._drain_task: Optional[asyncio.Task] = None
        # The sleep timer, if one is set, and the pending callback for its end.
        self._sleep: Optional[SleepTimer] = None
        self._sleep_handle: Any = None
        # Who its pause comes from: an `act` needs a sender, and this one has no
        # socket, so it is never stale, never acked and never sent an `error`.
        self._sleep_dev = Device(id="sleep-timer", name="sleep timer")
        # This user's stations and play history (PROTOCOL §18), in their own side
        # files; the caches and the probe they are computed with are the hub's.
        self.stations = StationEngine(
            self, hub.station_shared,
            side_base=STATE_PATH if primary else _space_side_base(key),
            load=load_side_files)
        # The queue position an `ended` report was last judged at, so a receiver
        # repeating the flag does not count one play-through twice.
        self._ended_judged: Optional[tuple] = None

    # ----- what the space borrows from the hub ------------------------------ #
    # StationEngine reaches its owner through these five names (`session`, `_save`,
    # `_spawn`, `_broadcast`, `_broadcast_session`) and `moods`; the space is that
    # owner, so the engine reads this user's session and speaks to this user's sockets.
    @property
    def moods(self) -> "MoodService":
        return self.hub.moods

    @property
    def sockets(self) -> list:
        """The live sockets bound to this space: one per online device."""
        return [d.ws for d in self.devices.values() if d.online and d.ws is not None]

    def _save(self, blocking_backup: bool = False) -> None:
        self.hub._save(blocking_backup)  # noqa: SLF001 — same module

    def _spawn(self, coro: Any) -> None:
        self.hub._spawn(coro)  # noqa: SLF001 — same module

    # ----- persistence of one space (see Hub._apply_state / _state_payload) - #
    def state_dict(self) -> dict:
        """This space's part of state.json: exactly the keys a P1 state file has at
        its top level, minus the hub's own (`lbIndex`)."""
        timer = self._sleep
        return {
            "session": self.session.snapshot(),
            # The sleep timer's wall-clock end (ms), with what a restart needs to
            # show it again; all null when none is set. See `apply_state`.
            "sleepTimerEndsAt": timer.ends_at if timer else None,
            "sleepTimerMinutes": timer.minutes if timer else None,
            "sleepTimerSetBy": timer.set_by if timer else None,
            "savedQueues": self._saved_queues_list(),
            "deletedSavedQueues": self.deleted_saved_queues,
            "mixes": self._mixes_list(),
            "devices": [
                {"id": d.id, "name": d.name, "platform": d.platform, "kind": d.kind,
                 "caps": d.caps, "volume": d.volume, "lastSeen": d.last_seen}
                for d in self.devices.values()
            ],
            # R38: Navidrome's id for this account (a P1 hub ignores the key).
            "navidromeId": self.navidrome_id,
        }

    def apply_state(self, data: dict, where: str = "state") -> None:
        """Apply a parsed state file, each section guarded on its own.

        One `try` around the lot meant `"mixes": null`, or a single device row with
        no `id`, aborted everything after it — and the hub then ran, and saved, with
        only what had been applied so far. That turned one bad value into the loss
        of every section behind it. A section that cannot be read is now logged and
        skipped; the others load.

        `data` is one space's keys: state.json's top level for the primary user
        (a file from before user spaces is nothing else, so it migrates whole), or
        one `users.<key>` entry. `lbIndex`, `deviceAuth` and `users` are the hub's
        (Hub._apply_state).
        """
        def session() -> None:
            s = data.get("session", {})
            queue = s.get("queue", [])
            if not isinstance(queue, list):
                raise TypeError(f"queue is {type(queue).__name__}, not a list")
            self.session = Session(
                rev=s.get("rev", 0),
                active_device_id=None,  # nothing is live yet after a restart
                queue=queue,
                index=s.get("index", 0),
                order=s.get("order"),
                position_ms=s.get("positionMs", 0),
                is_playing=False,
                repeat=s.get("repeat", "none"),
                shuffle=s.get("shuffle", False),
                updated_at=s.get("updatedAt", 0),
                saved_queue_id=s.get("savedQueueId"),
                source_kind=s.get("sourceKind", "manual"),
                source_name=s.get("sourceName"),
                station_id=_as_str(s.get("stationId"), 64),
            )
            # An older state.json may hold shuffle on and no usable order.
            self.session.ensure_order()

        def saved_queues() -> None:
            # Saved-queue history (rolling, capped). Keyed by id for cheap upsert.
            # Re-sanitised on the way in so a state.json written by an older build (which
            # stored client values verbatim) can't keep breaking _save() forever.
            for rec in data.get("savedQueues", []):
                clean = self._sanitize_saved_queue(rec, SAVED_QUEUE_SONGS_HARD_MAX)
                if clean is not None:
                    self.saved_queues[clean["id"]] = clean

        def mixes() -> None:
            # Additive in exactly the way savedQueues is: there is no schema version
            # and no migration path in this file, only `data.get(key, default)`. So a
            # state.json from before mixes existed loads with zero of them, and an
            # older hub reading a newer file silently drops the key rather than
            # failing — which is the whole reason the collection can be added at all.
            for raw_mix in data.get("mixes", []):
                clean = self._sanitize_mix(raw_mix)
                if clean is not None:
                    self.mixes[clean["id"]] = clean

        def stations() -> None:
            # The stations live in <state>.stations (StationEngine). A state.json
            # written by the first station build carried them here; read those
            # once, when the side file brought none.
            if not self.stations.stations and data.get("stations"):
                self.stations.load_state(data.get("stations"))

        def tombstones() -> None:
            for rid, at in (data.get("deletedSavedQueues") or {}).items():
                try:
                    self.deleted_saved_queues[rid] = int(at)
                except (TypeError, ValueError):
                    continue

        def devices() -> None:
            for d in data.get("devices", []):
                try:  # per row: one bad device must not cost the whole registry
                    did = d["id"]
                    if not isinstance(did, str) or not did:
                        raise ValueError(f"id is {did!r}")
                    self.devices[did] = Device(
                        id=did, name=d.get("name", "Unknown"),
                        platform=d.get("platform", "unknown"),
                        caps=d.get("caps", ["controller"]),
                        kind=_as_kind(d.get("kind")),
                        # Never anything but an int 0..100, whatever the file holds:
                        # the row is relayed as it is and a client reads null as 100.
                        volume=_as_int(d.get("volume"), 100, 0, 100),
                        # _as_int: _prune_devices compares this on every sweep, long
                        # after this guard is gone.
                        last_seen=_as_int(d.get("lastSeen")),
                    )
                except Exception as e:  # noqa: BLE001
                    log(f"{where}: skipped an unreadable device row:", e)

        def sleep_timer() -> None:
            # Only a timer that is still running comes back. One whose end passed
            # while the hub was down is dropped and pauses nothing: firing it late
            # would stop whatever the user has started since.
            ends_at = data.get("sleepTimerEndsAt")
            if ends_at is None:
                return
            left = (int(ends_at) - time.time() * 1000) / 1000
            if left <= 0:
                log("sleep timer ran out while the hub was down: dropped")
                return
            minutes = _as_int(data.get("sleepTimerMinutes"),
                              int(left / SLEEP_MINUTE_S) + 1, 1, SLEEP_MINUTES_MAX)
            # Never longer than it was set for: a wall clock that was wrong when
            # the timer was set, or was stepped back since, must not stretch it.
            left = min(left, minutes * SLEEP_MINUTE_S)
            self._sleep = SleepTimer(
                minutes=minutes, set_by=_as_str(data.get("sleepTimerSetBy"), 128),
                ends_at=int((time.time() + left) * 1000),
                deadline=time.monotonic() + left)
            log(f"sleep timer restored: {left:.0f}s left of {minutes} min")

        def navidrome_id() -> None:
            nid = data.get("navidromeId")
            self.navidrome_id = nid if isinstance(nid, str) and nid else None

        for name, section in (("session", session), ("savedQueues", saved_queues),
                              ("mixes", mixes), ("stations", stations),
                              ("deletedSavedQueues", tombstones), ("devices", devices),
                              ("sleepTimer", sleep_timer), ("navidromeId", navidrome_id)):
            try:
                section()
            except Exception as e:  # noqa: BLE001
                log(f"{where}: skipped unreadable {name}:", e)
        # A queue bound to a station the file no longer holds continues as nothing.
        if self.session.station_id not in self.stations.stations:
            self.session.station_id = None
        try:
            self._prune_devices()
        except Exception as e:  # noqa: BLE001
            log(f"{where}: device pruning failed:", e)

    def _next_transfer_id(self) -> str:
        # One counter for the whole hub, so a transfer id names one handoff in the
        # log whichever user's it was.
        self.hub._transfer_seq += 1  # noqa: SLF001 — same module
        return f"t{self.hub._transfer_seq}"  # noqa: SLF001

    def _mark_play_intent(self) -> None:
        self._play_intent_at = time.monotonic()

    def _mark_position_intent(self) -> None:
        # A fresh seek/jump/skip makes the receiver's in-flight 1 Hz reports
        # (carrying the OLD position) untrustworthy for INTENT_GRACE seconds.
        # Capture the position we're leaving so a stale report — one still near
        # that old spot — can be told apart from real forward progress toward
        # the new target. MUST be called BEFORE overwriting session.position_ms.
        self._position_intent_at = time.monotonic()
        self._pre_intent_position = self.session.position_ms

    def _mark_index_intent(self, new_index: int) -> None:
        # The same guard for `index`, which had none: a 1 Hz tick sampled before a
        # skip names the index just left and used to move the session back to it
        # (three `session` frames for one `next`). Armed only when the index really
        # changes: a jump to the current index leaves nothing to tell apart, and
        # arming it would ignore a true report. MUST be called BEFORE overwriting
        # session.index.
        if new_index != self.session.index:
            self._index_intent_at = time.monotonic()
            self._pre_intent_index = self.session.index
            # A skip, a play-through, or neither, for the track being left (§18.3).
            self._judge_departure(self.session.index, new_index, self.session.position_ms)

    def _next_in_order(self, index: int) -> Optional[int]:
        """The index play order takes after `index` (None: the queue ends there)."""
        order = self._play_order()
        try:
            pos = order.index(index)
        except ValueError:
            return None
        if pos + 1 < len(order):
            return order[pos + 1]
        return order[0] if self.session.repeat == "all" and order else None

    def _judge_departure(self, left: int, new: Optional[int], pos_ms: int, *,
                         ended: bool = False, steer: bool = True,
                         playing: Optional[bool] = None,
                         cause: Optional[str] = None) -> None:
        """Judge the track at `left`, which playback is leaving (PROTOCOL §18.3).

        `pos_ms` is where it was left: for a report, the position of the report
        BEFORE the one that moves the index, which already carries the new
        track's position. Played through: `ended`, 85 %, or under 15 s to go
        (that last only past half the track, so a short track skipped at once is
        not "played"). Skipped: a step forward in play order before min(30 s,
        40 %). Anything else is neither: a backward or non-adjacent move at a
        position that is not a play-through. `steer=False` (a setQueue or clear)
        feeds the play history only, so a new queue is never a skip.

        Only a session that was PLAYING on an active device is judged (`playing`:
        the play state before the report being read). A `next` pressed on a paused
        or restored session carries a position nobody is listening at, and read as
        a skip it cooled an artist the user never heard.

        `cause` is the moving report's `moveCause` (PROTOCOL §5.3), already read by
        `_move_cause`: a skip is the user's act, so a move the player made itself
        (`end`, `error`) is never one (B-316: an unplayable file left at 0:00 cooled
        its artist). None (an act, an older device, a value not known here) is
        judged by position alone, as before.
        """
        s = self.session
        if not 0 <= left < len(s.queue) or not isinstance(s.queue[left], dict):
            return
        if s.active_device_id is None or not (s.is_playing if playing is None else playing):
            return
        if not ended:
            self._ended_judged = None
        track = s.queue[left]
        dur = _as_int(track.get("durationMs"), 0, 0)
        pos = max(0, _as_int(pos_ms, 0))
        played = ended or (dur > 0 and (
            pos >= STATION_PLAYED_FRACTION * dur
            or (dur - pos < STATION_PLAYED_TAIL_MS and pos >= 0.5 * dur)))
        skip_below = min(STATION_SKIP_MS, STATION_SKIP_FRACTION * dur) if dur else STATION_SKIP_MS
        skipped = (not played and cause in (None, "user") and new is not None
                   and new == self._next_in_order(left) and pos < skip_below)
        is_play = played or pos >= STATION_PLAY_MS or (
            dur > 0 and pos >= STATION_PLAY_FRACTION * dur)
        verdict = "played" if played else "skip" if skipped else None
        dlog(f"STATION judged index {left} -> {new}: {verdict or 'neither'} "
             f"at {pos}/{dur} ms{' (ended)' if ended else ''}"
             f"{'' if steer else ' (history only)'}"
             f"{f' (cause {cause})' if cause else ''}")
        try:
            self.stations.departure(track, verdict, is_play, steer,
                                    occurrence=f"{s.saved_queue_id}:{left}")
        except Exception as e:  # noqa: BLE001 — steering must never break playback
            log("station departure failed:", e)

    # ----- the command echo (PROTOCOL §5.2-5.3) ---------------------------- #
    def _echo_expect(self, dev: Optional[Device], seq: Optional[int] = None) -> Optional[int]:
        """Raise `dev`'s need to a stamped directive's number and return that number.

        Called by `_do` as it sends, and ahead of the send where a device becomes
        active for a load that is still to be written (a transfer target): from
        that instant its reports describe a player that has not loaded yet,
        whatever they say. Passing the number back in is a no-op, so the later
        `_do` records nothing twice. None for a device without the cap.
        """
        if dev is None or ECHO_CAP not in (dev.caps or []):
            return None
        if seq is None:
            # The hub's one counter (PROTOCOL §5.2), whichever user's device.
            self.hub._do_seq += 1  # noqa: SLF001 — same module
            seq = self.hub._do_seq  # noqa: SLF001
        if seq > dev.echo_need:
            dev.echo_need = seq
            # Past the backstop the clock is spent: the device stays on the old rule
            # until `applied` reaches `need`, so there is nothing left to time.
            if not dev.echo_backstop:
                dev.echo_sent.append((seq, time.monotonic()))
                if len(dev.echo_sent) == 1:
                    self._echo_arm(dev)
        return seq

    def _echo_confirm(self, dev: Device, applied: int) -> None:
        """A report from `dev` named `applied`: everything up to it is confirmed."""
        self._echo_settle(dev, applied)
        if applied >= dev.echo_need:
            dev.echo_sent.clear()
            self._echo_arm(dev)
            if dev.echo_backstop:
                dev.echo_backstop = False
                log(f"echo: {dev.name} ({dev.id[:8]}) caught up at do seq {applied}")

    def _echo_settle(self, dev: Device, seq: Optional[int]) -> None:
        """Stop the backstop clock for every directive up to `seq`.

        Does not touch `need`: a report still has to name the number to be believed.
        Besides a report, one thing settles a directive: the hub giving up on a
        transfer's load. The receiver sends no echoing report after that one
        (PROTOCOL §5.3, duty 4), so nothing else would ever stop its clock.
        """
        sent = dev.echo_sent
        if seq is None or not sent or sent[0][0] > seq:
            return
        while sent and sent[0][0] <= seq:
            sent.popleft()
        self._echo_arm(dev)

    def _echo_arm(self, dev: Device) -> None:
        """(Re)start the backstop clock from the oldest unconfirmed directive.

        From the OLDEST, so a receiver that never settles cannot keep itself
        distrusted by being sent more directives: three pauses five seconds apart
        still end the wait twelve seconds after the first.
        """
        if dev.echo_timer is not None:
            dev.echo_timer.cancel()
            dev.echo_timer = None
        if dev.echo_backstop or not dev.echo_sent:
            return
        seq, sent_at = dev.echo_sent[0]
        delay = max(0.0, sent_at + ECHO_BACKSTOP - time.monotonic())
        dev.echo_timer = asyncio.get_running_loop().call_later(
            delay, self._echo_backstop_fire, dev, seq)

    def _echo_backstop_fire(self, dev: Device, seq: int) -> None:
        dev.echo_timer = None
        if dev.echo_backstop or not dev.echo_sent or dev.echo_sent[0][0] != seq:
            self._echo_arm(dev)  # that directive was confirmed meanwhile
            return
        dev.echo_sent.clear()
        if dev.id != self.session.active_device_id:
            # It lost the slot with a directive unconfirmed. Its reports are not
            # mirrored, so there is nothing to misjudge and nothing to count. Should
            # it take the slot back without having caught up, the first report
            # dropped for it starts this clock again (see _on_report).
            return
        dev.echo_backstop = True
        self.hub._echo_backstops += 1  # noqa: SLF001 — same module
        log(f"echo backstop: {dev.name} ({dev.id[:8]}) has not confirmed do seq {seq} "
            f"after {ECHO_BACKSTOP:.0f}s (need {dev.echo_need}); its reports go by the "
            f"{INTENT_GRACE:.0f}s rule until it catches up")

    def _echo_reset(self, dev: Device) -> None:
        """Forget what `dev` was sent. The one reset point is its `welcome`."""
        dev.echo_need = 0
        dev.echo_sent.clear()
        dev.echo_backstop = False
        if dev.echo_timer is not None:
            dev.echo_timer.cancel()
            dev.echo_timer = None

    # ----- the sleep timer (PROTOCOL §5.1) --------------------------------- #
    def _session_snapshot(self) -> dict:
        """The session as a client is sent it: what is stored, plus the sleep
        timer with the time it has left at this instant.

        Computed per frame because nothing is broadcast while the timer counts
        down: a client counts from the arrival of the last frame, on its own
        clock, and a device that connects mid-way gets the right remainder in its
        `welcome`.
        """
        snap = self.session.snapshot()
        t = self._sleep
        snap["sleepTimer"] = None if t is None else {
            "remainingMs": t.remaining_ms(), "minutes": t.minutes, "setBy": t.set_by}
        return snap

    def _sleep_set(self, timer: Optional[SleepTimer]) -> None:
        """Make `timer` the sleep timer (None = none) and aim the clock at it."""
        self._sleep = timer
        self._sleep_arm()

    def _sleep_arm(self) -> None:
        if self._sleep_handle is not None:
            self._sleep_handle.cancel()
            self._sleep_handle = None
        timer = self._sleep
        if timer is None:
            return
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            return  # no loop: a Hub built outside one (a test reading a state file)
        self._sleep_handle = loop.call_later(
            max(0.0, timer.deadline - time.monotonic()),
            lambda: self._spawn(self._sleep_expire(timer)))

    async def _sleep_expire(self, timer: SleepTimer) -> None:
        """The timer ran out: what is playing is paused, and the timer is gone.

        The pause IS a `pause` act, sent through `_on_act` like one from a
        controller, so it gets everything a controller's pause gets. Above all
        the hold during a transfer: applied in the middle of one it would go to
        the device being abandoned and be overwritten by the commit, and the new
        device would start playing after the timer had run out. Held, it is
        folded into the load or run right behind it.

        With nothing playing there is nothing to pause, so no directive is sent
        and only the timer's end is announced. Except while a transfer is under
        way: what will be playing after it is not decided yet (a `play` may be
        waiting in the same queue), so the pause is queued behind whatever
        arrived first, and paused is how the session comes out.

        The timer is cleared before the pause, so the `session` frame the pause
        broadcasts (or the commit that folded it) is also the one that says the
        timer is gone: one frame, not a paused session that still shows a timer
        with no time left.
        """
        if self._sleep is not timer:
            return  # replaced or cleared between the clock firing and this task
        self._sleep_handle = None
        self._sleep = None
        s = self.session
        who = self._dev(timer.set_by)
        note = f"sleep timer ({timer.minutes} min, set by {who.name if who else timer.set_by})"
        if s.is_playing or self._drain_task is not None:
            log(f"{note} ran out: pausing")
            await self._on_act(self._sleep_dev, {"t": "act", "action": "pause"})
        else:
            log(f"{note} ran out with nothing playing")
            s.bump()
            await self._broadcast_session()

    def _prune_devices(self) -> None:
        """Drop known devices not seen within DEVICE_TTL_DAYS (0 = keep forever).

        Runs on load and on a periodic sweep: the registry accretes a row per device
        that ever connected, so without this a long-lived hub grows a stale picker
        list — most visibly a `cast-<id>` for every speaker the bridging client has
        ever been on the same network as. Never drops an online or active device.
        """
        if DEVICE_TTL_DAYS <= 0:
            return 0
        cutoff = int(time.time() * 1000) - int(DEVICE_TTL_DAYS * 86_400_000)
        stale = [d.id for d in self.devices.values()
                 if d.id != self.session.active_device_id
                 and not d.online and d.last_seen < cutoff]
        for did in stale:
            del self.devices[did]
        if stale:
            log(f"pruned {len(stale)} device(s) not seen in {DEVICE_TTL_DAYS}d")
        return len(stale)

    # ----- send helpers ---------------------------------------------------- #
    async def _send(self, dev: Optional[Device], obj: dict) -> None:
        if dev and dev.ws is not None:
            try:
                await dev.ws.send(json.dumps(obj))
            except Exception:  # noqa: BLE001 — drop; close handler will clean up
                pass

    async def _send_required(self, dev: Optional[Device], obj: dict) -> bool:
        """Send a frame whose delivery the caller's correctness depends on.

        `_send` is right for fan-out — one dead observer must not fail a broadcast —
        but a transfer's do:release / do:load are half of a two-phase handoff. Swallowing
        a send error there means the phase can only end by timing out: the hub sits the
        full RELEASE_TIMEOUT or LOAD_TIMEOUT waiting for an answer to a frame that never
        left the process, and logs it as if the receiver were merely slow.
        """
        if dev is None or dev.ws is None:
            log(f"required send '{obj.get('cmd') or obj.get('t')}' dropped: "
                f"{dev.name if dev else '?'} has no socket")
            return False
        try:
            await dev.ws.send(json.dumps(obj))
            return True
        except Exception as e:  # noqa: BLE001
            log(f"required send '{obj.get('cmd') or obj.get('t')}' to {dev.name} failed: {e}")
            return False

    @staticmethod
    def _ack_matches(dev: Device, msg: dict, expected: Optional[str], kind: str) -> bool:
        """Does this transfer acknowledgement belong to the phase we're waiting on?

        A receiver advertising `transferAckV2` must echo the directive's `transferId`,
        and an ack that doesn't match is discarded — that is the whole point of the cap.
        Everyone else is exempt and correlated by device as before: an older client
        never learned to echo anything, and holding it to a rule it can't know about
        would fail every transfer it wins.
        """
        if "transferAckV2" not in (dev.caps or []):
            return True
        got = msg.get("transferId")
        if got == expected:
            return True
        dlog(f"{kind.upper()} from {dev.name}/{dev.id[:8]} IGNORED — "
             f"transferId {got!r}, awaiting {expected!r}")
        return False

    async def _do(self, dev: Optional[Device], cmd: str, required: bool = False,
                  seq: Optional[int] = None, **fields: Any) -> bool:
        """Send one directive. EVERY `do` frame the hub writes is built here.

        That is what makes the echo sound: a directive that changes what a report
        says (ECHO_CMDS) carries a `seq` when its receiver has the cap, and the
        device's need is raised in the same breath, before the frame is written.
        A site that built its own frame would send an unnumbered pause the hub then
        could not tell a stale report from (tools/test_cmd_echo.py greps for one).

        `seq` is a number `_echo_expect` already handed out for this directive.
        `required` is `_send_required`: the caller's next step depends on delivery.
        """
        frame = {"t": "do", "cmd": cmd, **fields}
        if cmd in PLAY_ORDER_CMDS and dev is not None and PLAY_ORDER_CAP in (dev.caps or []):
            # The order rides in the frame with the queue it indexes, so it cannot
            # outlive that queue on the device (design §1).
            frame["shuffle"] = self.session.shuffle
            frame["order"] = self._wire_order()
        if cmd in ECHO_CMDS and dev is not None and dev.ws is not None:
            stamped = self._echo_expect(dev, seq)
            if stamped is not None:
                frame["seq"] = stamped
                dlog(f"DO {cmd} seq={stamped} -> {dev.name}/{dev.id[:8]}")
        if required:
            return await self._send_required(dev, frame)
        await self._send(dev, frame)
        return True

    def _dev(self, device_id: Optional[str]) -> Optional[Device]:
        return self.devices.get(device_id) if device_id else None

    async def _broadcast(self, obj: dict) -> None:
        await asyncio.gather(
            *(self._send(d, obj) for d in self.devices.values() if d.online),
            return_exceptions=True,
        )

    async def _broadcast_session(self) -> None:
        self._save()
        # DIAG (echo): the authoritative state every client is about to receive.
        dlog(f"SESSION -> is_playing={self.session.is_playing} pos={self.session.position_ms} "
             f"idx={self.session.index} active={self.session.active_device_id}")
        frame = {"t": "session", **self._session_snapshot()}
        await asyncio.gather(
            *(self._send_session(d, frame) for d in self.devices.values() if d.online),
            return_exceptions=True,
        )
        self._mirror_play_queue()

    async def _send_session(self, dev: Device, frame: dict) -> None:
        # Noted in the same step as the write (`ws.send` writes before it first
        # suspends), so an ack built later reports a revision already on the wire.
        dev.session_rev_sent = frame["rev"]
        await self._send(dev, frame)

    async def _broadcast_devices(self) -> None:
        await self._broadcast({"t": "devices",
                               "devices": [d.info(self.session.active_device_id)
                                           for d in self.devices.values()]})

    def _mirror_play_queue(self) -> None:
        # The mirror writes HUB_ND_USER's Navidrome play queue with the service
        # account, so only the primary user's session is mirrored (design §6.3).
        if not MIRROR_PLAYQUEUE or not self.primary:
            return
        ids = [t.get("id") for t in self.session.queue if t.get("id")]
        current = None
        if 0 <= self.session.index < len(self.session.queue):
            current = self.session.queue[self.session.index].get("id")
        # Record the latest intent; a single debounced worker serializes the
        # actual HTTP writes so rapid seeks/skips can't fire concurrent, out-of-
        # order savePlayQueue calls that persist a stale position.
        self._mirror_latest = (ids, current, self.session.position_ms)
        self._mirror_pending = True
        if self._mirror_task is None or self._mirror_task.done():
            self._mirror_task = asyncio.create_task(self._mirror_worker())

    async def _mirror_worker(self) -> None:
        try:
            while self._mirror_pending:
                self._mirror_pending = False
                await asyncio.sleep(MIRROR_DEBOUNCE)  # coalesce a burst of edits
                ids, current, position = self._mirror_latest
                await asyncio.to_thread(
                    _nd_save_play_queue_blocking, ids, current, position)
        finally:
            self._mirror_task = None

    # ----- saved-queue history (Continue Listening, shared + authoritative) - #
    def _mint_saved_queue_id(self) -> str:
        return f"q_{int(time.time() * 1000)}_{os.urandom(3).hex()}"

    def _saved_queues_list(self) -> list[dict]:
        """The history, newest-first, capped — the exact payload clients render.

        The live session's record is always included even if the cap would push it
        out (a big offline sync can carry newer rows), so clients never end up with
        a session.savedQueueId that matches nothing in the list they render.
        """
        # _as_int on the sort key, not r.get(..., 0): a record whose updatedAt is a
        # string (an older build stored client values unsanitised) would otherwise raise
        # TypeError here — and this runs inside _save(), so one bad row would break
        # persistence for the whole hub.
        ordered = sorted(self.saved_queues.values(),
                         key=lambda r: _as_int(r.get("updatedAt")), reverse=True)
        out = ordered[:SAVED_QUEUES_MAX]
        cur_id = self.session.saved_queue_id
        if cur_id and not any(r.get("id") == cur_id for r in out):
            cur = self.saved_queues.get(cur_id)
            if cur is not None:
                out = out[:SAVED_QUEUES_MAX - 1] + [cur]
        return out

    def _evict_saved_queues(self) -> None:
        if len(self.saved_queues) <= SAVED_QUEUES_MAX:
            return
        keep = {r["id"] for r in self._saved_queues_list()}
        # The record backing the LIVE session is never evictable — dropping it would
        # leave session.savedQueueId dangling and un-highlight the playing queue.
        if self.session.saved_queue_id:
            keep.add(self.session.saved_queue_id)
        dropped = [r for r in self.saved_queues if r not in keep]
        for rid in dropped:
            del self.saved_queues[rid]
        if dropped:
            log(f"saved-queue eviction dropped {len(dropped)} record(s), "
                f"{len(self.saved_queues)} kept")

    def _tombstone(self, rid: str) -> None:
        """Remember a deletion so a client's stale local copy can't re-add it."""
        self.deleted_saved_queues[rid] = int(time.time() * 1000)
        if len(self.deleted_saved_queues) > TOMBSTONE_MAX:
            for old in sorted(self.deleted_saved_queues,
                              key=lambda k: self.deleted_saved_queues[k],
                              )[:len(self.deleted_saved_queues) - TOMBSTONE_MAX]:
                del self.deleted_saved_queues[old]

    def _delete_saved_queue(self, rid: Optional[str]) -> tuple[bool, bool]:
        """Drop a record and remember the deletion. Returns (changed, detached-live-session).

        Tombstoned unconditionally, even when the hub holds no such record: a client can
        delete a row it captured offline before the hub ever merged it, and without the
        tombstone the next syncSavedQueues (from this client or another) re-adds it.

        Callers do the broadcasting, so a batch costs one broadcast rather than N.
        """
        if not rid:
            return (False, False)
        existed = self.saved_queues.pop(rid, None) is not None
        first_time = rid not in self.deleted_saved_queues
        self._tombstone(rid)
        detached = self.session.saved_queue_id == rid
        if detached:
            # Otherwise _sync_current_saved_queue re-creates it on the next queue edit
            # and the deleted row reappears.
            self.session.saved_queue_id = None
        return (existed or detached or first_time, detached)

    # Query params that mark a URL as carrying Subsonic (or plain-password) login,
    # rather than a public asset address — checked by param, not host, so a
    # self-hosted Navidrome under any domain is caught and a public cover (Cover
    # Art Archive, etc.) is never mistaken for one just because of where it lives.
    _CREDENTIAL_PARAMS = frozenset({"u", "t", "s", "p", "apikey"})

    @classmethod
    def _has_credential_params(cls, url: Any) -> bool:
        if not isinstance(url, str) or not url:
            return False
        try:
            keys = {k.lower() for k, _ in urllib.parse.parse_qsl(
                urllib.parse.urlsplit(url).query)}
        except ValueError:
            return True  # unparsable: don't trust it either
        return bool(keys & cls._CREDENTIAL_PARAMS)

    @classmethod
    def _strip_credentialed_cover(cls, url: Optional[str]) -> Optional[str]:
        """Drop a record-level `coverImageUrl` if it carries Subsonic login (B-003,
        second half). Unlike a song's `imageUrl` this has no `ext:` id to key an
        exception on — the queue's cover is stamped from whichever track was first
        at birth, ordinary or preview — so the public/credentialed split is made by
        inspecting the URL itself instead.
        """
        return None if cls._has_credential_params(url) else url

    @classmethod
    def _scrub_history_song(cls, song: dict) -> dict:
        """Drop a track's credentialed Subsonic `streamUrl` AND `imageUrl` before it
        enters PERSISTED history (state.json / the `savedQueues` broadcast). The live
        queue keeps both — a cast bridge fetches `streamUrl` verbatim, and nothing
        needs `imageUrl` scrubbed there either (B-003) — this only touches the copy
        that lands in `self.saved_queues`.

        A preview (`ext:`) track keeps both fields: `streamUrl` is a short-lived
        signed capability minted by `preview_sign`, not a standing Subsonic
        credential, and is the ONLY thing that makes a preview replayable — there's
        no Navidrome id to re-derive it from; `imageUrl` is a public Cover Art
        Archive URL, not a Subsonic address, and is likewise the only source for a
        preview's art (HubManager.remoteTrackToDomainSong's documented exception to
        "never adopt a RemoteTrack.imageUrl"). Both clients re-resolve an ordinary
        track's stream URL AND cover from its id on restore anyway — Feishin never
        renders a saved-queue song's `imageUrl`/a record's `coverImageUrl` as `src`,
        always rebuilding art from the resume track's id with its own credentials
        (`saved-queue-format.ts` `savedQueueCoverSongId`, `saved-queues-route.tsx`);
        Navic does the same and says so explicitly (`HubManager.applySavedQueues`:
        "the record's own coverImageUrl stays ignored: it's the other client's
        authed URL"). So nothing the restore path needs is lost by dropping either
        field for an ordinary track.
        """
        if "streamUrl" not in song and "imageUrl" not in song:
            return song
        sid = song.get("id")
        if isinstance(sid, str) and sid.startswith("ext:"):
            return song
        return {k: v for k, v in song.items() if k not in ("streamUrl", "imageUrl")}

    def _upsert_saved_queue(self, rid: str, kind: str, name: Optional[str],
                            server_id: Optional[str] = None,
                            cover_image_url: Optional[str] = None) -> None:
        """Create/refresh the record for [rid] from the current live queue. Preserves a
        user-assigned name and the original createdAt across refreshes."""
        s = self.session
        if not rid or not s.queue:
            return
        # A deleted record stays deleted. The live device may still be publishing the id
        # it was born with (it only restarts its session when IT did the deleting), so
        # without this a delete from another device is undone by the next report.
        if rid in self.deleted_saved_queues:
            return
        now = int(time.time() * 1000)
        prev = self.saved_queues.get(rid)
        # Kind/name are established when the queue is BORN. A refresh (re-publish of the
        # same id — a reporter republish, or a device adopting then republishing the same
        # queue) must NOT clobber them, so a client republishing needn't know the kind.
        # But an established value only wins if it EXISTS: freezing a null at birth would
        # make the hole permanent, and a client that learns the real name a moment later
        # (Navic publishes before its collection metadata resolves) could never fill it.
        kind_final = (prev or {}).get("sourceKind") or kind or "manual"
        name_final = (prev or {}).get("sourceName") or name
        # Same rule for the card art: frozen at the queue's origin, so it doesn't
        # change as playback moves through the queue. Scrubbed for the same reason
        # as a song's imageUrl (B-003) — `prev`'s copy was already scrubbed when it
        # was first stored, so only a freshly-supplied cover needs checking here.
        cover_final = (prev or {}).get("coverImageUrl") or \
            self._strip_credentialed_cover(cover_image_url)
        self.saved_queues[rid] = {
            "id": rid,
            "serverId": server_id if server_id is not None else (prev or {}).get("serverId"),
            "songs": [self._scrub_history_song(t) for t in s.queue],
            "songCount": len(s.queue),
            "currentIndex": s.index,
            "positionMs": s.position_ms,
            "sourceKind": kind_final,
            "sourceName": name_final,
            "coverImageUrl": cover_final,
            "name": (prev or {}).get("name"),   # user rename survives a refresh
            "shuffle": s.shuffle,
            "repeat": s.repeat,
            "createdAt": (prev or {}).get("createdAt", now),
            "updatedAt": now,
        }
        # Reflect the (possibly preserved) kind/name back onto the live session.
        s.source_kind = kind_final
        s.source_name = name_final
        self._evict_saved_queues()

    def _sync_current_saved_queue(self) -> None:
        """Mirror the (possibly grown/reordered) live queue into the current record — the
        'the current queue updates dynamically' path for enqueue/remove/move."""
        s = self.session
        rid = s.saved_queue_id
        if not rid:
            return
        rec = self.saved_queues.get(rid)
        if rec is None:
            self._upsert_saved_queue(rid, s.source_kind, s.source_name)
            return
        rec["songs"] = [self._scrub_history_song(t) for t in s.queue]
        rec["songCount"] = len(s.queue)
        rec["currentIndex"] = s.index
        rec["positionMs"] = s.position_ms
        rec["updatedAt"] = int(time.time() * 1000)

    def _touch_saved_queue_progress(self) -> None:
        """Cheap cursor update so a queue that later becomes 'previous' resumes at the
        right spot. In-memory; persisted by the next _save()."""
        rid = self.session.saved_queue_id
        rec = self.saved_queues.get(rid) if rid else None
        if rec is None:
            return
        rec["currentIndex"] = self.session.index
        rec["positionMs"] = self.session.position_ms
        rec["updatedAt"] = int(time.time() * 1000)

    # Fields a client is allowed to contribute through syncSavedQueues. Anything else
    # (including a stray `token`) is dropped rather than stored and rebroadcast.
    SQ_FIELDS = ("id", "serverId", "songs", "songCount", "currentIndex", "positionMs",
                 "sourceKind", "sourceName", "coverImageUrl", "name", "shuffle",
                 "shuffleMode", "repeat", "createdAt", "updatedAt")

    # Same idea one level down: a client-supplied *track* is whitelisted too, so a song
    # object can't smuggle extra keys into state.json and out to every other device.
    SQ_TRACK_FIELDS = ("id", "serverId", "title", "artist", "album", "durationMs",
                       "coverArtId", "imageUrl", "streamUrl", "mime")

    @classmethod
    def _sanitize_saved_queue(cls, raw: Any,
                              songs_max: int = SAVED_QUEUE_SONGS_MAX) -> Optional[dict]:
        """A client-supplied history record, coerced into the shape the hub stores.

        Returns None for anything unusable. Everything that survives is safe to sort,
        serialize and rebroadcast — which matters because these records are persisted
        and fanned out to devices that never saw the sender.
        """
        if not isinstance(raw, dict):
            return None
        rid = _as_str(raw.get("id"), 128)
        songs_raw = raw.get("songs")
        if not rid or not isinstance(songs_raw, list) or not songs_raw:
            return None
        # Scrubbed here too: this path also re-sanitises `_load()`'s state.json read, so
        # a file an older build wrote with credentials in history gets cleaned on load
        # (B-003's migration — cheap because every persisted record already flows
        # through here).
        songs = [
            cls._scrub_history_song({k: t[k] for k in cls.SQ_TRACK_FIELDS if k in t})
            for t in songs_raw[:songs_max] if isinstance(t, dict)
        ]
        if not songs:
            return None
        repeat = raw.get("repeat")
        rec: dict = {
            "id": rid,
            "songs": songs,
            "songCount": len(songs),
            "currentIndex": _as_int(raw.get("currentIndex"), 0, 0, len(songs) - 1),
            "positionMs": _as_int(raw.get("positionMs"), 0, 0),
            "sourceKind": _as_str(raw.get("sourceKind"), 32) or "manual",
            "shuffle": bool(raw.get("shuffle")),
            "repeat": repeat if repeat in ("none", "one", "all") else "none",
            "createdAt": _as_int(raw.get("createdAt"), 0, 0),
            "updatedAt": _as_int(raw.get("updatedAt"), 0, 0),
        }
        # Optional strings: absent rather than null, so the merge's "a hole can be
        # filled, an established value can't be blanked" rule reads naturally.
        for k in ("serverId", "sourceName", "coverImageUrl", "name", "shuffleMode"):
            v = _as_str(raw.get(k))
            if k == "coverImageUrl":
                v = cls._strip_credentialed_cover(v)
            if v is not None:
                rec[k] = v
        return rec

    def _merge_saved_queues(self, incoming: list[dict]) -> bool:
        """Union-merge client-supplied offline history by id (newest updatedAt wins),
        field by field. Returns True if anything changed.

        Field-level rather than wholesale replace: a client's copy of a record can be
        missing metadata the hub has (name/sourceName/cover), and a newer updatedAt
        from an unrelated edit shouldn't erase it.
        """
        changed = False
        # One client's offline history can't exceed the whole cap: accepting twice the
        # cap let a single reconnecting device evict every record the other device is
        # looking at, including the one its UI was highlighting.
        for raw in incoming[:SAVED_QUEUES_MAX]:
            rec = self._sanitize_saved_queue(raw)
            if rec is None:
                continue
            rid = rec["id"]
            if rid in self.deleted_saved_queues:
                continue  # deleted on the hub; the client's copy is stale
            cur = self.saved_queues.get(rid)
            # The live session's record is decided FIRST, before the insert branch below:
            # after a hub restart that kept session.savedQueueId but lost the record, an
            # `cur is None` insert would let a stale client copy become the playing queue.
            if rid == self.session.saved_queue_id:
                if cur is None:
                    if self.session.queue:
                        # Rebuild from what is actually playing, not from the client copy.
                        self._upsert_saved_queue(rid, self.session.source_kind,
                                                 self.session.source_name)
                        cur = self.saved_queues.get(rid)
                        changed = changed or cur is not None
                    else:
                        self.saved_queues[rid] = rec
                        changed = True
                        continue
                if cur is None:
                    continue
                # Metadata-only reconciliation: never let an offline copy overwrite the
                # songs/cursor of the queue that's playing right now. Holes get filled,
                # and a genuinely newer `name` is accepted — an offline rename of the
                # CURRENT queue is otherwise the one edit that could never sync back.
                for k in ("sourceName", "name", "coverImageUrl", "serverId"):
                    if not cur.get(k) and rec.get(k):
                        cur[k] = rec[k]
                        changed = True
                if rec.get("name") and rec["name"] != cur.get("name") and \
                        rec.get("updatedAt", 0) > cur.get("updatedAt", 0):
                    cur["name"] = rec["name"]
                    changed = True
                continue
            if cur is None:
                self.saved_queues[rid] = rec
                changed = True
                continue
            if rec.get("updatedAt", 0) <= cur.get("updatedAt", 0):
                # Older overall, but it may still fill holes the hub has.
                for k in ("sourceName", "name", "coverImageUrl", "serverId"):
                    if cur.get(k) in (None, "") and rec.get(k):
                        cur[k] = rec[k]
                        changed = True
                continue
            merged = dict(cur)
            merged.update(rec)
            # Never let a newer-but-emptier copy blank out established metadata.
            for k in ("sourceName", "name", "coverImageUrl", "serverId"):
                if not merged.get(k) and cur.get(k):
                    merged[k] = cur[k]
            self.saved_queues[rid] = merged
            changed = True
        if changed:
            self._evict_saved_queues()
        return changed

    async def _broadcast_saved_queues(self) -> None:
        self._save()
        await self._broadcast({"t": "savedQueues", "queues": self._saved_queues_list()})

    # ----- "Mixed for You" (recipes, regenerated client-side) --------------- #
    #
    # The hub stores `{kind, seedId, moodCharacter, count}` and broadcasts it. It
    # never generates a track from one: each client regenerates locally with the
    # engine it already has (Navic's RadioManager, Feishin's auto-dj/*), which is
    # what keeps this process audio-free and AudioMuse-free.
    #
    # That is also the whole difference from a saved queue, and the gap this closes:
    # a saved queue stores a RESULT and replays it; a mix stores a RECIPE and
    # regenerates. Nothing in either client persisted one before — RadioManager took
    # these values as arguments and dropped them, and `playMix` exited into a frozen
    # SavedQueueEntity.
    def _mint_mix_id(self) -> str:
        return f"mx_{int(time.time() * 1000)}_{os.urandom(3).hex()}"

    @staticmethod
    def _sanitize_mix(raw: Any) -> Optional[dict]:
        """A client-supplied recipe, coerced into the shape the hub stores.

        Returns None for anything unusable. Same contract as `_sanitize_saved_queue`
        and for the same reason: these records are persisted and fanned out to
        devices that never saw the sender, so a bad value would land in state.json
        and break every later `_save()`.
        """
        if not isinstance(raw, dict):
            return None
        mid = _as_str(raw.get("id"), 128)
        if not mid:
            return None
        kind = _as_str(raw.get("kind"), 32)
        if kind not in MIX_KINDS:
            return None
        name = (_as_str(raw.get("name")) or "").strip()
        if not name:
            return None
        now = int(time.time() * 1000)
        rec: dict = {
            "id": mid,
            "name": name,
            "kind": kind,
            "count": _as_int(raw.get("count"), 50, 1, MIX_COUNT_MAX),
            "createdAt": _as_int(raw.get("createdAt"), now, 0),
            "updatedAt": _as_int(raw.get("updatedAt"), now, 0),
            "lastPlayedAt": _as_int(raw.get("lastPlayedAt"), 0, 0),
        }
        # Optional strings: absent rather than null, matching the saved-queue rule.
        # `moodCharacter` is validated against the three AudioMuse presets rather
        # than merely length-capped — it names a generator on the client, and an
        # unknown one is a recipe no client can run.
        for k in ("seedId", "seedName", "coverArtId"):
            v = _as_str(raw.get(k))
            if v:
                rec[k] = v
        # `character` (§18) is the station character; a record without one (a
        # client from before stations) has it derived from `moodCharacter`, and a
        # record with one has the legacy name written beside it, so that client
        # still reads `moodCharacter`. When both arrive, `character` wins.
        mood = _as_str(raw.get("moodCharacter"), 32)
        character = _as_str(raw.get("character"), 16)
        if character not in STATION_CHARACTERS:
            character = STATION_FROM_LEGACY.get(mood) if mood in MIX_MOODS else None
        if character:
            rec["character"] = character
            rec["moodCharacter"] = STATION_LEGACY[character]
        # A custom radio (P5): `kind: "artist"` with every artist in `seedIds` (the
        # first is also `seedId`, so a client that predates them plays that one)
        # and its Artist variety. Unlisted fields are dropped, so these two must be
        # named here or every save loses them.
        seed_ids: list[str] = []
        raw_ids = raw.get("seedIds")
        for v in raw_ids if isinstance(raw_ids, list) else []:
            if isinstance(v, str) and v.strip() and len(v) <= 128 and v not in seed_ids:
                seed_ids.append(v)
            if len(seed_ids) == MIX_SEED_IDS_MAX:
                break
        if seed_ids:
            rec["seedIds"] = seed_ids
        if raw.get("variety") in STATION_VARIETIES:
            rec["variety"] = raw["variety"]
        # A custom radio's mood filter (P7, §18.5): a mood id, or nothing.
        if raw.get("moodFilter") in MOOD_BY_ID:
            rec["moodFilter"] = raw["moodFilter"]
        return rec

    def _mixes_list(self) -> list[dict]:
        """The recipes, newest-updated first, capped — the payload clients render."""
        ordered = sorted(self.mixes.values(),
                         key=lambda r: _as_int(r.get("updatedAt")), reverse=True)
        return ordered[:MIXES_MAX]

    def _evict_mixes(self) -> None:
        if len(self.mixes) <= MIXES_MAX:
            return
        keep = {r["id"] for r in self._mixes_list()}
        dropped = [mid for mid in self.mixes if mid not in keep]
        for mid in dropped:
            del self.mixes[mid]
        if dropped:
            log(f"mix eviction dropped {len(dropped)} recipe(s), {len(self.mixes)} kept")

    def _save_mix(self, msg: dict) -> Optional[str]:
        """Create or update one recipe from an act. Returns its id, or None if unusable.

        An absent `id` mints one — that is the create path. An `id` naming a recipe
        the hub does not hold is NOT an error: a client can have minted it offline,
        and refusing would leave the two permanently disagreeing with nothing to
        notice it (the failure mode `renameSavedQueue` answers with an error for).
        """
        mid = _as_str(msg.get("id"), 128) or self._mint_mix_id()
        existing = self.mixes.get(mid)
        now = int(time.time() * 1000)
        rec = self._sanitize_mix({
            **msg, "id": mid,
            # createdAt and lastPlayedAt are the hub's to keep: a client re-saving a
            # recipe sends the recipe, not its history, and taking its word would
            # reset the age of a mix every time its count was edited.
            "createdAt": (existing or {}).get("createdAt", now),
            "lastPlayedAt": (existing or {}).get("lastPlayedAt", 0),
            "updatedAt": now,
        })
        if rec is None:
            return None
        self.mixes[mid] = rec
        self._evict_mixes()
        return mid

    def _rename_mix(self, mid: Optional[str], name: Optional[str]) -> bool:
        rec = self.mixes.get(mid) if mid else None
        clean = (name or "").strip()
        if rec is None or not clean:
            return False
        rec["name"] = clean
        rec["updatedAt"] = int(time.time() * 1000)
        return True

    def _delete_mix(self, mid: Optional[str]) -> bool:
        if not mid:
            return False
        return self.mixes.pop(mid, None) is not None

    def _touch_mix(self, mid: Optional[str]) -> bool:
        """Record that a recipe was just played. Bumps `lastPlayedAt` ONLY.

        Not `updatedAt`: that is the eviction and sort key, and folding "played"
        into it would make a mix the user listens to outrank one they just edited,
        and reorder the list under them every time they pressed play.
        """
        rec = self.mixes.get(mid) if mid else None
        if rec is None:
            return False
        rec["lastPlayedAt"] = int(time.time() * 1000)
        return True

    async def _broadcast_mixes(self) -> None:
        self._save()
        await self._broadcast({"t": "mixes", "mixes": self._mixes_list()})

    # ----- queue / order maths --------------------------------------------- #
    def _clamp_index(self, i: int) -> int:
        """Keep a client-supplied index inside the queue (0 for an empty queue)."""
        return max(0, min(i, len(self.session.queue) - 1)) if self.session.queue else 0

    def _play_order(self) -> list[int]:
        n = len(self.session.queue)
        if self.session.order and len(self.session.order) == n:
            return self.session.order
        return list(range(n))

    @staticmethod
    def _plays_order(dev: Optional[Device]) -> bool:
        """Does this device publish and adopt play order (PLAY_ORDER_CAP)?"""
        return dev is not None and PLAY_ORDER_CAP in (dev.caps or [])

    @staticmethod
    def _valid_order(order: Any, n: int) -> bool:
        """A permutation of range(n): every row of the frame's queue exactly once."""
        return _is_order(order, n)

    def _wire_order(self) -> Optional[list[int]]:
        """The session's order as a `playOrder` device is sent it: null unless
        shuffled, and never one that does not index the queue it travels with."""
        s = self.session
        if s.shuffle and self._valid_order(s.order, len(s.queue)) and s.queue:
            return list(s.order)
        return None

    def _order_owner_here(self) -> bool:
        """Do the play-order rules (design §2) govern this session's edits? Yes while
        a `playOrder` device plays, or nobody does (the hub keeps the order in
        custody). A device without the cap keeps today's behaviour exactly."""
        active = self._dev(self.session.active_device_id)
        return active is None or self._plays_order(active)

    def _adopt_published_order(self, dev: Device, msg: dict) -> bool:
        """`act:setQueue` from the playing `playOrder` device: its `shuffle` and
        `order` become the session's. Returns False when it published shuffle on
        with an order that does not index its queue; the session then holds a
        current-first order of the hub's, which the caller sends back."""
        s = self.session
        s.shuffle = msg["shuffle"]
        if not s.shuffle or not s.queue:
            s.order = None
            self._bad_order_last.pop(dev.id, None)
            return True
        order = msg.get("order")
        if self._valid_order(order, len(s.queue)):
            s.order = list(order)
            self._bad_order_last.pop(dev.id, None)
            return True
        self.hub._bad_orders += 1  # noqa: SLF001 — same module
        # The same bad pair (track ids + order) again from the same device: it was
        # answered already, so keep the order it was sent and answer nothing. A
        # client that cannot take the answer would otherwise trade frames with the
        # hub for as long as its state lasts.
        sig = (tuple(t.get("id") if isinstance(t, dict) else None for t in s.queue),
               repr(order))
        prev = self._bad_order_last.get(dev.id)
        if prev is not None and prev[0] == sig and self._valid_order(prev[1], len(s.queue)):
            s.order = list(prev[1])
            return True
        self._rebuild_order()
        self._bad_order_last[dev.id] = (sig, list(s.order or []))
        if dev.id not in self._bad_order_logged:
            self._bad_order_logged.add(dev.id)
            log(f"{dev.name} ({dev.id[:8]}) published shuffle with an order that is not "
                f"a permutation of its {len(s.queue)} rows; sent it the hub's (logged "
                f"once per device, counted in /health badOrders)")
        return False

    def _rebuild_order(self) -> None:
        """Shuffle queue indices from scratch, keeping the current track first.

        Only for setQueue / shuffle-toggle (and, through `Session.ensure_order`, an
        order that no longer fits). Plain queue edits (enqueue/remove/move) must NOT
        reshuffle — they patch `order` incrementally below so the user's upcoming
        shuffled order is preserved.
        """
        self.session.rebuild_order()

    def _order_after_insert(self, at: int, count: int, play_next: bool) -> None:
        """Patch shuffle order for `count` items inserted at raw position `at`."""
        order = self.session.order
        if order is None or count <= 0:
            return  # sequential order; nothing to track
        # The rule (design §2, controller rulings 2026-11-10), rows in the order
        # given: Play next right after the current row; an append (at the end of
        # the queue) at the end of play order; an insert into the middle of the
        # queue right after its queue predecessor's play position, and one above
        # the first row right before its queue successor's.
        n_old = len(order)
        new_order = [v + count if v >= at else v for v in order]
        new_vals = list(range(at, at + count))
        if play_next:
            try:
                pos = new_order.index(self.session.index) + 1
            except ValueError:
                pos = len(new_order)
        elif at >= n_old:
            pos = len(new_order)
        elif at <= 0:
            pos = new_order.index(count)  # old row 0, shifted by the insert
        else:
            pos = new_order.index(at - 1) + 1  # row at-1 sits before the insert: unshifted
        new_order[pos:pos] = new_vals
        self.session.order = new_order

    def _order_after_remove(self, at: int) -> None:
        """Patch shuffle order for the item removed at raw position `at`."""
        order = self.session.order
        if order is None:
            return
        patched = [v - 1 if v > at else v for v in order if v != at]
        self.session.order = patched or None

    def _order_after_move(self, fr: int, to: int) -> None:
        """Patch shuffle order for a raw move (queue.insert(to, queue.pop(fr)))."""
        order = self.session.order
        if order is None:
            return

        def remap(v: int) -> int:
            if v == fr:
                return to
            if fr < to and fr < v <= to:
                return v - 1
            if to <= v < fr:
                return v + 1
            return v

        self.session.order = [remap(v) for v in order]

    def _step_index(self, delta: int) -> Optional[int]:
        """Next/previous queue index respecting repeat + shuffle order."""
        order = self._play_order()
        if not order:
            return None
        if self.session.repeat == "one":
            return self.session.index
        try:
            pos = order.index(self.session.index)
        except ValueError:
            pos = 0
        nxt = pos + delta
        if nxt < 0 or nxt >= len(order):
            if self.session.repeat == "all":
                nxt %= len(order)
            else:
                return None  # ran off the end
        return order[nxt]

    # ----- connection lifecycle -------------------------------------------- #
    @staticmethod
    async def _close(ws: Any, code: int, reason: str) -> None:
        """Close a socket, tolerating a peer that has already gone.

        `ws.close()` writes a close frame and drains, so it raises ConnectionClosedError
        when the peer vanished first — which is the norm for the codes we use it with
        (a client that sent garbage and hung up, a superseded socket). Raised from
        inside an `except` block it escapes the handler entirely, and `websockets`
        logs it as an unhandled error in the connection handler: a scary traceback for
        the most routine thing a network can do.
        """
        try:
            await ws.close(code, reason)
        except Exception:  # noqa: BLE001 — closing is best-effort by definition
            pass

    def _register(self, desc: dict, ws: Any) -> tuple[Device, str]:
        """Bind `ws` to the device `desc` names. Returns it, and a note for the log
        on where it came from (new, back after N s, replacing a live socket).

        Not a coroutine, on purpose: see the caller. Nothing here may wait.
        """
        did = desc.get("id") or os.urandom(8).hex()
        dev = self.devices.get(did)
        now_ms = int(time.time() * 1000)
        if dev is None:
            dev = Device(id=did)
            self.devices[did] = dev
            arrival = "new id"
        else:
            # How long this id was gone, for the question I-035 asks of the log:
            # does a dropped active device come back within a few seconds? Measured
            # from its last frame, which for a clean disconnect is the disconnect.
            away = max(0, now_ms - dev.last_seen) / 1000 if dev.last_seen else None
            arrival = f"away {away:.1f}s" if away is not None else "away for an unknown time"
        # Evict a prior live socket for this device before adopting the new one.
        # Without this, a reconnect while the old WS is still half-open leaves
        # two sockets bound to one Device, both driving session state.
        old_ws = dev.ws
        dev.name = desc.get("name", dev.name)
        dev.platform = desc.get("platform", dev.platform)
        dev.caps = desc.get("caps", dev.caps)
        # A `kind` that does not have the shape is dropped, which reads as "not
        # given", and a hello that gives none leaves the stored one alone, like
        # `name` and `platform` above: the hardware is still what it was.
        kind = _as_kind(desc.get("kind"))
        if kind is not None:
            dev.kind = kind
        # A bridged device (a Chromecast) is claimed on behalf of another client.
        # Recording who holds it lets a picker say "bridged by the desktop" and lets
        # a would-be second bridge see the slot is taken (PROTOCOL §12.2).
        bridged_by = desc.get("bridgedBy")
        dev.bridged_by = str(bridged_by) if bridged_by else None
        # A fresh registration says nothing about the speaker yet — the bridge asserts
        # that separately with `deviceState`. Starting from unknown rather than keeping
        # the previous socket's verdict stops a stale "up" surviving a bridge restart.
        dev.reachable = None
        dev.reachable_at = 0
        dev.app_running = None
        dev.online = True
        # Adopt the new socket BEFORE closing the old one: _disconnect bails unless
        # it owns dev.ws, so claiming it first is what stops the superseded socket's
        # teardown from marking the device offline / clearing the active slot.
        dev.ws = ws
        if old_ws is not None and old_ws is not ws:
            # Closed in the background. `close()` waits for the peer's close frame,
            # and the socket being replaced is typically one the peer can no longer
            # hear (Wi-Fi to mobile, a laptop lid): awaited here, a device coming
            # back behind such a socket got its `welcome` 20 s late.
            self._spawn(self._close(old_ws, 4003, "superseded"))
            arrival += ", replacing a live socket"
            if self.session.active_device_id == dev.id:
                arrival += " (the active device)"
        dev.last_seen = now_ms
        self._save()
        return dev, arrival

    async def _disconnect(self, dev: Device, ws: Any) -> None:
        # Only tear down if THIS socket is still the device's live socket. On a
        # reconnect blip the new connection may have already re-registered
        # (dev.ws = new_ws) before this old socket's finally fires; nulling it
        # here would kill the live new socket and spuriously mark the device
        # offline (and pause/relinquish active if it was the active receiver).
        if dev.ws is not ws:
            return
        dev.online = False
        dev.ws = None
        dev.last_seen = int(time.time() * 1000)
        # Reachability was the bridge's claim; with the bridge gone nobody is making it.
        dev.reachable = None
        dev.reachable_at = 0
        dev.app_running = None
        dev.bridged_by = None
        # Nothing reports on this connection again; stop its backstop clock. (The
        # echo's own reset point is the next `welcome`.)
        self._echo_reset(dev)
        # Whether it held the session is the other half of what I-035 needs from the
        # log (the `+` line says how long an id was away).
        held = ""
        if self.session.active_device_id == dev.id:
            held = (" (was the active device, "
                    f"{'playing' if self.session.is_playing else 'paused'})")
        log(f"- {dev.name} ({dev.id[:8]}) disconnected{held}")
        # If the active receiver dropped, pause the session AND relinquish the active
        # slot (keep the queue/position). Clearing active_device_id is the "no live
        # receiver" signal controllers use to adopt the last-known queue locally
        # (paused) so a still-open client isn't stranded mirroring a dead device. A
        # device that is genuinely still playing re-claims active via its reporter on
        # reconnect, so this doesn't disrupt a brief network blip.
        if self.session.active_device_id == dev.id:
            # Flush the resume cursor unthrottled: this device's last report IS the
            # final position, and after the clear below nothing else will write it.
            self._touch_saved_queue_progress()
            self.session.is_playing = False
            self.session.set_active(None)
            self.session.bump()
            await self._broadcast_session()
        await self._broadcast_devices()

    # ----- message dispatch ------------------------------------------------ #
    async def _on_message(self, dev: Device, msg: dict) -> None:
        t = msg.get("t")
        dev.last_seen = int(time.time() * 1000)
        if t == "act":
            await self._on_act(dev, msg)
        elif t == "deviceState":
            await self._on_device_state(dev, msg)
        elif t == "loaded":
            fut = dev.load_future
            if fut is None or fut.done():
                dlog(f"LOADED from {dev.name}/{dev.id[:8]} ignored — nothing pending")
            elif not self._ack_matches(dev, msg, dev.load_tid, "loaded"):
                pass
            else:
                if not bool(msg.get("ok", True)):
                    # The waiter this wakes rolls the slot back, but only on a later
                    # turn of the loop, and a `report` queued right behind this frame
                    # is read first: the device is still active, so the state of a
                    # player that failed to start (index 0, 0 ms) would overwrite the
                    # resume point the rollback is about to hand back. De-authorize
                    # it now, as `released` does below; _await_load_ack lifts it.
                    dev.load_refused = fut
                fut.set_result(msg)
        elif t == "report":
            await self._on_report(dev, msg)
        elif t == "released":
            # The released frame may carry the authoritative final position —
            # apply it atomically, AND de-authorize the device immediately so a
            # straggler report (e.g. a cast device's stop() emitting position 0)
            # can't clobber the resume point before the transfer completes.
            # Only the current active device (or one we're actively awaiting a
            # handoff from) may speak here: a late/duplicate `released` from a
            # device that handed off two transfers ago would otherwise rewind the
            # session to that device's ancient position.
            fut = dev.release_future
            authoritative = self.session.active_device_id == dev.id or fut is not None
            if not authoritative:
                dlog(f"RELEASED from {dev.name}/{dev.id[:8]} IGNORED (not active, no pending release)")
                return
            # Being the active device isn't enough on its own. A duplicate `released`
            # from a handoff two transfers ago arrives from a device that is active
            # again, and would complete the release future armed for the CURRENT
            # handoff — finishing phase one on the strength of an old answer.
            if fut is not None and not self._ack_matches(dev, msg, dev.release_tid, "released"):
                return
            changed = False
            if "positionMs" in msg:
                pos = max(0, int(msg["positionMs"]))
                if pos != self.session.position_ms:
                    self.session.position_ms = pos
                    changed = True
            if "index" in msg:
                idx = self._clamp_index(int(msg["index"]))
                if idx != self.session.index:
                    self.session.index = idx
                    changed = True
            if self.session.active_device_id == dev.id:
                self.session.set_active(None)
                changed = True
            if fut and not fut.done():
                fut.set_result(True)
            elif changed:
                # No transfer in flight to broadcast on our behalf — publish it.
                self.session.bump()
                await self._broadcast_session()
                await self._broadcast_devices()
        elif t == "ping":
            await self._send(dev, {"t": "pong"})
        # 'do'/'session'/'progress' are hub-authored; ignore if a client sends them.

    async def _on_report(self, dev: Device, msg: dict) -> None:
        # `applied` is read from every report, also one that is about to be ignored:
        # a receiver confirms a directive whether or not it holds the session, and
        # the backstop clock must hear it.
        echo = ECHO_CAP in (dev.caps or [])
        applied = _as_int(msg.get("applied"), 0, lo=0) if echo else 0
        if echo:
            self._echo_confirm(dev, applied)
        # Only the active receiver is authoritative for live playback truth.
        if dev.id != self.session.active_device_id:
            return
        s = self.session
        who = f"{dev.name}/{dev.id[:8]}"
        if dev.load_refused is not None:
            # It answered a transfer's load with ok:false and the rollback is on its
            # way (see the `loaded` branch of _on_message). Not believed until then.
            dlog(f"REPORT from {who} DROPPED(load refused, rollback pending)")
            return
        # The command echo. `exact` = this report was read from the player after
        # every directive the hub has sent it took effect, by the receiver's own
        # word (PROTOCOL §5.3), so index and play state need no clock.
        exact = False
        if echo:
            if applied >= dev.echo_need:
                exact = True
            elif not dev.echo_backstop:
                # Read before a directive took effect: every field in it may be the
                # state just left. Dropped whole; the receiver owes a fresh report
                # the moment `applied` moves.
                self.hub._stale_reports += 1  # noqa: SLF001 — same module
                if not dev.echo_sent:
                    # Nothing is timing this wait (the clock for that directive was
                    # stopped while the device did not hold the session). A drop
                    # must always have the backstop behind it.
                    dev.echo_sent.append((dev.echo_need, time.monotonic()))
                    self._echo_arm(dev)
                dlog(f"REPORT from {who} DROPPED(stale: applied={applied} < "
                     f"need={dev.echo_need}) idx={msg.get('index')} "
                     f"pos={msg.get('positionMs')} isPlaying={msg.get('isPlaying')}")
                return
            # else: past the backstop. This receiver has left a directive unconfirmed
            # for ECHO_BACKSTOP, so it is judged by the clocks below like a device
            # without the cap until `applied` reaches `need`.
        changed = False
        now = time.monotonic()
        # Where the track was before this report, and whether it was playing: a
        # report that moves the index already carries the NEW track's position, and
        # the one that says `ended` also says it stopped (PROTOCOL §18.3).
        left_at = s.position_ms
        was_playing = s.is_playing
        if "positionMs" in msg:
            # Right after a seek/jump/skip the receiver may still emit an in-flight
            # 1 Hz report carrying the OLD position, which would rewind the scrubber.
            # Within the grace window, reject a report that sits closer to where we
            # just left than to where we intend to be — that's a stale tick. A report
            # near (or past) the new target is real progress and is accepted.
            #
            # Kept for a `cmdEcho` device too. It guards something the echo cannot
            # see: a position POLL inside the receiver that straddles the seek, so a
            # report sent after the seek took effect still carries the old position.
            report_pos = max(0, int(msg["positionMs"]))
            target = s.position_ms
            # "Stale" means the report still sits essentially AT the position we just
            # left. A relative compare (closer-to-pre than to-target) wrongly rejected
            # legitimate reports after a backward seek, where real progress from the
            # new target is still nearer the old spot than the target is.
            stale = (now - self._position_intent_at < INTENT_GRACE
                     and abs(report_pos - self._pre_intent_position) < 1500
                     and abs(report_pos - target) >= 1500)
            if not stale:
                s.position_ms = report_pos
            else:
                dlog(f"REPORT pos={report_pos} from {who} "
                     f"IGNORED(pos-grace; pre={self._pre_intent_position} target={target})")
        if "index" in msg:
            idx = self._clamp_index(int(msg["index"]))
            if idx != s.index:
                # The mirror of the position rule, for a report judged by the clock:
                # inside the grace after a skip or jump to another index, one that
                # still names the index just left is a tick sampled before the skip.
                left_behind = (not exact
                               and now - self._index_intent_at < INTENT_GRACE
                               and idx == self._pre_intent_index)
                if left_behind:
                    dlog(f"REPORT idx={idx} from {who} "
                         f"IGNORED(index-grace; session is at {s.index})")
                else:
                    self._judge_departure(s.index, idx, left_at, playing=was_playing,
                                          cause=_move_cause(msg))
                    s.index = idx; changed = True
        if "isPlaying" in msg and msg["isPlaying"] != s.is_playing:
            playing = bool(msg["isPlaying"])
            if playing and not s.queue:
                # Nothing is queued, so nothing can be playing, whoever says so and
                # whenever: a receiver whose `clear` empties its queue without
                # pausing keeps reporting "playing" over an empty session.
                verdict = "IGNORED(empty queue)"
            elif exact:
                verdict = "APPLIED(echo)"
                s.is_playing = playing; changed = True
            # A report may have been sent BEFORE the receiver processed a fresh
            # play/pause command — accepting it would flip the user's intent
            # back (and the next transfer would then carry the wrong state).
            elif now - self._play_intent_at < INTENT_GRACE:
                verdict = "IGNORED(grace)"
            else:
                verdict = "APPLIED"
                s.is_playing = playing; changed = True
            # DIAG (echo): a report that contradicts current play-state.
            dlog(f"REPORT from {who} isPlaying={msg.get('isPlaying')} "
                 f"pos={msg.get('positionMs')} applied={msg.get('applied')} "
                 f"| is_playing was {not playing} {verdict}")

        if msg.get("ended"):
            # The whole queue finished: its last track was played through. Judged
            # once per position, however many reports repeat the flag.
            mark = (s.saved_queue_id, s.index)
            if self._ended_judged != mark:
                self._judge_departure(s.index, None, s.position_ms, ended=True,
                                      playing=was_playing)
                self._ended_judged = mark
            self.session.is_playing = False
            changed = True

        # Keep the current history record's resume cursor fresh (in-memory; the
        # _save() below or the next setQueue switch persists it) so a queue that
        # later becomes "previous" resumes where the user actually left off.
        if now - self._last_sq_progress_at >= SQ_PROGRESS_THROTTLE:
            self._last_sq_progress_at = now
            self._touch_saved_queue_progress()

        if changed:
            self.session.bump()
            await self._broadcast_session()
        else:
            # Position-only ticks don't bump/broadcast the session, so without this the
            # persisted position only advances on the next real state change — a hub
            # kill mid-track would resume from wherever the track started.
            if now - self._last_position_save_at >= POSITION_SAVE_THROTTLE:
                self._last_position_save_at = now
                self._save()
            # The throttle is for the 1 Hz stream of a PLAYING receiver. A paused one
            # sends a single report of where it actually stopped and then goes quiet;
            # throttling that one away (it lands well inside a second of the last
            # tick) left every controller up to ~1 s off until playback resumed.
            if (not self.session.is_playing
                    or now - self._last_progress_sent >= PROGRESS_THROTTLE):
                self._last_progress_sent = now
                await self._broadcast({"t": "progress",
                                       "positionMs": self.session.position_ms,
                                       "index": self.session.index,
                                       "isPlaying": self.session.is_playing})

    async def _on_act(self, dev: Device, msg: dict) -> None:
        """Route one act: run it now, or queue it behind the transfer in flight.

        A transfer is never awaited here. It waits for the old device's `released`
        frame, and the overwhelmingly common case is the active receiver
        transferring away from itself: same socket, so awaiting inside its read
        loop means the hub cannot read the very frame it is waiting for. That
        deadlock always ended in a RELEASE_TIMEOUT and a resume up to one report
        interval (~1 s) stale. For the same reason an act that has to wait for a
        transfer is queued for the task that carries it out, not awaited: the
        socket it came from may be the one the transfer is listening to.

        The hold lasts from the transfer act's arrival until the queue is empty
        again, so everything held runs in arrival order, also relative to an act
        that arrives while the held ones are being run.
        """
        act = Act(dev, msg)
        if act.action == "transfer" or (self._drain_task is not None
                                        and act.action in HELD_ACTIONS):
            if act.action != "transfer":
                dlog(f"ACT {act.action} from {dev.name}/{dev.id[:8]} HELD behind a "
                     f"transfer ({len(self._held)} ahead of it)")
            self._held.append(act)
            if self._drain_task is None:
                self._drain_task = asyncio.create_task(self._drain_held())
            return
        await self._run_act(act)

    async def _drain_held(self) -> None:
        try:
            while self._held:
                act = self._held.popleft()
                try:
                    if act.stale:
                        # Same rule as a frame still arriving on a superseded
                        # socket: it was sent on a connection that is over. (A held
                        # `play` would otherwise promote a device that is gone.)
                        dlog(f"held ACT {act.action} from {act.dev.name}/"
                             f"{act.dev.id[:8]} dropped: its connection is gone")
                    elif act.action == "transfer":
                        await self._run_transfer(act)
                    else:
                        await self._run_act(act)
                except Exception as e:  # noqa: BLE001 — one act must not strand the rest
                    log("held act error:", e)
        finally:
            # No await between the last emptiness check and this line, so an act
            # arriving now finds either the task or an empty queue, never neither.
            self._drain_task = None

    async def _run_act(self, act: Act) -> None:
        try:
            await self._apply_act(act)
        except Exception as e:  # noqa: BLE001 — never let one bad frame kill the socket
            # Raised while reading the act's fields (`_check_act` sees to it that
            # this is before anything changed), so ok:false is the truth.
            act.fail("bad_request", f"{type(e).__name__}: {e}"[:200])
            log("message error:", e)
        finally:
            await self._ack(act)

    async def _ack(self, act: Act) -> None:
        """Answer an act that carried a `cid`. The LAST frame the act causes.

        Callers send it after awaiting every broadcast the act made, and a
        broadcast returns only once each socket's frame is written, so on the
        sender's socket the ack follows them. When it arrives the sender's mirror
        already holds the hub's answer, which is what lets a controller drop the
        value it was showing in the meantime.
        """
        if act.cid is None or act.acked:
            return
        act.acked = True
        if act.stale:
            return  # a cid means nothing on another connection
        frame: dict = {"t": "ack", "cid": act.cid, "ok": act.ok,
                       "rev": act.dev.session_rev_sent}
        if act.code:
            frame["code"] = act.code
            if act.message:
                frame["message"] = act.message
        await self._send(act.dev, frame)

    async def _refuse(self, act: Act, code: str, message: str, *, ok: bool = False,
                      to: Optional[Device] = None, everyone: bool = False) -> None:
        """Every `error` about an act goes through here.

        With a `cid` the failure is reported in the ack and nowhere else: to the
        one who asked. Without one, the frames go where they always went (`to`,
        default the sender; `everyone` for the two transfer refusals that used to
        be broadcast), because a client that sends no `cid` reads nothing else.
        `ok=True` is "applied to the session, though no device heard it".
        """
        act.fail(code, message, ok=ok)
        if act.cid is not None:
            return
        frame = {"t": "error", "code": code, "message": message}
        if everyone:
            await self._broadcast(frame)
        else:
            await self._send(to if to is not None else act.dev, frame)

    @staticmethod
    def _check_act(action: Any, msg: dict) -> None:
        """Raise if an act's fields cannot be read. Run before anything changes.

        `ok:false` promises that the act changed nothing, so every conversion that
        can fail has to fail here. `setQueue` used to assign the queue and then
        raise on a bad `index`: the session held a queue no client had been told
        about until something else broadcast it.
        """
        if action in ("setQueue", "enqueue"):
            q = msg.get("tracks", [])
            if not isinstance(q, list) or any(not isinstance(t, dict) for t in q):
                raise ValueError("tracks must be a list of track objects")
        if action == "setQueue":
            int(msg.get("index", 0)), int(msg.get("positionMs", 0))
        elif action in ("remove", "jump"):
            int(msg["index"])
        elif action == "move":
            int(msg["from"]), int(msg["to"])
        elif action == "seek":
            int(msg["positionMs"])
        elif action == "volume":
            int(msg.get("level", 100))
            target = msg.get("target")
            if target is not None and not isinstance(target, str):
                raise ValueError("target must be a device id")
        elif action == "sleepTimer":
            minutes = msg.get("minutes")
            # An int and nothing that merely converts to one: "30" or 30.5 from a
            # client is a bug to report, and True would otherwise set one minute.
            if type(minutes) is not int or not 0 <= minutes <= SLEEP_MINUTES_MAX:
                raise ValueError(f"minutes must be an integer 0..{SLEEP_MINUTES_MAX}")
        elif action == "rating":
            int(msg.get("rating", 0))

    async def _apply_act(self, act: Act) -> None:
        dev, msg = act.dev, act.msg
        action = msg.get("action")
        s = self.session
        active = s.active_device_id
        # DIAG (echo): every act frame, with the fields that move play-state.
        dlog(f"ACT {action} from {dev.name}/{dev.id[:8]} "
             f"play={msg.get('play')} pos={msg.get('positionMs')} idx={msg.get('index')} "
             f"| pre is_playing={s.is_playing}")
        self._check_act(action, msg)

        # A volume for a device other than the playing one is not an act on the
        # session at all, so none of what follows applies to it: nobody is
        # promoted, and "no active device" is no reason to refuse.
        if action == "volume" and msg.get("target") not in (None, active):
            await self._set_idle_volume(act, msg["target"])
            return

        # Promote the sender to active when there's nothing playing yet.
        promoted = False
        takeover_seq = None
        if active is None and action in ("play", "setQueue"):
            active = dev.id
            s.set_active(active)
            promoted = True
            if action == "play" and s.queue:
                # A takeover: this device is about to be handed the session's queue
                # (the `play` branch below). An act that waited behind a transfer
                # runs off its sender's read loop, so the sender's own reports can
                # arrive during the broadcast below, and it is the active device
                # from this line on. Same rule as a transfer target: its need is
                # raised here, to the number the load will carry.
                takeover_seq = self._echo_expect(dev)
            await self._broadcast_devices()
        # The device every directive of this act goes to.
        adev = self._dev(active)

        # Acts that only make sense against a live receiver. We still apply the intent
        # (so the session stays coherent and clients mirror it), but the sender is told
        # the directive went nowhere instead of it vanishing silently.
        if active is None and action in ("pause", "playpause", "next", "previous",
                                         "jump", "seek", "volume"):
            # ok:true where the intent is applied to the session all the same;
            # `volume` applies nothing, so for it this is a refusal.
            await self._refuse(act, "no_active_device",
                               f"{action}: no device is currently active",
                               ok=action != "volume")

        if action == "setQueue":
            # Flush where we left the OUTGOING queue before it becomes "previous".
            self._touch_saved_queue_progress()
            # The track it was on may have been heard: the play history hears it,
            # the station does not (a new queue is never a skip, §18.3).
            self._judge_departure(s.index, None, s.position_ms, steer=False)
            s.queue = msg.get("tracks", [])
            s.index = self._clamp_index(int(msg.get("index", 0)))
            s.position_ms = max(0, int(msg.get("positionMs", 0)))
            # Only a CHANGE of play state is an intent the reports must not undo for
            # INTENT_GRACE. The playing device republishes on every edit (paused
            # too), and a mark there made the play or pause pressed on it right
            # after read wrong for 2 s.
            playing = bool(msg.get("play", True))
            if playing != s.is_playing:
                self._mark_play_intent()
            s.is_playing = playing
            # Play order (design §1, §3). The playing `playOrder` device (or the one
            # this act promotes) says what it plays and in which order; from anyone
            # else the keys mean nothing and the hub proposes a current-first order,
            # which the active device is sent in the `load` below.
            order_ok = True
            published = (self._plays_order(dev) and active == dev.id
                         and isinstance(msg.get("shuffle"), bool))
            if published:
                order_ok = self._adopt_published_order(dev, msg)
            else:
                self._rebuild_order()
            # Saved-queue identity: adopt the client's id (or mint one) and record it as
            # the current history entry. Re-publishing the SAME id (e.g. a reporter
            # re-publish) just refreshes that record rather than forking a new one.
            # An empty queue gets no history record — minting one here would leave
            # session.savedQueueId pointing at a record _upsert_saved_queue refuses
            # to create, which then reads as "nothing is playing" forever.
            if s.queue:
                requested = _as_str(msg.get("savedQueueId"), 128)
                if requested and requested in self.deleted_saved_queues:
                    # Deleted from another device while this one kept playing. Start a
                    # NEW session rather than resurrect the record the user just removed
                    # — the hub-side mirror of the client's restartQueueSession().
                    requested = None
                s.saved_queue_id = requested or self._mint_saved_queue_id()
                s.source_kind = msg.get("sourceKind") or "manual"
                s.source_name = msg.get("sourceName")
                self._upsert_saved_queue(s.saved_queue_id, s.source_kind, s.source_name,
                                         server_id=msg.get("serverId"),
                                         cover_image_url=msg.get("coverImageUrl"))
            else:
                s.saved_queue_id = None
                s.source_kind = "manual"
                s.source_name = None
            # §18.2: the new queue continues as the station it names, and a
            # setQueue naming none (or one this hub does not hold) unbinds.
            sid = _as_str(msg.get("stationId"), 64)
            s.station_id = (sid if sid and s.queue and self.stations.get(sid) is not None
                            else None)
            s.bump()
            # Only push a load to the active receiver if it ISN'T the device that
            # sent the queue. When a device publishes the queue it's already
            # playing locally (e.g. Feishin claiming active), so echoing do:load
            # back would reload/restart it.
            if active and active != dev.id:
                await self._do(adev, "load", tracks=s.queue, index=s.index,
                               positionMs=s.position_ms, play=s.is_playing)
            if not order_ok:
                # So that the device and the session step the same order.
                await self._do(dev, "setShuffle", on=s.shuffle, order=s.order)
            await self._broadcast_session()
            await self._broadcast_saved_queues()

        elif action == "enqueue":
            tracks = msg.get("tracks", [])
            at = msg.get("at", "end")
            if at == "next":
                insert_pos = s.index + 1
                s.queue[insert_pos:insert_pos] = tracks
                self._order_after_insert(insert_pos, len(tracks), play_next=True)
            else:
                insert_pos = len(s.queue)
                s.queue.extend(tracks)
                self._order_after_insert(insert_pos, len(tracks), play_next=False)
            # Auto DJ / manual enqueue grows the CURRENT saved queue in place.
            self._sync_current_saved_queue()
            s.bump()
            await self._do(adev, "queueChanged", tracks=s.queue, index=s.index)
            await self._broadcast_session()
            await self._broadcast_saved_queues()

        elif action == "clear":
            # Flush where we left off BEFORE detaching, so the cleared queue stays
            # resumable from the history, then stop pointing the live session at it.
            self._touch_saved_queue_progress()
            self._judge_departure(s.index, None, s.position_ms, steer=False)
            s.queue = []
            s.index = 0
            s.position_ms = 0
            s.is_playing = False
            s.saved_queue_id = None
            s.source_kind = "manual"
            s.source_name = None
            s.station_id = None
            self._mark_play_intent()
            self._rebuild_order()
            s.bump()
            # `queueChanged` carries a track list and receivers ignore an empty one,
            # so an emptied queue needs its own command to actually stop the device.
            await self._do(adev, "clear")
            await self._broadcast_session()
            await self._broadcast_saved_queues()

        elif action in ("remove", "move"):
            # Removing the CURRENT track leaves s.index pointing at what was the next
            # song, so the active device has to be told to switch to it — queueChanged
            # alone would leave the removed track playing.
            jump_after_remove = False
            pause_after_remove = False
            if action == "remove":
                i = int(msg["index"])
                # Rule 2 (design §2): the playing row's successor is the row after it
                # in PLAY order, taken before the order loses it.
                in_order = (i == s.index and self._order_owner_here()
                            and self._valid_order(s.order, len(s.queue)))
                succ = self._next_in_order(i) if in_order else None
                if 0 <= i < len(s.queue):
                    s.queue.pop(i)
                    self._order_after_remove(i)
                    if i < s.index:
                        s.index -= 1
                    elif in_order:
                        if succ is not None and succ != i and s.queue:
                            s.index = succ - 1 if succ > i else succ
                        else:
                            # Nothing after it in play order: stop on the last row,
                            # and tell the device so (pause below).
                            s.index = s.order[-1] if s.order else 0
                            s.is_playing = False
                            self._mark_play_intent()
                            pause_after_remove = True
                        s.position_ms = 0
                        jump_after_remove = True
                    elif i == s.index:
                        if s.index >= len(s.queue):
                            # Dropped the last track: wrap when repeating, else stop.
                            s.index = 0 if (s.repeat == "all" and s.queue) else max(
                                len(s.queue) - 1, 0
                            )
                            s.is_playing = bool(s.queue) and s.repeat == "all"
                        s.position_ms = 0
                        jump_after_remove = True
            else:
                fr, to = int(msg["from"]), int(msg["to"])
                if 0 <= fr < len(s.queue) and 0 <= to < len(s.queue):
                    s.queue.insert(to, s.queue.pop(fr))
                    self._order_after_move(fr, to)
                    # Keep s.index pointing at the SAME (currently-playing) song
                    # after the reorder, so the active device doesn't restart/jump.
                    if fr == s.index:
                        s.index = to
                    else:
                        if fr < s.index:
                            s.index -= 1
                        if to <= s.index:
                            s.index += 1
            self._sync_current_saved_queue()
            s.bump()
            if not s.queue:
                await self._do(adev, "clear")
            else:
                await self._do(adev, "queueChanged", tracks=s.queue, index=s.index)
                if jump_after_remove:
                    await self._do(adev, "jump", index=s.index)
                if pause_after_remove:
                    await self._do(adev, "pause")
            await self._broadcast_session()
            await self._broadcast_saved_queues()

        elif action == "play":
            s.is_playing = True; self._mark_play_intent(); s.bump()
            if promoted and s.queue:
                # The sender just took over an orphaned session (e.g. the previous
                # device was force-stopped). It has no idea what the session holds, so
                # a bare do:play would resume ITS own stale local queue/position —
                # hand it the session's queue + resume point instead (PROTOCOL §5.1).
                await self._do(adev, "load", seq=takeover_seq, tracks=s.queue,
                               index=s.index, positionMs=s.position_ms, play=True)
            else:
                await self._do(adev, "play")
            await self._broadcast_session()

        elif action == "pause":
            s.is_playing = False; self._mark_play_intent(); s.bump()
            await self._do(adev, "pause")
            await self._broadcast_session()

        elif action == "playpause":
            s.is_playing = not s.is_playing; self._mark_play_intent(); s.bump()
            await self._do(adev, "play" if s.is_playing else "pause")
            await self._broadcast_session()

        elif action in ("next", "previous"):
            nxt = self._step_index(1 if action == "next" else -1)
            if nxt is None:
                s.is_playing = False; self._mark_play_intent(); s.bump()
                await self._do(adev, "pause")
            else:
                self._mark_position_intent()
                self._mark_index_intent(nxt)
                s.index = nxt; s.position_ms = 0; s.bump()
                await self._do(adev, "jump", index=s.index)
            await self._broadcast_session()

        elif action == "jump":
            target_index = self._clamp_index(int(msg["index"]))
            self._mark_position_intent()
            self._mark_index_intent(target_index)
            s.index = target_index; s.position_ms = 0; s.bump()
            await self._do(adev, "jump", index=s.index)
            await self._broadcast_session()

        elif action == "seek":
            target_ms = max(0, int(msg["positionMs"]))
            self._mark_position_intent()
            s.position_ms = target_ms; s.bump()
            await self._do(adev, "seek", positionMs=s.position_ms)
            await self._broadcast_session()

        elif action == "repeat":
            s.repeat = msg.get("mode", "none"); s.bump()
            await self._do(adev, "setRepeat", mode=s.repeat)
            await self._broadcast_session()

        elif action == "shuffle":
            s.shuffle = bool(msg.get("on", False))
            self._rebuild_order(); s.bump()
            await self._do(adev, "setShuffle", on=s.shuffle, order=s.order)
            await self._broadcast_session()

        elif action == "volume":
            level = max(0, min(100, int(msg.get("level", 100))))
            active_dev = self.devices.get(active) if active else None
            if active_dev is not None:
                active_dev.volume = level
            await self._do(adev, "setVolume", level=level)
            await self._broadcast_devices()

        elif action == "sleepTimer":
            minutes = msg["minutes"]
            if minutes:
                # Replaces a running timer: there is one, and the later word wins.
                length = minutes * SLEEP_MINUTE_S
                self._sleep_set(SleepTimer(
                    minutes=minutes, set_by=dev.id,
                    ends_at=int((time.time() + length) * 1000),
                    deadline=time.monotonic() + length))
            elif self._sleep is not None:
                self._sleep_set(None)
            else:
                return  # 0 with no timer set: nothing changed, so nothing to say
            log(f"sleep timer {f'set to {minutes} min' if minutes else 'cleared'} "
                f"by {dev.name} ({dev.id[:8]})")
            s.bump()
            await self._broadcast_session()

        elif action in ("favorite", "rating"):
            # Relay a purpose-built directive with whitelisted fields only — echoing
            # the raw act back would forward the sender's auth token to the receiver.
            if action == "favorite":
                await self._do(adev, "favorite", id=msg.get("id"),
                               favorite=bool(msg.get("favorite", True)))
            else:
                await self._do(adev, "rating", id=msg.get("id"),
                               rating=max(0, min(5, int(msg.get("rating", 0)))))

        elif action == "renameSavedQueue":
            rid = msg.get("id")
            rec = self.saved_queues.get(rid) if rid else None
            if rec is not None:
                rec["name"] = (_as_str(msg.get("name")) or "").strip() or None
                rec["updatedAt"] = int(time.time() * 1000)
                await self._broadcast_saved_queues()
            else:
                # The client has already applied the rename locally, so silence would
                # leave the two permanently disagreeing with nothing to notice it.
                await self._refuse(act, "unknown_saved_queue", f"no saved queue {rid!r}")

        elif action == "deleteSavedQueue":
            changed, detached = self._delete_saved_queue(_as_str(msg.get("id"), 128))
            if detached:
                s.bump()
                await self._broadcast_session()
            if changed:
                await self._broadcast_saved_queues()

        elif action == "deleteSavedQueues":
            # Batched form: clear-all / delete-others used to send one act per row, so
            # 20 deletions meant 20 full-history broadcasts and 20 state.json rewrites.
            ids = msg.get("ids")
            if isinstance(ids, list):
                changed = False
                detached = False
                for raw_id in ids[:SAVED_QUEUES_MAX]:
                    c, d = self._delete_saved_queue(_as_str(raw_id, 128))
                    changed = changed or c
                    detached = detached or d
                if detached:
                    s.bump()
                    await self._broadcast_session()
                if changed:
                    await self._broadcast_saved_queues()

        elif action == "saveMix":
            # Create (no `id`) or update one "Mixed for You" recipe.
            mid = self._save_mix(msg)
            if mid is not None:
                await self._broadcast_mixes()
            else:
                # A recipe with no name, or a `kind` this hub has never heard of.
                # Answered rather than dropped: the client has already shown the
                # user a mix it believes it saved.
                await self._refuse(act, "bad_mix", "a mix needs a name and a known kind")

        elif action == "renameMix":
            if self._rename_mix(_as_str(msg.get("id"), 128), _as_str(msg.get("name"))):
                await self._broadcast_mixes()
            else:
                await self._refuse(act, "unknown_mix", f"no mix {msg.get('id')!r}")

        elif action == "deleteMix":
            if self._delete_mix(_as_str(msg.get("id"), 128)):
                await self._broadcast_mixes()

        elif action == "touchMix":
            # "This recipe was just played." Broadcast like the others so a second
            # device's list re-sorts, but note it does NOT move `updatedAt` — see
            # `_touch_mix`.
            if self._touch_mix(_as_str(msg.get("id"), 128)):
                await self._broadcast_mixes()

        elif action == "syncSavedQueues":
            # A (re)connecting client pushes its local/offline history up; union-merge
            # and rebroadcast the reconciled list to everyone.
            changed = False
            detached = False
            # Deletions first: a client that deleted a row while offline still holds it
            # in `queues` (it can't have re-fetched), so merging first would re-add it.
            deleted = msg.get("deleted")
            if isinstance(deleted, list):
                for raw_id in deleted[:SAVED_QUEUES_MAX]:
                    c, d = self._delete_saved_queue(_as_str(raw_id, 128))
                    changed = changed or c
                    detached = detached or d
            incoming = msg.get("queues")
            if isinstance(incoming, list) and self._merge_saved_queues(incoming):
                changed = True
            if detached:
                s.bump()
                await self._broadcast_session()
            if changed:
                await self._broadcast_saved_queues()

        else:
            await self._refuse(act, "bad_action", f"unknown action {action!r}")

    async def _set_idle_volume(self, act: Act, target_id: str) -> None:
        """`act:volume` naming a device that is not the playing one (PROTOCOL §5.1):
        turn a speaker down BEFORE sending it music.

        Refused unless the device can be told now and has said it will listen.
        Every check comes before anything is recorded, so a refusal leaves the row
        at its old level, which is what the slider that sent it falls back to.
        """
        target = self.devices.get(target_id)
        if target is None or not target.online or target.ws is None:
            await self._refuse(act, "target_offline", "target device is not connected")
            return
        if target.effective_reachable() is False:
            await self._refuse(act, "target_unreachable", f"{target.name} is not responding")
            return
        if IDLE_VOLUME_CAP not in (target.caps or []):
            await self._refuse(act, "not_supported",
                               f"{target.name} cannot set its volume while it is not playing")
            return
        target.volume = max(0, min(100, int(act.msg.get("level", 100))))
        # `setVolume` is not one of ECHO_CMDS, so `_do` gives it no `seq` and the
        # target's need is untouched: its reports are still not mirrored, and a
        # volume change is nothing a report could be stale about.
        await self._do(target, "setVolume", level=target.volume)
        await self._broadcast_devices()

    async def _on_device_state(self, dev: Device, msg: dict) -> None:
        """What a device says about itself between `hello`s (PROTOCOL §5.3).

        `reachable` / `appRunning` are a bridge's verdict on the hardware behind
        it (§12.2), only meaningful from a bridged device: an ordinary client IS
        its own hardware, so a socket from it already proves reachability.

        `volume` is the device's own level, from ANY device: the row then shows
        what the device is set to, also after it was changed at the device. It is
        a report, never a request, so nothing is sent back; in particular not a
        `do:setVolume`, which the device would apply and report again.

        Rebroadcast only on an actual change. Bridges re-assert on a timer and
        every device repeats its level on each connect: a device fan-out to every
        client for those would be pure noise.
        """
        reachable = msg.get("reachable")
        app_running = msg.get("appRunning")
        before = dev.effective_reachable()
        if reachable is not None:
            dev.reachable = bool(reachable)
            dev.reachable_at = int(time.time() * 1000)
        if app_running is not None:
            dev.app_running = bool(app_running)
        level = _as_level(msg.get("volume"))
        volume_changed = level is not None and level != dev.volume
        if volume_changed:
            dlog(f"VOLUME {dev.name}/{dev.id[:8]} reports {level} (row said {dev.volume})")
            dev.volume = level
        if dev.effective_reachable() != before:
            log(f"~ {dev.name} ({dev.id[:8]}) reachable={dev.reachable}")
            await self._broadcast_devices()
            # A speaker that just went away while holding the session is not paused by
            # anything else: its bridge keeps a healthy hub socket, so _disconnect never
            # fires. Without this the whole stack shows a playing bar over silence.
            if dev.reachable is False and self.session.active_device_id == dev.id:
                self._touch_saved_queue_progress()
                self.session.is_playing = False
                self.session.set_active(None)
                self.session.bump()
                await self._broadcast_session()
                await self._broadcast_devices()
        elif volume_changed:
            # (A reachability change above has already sent the row, level included.)
            await self._broadcast_devices()

    async def _run_transfer(self, act: Act) -> None:
        """Carry one transfer out and ack it: when the handoff is committed or
        refused, not when the target has loaded (`load_failed` stays a broadcast,
        since it changes what everyone sees)."""
        folded: list[Act] = []      # acts this handoff carried in its load
        try:
            await self._transfer(act, folded)
        except Exception as e:  # noqa: BLE001 — a detached task's traceback would be lost
            log("transfer error:", e)
            if not act.committed:
                reason = f"{type(e).__name__}: {e}"[:200]
                act.fail("bad_request", reason)
                for f in folded:
                    if f.ok:
                        f.fail("bad_request", "the transfer it was folded into failed: " + reason)
        finally:
            # After the commit's broadcasts and the load: `_transfer` has returned.
            await self._ack(act)
            for f in folded:
                await self._ack(f)

    async def _transfer(self, act: Act, folded: list) -> None:
        s = self.session
        target_id, play = act.msg.get("target"), act.msg.get("play")
        target = self.devices.get(target_id) if target_id else None
        if not target or not target.online:
            await self._refuse(act, "target_offline", "target device is not connected",
                               everyone=True)
            return
        # `online` only means a bridge holds the socket. For a Chromecast the speaker
        # itself can be off, asleep, or on a network this hub can't reach — handing it
        # the session there is exactly the "player says playing, nothing plays" bug.
        if target.effective_reachable() is False:
            await self._refuse(act, "target_unreachable", f"{target.name} is not responding",
                               everyone=True)
            log(f"transfer rejected: {target.name} reported unreachable")
            return
        if "receiver" not in (target.caps or []):
            # Without a cid this still goes to the TARGET, as it always did.
            await self._refuse(act, "not_a_receiver", "target device cannot play audio",
                               to=target)
            log(f"transfer rejected: {target.name} has no 'receiver' cap")
            return

        # Default: preserve the play state (Spotify behaviour — transferring a
        # paused session keeps it paused). Captured BEFORE release, because the
        # old device's final report sets is_playing False.
        play = s.is_playing if play is None else bool(play)

        old_id = s.active_device_id
        if old_id == target_id:
            # Transferring to the device that's already active. A do:load here would
            # reload it at session.position_ms, which lags the live position by up to a
            # report interval — i.e. the "transfer to myself rewinds playback" bug. At
            # most nudge play-state; otherwise this is a no-op.
            if play != s.is_playing:
                s.is_playing = play
                self._mark_play_intent()
                s.bump()
                await self._do(target, "play" if play else "pause")
                await self._broadcast_session()
            log(f"transfer -> {target.name}: already active, no-op")
            return

        tid = self._next_transfer_id()
        old = self.devices.get(old_id) if old_id else None
        if old is not None and old.online:
            fut = asyncio.get_running_loop().create_future()
            old.release_future = fut
            old.release_tid = tid
            sent = await self._do(old, "release", required=True, transferId=tid)
            try:
                # A frame that never left the process will never be answered. Waiting
                # RELEASE_TIMEOUT for it just delays the handoff by a second and a half
                # and then reports it as the old device being slow.
                if sent:
                    await asyncio.wait_for(fut, RELEASE_TIMEOUT)
            except asyncio.TimeoutError:
                log(f"release timed out for {old.name}; using last known position")
            finally:
                old.release_future = None
                old.release_tid = None
        # s.position_ms / s.index now reflect the old device's final report (or last known).

        # Fold in what was pressed while the old device was letting go. A play, a
        # pause or a seek that arrived then is the user's latest word on exactly
        # the two things the load carries, so the load carries it: the new device
        # starts paused, or at the sought position, and never plays what had
        # already been stopped. Only the LEADING run of such acts, though. Behind
        # a skip, a new queue or another transfer they mean something else (a seek
        # after `next` is a position in the next track), so from the first act of
        # another kind on, everything runs after the load, in arrival order.
        # No await from here to the commit: what arrives later is not folded.
        while self._held and self._held[0].action in FOLDED_ACTIONS:
            h = self._held.popleft()
            folded.append(h)
            if h.stale:
                continue
            dlog(f"ACT {h.action} from {h.dev.name}/{h.dev.id[:8]} FOLDED into transfer {tid}")
            if h.action == "seek":
                try:
                    sought = max(0, int(h.msg["positionMs"]))
                except (KeyError, TypeError, ValueError) as e:
                    h.fail("bad_request", f"{type(e).__name__}: {e}"[:200])
                    continue
                self._mark_position_intent()
                s.position_ms = sought
            else:
                play = {"play": True, "pause": False}.get(h.action, not play)

        gen = s.set_active(target_id)
        # The load's number is taken HERE, not where the load is written. From this
        # line the target is the active device and its reports are mirrored; until
        # the load has taken effect they describe whatever it was doing before
        # (probe P4: index 3 at 99 s over a session at index 1, 42 s). Raising its
        # need now drops them all, and the two broadcasts below can no longer open
        # a window in which they are believed.
        load_seq = self._echo_expect(target)
        s.is_playing = play
        self._mark_play_intent()
        s.bump()
        act.committed = True
        # Broadcast BEFORE the load so the target learns it is active first —
        # otherwise its do:load side effects (play events) fire while it still
        # believes another device is active, which can misroute them.
        await self._broadcast_session()
        await self._broadcast_devices()
        # Only receivers that advertise `loadAck` are held to it. An older client
        # never sends `loaded`, and treating its silence as failure would roll back
        # every transfer it ever wins. Armed BEFORE the send so a fast receiver's ack
        # can't arrive first and be dropped on the floor.
        fut = None
        if "loadAck" in (target.caps or []):
            # Whatever the previous attempt was waiting for, it is not this. Leaving it
            # alive would keep a second waiter running against the same device until it
            # timed out, and racing this one to roll the slot back.
            prev = target.load_future
            if prev is not None and not prev.done():
                prev.cancel()
            fut = asyncio.get_running_loop().create_future()
            target.load_future = fut
            target.load_tid = tid
        # The receiver needs the SAME deadline the hub is holding it to. Without it a
        # bridge picks its own — Navic allowed 25s per connect attempt, twice — and a
        # load that lands after the rollback is audio on a speaker no client believes
        # is active. Measured from dispatch; the receiver must answer inside it.
        await self._do(target, "load", required=True, seq=load_seq,
                       transferId=tid, timeoutMs=int(LOAD_TIMEOUT * 1000),
                       tracks=s.queue, index=s.index,
                       positionMs=s.position_ms, play=play)
        log(f"transfer {tid} -> {target.name} @ index {s.index}, {s.position_ms}ms")
        # Awaited off to the side: the hold on session acts ends when this returns
        # (the load is written), and waiting LOAD_TIMEOUT here would keep every
        # pause and skip queued for ten seconds while a slow speaker warms up.
        if fut is not None:
            asyncio.create_task(self._await_load_ack(target, old_id, fut, tid, gen, load_seq))

    async def _await_load_ack(self, target: Device, old_id: Optional[str], fut: Any,
                              tid: str, gen: int, load_seq: Optional[int] = None) -> None:
        """Roll the active slot back if a transfer target never starts playing.

        The hub commits `active_device_id` before sending `do:load` on purpose (the
        target must know it is active before its load side effects fire), which used
        to mean a failed load was invisible: every client showed a playing bar over a
        silent speaker until someone pressed something. A receiver that cannot start
        answers `loaded {ok:false}`; one that is wedged answers nothing.
        """
        try:
            await self._settle_load_ack(target, old_id, fut, tid, gen, load_seq)
        finally:
            # Whatever happened, the question this device was de-authorized over is
            # answered (see the `loaded` branch of _on_message).
            if target.load_refused is fut:
                target.load_refused = None

    async def _settle_load_ack(self, target: Device, old_id: Optional[str], fut: Any,
                               tid: str, gen: int, load_seq: Optional[int]) -> None:
        ok, err = False, "timeout"
        try:
            msg = await asyncio.wait_for(fut, LOAD_TIMEOUT)
            ok = bool(msg.get("ok", True))
            err = str(msg.get("error") or "load failed")
        except asyncio.CancelledError:
            # Superseded by a newer transfer to this same device, which cancelled us
            # on its way past. It owns the outcome now.
            return
        except asyncio.TimeoutError:
            pass
        except Exception as e:  # noqa: BLE001
            err = str(e)
        finally:
            if target.load_future is fut:
                target.load_future = None
                target.load_tid = None
        if ok:
            return
        # The hub has given up on that load, so nothing is left to wait for on it.
        self._echo_settle(target, load_seq)
        s = self.session
        # A newer transfer (or a takeover) already moved on — that decision wins.
        #
        # The generation, not just the device id: A -> X, B -> Y, C -> X leaves X active
        # again, so an id-only check let A's expired rollback undo C. `gen` is the exact
        # assignment this transfer made, and any later one — including C's — invalidates it.
        if s.active_gen != gen or s.active_device_id != target.id:
            log(f"load ack {tid} for {target.name} failed ({err}) but a newer decision "
                f"({s.active_gen} > {gen}) already owns the slot")
            return
        # Hand the slot back only if the previous owner is still there to take it;
        # otherwise leave it orphaned, which is the signal every client already knows
        # how to read (adopt the queue locally, paused).
        old = self.devices.get(old_id) if old_id else None
        s.set_active(old.id if (old is not None and old.transferable()) else None)
        s.is_playing = False
        s.bump()
        log(f"transfer to {target.name} FAILED ({err}); active -> {s.active_device_id}")
        await self._broadcast_session()
        await self._broadcast_devices()
        await self._broadcast({"t": "error", "code": "load_failed",
                               "message": f"{target.name} could not start playback"})


class Hub:
    """The process: one `UserSpace` per Navidrome user, and what is the whole hub's.

    Per user (the space): see UserSpace. Hub-wide: the spaces themselves and who
    the primary user is, the device credentials (`deviceAuth`, hashes only, filled
    in by sign-in), lb-bot's index hint, state.json and its fsynced backup, the
    command echo's counter and its /health counts, the transfer id counter, the
    station engines' shared caches and probe (`station_shared`), and the moods.

    `primary_user` is HUB_ND_USER lower-cased: the account the hub's service
    calls run as, and the space today's state migrates to (design §6.1, §6.3).
    """

    # Pure helpers that callers (and the suites) reach on the Hub class.
    SQ_TRACK_FIELDS = UserSpace.SQ_TRACK_FIELDS
    _sanitize_mix = staticmethod(UserSpace._sanitize_mix)

    def __init__(self, server_id: Optional[str] = None) -> None:
        # The server's identity (Worbus P3, design §6.1, §6.2). `main` passes the id
        # from `<HUB_STATE>.server-id`; a Hub built without one (the suites) gets a
        # fresh one that is never written anywhere. The name and the public address
        # were checked at start; a bad value here is only a Hub built in-process.
        self.server_id = server_id or secrets.token_hex(16)
        self.server_name = resolve_hub_name(HUB_NAME_RAW)
        self.public_url = normalise_public_url(HUB_PUBLIC_URL_RAW)
        self.primary_user = _space_key(ND_USER)
        # key (lower-cased Navidrome username) -> that user's space. Created lazily
        # by `space_for`; the primary user's exists from the start.
        self.spaces: dict[str, UserSpace] = {}
        # sha256(device secret) hex -> {"user", "deviceId", "createdAt"}. Never the
        # secret itself (Global Constraints). Filled in by sign-in (H2).
        self.device_auth: dict[str, dict] = {}
        # R37: the spaces of users Navidrome no longer has, as they were when the
        # refresh found them gone: "<key>@<unix time>" -> {"user", "archivedAt"
        # (ms), "sideFiles" (their side files' base, relative to state.json's
        # directory), "space" (the space's state, the same keys as a `users`
        # entry)}. Kept verbatim and never loaded as a space; persisted as
        # `archivedUsers`, which a P1 hub ignores. Restoring one is a manual edit.
        self.archived_users: dict[str, dict] = {}
        # What Navidrome last said about each signed-in user: key -> {"name" (its
        # canonical username), "admin" (adminRole), "checkedAt" (ms)}. Read at
        # sign-in, refreshed by H4; persisted as `userFlags` so a restart keeps it.
        self.user_flags: dict[str, dict] = {}
        # (remote address, lower-cased username) -> times of refused sign-ins in
        # the last SIGNIN_REFUSALS_WINDOW (R1). In memory only.
        self._signin_refusals: dict[tuple[str, str], deque] = {}
        # The service account's native-API JWT (R10): memory only, never logged.
        # A fresh login only when there is none or Navidrome answered 401.
        self._nd_jwt: Optional[str] = None
        self._refresh_lock = asyncio.Lock()
        # When (monotonic) the last flag read was started, by `refresh_if_stale`
        # or the idle loop, whatever came of it: the R10 back-off. Set before the
        # read is spawned, so two calls in one loop tick cannot both start one.
        self._refresh_attempted_at = -math.inf
        self._refresh_partial_logged = False
        # Navidrome's user ids from the last list read (R38), by key.
        self._listed_ids: dict[str, str] = {}
        self._refresh_refused_logged = False
        # lb-bot's index head as last pushed (`{seq, epoch}`), relayed in `welcome`.
        # A HINT only: a client pulls on every welcome whatever it says, because
        # a push missed while the hub was down would leave this stale.
        self.lb_index: Optional[dict] = None
        self._last_lb_index_save_at = 0.0
        self._lb_index_trailing: Any = None  # the pending trailing save (loop handle)
        # The command echo: one counter for the whole process, so a number is never
        # reused for another device or after a reconnect (PROTOCOL §5.2).
        self._do_seq = 0
        self._stale_reports = 0  # /health: reports dropped for `applied` < need
        self._echo_backstops = 0  # /health: times ECHO_BACKSTOP expired on a device
        self._bad_orders = 0  # /health: invalid published play orders (W1)
        # Monotonic id for every handoff, carried on do:release/released and
        # do:load/loaded so a reply can be matched to the attempt that asked for it.
        self._transfer_seq = 0
        # Tasks nobody awaits (closing a superseded socket). asyncio keeps only weak
        # references to tasks, so an unreferenced one can be collected mid-flight.
        self._bg_tasks: set = set()
        # The fsynced backup of state.json (STATE_BACKUP_SUFFIX). One worker, latest
        # payload wins, never two writers.
        self._backup_task: Optional[asyncio.Task] = None
        self._backup_pending = False
        self._backup_latest: Optional[tuple[str, str]] = None  # (signature, payload)
        # Signature of the newest backup written or queued; None = unknown, so the
        # next save writes one. Set by _load() before anything can save.
        self._backup_sig: Optional[str] = None
        self._started_at = time.monotonic()
        # The stations' caches, semaphores and tier probe, shared by every user's
        # StationEngine. Built before any space.
        self.station_shared = _StationShared()
        self.moods = MoodService(self)
        # The primary user's space is built before _load, which hands it today's
        # top-level state (its StationEngine reads today's side files as it is built).
        self.space_for(self.primary_user)
        # Set by _apply_state when the file's primary user is not HUB_ND_USER
        # (ruling R15): the engine holding the new primary user's old side-file
        # copies, for the steps that finish the move once the load is done.
        self._primary_move: Optional[StationEngine] = None
        self._load()
        self._finish_primary_move()
        # A timer the state file brought back counts down from here.
        for sp in self.spaces.values():
            sp._sleep_arm()  # noqa: SLF001 — same module

    # ----- the spaces ------------------------------------------------------ #
    @property
    def primary_space(self) -> UserSpace:
        return self.spaces[self.primary_user]

    def space_for(self, user: str) -> UserSpace:
        """The space of `user` (compared lower-cased), created on first use."""
        key = _space_key(user)
        sp = self.spaces.get(key)
        if sp is None:
            if not key and self.primary_user:
                raise ValueError("a space needs a user name")
            primary = key == self.primary_user
            # R37: an archived user of this name whose side files could not be
            # moved or renamed aside left them at this name. They are in the
            # archive; this space does not read them, and writes its own over them.
            stale = [e for e in self.archived_users.values()
                     if not primary and e.get("user") == key and e.get("sideFilesLeft")]
            sp = self.spaces[key] = UserSpace(self, key, primary=primary,
                                              load_side_files=not stale)
            if stale:
                sp.stations.persist_now()
                files = (sp.stations._history_file, sp.stations._stations_file)  # noqa: SLF001
                if all(f._disk_gen == f._gen for f in files if f.enabled):  # noqa: SLF001
                    for e in stale:
                        e.pop("sideFilesLeft", None)
                    log(f"{key!r}: an archived user's leftover side files overwritten")
        return sp

    # ----- who is calling (design §6.2) ------------------------------------ #
    def auth_secret(self, secret: Any) -> Optional[tuple[str, str]]:
        """(user, deviceId) a device secret is bound to, looked up by its hash."""
        if not isinstance(secret, str) or not secret:
            return None
        row = self.device_auth.get(_secret_hash(secret))
        return (row["user"], row["deviceId"]) if row else None

    def caller_for(self, user: str, legacy: bool = False) -> Caller:
        """A Caller for a user the hub knows (a bound secret, or the primary user).
        The legacy token's admin flag is True until Navidrome has been read for
        the primary user (R2); from then on, what it said."""
        key = _space_key(user)
        flags = self.user_flags.get(key)
        primary = key == self.primary_user
        if flags is None:
            admin = primary          # the legacy caller, before any read (R2)
        else:
            admin = bool(flags.get("admin"))
        name = flags.get("name") if flags and flags.get("name") else key
        return Caller(user=name, admin=admin, primary=primary, legacy=legacy)

    def caller(self, headers: Any) -> Optional[Caller]:
        """The caller an HTTP request's bearer names, or None: a device secret is
        its user; the legacy HUB_TOKEN is the primary user while
        HUB_ACCEPT_SHARED_TOKEN is on (R3: off, it is a 401 like any bad bearer)."""
        supplied = _bearer(headers)
        if hmac.compare_digest(supplied.encode(), TOKEN.encode()):
            return self.caller_for(self.primary_user, legacy=True) if ACCEPT_SHARED_TOKEN \
                else None
        bound = self.auth_secret(supplied)
        return self.caller_for(bound[0]) if bound else None

    # ----- sign-in and sign-out (PROTOCOL §3) ------------------------------- #
    def _refusal_count(self, key: tuple[str, str]) -> int:
        """Refused sign-ins for `key` in the window (R1). Prunes the whole table
        first: an entry is created only by a refusal, and goes once its last
        refusal leaves the window, so a client cycling usernames cannot grow it
        past the refusals of the last SIGNIN_REFUSALS_WINDOW (review Minor 3)."""
        cutoff = time.monotonic() - SIGNIN_REFUSALS_WINDOW
        for k in list(self._signin_refusals):
            q = self._signin_refusals[k]
            while q and q[0] < cutoff:
                q.popleft()
            if not q:
                del self._signin_refusals[k]
        return len(self._signin_refusals.get(key, ()))

    def _add_refusal(self, key: tuple[str, str]) -> None:
        self._signin_refusals.setdefault(key, deque()).append(time.monotonic())

    def _mint_device_id(self) -> str:
        taken = {did for sp in self.spaces.values() for did in sp.devices}
        taken |= {r["deviceId"] for r in self.device_auth.values()}
        while True:
            did = os.urandom(8).hex()
            if did not in taken:
                return did

    def _device_id_for(self, key: str, asked: Any) -> str:
        """R4: an id this user already has (a device row in their space, or one of
        their credentials) is kept; an unknown id, or one in another user's space
        or credentials, gets a freshly minted one."""
        if isinstance(asked, str) and asked and len(asked) <= SIGNIN_STR_MAX:
            sp = self.spaces.get(key)
            own = (sp is not None and asked in sp.devices) or any(
                r["user"] == key and r["deviceId"] == asked for r in self.device_auth.values())
            if own:
                return asked
        return self._mint_device_id()

    async def signin(self, remote: str, body: Any) -> tuple[int, dict]:
        """POST /hub/signin: check the pair with Navidrome, bind a fresh secret to
        (user, deviceId). The pair is never stored or logged; of the secret only
        its sha256 is kept, and the log names lengths only."""
        if not isinstance(body, dict):
            return 400, {"code": "bad_request"}
        username, salt, token = body.get("username"), body.get("salt"), body.get("token")
        name, platform = body.get("name"), body.get("platform")
        ok = (isinstance(username, str) and username.strip()
              and len(username) <= SIGNIN_STR_MAX
              and isinstance(salt, str) and SIGNIN_SALT_MIN <= len(salt) <= SIGNIN_STR_MAX
              and isinstance(token, str) and len(token) == 32
              and all(c in "0123456789abcdef" for c in token)
              and isinstance(name, str) and len(name) <= SIGNIN_STR_MAX
              and isinstance(platform, str) and len(platform) <= SIGNIN_STR_MAX
              and (body.get("deviceId") is None or isinstance(body.get("deviceId"), str)))
        if not ok:
            return 400, {"code": "bad_request"}
        rate_key = (remote, _space_key(username))
        if self._refusal_count(rate_key) >= SIGNIN_REFUSALS_MAX:
            log(f"sign-in for {username[:64]!r} from {remote}: too many refused attempts")
            return 429, {"code": "too_many_attempts"}
        started = time.monotonic()
        try:
            verdict, user = await asyncio.wait_for(
                asyncio.to_thread(_nd_check_signin_blocking, username, salt, token),
                SIGNIN_ND_TIMEOUT + 1)
        except asyncio.TimeoutError:
            verdict, user = "unreachable", None
        if verdict == "redirect":
            # B-554: the origin it points at is in the log already (`_note_redirect`);
            # the caller is not signed in, so no address goes into the answer.
            return 503, {"code": "navidrome_unreachable", "error": (
                "Navidrome answered with a redirect, which the Worbus Server does not "
                "follow. The server's admin must set NAVIDROME_URL to the address it ends at.")}
        if verdict == "unreachable":
            log(f"sign-in for {username[:64]!r}: Navidrome did not answer")
            return 503, {"code": "navidrome_unreachable"}
        if verdict != "ok" or user is None:
            self._add_refusal(rate_key)
            log(f"sign-in for {username[:64]!r} from {remote}: Navidrome refused "
                f"(salt length {len(salt)}, token length {len(token)})")
            return 401, {"code": "navidrome_refused"}
        canonical = user["username"]
        key = _space_key(canonical)
        # Q-136: Navidrome's id for each account, read now rather than at the next
        # user refresh (up to USER_REFRESH_SECS away): an account deleted and
        # re-created under this name has its old space archived and its old
        # devices signed out HERE (R38, `_note_account_ids`), before this sign-in's
        # secret is minted, so it starts in a fresh space at once. A read that
        # fails, or does not fit what is left of SIGNIN_BUDGET_S (Ruling 11),
        # leaves sign-in as it was: the ids then come from the next refresh.
        left = SIGNIN_BUDGET_S - SIGNIN_REST_S - (time.monotonic() - started)
        ids = await self._signin_account_ids(min(SIGNIN_LIST_MAX_S, left))
        if ids:
            await self._note_account_ids(ids)
        did = self._device_id_for(key, body.get("deviceId"))
        # A re-sign-in of the same device replaces its old secret (design §7 RACES).
        for h in [h for h, r in self.device_auth.items()
                  if r["user"] == key and r["deviceId"] == did]:
            del self.device_auth[h]
        secret = secrets.token_urlsafe(32)
        self.device_auth[_secret_hash(secret)] = {
            "user": key, "deviceId": did, "createdAt": int(time.time() * 1000)}
        self.user_flags[key] = {"name": canonical, "admin": user["adminRole"],
                                "checkedAt": int(time.time() * 1000)}
        sp = self.space_for(key)   # R16: a name Navidrome just confirmed
        if sp.navidrome_id is None and ids.get(key):
            # A new space learns its account's id now, so a re-creation before the
            # next refresh is seen by the next sign-in too.
            sp.navidrome_id = ids[key]
        self._save()
        caller = self.caller_for(key)
        log(f"sign-in: {canonical!r} on device {did[:8]} ({name[:64]!r}, {platform[:32]}); "
            f"admin={caller.admin} primary={caller.primary}; secret length {len(secret)}")
        return 200, {"deviceId": did, "deviceSecret": secret, "user": caller.wire()}

    async def _signin_account_ids(self, budget: float) -> dict[str, str]:
        """Sign-in's one user-list read (Q-136): {key: Navidrome id} from
        `_list_users`, given `budget` seconds in all (Ruling 11: what is left of
        the sign-in's, at most SIGNIN_LIST_MAX_S); {} when there is no time for
        it, or it is refused, unavailable or slower. It runs outside R10's
        back-off and the refresh lock: sign-ins are human-paced, so a failing
        Navidrome costs one attempt per sign-in. Nothing is logged here: a failed
        read is the ordinary refresh's to report."""
        if budget < 0.25:
            return {}
        try:
            verdict, _listed = await asyncio.wait_for(self._list_users(), budget)
        except asyncio.TimeoutError:
            return {}
        if verdict not in ("ok", "partial"):
            return {}
        return dict(self._listed_ids)

    async def signout(self, headers: Any) -> tuple[int, dict]:
        """POST /hub/signout with the device's secret: forget that credential. The
        device row stays, so a later sign-in by the same user keeps its id. A
        socket still bound to it is closed with 4005."""
        supplied = _bearer(headers)
        bound = self.auth_secret(supplied)
        if bound is None:
            return 401, {"code": "signed_out"}
        del self.device_auth[_secret_hash(supplied)]
        user, did = bound
        self._save()
        log(f"sign-out: {user!r} device {did[:8]}")
        sp = self.spaces.get(user)
        dev = sp.devices.get(did) if sp is not None else None
        if dev is not None and dev.ws is not None:
            self._spawn(self._signed_out(dev.ws))
        return 200, {}

    @staticmethod
    async def _signed_out(ws: Any) -> None:
        try:
            await ws.send(json.dumps(SIGNED_OUT_FRAME))
        except Exception:  # noqa: BLE001
            pass
        await UserSpace._close(ws, 4005, "signed out")  # noqa: SLF001

    # ----- user flags stay fresh (design §6.1, R10) ------------------------ #
    async def _list_users(self) -> tuple[str, Optional[dict]]:
        """Every Navidrome user's admin flag, read as the service account:
        ("ok", {key: isAdmin}); ("partial", {key: isAdmin}) when the answer's
        `X-Total-Count` says more users exist than it listed (R21: one page of a
        paginated list, which must not sign the rest out); or ("refused" |
        "unavailable", None)."""
        for attempt in (1, 2):
            if self._nd_jwt is None:
                st, body, _total = await asyncio.to_thread(
                    _nd_native_blocking, "POST", "/auth/login",
                    {"username": ND_USER, "password": ND_PASS})
                if st == "ok" and isinstance(body, dict) and isinstance(body.get("token"), str):
                    self._nd_jwt = body["token"]
                elif st in ("unauthorized", "forbidden"):
                    return "refused", None
                else:
                    return "unavailable", None   # 429 (rate-limited), down, a bad answer
            st, body, total = await asyncio.to_thread(_nd_native_blocking, "GET",
                                                      "/api/user", None, self._nd_jwt)
            if st == "unauthorized" and attempt == 1:
                self._nd_jwt = None              # expired or revoked: one fresh login
                continue
            if st == "forbidden":
                return "refused", None           # the service account is not an admin
            if st != "ok" or not isinstance(body, list):
                return "unavailable", None
            users: dict[str, bool] = {}
            ids: dict[str, str] = {}
            for row in body:
                if isinstance(row, dict) and isinstance(row.get("userName"), str):
                    key = _space_key(row["userName"])
                    users[key] = row.get("isAdmin") is True
                    if isinstance(row.get("id"), str) and row["id"]:
                        ids[key] = row["id"]
            self._listed_ids = ids
            if total is not None and total > len(body):
                return "partial", users
            return "ok", users
        return "unavailable", None

    async def refresh_users(self) -> Optional[dict]:
        """Re-read every signed-in user's flags in one call. A changed flag sends
        `{"t": "user", ...}` to that user's sockets; a user Navidrome's list (a
        200) no longer holds is signed out: their credentials are dropped and
        their sockets get `signed_out` and 4005; their space is archived, never deleted (R37).
        Unreachable, a timeout, a 5xx or a 429 changes nothing (R10); a service
        account Navidrome refuses keeps the sign-in flags, logged once. A partial
        list (R21) updates the users it holds and signs nobody out.
        Returns {key: isAdmin} when the whole list was read, else None."""
        async with self._refresh_lock:
            verdict, listed = await self._list_users()
            if verdict == "refused":
                if not self._refresh_refused_logged:
                    self._refresh_refused_logged = True
                    log("user refresh: Navidrome refuses HUB_ND_USER's user list (it is "
                        "not an admin); users keep the flags they signed in with")
                return None
            if verdict not in ("ok", "partial") or listed is None:
                dlog("user refresh: Navidrome unavailable; flags kept")
                return None
            complete = verdict == "ok"
            if not complete and not self._refresh_partial_logged:
                self._refresh_partial_logged = True
                log(f"user refresh: Navidrome's user list holds {len(listed)} user(s) and "
                    "says there are more; nobody missing from it is signed out")
            now = int(time.time() * 1000)
            ids = dict(self._listed_ids)
            await self._note_account_ids(ids)
            known = set(self.user_flags) | {r["user"] for r in self.device_auth.values()}
            for key in sorted(known):
                if key == self.primary_user and key not in listed:
                    continue   # the service account itself just logged in
                if key not in listed:
                    if complete:
                        await self._sign_out_user(key)
                    continue
                old = self.user_flags.get(key)
                before = self.caller_for(key).wire()
                self.user_flags[key] = {"name": (old or {}).get("name") or key,
                                        "admin": listed[key], "checkedAt": now}
                after = self.caller_for(key).wire()
                if before != after:
                    # (For the primary user this is also the first real read
                    # replacing the legacy token's assumed admin flag, R2.)
                    log(f"user refresh: {key!r} is {'now' if listed[key] else 'no longer'} "
                        f"an admin")
                    sp = self.spaces.get(key)
                    if sp is not None:
                        await sp._broadcast({"t": "user", "user": after})  # noqa: SLF001
            self._save()
            return listed if complete else None

    async def _sign_out_user(self, key: str) -> None:
        """Navidrome no longer has `key` (a complete list said so, R21): every
        device of theirs is signed out, and their space is archived (R37), so a
        later account of the same name starts with an empty one. Never the
        primary user's."""
        rows = [h for h, r in self.device_auth.items() if r["user"] == key]
        for h in rows:
            del self.device_auth[h]
        self.user_flags.pop(key, None)
        sp = self.spaces.get(key)
        sockets = list(sp.sockets) if sp is not None else []
        archived = self._archive_space(key)
        log(f"user refresh: {key!r} is gone from Navidrome; {len(rows)} device "
            f"credential(s) dropped, {len(sockets)} socket(s) signed out"
            + (f"; their space archived as {archived!r}" if archived else ""))
        self._save()
        await asyncio.gather(*(self._signed_out(ws) for ws in sockets),
                             return_exceptions=True)

    async def _note_account_ids(self, ids: dict[str, str]) -> None:
        """R38: Navidrome's id for each listed name. A space learns its id the
        first time a list names it; a later list naming it under another id means
        the account was deleted and re-created between two refreshes, which the
        name alone cannot show. That space is archived and its devices signed out
        (`_sign_out_user`), so the new account starts in a fresh space. The
        primary user's space only takes the new id, never archived."""
        changed = False
        for key, nid in sorted(ids.items()):
            sp = self.spaces.get(key)
            if sp is None or sp.navidrome_id == nid:
                continue
            if sp.navidrome_id is None or key == self.primary_user:
                if sp.navidrome_id is not None:
                    log(f"user refresh: the primary user {key!r} has a new Navidrome id; "
                        "their space keeps it")
                sp.navidrome_id = nid
                changed = True
                continue
            log(f"user refresh: {key!r} is a different Navidrome account than this "
                "space's (deleted and re-created); treated as deleted")
            await self._sign_out_user(key)
            changed = True
        if changed:
            self._save()

    def _archive_space(self, key: str) -> Optional[str]:
        """R37: move `key`'s space out of `users` into `archived_users`, its station
        side files into `<HUB_STATE>.archive/`. Nothing is deleted. Returns the
        archive key, or None (no such space, or the primary user, who is never
        archived). The space object lives on only for its sockets' last moments:
        it is no longer in `self.spaces`, so nothing of it is saved again, and its
        side files now point into the archive, so a late write lands there and
        never at the name a new account of the same name would read."""
        if key == self.primary_user:
            return None
        sp = self.spaces.get(key)
        if sp is None:
            return None
        stamp = int(time.time())
        akey, n = f"{key}@{stamp}", 1
        while akey in self.archived_users:
            n += 1
            akey = f"{key}@{stamp}-{n}"
        if sp._sleep_handle is not None:  # noqa: SLF001 — same module
            sp._sleep_handle.cancel()  # noqa: SLF001
            sp._sleep_handle = None  # noqa: SLF001
        base = _archive_side_base(akey)
        here = os.path.dirname(STATE_PATH) or "."
        engine = sp.stations
        aside: list[str] = []
        left = False
        for side, suffix in ((engine._history_file, STATION_HISTORY_SUFFIX),  # noqa: SLF001
                             (engine._stations_file, STATION_STATE_SUFFIX)):  # noqa: SLF001
            side.flush()   # any pending write lands first, at the old name
            target = base + suffix
            try:
                os.makedirs(os.path.dirname(target), exist_ok=True)
                os.replace(side.path, target)
            except FileNotFoundError:
                pass       # nothing written yet
            except OSError as e:
                log(f"could not archive {os.path.basename(side.path)}:", e)
                # Not at the name a new account of this name reads: renamed aside,
                # or, failing that, flagged so a new space skips it (`space_for`).
                orphan = f"{side.path}.orphan-{stamp}"
                try:
                    os.replace(side.path, orphan)
                    aside.append(os.path.relpath(orphan, here))
                except FileNotFoundError:
                    pass
                except OSError as e2:
                    log(f"could not set {os.path.basename(side.path)} aside either:", e2)
                    left = True
            side.path = target
        # The archive's own copy, from memory: complete whether or not a move above
        # worked (a failed write is logged; the file set aside still holds it).
        engine.persist_now()
        entry = {"user": key, "archivedAt": int(time.time() * 1000),
                 "sideFiles": os.path.relpath(base, here),
                 "space": sp.state_dict()}
        if aside:
            entry["sideFilesAside"] = aside
        if left:
            entry["sideFilesLeft"] = True
        self.archived_users[akey] = entry
        del self.spaces[key]
        return akey

    def _refresh_due(self) -> bool:
        """The R10 back-off: no read was attempted within USER_REFRESH_SECS."""
        return time.monotonic() - self._refresh_attempted_at >= USER_REFRESH_SECS

    def refresh_if_stale(self, key: str) -> None:
        """On a user's connect or lb call: re-read in the background when their
        flags are older than USER_REFRESH_SECS (or were never read), and no read
        was attempted within USER_REFRESH_SECS. A failed read (Navidrome down, a
        429 on the login, a refused service account) therefore waits for the next
        interval; it is not retried on every hello and lb call (review I1)."""
        flags = self.user_flags.get(key)
        age_ms = int(time.time() * 1000) - int((flags or {}).get("checkedAt") or 0)
        if age_ms < USER_REFRESH_SECS * 1000 or not self._refresh_due():
            return
        try:
            asyncio.get_running_loop()
        except RuntimeError:
            return   # no loop: an in-process caller
        self._refresh_attempted_at = time.monotonic()
        self._spawn(self.refresh_users())

    async def refresh_user(self, user: str) -> Optional[dict]:
        """`user`'s flags after a re-read: {"name", "admin", "checkedAt"}, or None
        when Navidrome's list no longer holds them (they are signed out). When the
        list could not be read, the flags as they were."""
        key = _space_key(user)
        listed = await self.refresh_users()
        if listed is not None and key not in listed and key != self.primary_user:
            return None
        return self.user_flags.get(key)

    async def _user_refresh_loop(self) -> None:
        """Every USER_REFRESH_SECS while any socket is open: an idle device hears
        a demotion or a deletion too (design §6.1). It keeps the same schedule as
        `refresh_if_stale` (one attempt per interval between them), so a read
        started by a connect is not followed by the loop's own a moment later."""
        while True:
            wait = self._refresh_attempted_at + USER_REFRESH_SECS - time.monotonic()
            await asyncio.sleep(wait if wait > 0 else USER_REFRESH_SECS)
            if not self._refresh_due():
                continue
            try:
                if any(sp.sockets for sp in self.spaces.values()):
                    self._refresh_attempted_at = time.monotonic()
                    await self.refresh_users()
            except Exception as e:  # noqa: BLE001 — the loop must never die
                log("user refresh error:", e)

    def _prune_device_auth(self) -> int:
        """Credentials go with their device (design §6.2 Expiry): a row whose device
        row is gone, and that is older than DEVICE_TTL_DAYS, is dropped. A row
        whose device never said hello (R5) therefore lasts DEVICE_TTL_DAYS from its
        sign-in; one whose device row the sweep removed goes with it."""
        if DEVICE_TTL_DAYS <= 0:
            return 0
        cutoff = int(time.time() * 1000) - int(DEVICE_TTL_DAYS * 86_400_000)
        stale = []
        for h, r in self.device_auth.items():
            sp = self.spaces.get(r["user"])
            if sp is not None and r["deviceId"] in sp.devices:
                continue
            if r.get("createdAt", 0) < cutoff:
                stale.append(h)
        for h in stale:
            del self.device_auth[h]
        if stale:
            log(f"pruned {len(stale)} device credential(s) with no device left")
        return len(stale)

    def _spawn(self, coro: Any) -> None:
        """Run `coro` in the background, holding a reference until it is done."""
        task = asyncio.create_task(coro)
        self._bg_tasks.add(task)
        task.add_done_callback(self._bg_tasks.discard)

    def close_stations(self) -> None:
        """Graceful stop: every user's play history and stations written now."""
        for sp in self.spaces.values():
            sp.stations.close()

    # ----- who hears a frame (design §6.3) ---------------------------------- #
    # Per-user frames (session, devices, progress, savedQueues, mixes, station,
    # transfer errors) are sent by their own space (UserSpace._broadcast, ._send):
    # nothing else reaches a space's sockets.
    async def _broadcast_space(self, space: UserSpace, obj: dict) -> None:
        await space._broadcast(obj)  # noqa: SLF001 — same module

    async def _broadcast_all(self, obj: dict) -> None:
        """A library fact (`lb`, `index`, `library`): every connected device of
        every user."""
        await asyncio.gather(*(sp._broadcast(obj) for sp in list(self.spaces.values())),  # noqa: SLF001
                             return_exceptions=True)

    async def _broadcast_admins(self, obj: dict) -> None:
        """`fill`: the sockets of admin users only (R8; a legacy-token socket is
        the primary user's, with that user's admin flag, R2)."""
        await asyncio.gather(*(sp._broadcast(obj) for key, sp in list(self.spaces.items())  # noqa: SLF001
                               if self.caller_for(key).admin),
                             return_exceptions=True)

    async def _broadcast(self, obj: dict) -> None:
        """The lb-bot relays' name for `_broadcast_all` (library facts)."""
        await self._broadcast_all(obj)

    # ----- persistence ----------------------------------------------------- #
    def _load(self) -> None:
        """Boot: read state.json, or fall back to its backup, or start fresh.

        Parsing is kept apart from applying. A file that cannot be PARSED is set
        aside under a `.corrupt-<UTC>` name and the backup is loaded instead; it
        used to be logged and then overwritten by the first save, which is how a
        damaged file became a lost one. A file that parses is APPLIED section by
        section (see `_apply_state`).
        """
        bak_path = STATE_PATH + STATE_BACKUP_SUFFIX
        status, data = _read_state_file(STATE_PATH)
        restored = False
        if status != "ok":
            if status == "corrupt":
                aside = _set_aside_state_file(STATE_PATH)
                if aside:
                    log(f"state file unreadable — set aside as {aside}")
            bak_status, data = _read_state_file(bak_path)
            if bak_status == "corrupt":
                aside = _set_aside_state_file(bak_path)
                if aside:
                    log(f"state backup unreadable too — set aside as {aside}")
            if bak_status != "ok":
                log("state file empty, starting fresh" if status == "empty"
                    else "no prior state, starting fresh")
                # Nothing irreplaceable exists yet, so nothing is owed a backup: the
                # empty state counts as already backed up, and the backup file first
                # appears with the first mix or tombstone.
                self._backup_sig = _durable_signature([], {})
                return
            restored = True
            log(f"state file {status} — restoring from {bak_path}")

        self._apply_state(data)
        prim = self.primary_space
        others = len(self.spaces) - 1
        log(f"loaded state: {len(prim.session.queue)} queued, {len(prim.devices)} known devices"
            + (f"; {others} other user space(s)" if others else ""))

        if restored:
            # Put state.json back at once rather than on the first broadcast: until
            # then the backup would be the only copy.
            self._backup_sig = _durable_signature_of(data)
            self._save(blocking_backup=True)
            return
        # A clean load. Bring the backup in line if it disagrees with what was just
        # loaded — it is stale, unreadable, or (first boot on this build, with a mix
        # or tombstone already in the file) not there yet. state.json wins.
        bak_status, bak = _read_state_file(bak_path)
        if bak_status == "ok":
            self._backup_sig = _durable_signature_of(bak)
        elif bak_status == "corrupt":
            self._backup_sig = None
        else:
            self._backup_sig = _durable_signature([], {})
        try:
            payload, sig = self._state_payload()
        except Exception as e:  # noqa: BLE001
            log("failed to build the state backup:", e)
            return
        self._request_backup(sig, payload, blocking=True)

    def _apply_state(self, data: dict) -> None:
        """Apply a parsed state file. The top-level keys are the primary user's
        space (UserSpace.apply_state); `users` holds every other user's, each under
        the same keys; `lbIndex` and `deviceAuth` are the hub's. Each part is
        guarded on its own, as each section inside a space is: one unreadable user
        costs that user, never the owner or the others.

        `primaryUser` names whose space the top level is. A file without it (P1's)
        is HUB_ND_USER's. When it names someone else, HUB_ND_USER was changed:
        that user's space moves under `users` and HUB_ND_USER's comes up to the
        top level (`_move_primary`, ruling R15).
        """
        named = data.get("primaryUser")
        old = _space_key(named) if isinstance(named, str) else ""
        moved_from = old if old and old != self.primary_user else None
        if moved_from is None:
            self.primary_space.apply_state(data)
        else:
            self._move_primary(moved_from, data)

        def lb_index() -> None:
            # Additive like `mixes`: a state.json from before the index mirror
            # simply has no hint, and welcome omits the field until lb-bot pushes.
            self.lb_index = _lb_index_hint(data.get("lbIndex"))

        def device_auth() -> None:
            # Additive: a file from before sign-in has none. Only well-formed rows:
            # a sha256 hex key bound to a user and a device id.
            raw = data.get("deviceAuth")
            for h, row in (raw if isinstance(raw, dict) else {}).items():
                if not (isinstance(h, str) and len(h) == 64
                        and all(c in "0123456789abcdef" for c in h)):
                    continue
                if not isinstance(row, dict):
                    continue
                user, did = _space_key(row.get("user")), row.get("deviceId")
                if not user or not isinstance(did, str) or not did:
                    continue
                self.device_auth[h] = {"user": user, "deviceId": did,
                                       "createdAt": _as_int(row.get("createdAt"), 0, 0)}

        def users() -> None:
            raw = data.get("users")
            if raw is None:
                return
            if not isinstance(raw, dict):
                raise TypeError(f"users is {type(raw).__name__}, not an object")
            for name, section in raw.items():
                key = _space_key(name)
                if moved_from is not None and key == self.primary_user:
                    continue  # brought up to the top level by _move_primary
                if not key or key == self.primary_user or key in self.spaces:
                    # The primary user is the top level; a second spelling of a key
                    # already read would overwrite it.
                    log(f"state: skipped users entry {str(name)[:64]!r}")
                    continue
                if not isinstance(section, dict):
                    log(f"state: skipped unreadable users entry {key[:64]!r}")
                    continue
                self.space_for(key).apply_state(section, where=f"state users.{key[:64]}")

        def user_flags() -> None:
            raw = data.get("userFlags")
            for k, row in (raw if isinstance(raw, dict) else {}).items():
                key = _space_key(k)
                if not key or not isinstance(row, dict):
                    continue
                name = row.get("name")
                self.user_flags[key] = {
                    "name": name if isinstance(name, str) and name else key,
                    "admin": row.get("admin") is True,
                    "checkedAt": _as_int(row.get("checkedAt"), 0, 0)}

        def archived_users() -> None:
            # Additive (R37): kept as written, never applied as a space.
            raw = data.get("archivedUsers")
            for k, entry in (raw if isinstance(raw, dict) else {}).items():
                if isinstance(k, str) and k and isinstance(entry, dict):
                    self.archived_users[k] = entry

        for name, section in (("lbIndex", lb_index), ("deviceAuth", device_auth),
                              ("userFlags", user_flags), ("archivedUsers", archived_users),
                              ("users", users)):
            try:
                section()
            except Exception as e:  # noqa: BLE001
                log(f"state: skipped unreadable {name}:", e)
        try:
            self._prune_device_auth()
        except Exception as e:  # noqa: BLE001
            log("state: device credential pruning failed:", e)

    def _move_primary(self, old: str, data: dict) -> None:
        """HUB_ND_USER is no longer the user the file's top level belongs to (R15).

        The top level (with today's station side files) becomes `old`'s space,
        filed under `users`; `users[<HUB_ND_USER>]`, if there is one, becomes the
        primary space (with its `.users/` side files), else the primary space
        starts empty. Nothing is dropped. The old primary user's stations and
        history are written to their new place here, before anything can save
        state.json; `_finish_primary_move` does the rest once the load is done.
        """
        new = self.primary_user
        log(f"primary user changed from {old!r} to {new!r} (HUB_ND_USER): {old!r}'s "
            f"state moves under users, {new!r}'s comes to the top level")
        prim = self.primary_space
        old_sp = self.space_for(old)
        # Today's side files (loaded into the primary engine as it was built) are
        # the old primary user's; the new one's are their `.users/` copies.
        theirs = StationEngine(prim, self.station_shared, side_base=_space_side_base(new))
        old_sp.stations.stations, old_sp.stations.history = (prim.stations.stations,
                                                             prim.stations.history)
        prim.stations.stations, prim.stations.history = theirs.stations, theirs.history
        old_sp.stations.persist_now()
        self._primary_move = theirs
        users = data.get("users")
        section = None
        for name, raw in (users.items() if isinstance(users, dict) else ()):
            if _space_key(name) == new and isinstance(raw, dict):
                section = raw
                break
        if section is not None:
            prim.apply_state(section, where=f"state users.{new[:64]} (now primary)")
        old_sp.apply_state(data, where=f"state (previous primary {old[:64]})")

    def _finish_primary_move(self) -> None:
        """The rest of a primary-user move, in an order a crash cannot lose data
        in: state.json names the new primary user first, then today's side files
        become theirs, then their `.users/` copies go. (A crash between the first
        two steps leaves today's side files read as the new user's at the next
        start: misfiled, not lost; the old user's copy is already in `.users/`.)"""
        theirs = self._primary_move
        if theirs is None:
            return
        self._primary_move = None
        self._save(blocking_backup=True)
        self.primary_space.stations.persist_now()
        for f in (theirs._history_file, theirs._stations_file):  # noqa: SLF001
            try:
                os.unlink(f.path)
            except FileNotFoundError:
                pass
            except OSError as e:
                log(f"could not remove {os.path.basename(f.path)}:", e)

    async def _device_sweep_loop(self) -> None:
        """Expire stale picker rows while the hub runs, not just at startup."""
        while True:
            await asyncio.sleep(DEVICE_SWEEP_INTERVAL)
            await self._sweep_once()

    async def _sweep_once(self) -> None:
        """One pass of the sweep: every space's stale devices and idle stations,
        then the credentials whose device is gone (design §6.2 Expiry, R5)."""
        for sp in list(self.spaces.values()):
            try:  # per space: one user's failure must not skip the others
                if sp._prune_devices():  # noqa: SLF001 — same module
                    self._save()
                    await sp._broadcast_devices()  # noqa: SLF001
                sp.stations._sweep()  # noqa: SLF001
            except Exception as e:  # noqa: BLE001 — a sweep must never kill the hub
                log("device sweep error:", e)
        try:
            if self._prune_device_auth():
                self._save()
        except Exception as e:  # noqa: BLE001
            log("device credential sweep error:", e)

    def server_info(self) -> dict:
        """`welcome.server` (PROTOCOL §3.1): `{id, name, publicUrl?, version?}`. `publicUrl` is
        left out when HUB_PUBLIC_URL is unset, so a client never reads a null as an
        address. The same for every user."""
        info = {"id": self.server_id, "name": self.server_name}
        if self.public_url:
            info["publicUrl"] = self.public_url
        # Worbus P4 (design §6.7): `0.4.0 (678af87)`, left out when WORBUS_VERSION
        # is unset.
        if SERVER_VERSION:
            info["version"] = SERVER_VERSION
        return info

    def info_body(self) -> dict:
        """`GET /hub/info` (PROTOCOL §3): a constant of the process. No address, no
        state, nothing read from Navidrome or lb-bot."""
        return {"service": "worbus", "serverId": self.server_id,
                "name": self.server_name, "signin": True}

    def health(self) -> dict:
        """Liveness snapshot for the HTTP health endpoint.

        Deliberately carries NO session intent (no active device, queue contents or
        play-state): the port is a plain unauthenticated HTTP probe.
        """
        return {
            "status": "ok",
            "uptimeSeconds": int(time.monotonic() - self._started_at),
            # Counts over every user's space; nothing names a user or a device.
            "devices": sum(len(sp.devices) for sp in self.spaces.values()),
            "online": sum(1 for sp in self.spaces.values()
                          for d in sp.devices.values() if d.online),
            # The command echo at work (PROTOCOL §5.3). `staleReports` counts
            # reports dropped because they were read before a directive took
            # effect: above zero means the rule is doing its job. `echoBackstops`
            # counts receivers that left a directive unconfirmed for
            # ECHO_BACKSTOP: above zero means one is breaking its contract.
            "staleReports": self._stale_reports,
            "echoBackstops": self._echo_backstops,
            # W1: `setQueue`s from a `playOrder` device whose shuffle order did not
            # index its queue (answered with the hub's order). Above zero = a client bug.
            "badOrders": self._bad_orders,
        }

    def _state_payload(self) -> tuple[str, Optional[str]]:
        """state.json's text, serialised once, plus the signature of its
        irreplaceable part (see `_durable_signature_of`).

        The layout keeps a rollback whole (design §6.3): the primary user's space
        is in exactly the top-level keys a P1 hub reads, so that hub finds the
        owner's state as it left it and ignores the two new keys; every other
        user is under `users`, each with the same keys; device credentials
        (hashes only) are under `deviceAuth`."""
        data = self.primary_space.state_dict()
        data["lbIndex"] = self.lb_index
        data["users"] = {key: sp.state_dict() for key, sp in self.spaces.items()
                         if key != self.primary_user}
        data["deviceAuth"] = self.device_auth
        data["userFlags"] = self.user_flags
        # R37: deleted users' spaces, archived; a P1 hub ignores the key.
        data["archivedUsers"] = self.archived_users
        # Whose space the top level is (R15); a P1 hub ignores it.
        data["primaryUser"] = self.primary_user
        return json.dumps(data), _durable_signature_of(data)

    def _save(self, blocking_backup: bool = False) -> None:
        # Synchronous, on the loop, and NOT fsynced — on purpose. This runs on every
        # session broadcast, and a second writer in a thread could land an older
        # payload last. Durability for the part that needs it is the backup's job.
        try:
            # Built inside the try: _saved_queues_list() sorts records, and a persistence
            # failure must not escape into whichever act handler happened to trigger it.
            payload, sig = self._state_payload()
            os.makedirs(os.path.dirname(STATE_PATH) or ".", exist_ok=True)
            tmp = STATE_PATH + ".tmp"
            with open(tmp, "w", encoding="utf-8") as f:
                f.write(payload)
            os.replace(tmp, STATE_PATH)
        except Exception as e:  # noqa: BLE001
            log("failed to save state:", e)
            return
        self._request_backup(sig, payload, blocking=blocking_backup)

    def _request_backup(self, sig: Optional[str], payload: str,
                        blocking: bool = False) -> None:
        """Queue a durable copy of `payload` if its irreplaceable part has changed.

        Called on every save, and a no-op on nearly all of them: position, queue and
        device changes leave the signature alone, so they cost no fsync. Single
        flight, like the play-queue mirror — the newest payload replaces a waiting
        one and one worker does the writing.
        """
        if sig is None or sig == self._backup_sig:
            return
        self._backup_sig = sig
        self._backup_latest = (sig, payload)
        if self._backup_task is not None and not self._backup_task.done():
            self._backup_pending = True  # the running worker picks it up
            return
        if not blocking:
            try:
                asyncio.get_running_loop()
            except RuntimeError:
                blocking = True  # no loop (boot, or a test driving _save directly)
        if blocking:
            # Nothing is being served and no worker exists, so write it here.
            self._backup_latest = None
            self._write_backup(sig, payload)
            return
        self._backup_pending = True
        self._backup_task = asyncio.create_task(self._backup_worker())

    def _write_backup(self, sig: str, payload: str) -> None:
        try:
            _write_state_backup_blocking(STATE_PATH + STATE_BACKUP_SUFFIX, payload)
        except Exception as e:  # noqa: BLE001
            self._backup_failed(sig, e)

    def _backup_failed(self, sig: str, err: Exception) -> None:
        log("failed to write state backup:", err)
        # Forget the signature so the next save tries again — unless a newer one
        # has been queued since, in which case that attempt is already on its way.
        if self._backup_sig == sig:
            self._backup_sig = None

    async def _backup_worker(self) -> None:
        try:
            while self._backup_pending:
                self._backup_pending = False
                sig, payload = self._backup_latest
                self._backup_latest = None
                try:
                    await asyncio.to_thread(
                        _write_state_backup_blocking,
                        STATE_PATH + STATE_BACKUP_SUFFIX, payload)
                except Exception as e:  # noqa: BLE001
                    self._backup_failed(sig, e)
        finally:
            self._backup_task = None

    def set_lb_index(self, hint: dict) -> None:
        """Adopt a pushed index head and persist it, throttled (LB_INDEX_SAVE_THROTTLE),
        with a trailing save for the last throttled push.

        Written at once: a new epoch, the change a restarted hub must not forget,
        since it is what tells a client its whole mirror is void; and (Worbus P1)
        a `progress` that appears, goes, or reaches `unindexed: 0`. A build's
        final push usually lands inside the window of the one before it, and
        lb-bot does not send it again, so a hub killed before the trailing save
        came back showing a bar stuck at its last count."""
        old = self.lb_index
        new_epoch = old is None or old.get("epoch") != hint["epoch"]
        old_progress = (old or {}).get("progress")
        progress = hint.get("progress")
        bar_edge = ((old_progress is None) != (progress is None)
                    or (progress is not None and progress["unindexed"] == 0
                        and progress != old_progress))
        self.lb_index = dict(hint)
        now = time.monotonic()
        if (new_epoch or bar_edge
                or now - self._last_lb_index_save_at >= LB_INDEX_SAVE_THROTTLE):
            self._save_lb_index()
            return
        if self._lb_index_trailing is None:
            delay = self._last_lb_index_save_at + LB_INDEX_SAVE_THROTTLE - now
            try:
                self._lb_index_trailing = asyncio.get_running_loop().call_later(
                    max(delay, 0.0), self._save_lb_index)
            except RuntimeError:  # no loop (a test driving this directly)
                pass

    def _save_lb_index(self) -> None:
        if self._lb_index_trailing is not None:
            self._lb_index_trailing.cancel()
            self._lb_index_trailing = None
        self._last_lb_index_save_at = time.monotonic()
        self._save()

    @staticmethod
    def _bind_device_id(desc: dict, bound_id: str, dname: str) -> dict:
        """The id a secret-bound hello registers (design §6.2): the secret's own,
        whatever the hello claims, except a `cast-` id whose `bridgedBy` is the
        secret's id, which is that user's bridged speaker."""
        claimed = desc.get("id")
        if isinstance(claimed, str) and claimed.startswith("cast-") \
                and desc.get("bridgedBy") == bound_id:
            return desc
        if claimed not in (None, bound_id):
            log(f"hello from {dname!r} claimed id {str(claimed)[:16]!r}; "
                f"its secret is bound to {bound_id[:8]}, which it registers as")
        desc = dict(desc)
        desc["id"] = bound_id
        desc.pop("bridgedBy", None)
        return desc

    async def handler(self, ws: Any) -> None:
        dev: Optional[Device] = None
        space: Optional[UserSpace] = None
        close = UserSpace._close  # noqa: SLF001 — same module
        # PROTOCOL §3: clients connect to /connect or to `/` (an address's base,
        # §3.4, may be either); both are accepted and equal.
        path = (getattr(ws, "request", None) and ws.request.path) or getattr(ws, "path", "/")
        path = (path or "/").split("?")[0].rstrip("/") or "/"
        if path not in ("/connect", "/"):
            await close(ws, 4004, "bad path")
            return
        try:
            # First frame MUST be hello + valid token.
            raw = await asyncio.wait_for(ws.recv(), timeout=10)
            msg = json.loads(raw)
            if not isinstance(msg, dict):
                await close(ws, 4002, "protocol")
                return
            desc = msg.get("device")
            desc = dict(desc) if isinstance(desc, dict) else {}
            dname = str(desc.get("name", "?"))[:64]
            auth = msg.get("auth")
            secret = auth.get("deviceSecret") if isinstance(auth, dict) else None
            got = msg.get("token") if isinstance(msg.get("token"), str) else ""

            async def refuse_token() -> None:
                # Length only, never a prefix of what was supplied. The prefix was there to
                # catch a quoted value from docker --env-file, and the length difference it
                # produces says the same thing without putting four characters of somebody's
                # secret in a log file that gets pasted into bug reports.
                log(f"AUTH REJECTED for {dname!r}: supplied token has length {len(got)}, "
                    f"expected {len(TOKEN)} — check HUB_TOKEN "
                    f"(note: docker --env-file does NOT strip quotes, which shows up here "
                    f"as a length two greater than expected)"
                    + ("" if ACCEPT_SHARED_TOKEN else
                       "; HUB_ACCEPT_SHARED_TOKEN is off, so the shared token is refused"))
                await ws.send(json.dumps({"t": "error", "code": "auth", "message": "bad token"}))
                await close(ws, 4001, "auth")

            async def refuse_signed_out(why: str) -> None:
                log(f"SIGNED OUT: {dname!r} {why}")
                await ws.send(json.dumps(SIGNED_OUT_FRAME))
                await close(ws, 4005, "signed out")

            # Which user's space this connection is bound to, for its whole life
            # (design §6.2-6.3): a device secret's user, or for the legacy shared
            # token the primary user.
            if msg.get("t") != "hello":
                await refuse_token()
                return
            if isinstance(secret, str) and secret:
                bound = self.auth_secret(secret)
                if bound is None:
                    await refuse_signed_out(f"offered a device secret this hub does not hold "
                                            f"(length {len(secret)})")
                    return
                user, bound_id = bound
                desc = self._bind_device_id(desc, bound_id, dname)
                space, caller = self.space_for(user), self.caller_for(user)
            elif not TOKEN:
                # Loopback with HUB_ALLOW_INSECURE_NO_AUTH: any token or none is the
                # primary user, as the base hub did (R22). Only a device secret is
                # checked (above): it names a user.
                space, caller = self.primary_space, self.caller_for(self.primary_user,
                                                                     legacy=True)
            elif got:
                if not (ACCEPT_SHARED_TOKEN and hmac.compare_digest(got, TOKEN)):
                    await refuse_token()
                    return
                space, caller = self.primary_space, self.caller_for(self.primary_user,
                                                                     legacy=True)
            else:
                await refuse_signed_out("sent no credential")
                return

            # Before registering, so a device is never half-announced while its
            # welcome waits. A no-op once the hub's first lb-bot probe is in.
            await LB.wait_first_probe(LB_PROBE_STARTUP_WAIT)
            if self.spaces.get(space.key) is not space:
                # Archived while this hello waited (R37, R38): its user is gone.
                await refuse_signed_out("its user's space was archived while it waited")
                return
            # NOTHING may suspend between here and the write of `welcome`. _register
            # adopts the socket, so from that line every directive for this device
            # is written to it, and `welcome` has to be the first frame on it: it is
            # where both sides zero the command echo (PROTOCOL §5.2), and a `do`
            # ahead of it would be numbered for a connection that has not begun.
            # `ws.send` writes its frame before it first suspends.
            dev, arrival = space._register(desc, ws)  # noqa: SLF001
            welcome = {
                "t": "welcome",
                "deviceId": dev.id,
                "features": list(HUB_FEATURES),
                # Who this socket acts for (R2): an older client ignores it.
                "user": caller.wire(),
                # Which server this is, and the address it may be reached at away
                # from home (P3): the same for every user. An older client ignores it.
                "server": self.server_info(),
                "session": space._session_snapshot(),  # noqa: SLF001
                "savedQueues": space._saved_queues_list(),  # noqa: SLF001
                "mixes": space._mixes_list(),  # noqa: SLF001
                "devices": [d.info(space.session.active_device_id)
                            for d in space.devices.values()],
                # lb-bot's availability and the routes this hub proxies — the
                # `/lb/status` answer, delivered without a client awaiting it.
                "lb": LB.welcome_info(),
                # The station the session is bound to (§18.2), or null: a device
                # joining mid-station learns `after` without a round trip.
                "station": space.stations.welcome_station(),
            }
            if self.lb_index is not None:
                welcome["lbIndex"] = dict(self.lb_index)
            space._echo_reset(dev)  # noqa: SLF001
            dev.session_rev_sent = welcome["session"]["rev"]
            await space._send(dev, welcome)  # noqa: SLF001
            await space._broadcast_devices()  # noqa: SLF001
            log(f"+ {dev.name} ({dev.id[:8]}) connected; caps={dev.caps}; {arrival}")
            self.refresh_if_stale(space.key)

            async for raw in ws:
                if dev.ws is not ws:
                    # Superseded: a newer socket registered this id and this one is
                    # being closed in the background. What it still delivers was
                    # sent on a connection the hub has moved on from. A report on it
                    # carries the old connection's `applied`, and a `released` or
                    # `loaded` would answer a question now put to the new socket;
                    # those fall to their timeouts.
                    dlog(f"frame from a superseded socket of {dev.name}/{dev.id[:8]} dropped")
                    continue
                try:
                    await space._on_message(dev, json.loads(raw))  # noqa: SLF001
                except Exception as e:  # noqa: BLE001 — never let one bad frame kill the socket
                    log("message error:", e)
        except (asyncio.TimeoutError, json.JSONDecodeError):
            await close(ws, 4002, "protocol")
        except websockets.ConnectionClosed:
            pass
        finally:
            if dev and space is not None:
                await space._disconnect(dev, ws)  # noqa: SLF001



# --------------------------------------------------------------------------- #
# Serving the proxy on the WebSocket port
#
# `websockets`' legacy asyncio server calls process_request() after the request
# line + headers, before the handshake; returning a triple short-circuits the
# connection into a plain HTTP response. Two things need a protocol subclass
# rather than the plain `process_request=` callable:
#   * its read_request() hard-rejects any method other than GET, and two proxy
#     routes are POSTs;
#   * process_request() as a bare callable gets no access to the StreamReader,
#     so it could never read a request body.
# This is legacy-API territory (requirements.txt pins websockets<14): if the
# internals ever move, the import below fails, the hub logs it and keeps serving
# WebSocket traffic with the proxy off rather than refusing to start.
# --------------------------------------------------------------------------- #
def _build_proxy_protocol() -> Optional[type]:
    try:
        from websockets.legacy.http import read_headers, read_line
        from websockets.legacy.server import WebSocketServerProtocol
    except Exception as e:  # noqa: BLE001
        log("audiomuse proxy unavailable (websockets internals moved):", e)
        return None

    class ProxyProtocol(WebSocketServerProtocol):  # type: ignore[misc,valid-type]
        http_method = "GET"
        body_consumed = False

        async def read_http_request(self):  # type: ignore[override]
            # Same as upstream's, minus the GET-only assertion, and remembering the
            # method so process_request can route POSTs.
            request_line = await read_line(self.reader)
            try:
                method, raw_path, version = request_line.split(b" ", 2)
            except ValueError:
                raise ValueError(f"invalid HTTP request line: {request_line!r}") from None
            if version != b"HTTP/1.1":
                raise ValueError(f"unsupported HTTP version: {version!r}")
            self.http_method = method.decode("ascii", "surrogateescape")
            path = raw_path.decode("ascii", "surrogateescape")
            headers = await read_headers(self.reader)
            self.path = path
            self.request_headers = headers
            return path, headers

        async def process_request(self, path, request_headers):  # type: ignore[override]
            # Checked ahead of the proxies: /lb/notify, /lb/fill and /lb/index
            # sit under the lb prefix but are inbound, so LbProxy would 404 them
            # against its route table. (/lb/index matches only exactly, so the
            # proxied /lb/index/changes and /lb/index/keys fall through.)
            result = await _handle_hub_auth(self, path, request_headers,
                                            self.http_method)
            if result is None:
                result = await _handle_lb_notify(self, path, request_headers,
                                                 self.http_method)
            if result is None:
                result = await _handle_lb_fill(self, path, request_headers,
                                               self.http_method)
            if result is None:
                result = await _handle_lb_index(self, path, request_headers,
                                                self.http_method)
            if result is None:
                result = await _handle_cover(self, path, request_headers,
                                             self.http_method)
            if result is None:
                for proxy in PROXIES:
                    result = await proxy.handle(self, path, request_headers,
                                                self.http_method)
                    if result is not None:
                        break
            if result is None and self.http_method != "GET":
                # Not a proxy route and not a handshake — don't fall through into the
                # WS upgrade with a method it can't answer.
                result = _http_json(405, {"error": "method not allowed"})
            if result is not None:
                await _drain_body(self, request_headers)
                return result
            return None

    return ProxyProtocol


async def _serve_health(hub: Hub, reader: asyncio.StreamReader,
                        writer: asyncio.StreamWriter) -> None:
    """Answer any HTTP request on the health port with the hub's status JSON."""
    try:
        await reader.readline()  # request line; content ignored
        while True:               # drain headers up to the blank line
            line = await reader.readline()
            if line in (b"\r\n", b"\n", b""):
                break
        body = json.dumps(hub.health()).encode()
        writer.write(
            b"HTTP/1.1 200 OK\r\n"
            b"Content-Type: application/json\r\n"
            b"Content-Length: " + str(len(body)).encode() + b"\r\n"
            b"Connection: close\r\n\r\n" + body
        )
        await writer.drain()
    except Exception:  # noqa: BLE001 — health probe must never raise
        pass
    finally:
        try:
            writer.close()
        except Exception:  # noqa: BLE001
            pass


# The secrets `.env.example` ships start with this. A copied, unedited file would
# otherwise run with a publicly known token: HUB_TOKEN is the whole administrative
# surface, and lb-bot (Worbus P1) accepts it as its trusted service caller too. Only
# the placeholder is refused, never a "short" value — a real token is whatever its
# owner chose (B-303).
_EXAMPLE_SECRET_PREFIX = "change-me"


# `.env.example`'s commented service-account placeholders (ruling R13), refused if
# a copy is uncommented without being filled in. tools/test_startup_config.py reads
# them out of the file, so the two cannot drift apart.
_ND_EXAMPLE_VALUES = {"NAVIDROME_URL": "https://navidrome.example.com",
                      "HUB_ND_USER": "your-navidrome-username",
                      "HUB_ND_PASS": "your-navidrome-password"}


def _unquote(value: str) -> str:
    v = value.strip()
    if len(v) >= 2 and v[0] == v[-1] and v[0] in "\"'":
        v = v[1:-1].strip()
    return v


def _is_nd_example(name: str, value: str) -> bool:
    want = _ND_EXAMPLE_VALUES.get(name)
    return want is not None and _unquote(value).rstrip("/").lower() == want


def _is_example_secret(value: str) -> bool:
    v = value.strip()
    # `docker run --env-file` keeps quotes literally (compose strips them), so a
    # quoted placeholder must still read as the placeholder.
    if len(v) >= 2 and v[0] == v[-1] and v[0] in "\"'":
        v = v[1:-1].strip()
    return v.lower().startswith(_EXAMPLE_SECRET_PREFIX)


class ConfigRefusal(ValueError):
    """A setting, or a file the hub keeps, that the hub must not start with. The
    message names it (never a secret's value) and is what the operator reads."""


def resolve_hub_name(raw: Optional[str]) -> str:
    """HUB_NAME (Worbus P3, design §6.1): unset is the default; set, it is trimmed
    and must be 1 to HUB_NAME_MAX characters. Raises ConfigRefusal otherwise."""
    if raw is None:
        return HUB_NAME_DEFAULT
    name = _unquote(raw)
    if not name:
        raise ConfigRefusal("HUB_NAME is set but blank; give it a name of 1 to "
                            f"{HUB_NAME_MAX} characters, or unset it for the default "
                            f"({HUB_NAME_DEFAULT!r}).")
    if len(name) > HUB_NAME_MAX:
        raise ConfigRefusal(f"HUB_NAME is longer than {HUB_NAME_MAX} characters; "
                            "shorten it.")
    return name


def normalise_public_url(raw: Optional[str]) -> Optional[str]:
    """HUB_PUBLIC_URL (Worbus P3, design §6.2) as `wss://host[:port][/path]`, or None
    when unset (unset or blank). `https://` is stored as `wss://`; a trailing `/` and
    a trailing `/connect` are dropped, a path is kept. Raises ConfigRefusal, naming
    the setting, for any other scheme (a device secret would cross the internet in
    plain text over `ws://` or `http://`), a value with no host, one that does not
    parse, and the `.env.example` placeholder."""
    if raw is None:
        return None
    value = _unquote(raw)
    if not value:
        return None
    bad = "HUB_PUBLIC_URL must look like wss://hub.example.org[:port][/path] "
    m = re.match(r"([A-Za-z][A-Za-z0-9+.\-]*)://(.*)$", value, re.S)
    if m is None:
        raise ConfigRefusal(bad + f"(or https://…); {_redact(value)!r} has no scheme.")
    scheme = m.group(1).lower()
    if scheme not in ("wss", "https"):
        raise ConfigRefusal(
            f"HUB_PUBLIC_URL must be wss:// (or https://): {scheme}:// would send the "
            "device secret across the internet in plain text.")
    rest = m.group(2)
    if re.search(r"\s", rest):
        raise ConfigRefusal(bad + "and may not contain spaces.")
    try:
        parts = urllib.parse.urlsplit("wss://" + rest)
        host = parts.hostname
        parts.port  # noqa: B018 — raises ValueError for a port that is not a number
    except ValueError:
        raise ConfigRefusal(bad + "and the address does not parse.") from None
    if not host:
        raise ConfigRefusal(bad + "and needs a host.")
    if "@" in parts.netloc or parts.query or parts.fragment or "?" in rest or "#" in rest:
        raise ConfigRefusal(bad + "with no user, query or fragment.")
    path = parts.path.rstrip("/")
    if path.endswith("/connect"):
        path = path[:-len("/connect")]
    path = path.rstrip("/")
    out = "wss://" + parts.netloc.lower() + path
    if out == _PUBLIC_URL_EXAMPLE:
        raise ConfigRefusal("HUB_PUBLIC_URL is still the example value; set your own "
                            "address, or leave it unset.")
    return out


def _redact(value: str) -> str:
    # A refusal names the setting, never its value; the only thing echoed back is
    # the leading characters, enough to recognise a typo.
    return value[:12] + ("…" if len(value) > 12 else "")


def load_or_mint_server_id(state_path: str) -> str:
    """The server's identity (Worbus P3, design §6.1): 32 lower-case hex characters
    in `<state_path>.server-id`, minted on the first start and never changed. A file
    that exists but holds anything else raises ConfigRefusal naming it, and is never
    replaced: a new id makes every client see a new server. The first write is
    atomic and durable (temp file, fsync, hard link into place, fsync of the
    directory), and never replaces a file another start published meanwhile: that
    one is read and validated instead."""
    path = state_path + SERVER_ID_SUFFIX
    try:
        with open(path, "rb") as f:
            raw = f.read(4096)
    except FileNotFoundError:
        raw = None
    except OSError as e:
        raise ConfigRefusal(f"The server identity file {path} cannot be read ({e}); "
                            "it is never replaced, because a new id makes every "
                            "client see a new server.") from None
    if raw is not None:
        text = raw.decode("utf-8", "replace")
        if text.endswith("\n"):
            text = text[:-1]
        if not _SERVER_ID_RE.fullmatch(text):
            raise ConfigRefusal(
                f"The server identity file {path} does not hold 32 lower-case hex "
                "characters on one line. It is never replaced, because a new id makes "
                "every client see a new server: repair it, or delete it to start a "
                "new server on purpose.")
        return text
    server_id = secrets.token_hex(16)
    tmp = f"{path}.{os.getpid()}.tmp"
    try:
        os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
        with open(tmp, "w", encoding="utf-8") as f:
            f.write(server_id + "\n")
            f.flush()
            os.fsync(f.fileno())
        try:
            # Publish without replacing: a link fails if a file appeared since the
            # read above (another start on the same state), and that file wins.
            try:
                os.link(tmp, path)
            except FileExistsError:
                return load_or_mint_server_id(state_path)
            except OSError:
                # A share without hard links: create the file exclusively instead.
                try:
                    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o644)
                except FileExistsError:
                    return load_or_mint_server_id(state_path)
                with os.fdopen(fd, "w", encoding="utf-8") as f:
                    f.write(server_id + "\n")
                    f.flush()
                    os.fsync(f.fileno())
        finally:
            try:
                os.unlink(tmp)
            except OSError:
                pass
    except OSError as e:
        raise ConfigRefusal(f"The server identity file {path} cannot be written "
                            f"({e}); the hub would show a new id at every start.") from None
    try:  # the rename is durable once the directory is; best-effort on a FUSE share
        dir_fd = os.open(os.path.dirname(path) or ".", os.O_RDONLY)
        try:
            os.fsync(dir_fd)
        finally:
            os.close(dir_fd)
    except OSError:
        pass
    return server_id


def startup_config_refusal(token: str, host: str, allow_insecure_no_auth: bool,
                           preview_url: str, preview_secret: str, *,
                           navidrome_url: Optional[str] = None,
                           nd_user: Optional[str] = None,
                           nd_pass: Optional[str] = None,
                           hub_name: Optional[str] = None,
                           public_url: Optional[str] = None) -> Optional[str]:
    """Why the hub must not start with this configuration, or None. Pure: the
    values are passed in, so the decision is testable without starting a hub.

    The service account (Worbus P2, design §6.1) is checked when it is passed,
    and `_check_auth_config` always passes it; None means "not part of this
    question", for a caller asking only about the token or the preview secret.
    A refusal names the setting, never a value."""
    if _is_example_secret(token):
        return ("HUB_TOKEN is still the example value; set your own "
                "(for example `openssl rand -hex 16`).")
    if not _unquote(token):  # whitespace only, or empty quotes, is as empty as empty
        if token.strip():
            # `""` / `''` (`docker run --env-file` keeps quotes literally): its
            # author meant empty, and the hub would take the two quote characters
            # as its token, a public one. Refused in the loopback no-auth mode too,
            # which would otherwise authenticate against that literal.
            return ("HUB_TOKEN is set to empty quotes; set your own "
                    "(for example `openssl rand -hex 16`), or leave it unset.")
        if not allow_insecure_no_auth:
            return (
                "HUB_TOKEN is not set.\n"
                "The WebSocket control plane has administrative reach — claiming device ids, "
                "rewriting the queue, moving playback — so the hub will not run without a token.\n"
                "Set HUB_TOKEN, or for a loopback-only experiment set "
                "HUB_ALLOW_INSECURE_NO_AUTH=true with HUB_HOST=127.0.0.1."
            )
        if host not in ("127.0.0.1", "::1", "localhost"):
            return (
                f"HUB_ALLOW_INSECURE_NO_AUTH is set but HUB_HOST is {host!r}.\n"
                "Unauthenticated mode is restricted to loopback — bind 127.0.0.1, or set HUB_TOKEN."
            )
    if preview_url:
        # An empty secret used to be a start-up warning that disabled the preview
        # proxy; with PREVIEW_URL set it is the same mistake as the placeholder.
        if _is_example_secret(preview_secret):
            return ("PREVIEW_SECRET is still the example value; set your own "
                    "(for example `openssl rand -hex 16`).")
        if not _unquote(preview_secret):  # empty quotes are empty (review finding 3)
            return ("PREVIEW_SECRET is not set but PREVIEW_URL is; set your own "
                    "(for example `openssl rand -hex 16`), or unset PREVIEW_URL.")
        # Only the hub holds both (B-312). HUB_TOKEN is the whole administrative
        # surface, and the sidecar's environment holds its preview secret.
        if token.strip() and _unquote(preview_secret) == _unquote(token):
            return ("PREVIEW_SECRET is the same as HUB_TOKEN; give the preview "
                    "sidecar a secret of its own (for example `openssl rand -hex 16`).")
    # Required since Worbus P2: users sign in against this Navidrome, the service
    # account re-reads them, and HUB_ND_USER is the primary user, whose space
    # today's state migrates to. Checked last, so the lines above keep their order.
    for name, value in (("NAVIDROME_URL", navidrome_url), ("HUB_ND_USER", nd_user),
                        ("HUB_ND_PASS", nd_pass)):
        if value is not None and not value.strip():
            return (f"{name} is not set.\n"
                    "The hub signs users in against its own Navidrome and keeps the "
                    "primary user's state for HUB_ND_USER, so NAVIDROME_URL, HUB_ND_USER "
                    "and HUB_ND_PASS (the service account) are all required.")
        if value is not None and _is_nd_example(name, value):
            # R13: `.env.example`'s commented placeholder, uncommented as it is.
            return f"{name} is still the example value; set your own."
    # Worbus P3 (discovery): both optional, checked when passed. None = unset.
    try:
        if hub_name is not None:
            resolve_hub_name(hub_name)
        normalise_public_url(public_url)
    except ConfigRefusal as e:
        return str(e)
    return None


def _check_auth_config() -> None:
    """Refuse to run as an open control plane, or with the example secrets.
    See ALLOW_INSECURE_NO_AUTH and startup_config_refusal."""
    refusal = startup_config_refusal(TOKEN, HOST, ALLOW_INSECURE_NO_AUTH,
                                     PREVIEW_URL, PREVIEW_SECRET,
                                     navidrome_url=NAVIDROME_URL, nd_user=ND_USER,
                                     nd_pass=ND_PASS, hub_name=HUB_NAME_RAW,
                                     public_url=HUB_PUBLIC_URL_RAW)
    if refusal:
        raise SystemExit(refusal)
    if not TOKEN:
        log("WARNING: running with NO AUTHENTICATION on loopback only "
            "(HUB_ALLOW_INSECURE_NO_AUTH). Never do this on a reachable interface.")


async def main() -> None:
    if SERVER_VERSION:
        # The first line of the log (design §6.7): which release this is.
        log(f"Worbus Server {SERVER_VERSION}")
    _check_auth_config()
    # Before the Hub exists, so a damaged identity file stops the start before
    # anything is read or written (design §6.1: never silently replaced).
    try:
        server_id = load_or_mint_server_id(STATE_PATH)
    except ConfigRefusal as e:
        raise SystemExit(str(e)) from None
    if AUDIOMUSE_URL and not TOKEN:
        log("WARNING: AUDIOMUSE_URL is set but HUB_TOKEN is empty — the AudioMuse "
            "proxy is DISABLED (it would be an open relay to the core API).")
    if LBBOT_URL and not TOKEN:
        log("WARNING: LBBOT_URL is set but HUB_TOKEN is empty — the lb-bot proxy is "
            "DISABLED. lb-bot's API has no auth of its own, so relaying it without "
            "a hub token would publish every route on the whitelist.")
    # PREVIEW_URL with an empty PREVIEW_SECRET is refused by _check_auth_config.
    if PREVIEW_URL and PREVIEW_SECRET and not PREVIEW_PUBLIC_URL:
        log("NOTE: PREVIEW_PUBLIC_URL is unset — previews play for a client that can "
            "reach PREVIEW_URL itself, but not on a Chromecast. The hub advertises "
            "previewCastable=false and both clients refuse a cast transfer while an "
            "ext: track is queued.")
    global HUB_INSTANCE
    hub = Hub(server_id=server_id)
    HUB_INSTANCE = hub
    log(f"Worbus hub on ws://{HOST}:{PORT}  "
        f"(Navidrome: {NAVIDROME_URL or '<unset>'}, "
        f"mirror={'on' if MIRROR_PLAYQUEUE and NAVIDROME_URL else 'off'})")

    # Installed unconditionally — NOT gated on AUDIOMUSE_URL. Without the custom
    # protocol nothing routes /sonic/*, so the request falls through to the WebSocket
    # upgrade and the client gets a stock 426 text/plain "Upgrade Required". That is
    # not JSON, so the clients' Tier-2 probe can't parse it, reads as a hard failure,
    # and never reaches the "hub has no AudioMuse → fall back to the direct route"
    # path that SonicProxy.handle's `if not self.enabled` branch exists to trigger.
    proxy_protocol = _build_proxy_protocol()
    if proxy_protocol is not None:
        for proxy in PROXIES:
            if proxy.enabled:
                log(f"{proxy.label} proxy on http://{HOST}:{PORT}{proxy.prefix}/* "
                    f"-> {proxy.upstream}")
            else:
                # Routed but not forwarding: the probe route answers
                # {"configured": false} and everything else a clean 503, so clients
                # demote instead of erroring.
                log(f"{proxy.label} proxy routed but NOT forwarding "
                    f"({proxy.disabled_reason})")

    loop = asyncio.get_running_loop()
    stop = loop.create_future()

    # Graceful shutdown: on SIGTERM/SIGINT (container stop), stop serving and flush
    # state + any pending mirror write, so an in-flight edit isn't lost on teardown.
    def _request_stop() -> None:
        if not stop.done():
            stop.set_result(None)
    for signame in ("SIGTERM", "SIGINT"):
        sig = getattr(signal, signame, None)
        if sig is not None:
            try:
                loop.add_signal_handler(sig, _request_stop)
            except NotImplementedError:
                pass  # Windows dev; the container runs on Linux

    health_server = await asyncio.start_server(
        lambda r, w: _serve_health(hub, r, w), HOST, HEALTH_PORT)
    log(f"health endpoint on http://{HOST}:{HEALTH_PORT}/")

    serve_kwargs: dict[str, Any] = {}
    if proxy_protocol is not None:
        serve_kwargs["create_protocol"] = proxy_protocol

    sweep = asyncio.create_task(hub._device_sweep_loop())  # noqa: SLF001 — same module
    user_refresh = asyncio.create_task(hub._user_refresh_loop())  # noqa: SLF001
    # The station engine's tier probe (PROTOCOL §18.1: every 10 min, and after a
    # failure), for the characters route's `available` and `engine`.
    # The probe is the hub's (`station_shared`): run through the primary user's
    # engine, its verdicts are every engine's.
    station_probe = (asyncio.create_task(hub.primary_space.stations.probe_loop())
                     if STATION.enabled else None)
    # The hub's own lb-bot probe, for `welcome.lb` (see LB_PROBE_STARTUP_WAIT).
    lb_probe = asyncio.create_task(LB.probe_loop()) if LB.enabled else None
    # The moods' lists (§18.5), built once the stations have probed AudioMuse, so
    # the first Home visit after a restart usually finds them ready.
    mood_warm = asyncio.create_task(hub.moods.warm_loop()) if MOOD.enabled else None
    # `open_timeout` is the WebSocket *handshake* deadline, and it defaults to 10s
    # -- but the HTTP proxies answer from inside `process_request`, which runs
    # during that handshake. So a proxied request slower than the handshake
    # deadline has its connection aborted before any response is written: the
    # client sees a dropped socket rather than a status, and both clients report
    # that as "lb-bot is busy or unreachable".
    #
    # That silently capped every slow route at 10s and made PROXY_SLOW_TIMEOUT
    # unreachable. `/lb/album/sources` is a live slskd fan-out measured at 45s, so
    # it could never answer at all; cold `/lb/fresh-releases`, `/lb/gap/search`
    # and the MusicBrainz-backed routes were on the same cliff. The deadline has
    # to clear the slowest thing the proxy is allowed to wait for.
    handshake_timeout = max(PROXY_TIMEOUT, PROXY_SLOW_TIMEOUT,
                            PROXY_SEARCH_TIMEOUT, STATION_BUDGET_S,
                            SIGNIN_ND_TIMEOUT + 1, USER_REFRESH_TIMEOUT) + 15
    async with websockets.serve(hub.handler, HOST, PORT,
                                ping_interval=PING_INTERVAL, ping_timeout=PING_TIMEOUT,
                                open_timeout=handshake_timeout,
                                max_size=4 * 1024 * 1024, **serve_kwargs):
        await stop  # run until a stop signal arrives

    sweep.cancel()
    user_refresh.cancel()
    if lb_probe is not None:
        lb_probe.cancel()
    if station_probe is not None:
        station_probe.cancel()
    if mood_warm is not None:
        mood_warm.cancel()
    hub.close_stations()   # every user's play history, written now rather than in 30 s

    health_server.close()
    await health_server.wait_closed()
    hub._save()
    if hub._backup_task is not None and not hub._backup_task.done():
        try:  # that save may have queued a backup: let the worker write it (bounded)
            await asyncio.wait_for(asyncio.shield(hub._backup_task),
                                   STATE_BACKUP_FLUSH_TIMEOUT)
        except Exception:  # noqa: BLE001
            pass
    for sp in list(hub.spaces.values()):
        task = sp._mirror_task  # noqa: SLF001 — same module
        if task is not None and not task.done():
            try:  # let a debounced savePlayQueue write finish (best-effort, short)
                await asyncio.wait_for(asyncio.shield(task), 3)
            except Exception:  # noqa: BLE001
                pass
    log("hub stopped; state flushed")


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
