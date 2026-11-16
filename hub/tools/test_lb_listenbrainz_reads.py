#!/usr/bin/env python3
"""
Discovery stage 2: the three ListenBrainz reads — `GET /lb/artist/popularity`,
`GET /lb/charts/listenbrainz` and `GET /lb/playlists/missing`.

Serves a stub lb-bot and drives the real `LbProxy.handle` (and the real inbound
`/lb/notify` handler), proving:

  - each route reaches its upstream path with exactly its listed names — an
    unlisted `user=` (or anything else) is dropped, every listed name survives;
  - each answer is cached: two reads, one upstream call;
  - `/lb/notify` flushes all three (B-498: an artist scan or a landing changes what
    the popularity route's "Popular" can claim, so an hour-old copy served the old
    labels after the artist's scan);
  - the memberships behind that: the chart and popularity are in LB_LIBRARY_ROUTES,
    the playlists route in LB_ATTENTION_ROUTES;
  - a 502 carrying `code` passes through cut to the screen error keys;
  - a 200 `known: false` (an artist ListenBrainz does not know) is a plain
    answer, cached like any other;
  - all three are advertised.

No real service. Exits non-zero on failure.
"""
from __future__ import annotations

import asyncio
import http.server
import json
import os
import sys
import threading
import time
import urllib.parse

os.environ.setdefault("HUB_TOKEN", "test-token")
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import hub  # noqa: E402

HITS: list[tuple[str, str, dict]] = []   # (method, path, query)
DOWN = [False]   # the popularity / chart stubs answer 502 listenbrainz_unavailable
READY = [True]   # the chart stub's `ready`
SLOW_PL = [0.0]  # seconds the playlists stub holds its answer


class Handler(http.server.BaseHTTPRequestHandler):
    def _send(self, status: int, body: dict) -> None:
        raw = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        self.send_header("X-Worbus-Identity", "1")
        self.end_headers()
        self.wfile.write(raw)

    def do_GET(self):  # noqa: N802
        path, _, query = self.path.partition("?")
        q = dict(urllib.parse.parse_qsl(query))
        HITS.append(("GET", path, q))
        primary = self.headers.get("X-Worbus-Primary") != "0"
        if path in ("/api/artist/popularity", "/api/charts/listenbrainz") and DOWN[0]:
            self._send(502, {"error": "ListenBrainz did not answer",
                             "code": "listenbrainz_unavailable",
                             "trace": "/srv/secret/path.py line 9", "token": "leak"})
        elif path == "/api/artist/popularity":
            if q.get("mbid") == "unknown":
                self._send(200, {"mbid": "unknown", "source": "ListenBrainz",
                                 "known": False, "albums": []})
            else:
                self._send(200, {"mbid": q.get("mbid"), "source": "ListenBrainz",
                                 "known": True, "albums": []})
        elif path == "/api/charts/listenbrainz":
            self._send(200, {"range": q.get("range", "week"), "source": "ListenBrainz",
                             "albums": [], "artists": [], "ready": READY[0]})
        elif path == "/api/playlists/missing":
            time.sleep(SLOW_PL[0])
            if not primary:
                self._send(403, {"error": "primary user only", "code": "primary_only"})
            else:
                self._send(200, {"albums": [{"groupId": "g1", "album": "Primary Only"}],
                                 "looseTracks": 0, "scannedAt": None, "pendingRescan": 0})
        else:
            self._send(404, {})

    def log_message(self, *_args):
        pass


class Reader:
    def __init__(self, data: bytes) -> None:
        self._data = data

    async def readexactly(self, n: int) -> bytes:
        out, self._data = self._data[:n], self._data[n:]
        return out


class Protocol:
    def __init__(self, body: bytes) -> None:
        self.reader = Reader(body)


ROUTES = {
    "popularity": (("GET", "/lb/artist/popularity"), "/api/artist/popularity"),
    "chart": (("GET", "/lb/charts/listenbrainz"), "/api/charts/listenbrainz"),
    "playlists": (("GET", "/lb/playlists/missing"), "/api/playlists/missing"),
}


def main() -> int:
    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    port = server.server_address[1]
    threading.Thread(target=server.serve_forever, daemon=True).start()

    original_url = hub.LBBOT_URL
    hub.LBBOT_URL = f"http://127.0.0.1:{port}"
    proxy = hub.LbProxy()
    auth = {"Authorization": f"Bearer {hub.TOKEN}"}
    failures: list[str] = []

    def get(path: str):
        return asyncio.run(proxy.handle(None, path, dict(auth), "GET"))

    def hits_for(upstream: str) -> int:
        return sum(1 for h in HITS if h[1] == upstream)

    async def notify() -> tuple:
        body = json.dumps({"release_mbid": "rel-1", "rgid": "rg-1"}).encode()
        headers = {"Authorization": f"Bearer {hub.TOKEN}",
                   "Content-Length": str(len(body))}
        return await hub._handle_lb_notify(Protocol(body), "/lb/notify", headers, "POST")

    # The notify handler invalidates `hub.LB`, the hub's own proxy; drive that one
    # so the flush under test is the real handler's.
    original_proxy = proxy
    proxy = hub.LB

    try:
        # --- param allowlists: every listed name survives, the rest is dropped
        cases = [
            ("popularity", "mbid=a1b2&user=leak&limit=9", {"mbid": "a1b2"}),
            ("chart", "range=month&limit=7&user=leak&mbid=x",
             {"range": "month", "limit": "7"}),
            ("playlists", "user=leak&limit=3&mbid=x", {}),
        ]
        for name, query, want in cases:
            route, upstream = ROUTES[name]
            HITS.clear()
            proxy._cache.clear()
            status, _h, _b = get(f"{route[1]}?{query}")
            if status != 200:
                failures.append(f"{route[1]} should answer 200, got {status}")
                continue
            if not HITS or HITS[0][1] != upstream:
                failures.append(f"{route[1]} reached the wrong upstream path: {HITS}")
                continue
            if HITS[0][2] != want:
                failures.append(f"{route[1]}: upstream query should be exactly {want}, "
                                f"got {HITS[0][2]}")

        # --- each is cached: two reads, one upstream call -----------------------
        for name, query in (("popularity", "mbid=a1b2"), ("chart", "range=week&limit=20"),
                            ("playlists", "")):
            route, upstream = ROUTES[name]
            proxy._cache.clear()
            HITS.clear()
            url = route[1] + ("?" + query if query else "")
            get(url)
            get(url)
            if hits_for(upstream) != 1:
                failures.append(f"two identical {route[1]} reads should make one upstream "
                                f"call, got {hits_for(upstream)}")

        # --- a different query is a different cache slot ------------------------
        proxy._cache.clear()
        HITS.clear()
        get("/lb/charts/listenbrainz?range=week")
        get("/lb/charts/listenbrainz?range=year")
        get("/lb/artist/popularity?mbid=one")
        get("/lb/artist/popularity?mbid=two")
        if hits_for("/api/charts/listenbrainz") != 2 or hits_for("/api/artist/popularity") != 2:
            failures.append(f"different queries must not share a cache slot: {HITS}")

        # --- an artist ListenBrainz does not know is an answer, kept ------------
        proxy._cache.clear()
        HITS.clear()
        s1, _h, b1 = get("/lb/artist/popularity?mbid=unknown")
        s2, _h, b2 = get("/lb/artist/popularity?mbid=unknown")
        d = json.loads(b1)
        if s1 != 200 or s2 != 200 or d.get("known") is not False or d.get("albums") != []:
            failures.append(f"known:false answer was altered: {s1} {b1!r}")
        if hits_for("/api/artist/popularity") != 1:
            failures.append("a known:false popularity answer should be cached like any other")

        # --- /lb/notify flushes the chart, the playlists and popularity (B-498) --
        proxy._cache.clear()
        HITS.clear()
        urls = {"popularity": "/lb/artist/popularity?mbid=a1b2",
                "chart": "/lb/charts/listenbrainz?range=week&limit=20",
                "playlists": "/lb/playlists/missing"}
        for u in urls.values():
            get(u)
        before = {n: hits_for(ROUTES[n][1]) for n in urls}
        status, _h, _b = asyncio.run(notify())
        if status != 200:
            failures.append(f"/lb/notify answered {status}")
        for u in urls.values():
            get(u)
        after = {n: hits_for(ROUTES[n][1]) for n in urls}
        if after["chart"] != before["chart"] + 1:
            failures.append(f"/lb/notify must flush the chart: {before} -> {after}")
        if after["playlists"] != before["playlists"] + 1:
            failures.append(f"/lb/notify must flush the playlists route: {before} -> {after}")
        if after["popularity"] != before["popularity"] + 1:
            failures.append(f"/lb/notify must flush popularity (B-498): {before} -> {after}")

        # --- the sets behind that ------------------------------------------------
        if ROUTES["chart"][0] not in hub.LB_LIBRARY_ROUTES:
            failures.append("the chart carries ownership: it belongs in LB_LIBRARY_ROUTES")
        if ROUTES["playlists"][0] not in hub.LB_ATTENTION_ROUTES:
            failures.append("the playlists route belongs in LB_ATTENTION_ROUTES")
        if ROUTES["popularity"][0] not in hub.LB_LIBRARY_ROUTES:
            failures.append("popularity's labels depend on the index: it belongs in "
                            "LB_LIBRARY_ROUTES (B-498)")

        # --- the spec's ttl, pool and error keys --------------------------------
        want_ttl = {"popularity": 3600, "chart": 600, "playlists": 60}
        for name, ttl in want_ttl.items():
            spec = hub.LB_ROUTES.get(ROUTES[name][0], {})
            if spec.get("ttl") != ttl or spec.get("cache") is not True:
                failures.append(f"{name}: cache/ttl should be True/{ttl}, got "
                                f"{spec.get('cache')}/{spec.get('ttl')}")
            if spec.get("error_keys") != hub.LB_SCREEN_ERROR_KEYS:
                failures.append(f"{name}: error_keys should be LB_SCREEN_ERROR_KEYS")

        # --- a 502 with a code passes through, cut to the error keys ------------
        DOWN[0] = True
        try:
            for name, query in (("popularity", "?mbid=a1b2"), ("chart", "?range=week")):
                proxy._cache.clear()
                status, _h, body = get(ROUTES[name][0][1] + query)
                data = json.loads(body)
                if status != 502 or data.get("code") != "listenbrainz_unavailable" \
                        or data.get("error") != "ListenBrainz did not answer":
                    failures.append(f"{name}: 502 came back as {status} {body!r}")
                if "trace" in data or "token" in data:
                    failures.append(f"{name}: a non-listed key crossed the 502: {body!r}")
                HITS.clear()
                get(ROUTES[name][0][1] + query)
                if hits_for(ROUTES[name][1]) != 1:
                    failures.append(f"{name}: a 502 must not be cached")
        finally:
            DOWN[0] = False

        # --- a chart that is not ready is never cached ---------------------------
        # lb-bot answers ListenBrainz's 204 as a 200 `ready: false`; caching that
        # for ttl 600 would hide the finished chart for ten minutes.
        proxy._cache.clear()
        HITS.clear()
        READY[0] = False
        try:
            _s, _h, b = get("/lb/charts/listenbrainz?range=year")
            if json.loads(b).get("ready") is not False:
                failures.append(f"the not-ready chart was altered: {b!r}")
        finally:
            READY[0] = True
        _s, _h, b = get("/lb/charts/listenbrainz?range=year")
        if hits_for("/api/charts/listenbrainz") != 2:
            failures.append("a ready:false chart was cached: the next read must reach lb-bot "
                            f"(got {hits_for('/api/charts/listenbrainz')} upstream calls)")
        if json.loads(b).get("ready") is not True:
            failures.append(f"the second chart read did not return the ready answer: {b!r}")
        get("/lb/charts/listenbrainz?range=year")
        if hits_for("/api/charts/listenbrainz") != 2:
            failures.append("a ready:true chart should be cached after the not-ready one")

        # --- the primary's cached playlists are never served to anyone else ------
        primary = hub.Caller(user="owner", admin=True, primary=True)
        guest = hub.Caller(user="guest", admin=False, primary=False)
        pl = hub.LB_ROUTES[("GET", "/lb/playlists/missing")]

        def call_as(caller):
            async def go():
                tok = hub._CALLER.set(caller)
                try:
                    return await hub.LB.call(("GET", "/lb/playlists/missing"), pl, [], None)
                finally:
                    hub._CALLER.reset(tok)
            return asyncio.run(go())

        was_identity = hub.LB.identity
        hub.LB.identity = True
        try:
            proxy._cache.clear()
            HITS.clear()
            s_a, b_a, _ct = call_as(primary)
            call_as(primary)
            if s_a != 200 or b"Primary Only" not in b_a:
                failures.append(f"the primary's playlists read failed: {s_a} {b_a!r}")
            if hits_for("/api/playlists/missing") != 1:
                failures.append("the primary's second read should be a cache hit")
            s_g, b_g, _c = call_as(guest)
            if hits_for("/api/playlists/missing") != 2:
                failures.append("a non-primary read was served from the primary's cache")
            if s_g != 403 or json.loads(b_g).get("code") != "primary_only" \
                    or b"Primary Only" in b_g:
                failures.append(f"a non-primary caller must get 403 primary_only: {s_g} {b_g!r}")
            call_as(guest)
            if hits_for("/api/playlists/missing") != 3:
                failures.append("a 403 must not be cached")

            # coalescing: a primary and a non-primary read in flight together each
            # reach lb-bot (the single-flight key carries the caller's class).
            proxy._cache.clear()
            HITS.clear()
            SLOW_PL[0] = 0.4

            async def both():
                async def one(c):
                    tok = hub._CALLER.set(c)
                    try:
                        return await hub.LB.call(("GET", "/lb/playlists/missing"), pl, [], None)
                    finally:
                        hub._CALLER.reset(tok)
                return await asyncio.gather(one(primary), one(guest))
            try:
                (sp, bp, _), (sg, bg, _) = asyncio.run(both())
            finally:
                SLOW_PL[0] = 0.0
            if hits_for("/api/playlists/missing") != 2:
                failures.append("concurrent primary and non-primary reads must not coalesce: "
                                f"{hits_for('/api/playlists/missing')} upstream calls")
            if sp != 200 or sg != 403 or b"Primary Only" in bg:
                failures.append(f"coalescing leaked across classes: {sp} / {sg} {bg!r}")
        finally:
            hub.LB.identity = was_identity

        # --- timeout and pool, as the siblings carry them -----------------------
        if hub.LB_ROUTES[ROUTES["chart"][0]].get("timeout") != hub.PROXY_SLOW_TIMEOUT:
            failures.append("the chart takes two ListenBrainz reads: timeout PROXY_SLOW_TIMEOUT")
        if hub.LB_ROUTES[ROUTES["playlists"][0]].get("pool") != "fast":
            failures.append("/lb/playlists/missing is a screen read: fast pool, like /lb/attention")
        for name in ("popularity", "chart"):
            if hub.LB_ROUTES[ROUTES[name][0]].get("pool", "default") != "default":
                failures.append(f"{name} should stay on the default pool")

        # --- advertised ---------------------------------------------------------
        adv = original_proxy.advertised_routes()
        for want in ("GET /lb/artist/popularity", "GET /lb/charts/listenbrainz",
                     "GET /lb/playlists/missing"):
            if want not in adv:
                failures.append(f"{want!r} is not advertised")
    finally:
        hub.LBBOT_URL = original_url
        server.shutdown()

    if failures:
        for f in failures:
            print(f"FAIL - {f}")
        return 1
    print("PASS - lb listenbrainz reads: param-allowlist/cached/notify-flushes-all-three"
          "/known-false-kept/502-code-passes/not-ready-uncached/no-class-leak"
          "/timeout-pool/advertised")
    return 0


if __name__ == "__main__":
    sys.exit(main())
