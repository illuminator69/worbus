#!/usr/bin/env python3
"""
Discovery stage 2: the three ListenBrainz reads — `GET /lb/artist/popularity`,
`GET /lb/charts/listenbrainz` and `GET /lb/playlists/missing`.

Serves a stub lb-bot and drives the real `LbProxy.handle` (and the real inbound
`/lb/notify` handler), proving:

  - each route reaches its upstream path with exactly its listed names — an
    unlisted `user=` (or anything else) is dropped, every listed name survives;
  - each answer is cached: two reads, one upstream call;
  - `/lb/notify` flushes the chart and the playlists route and NOT the popularity
    route (a landed album changes who owns what; it changes no ListenBrainz play
    count);
  - the memberships behind that: the chart is in LB_LIBRARY_ROUTES, the
    playlists route in LB_ATTENTION_ROUTES, popularity in neither;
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
import urllib.parse

os.environ.setdefault("HUB_TOKEN", "test-token")
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import hub  # noqa: E402

HITS: list[tuple[str, str, dict]] = []   # (method, path, query)
DOWN = [False]   # the popularity / chart stubs answer 502 listenbrainz_unavailable


class Handler(http.server.BaseHTTPRequestHandler):
    def _send(self, status: int, body: dict) -> None:
        raw = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def do_GET(self):  # noqa: N802
        path, _, query = self.path.partition("?")
        q = dict(urllib.parse.parse_qsl(query))
        HITS.append(("GET", path, q))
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
                             "albums": [], "artists": [], "ready": True})
        elif path == "/api/playlists/missing":
            self._send(200, {"albums": [], "looseTracks": 0, "scannedAt": None,
                             "pendingRescan": 0})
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

        # --- /lb/notify flushes the chart and the playlists, not popularity -----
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
        if after["popularity"] != before["popularity"]:
            failures.append(f"/lb/notify must NOT flush popularity: {before} -> {after}")

        # --- the sets behind that ------------------------------------------------
        if ROUTES["chart"][0] not in hub.LB_LIBRARY_ROUTES:
            failures.append("the chart carries ownership: it belongs in LB_LIBRARY_ROUTES")
        if ROUTES["playlists"][0] not in hub.LB_ATTENTION_ROUTES:
            failures.append("the playlists route belongs in LB_ATTENTION_ROUTES")
        if ROUTES["popularity"][0] in hub.LB_LIBRARY_ROUTES | hub.LB_ATTENTION_ROUTES:
            failures.append("popularity carries no ownership: it must be in neither set")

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
    print("PASS - lb listenbrainz reads: param-allowlist/cached/notify-flushes-chart-and-"
          "playlists-not-popularity/known-false-kept/502-code-passes/advertised")
    return 0


if __name__ == "__main__":
    sys.exit(main())
