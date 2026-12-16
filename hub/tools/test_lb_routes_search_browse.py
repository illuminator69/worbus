#!/usr/bin/env python3
"""
Search, Browse and artist photos (2026-12-10, lane H, Task H1): the hub forwards
`images` on `/lb/artist/similar` and `/lb/artist/lookup`, and routes
`/lb/artist/pictures` (names -> lb-bot's `/api/artist/pictures`, six-hour cache).

Real hub subprocess, the fake Navidrome for sign-in, a stub lb-bot with a strict
bearer that records every query string.

  test_similar_forwards_images     `images=1` reaches lb-bot on /lb/artist/similar
  test_lookup_forwards_images      `images=1` reaches lb-bot on /lb/artist/lookup
  test_pictures_routed_and_cached  `names` (newline-joined) arrives intact; two
                                   identical calls make one upstream call; a
                                   different list makes another
  test_pictures_502_passes_through upstream 502 reaches the client as 502 and is
                                   not cached (the next call goes upstream again)
  test_partial_pictures_not_cached a `partial: true` answer: two identical calls make two
                                   upstream calls; a complete one makes one
  test_deezer_editorial_and_chart_502_not_cached  (B-584) lb-bot's 502 on /lb/deezer/editorial
                                   and /chart reaches the client; the next ask gets the
                                   recovered 200; that 200 is then cached
  test_images_is_part_of_the_cache_key  similar with images=1 and without: two upstream calls
  test_pictures_spec               in process: 6 h TTL, slow timeout, cached, and
                                   not in LB_LIBRARY_ROUTES

Exits non-zero on failure.
"""
from __future__ import annotations

import asyncio
import http.server
import json
import os
import socketserver
import sys
import threading
import traceback
import urllib.parse

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)

from fake_navidrome import FakeNavidrome  # noqa: E402
from test_signin import PASSWORDS, TOKEN, HubProc  # noqa: E402

USERS = {"owner": (PASSWORDS["owner"], True), "alice": (PASSWORDS["alice"], False)}
NAMES = "Tyler, The Creator\nBjörk"


class StubLbBot:
    def __init__(self) -> None:
        self.fail_pictures = False
        self.partial = False
        self.deezer_fail: set[str] = set()      # paths answering 502 (B-584)
        self.seen: list[dict] = []
        self.lock = threading.Lock()
        stub = self

        class H(http.server.BaseHTTPRequestHandler):
            def log_message(self, *_a):  # noqa: D102
                pass

            def _send(self, status: int, payload) -> None:
                raw = json.dumps(payload).encode()
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(raw)))
                if self.path.startswith("/api/"):
                    self.send_header("X-Worbus-Identity", "1")
                self.end_headers()
                self.wfile.write(raw)

            def do_GET(self):  # noqa: N802
                path, _, query = self.path.partition("?")
                with stub.lock:
                    stub.seen.append({"path": path, "query": query,
                                      "params": urllib.parse.parse_qs(query)})
                if self.headers.get("Authorization") != f"Bearer {TOKEN}":
                    self._send(401, {"code": "signin_required"})
                elif path == "/api/health":
                    self._send(200, {"ok": True, "epoch": "1-a", "headSeq": 3, "identity": 1})
                elif path == "/api/artist/pictures" and stub.fail_pictures:
                    self._send(502, {"error": "deezer down", "retryable": True})
                elif path in ("/api/deezer/chart", "/api/deezer/editorial"):
                    if path in stub.deezer_fail:
                        self._send(502, {"error": "Deezer unavailable: timed out", "retryable": True})
                    else:
                        self._send(200, {"albums": [{"title": "A"}]})
                elif path == "/api/artist/pictures":
                    self._send(200, {"pictures": {}, "partial": stub.partial})
                elif path in ("/api/artist/similar", "/api/artist/lookup"):
                    self._send(200, {"artists": [], "candidates": []})
                else:
                    self._send(404, {"error": "not found"})

        class S(socketserver.ThreadingMixIn, http.server.HTTPServer):
            daemon_threads = True
            allow_reuse_address = True

        self.server = S(("127.0.0.1", 0), H)
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        self.url = f"http://127.0.0.1:{self.server.server_address[1]}"

    def calls(self, path: str) -> list[dict]:
        with self.lock:
            return [r for r in self.seen if r["path"] == path]

    def stop(self) -> None:
        self.server.shutdown()
        self.server.server_close()


async def _bearer(h: HubProc) -> str:
    st, p = await h.signin("alice", password=PASSWORDS["alice"])
    if st != 200:
        raise RuntimeError(f"sign-in answered {st} {p}")
    return p["deviceSecret"]


def _get(h: HubProc, path: str, bearer: str):
    return h.http("GET", path, None, bearer)


async def t_forwards(h, lb, bearer, route, upstream, query, key):
    f = []
    n = len(lb.calls(upstream))
    st, _p = await asyncio.to_thread(_get, h, f"{route}?{query}&images=1&evil=1", bearer)
    sent = lb.calls(upstream)[n:]
    if st != 200 or len(sent) != 1:
        f.append(f"{route} answered {st}; {len(sent)} upstream call(s)")
    else:
        if sent[0]["params"].get("images") != ["1"]:
            f.append(f"{route} reached lb-bot without images=1: {sent[0]['query']!r}")
        if "evil" in sent[0]["params"]:
            f.append(f"{route} forwarded a param it does not list: {sent[0]['query']!r}")
        if key not in sent[0]["params"]:
            f.append(f"{route} lost {key}: {sent[0]['query']!r}")
    return f


async def t_similar(h, lb, bearer):
    return await t_forwards(h, lb, bearer, "/lb/artist/similar", "/api/artist/similar",
                            "name=Radiohead&limit=5", "name")


async def t_lookup(h, lb, bearer):
    return await t_forwards(h, lb, bearer, "/lb/artist/lookup", "/api/artist/lookup",
                            "q=moth", "q")


async def t_pictures(h, lb, bearer):
    f = []
    q = "/lb/artist/pictures?names=" + urllib.parse.quote(NAMES)
    n = len(lb.calls("/api/artist/pictures"))
    for i in range(2):
        st, p = await asyncio.to_thread(_get, h, q, bearer)
        if st != 200 or not isinstance(p, dict) or "pictures" not in p:
            f.append(f"call {i + 1} answered {st} {p}")
    sent = lb.calls("/api/artist/pictures")[n:]
    if len(sent) != 1:
        f.append(f"two identical calls made {len(sent)} upstream call(s), not 1")
    elif sent[0]["params"].get("names") != [NAMES]:
        f.append(f"names reached lb-bot as {sent[0]['params'].get('names')!r}, not {[NAMES]!r}")
    await asyncio.to_thread(_get, h, "/lb/artist/pictures?names=Other", bearer)
    if len(lb.calls("/api/artist/pictures")[n:]) != 2:
        f.append("a different names list was served from the first one's cache entry")
    return f


async def t_502(h, lb, bearer):
    f = []
    q = "/lb/artist/pictures?names=Down%0AArtist"
    lb.fail_pictures = True
    try:
        n = len(lb.calls("/api/artist/pictures"))
        for i in range(2):
            st, _p = await asyncio.to_thread(_get, h, q, bearer)
            if st != 502:
                f.append(f"call {i + 1} answered {st}, not lb-bot's 502")
        got = len(lb.calls("/api/artist/pictures")[n:])
        if got != 2:
            f.append(f"two failing calls made {got} upstream call(s), not 2 (a 502 was cached)")
    finally:
        lb.fail_pictures = False
    st, _p = await asyncio.to_thread(_get, h, q, bearer)
    if st != 200:
        f.append(f"after lb-bot recovered the same call answered {st}, not 200")
    return f


async def t_partial(h, lb, bearer):
    f = []
    for partial, want in ((True, 2), (False, 1)):
        lb.partial = partial
        try:
            q = f"/lb/artist/pictures?names=Slow{partial}%0AList"
            n = len(lb.calls("/api/artist/pictures"))
            for _ in range(2):
                st, p = await asyncio.to_thread(_get, h, q, bearer)
                if st != 200 or p.get("partial") is not partial:
                    f.append(f"partial={partial}: answered {st} {p}")
            got = len(lb.calls("/api/artist/pictures")[n:])
            if got != want:
                f.append(f"two identical calls with partial={partial} made {got} upstream "
                         f"call(s), not {want}")
        finally:
            lb.partial = False
    return f


async def t_images_key(h, lb, bearer):
    f = []
    n = len(lb.calls("/api/artist/similar"))
    for q in ("/lb/artist/similar?name=KeyTest&images=1", "/lb/artist/similar?name=KeyTest"):
        await asyncio.to_thread(_get, h, q, bearer)
    sent = lb.calls("/api/artist/similar")[n:]
    if len(sent) != 2:
        f.append(f"images=1 and no images made {len(sent)} upstream call(s), not 2 "
                 "(one cache entry for both)")
    elif [("images" in x["params"]) for x in sent] != [True, False]:
        f.append(f"upstream saw {[x['query'] for x in sent]}")
    return f


async def t_deezer_502(h, lb, bearer):
    """B-584, contract C5: a Deezer failure on /lb/deezer/editorial (and the chart) reaches
    the client as lb-bot's 502, and the next ask goes upstream and gets the recovered 200."""
    f = []
    for route, up in (("/lb/deezer/editorial", "/api/deezer/editorial"),
                      ("/lb/deezer/chart", "/api/deezer/chart")):
        q = f"{route}?genre=502test{up[-3:]}&limit=5"
        lb.deezer_fail.add(up)
        try:
            n = len(lb.calls(up))
            for i in range(2):
                st, p = await asyncio.to_thread(_get, h, q, bearer)
                if st != 502 or "Deezer unavailable" not in str(p):
                    f.append(f"{route} failing call {i + 1} answered {st} {p}")
            got = len(lb.calls(up)[n:])
            if got != 2:
                f.append(f"{route}: two failing asks made {got} upstream call(s), not 2 (a 502 was cached)")
        finally:
            lb.deezer_fail.discard(up)
        st, p = await asyncio.to_thread(_get, h, q, bearer)
        if st != 200 or p.get("albums") != [{"title": "A"}]:
            f.append(f"{route}: after the stand-in recovered the ask answered {st} {p}")
        n2 = len(lb.calls(up))
        await asyncio.to_thread(_get, h, q, bearer)
        if len(lb.calls(up)) != n2:
            f.append(f"{route}: the recovered 200 was not cached")
    return f


def t_spec() -> list[str]:
    os.environ.setdefault("HUB_TOKEN", "test-token")
    import hub  # noqa: PLC0415
    f = []
    spec = hub.LB_ROUTES.get(("GET", "/lb/artist/pictures"))
    if not spec:
        return ["GET /lb/artist/pictures is not in LB_ROUTES"]
    if spec.get("path") != "/api/artist/pictures" or tuple(spec.get("params") or ()) != ("names",):
        f.append(f"path/params are {spec.get('path')!r}/{spec.get('params')!r}")
    if spec.get("cache") is not True or spec.get("ttl") != hub.PROXY_CACHE_TTL_LONG:
        f.append(f"cache/ttl are {spec.get('cache')!r}/{spec.get('ttl')!r}, not True/6 h")
    if spec.get("timeout") != hub.PROXY_SLOW_TIMEOUT:
        f.append(f"timeout is {spec.get('timeout')!r}, not PROXY_SLOW_TIMEOUT")
    if ("GET", "/lb/artist/pictures") in hub.LB_LIBRARY_ROUTES:
        f.append("pictures is in LB_LIBRARY_ROUTES (a fill does not change a picture)")
    return f


async def main_async() -> list[str]:
    nd = FakeNavidrome(USERS).start()
    lb = StubLbBot()
    failures: list[str] = []
    h = HubProc(nd.url, LBBOT_URL=lb.url)
    try:
        await h.up()
        bearer = await _bearer(h)
        await asyncio.sleep(0.5)
        for name, fn in (("test_similar_forwards_images", t_similar),
                         ("test_lookup_forwards_images", t_lookup),
                         ("test_pictures_routed_and_cached", t_pictures),
                         ("test_pictures_502_passes_through", t_502),
                         ("test_partial_pictures_not_cached", t_partial),
                         ("test_images_is_part_of_the_cache_key", t_images_key),
                         ("test_deezer_editorial_and_chart_502_not_cached", t_deezer_502)):
            try:
                got = await fn(h, lb, bearer)
            except Exception:  # noqa: BLE001
                got = [f"raised:\n{traceback.format_exc()}"]
            failures += [f"{name}: {x}" for x in got]
    finally:
        h.stop()
        lb.stop()
        nd.stop()
    return failures


def main() -> int:
    failures = asyncio.run(main_async())
    try:
        got = t_spec()
    except Exception:  # noqa: BLE001
        got = [f"raised:\n{traceback.format_exc()}"]
    failures += [f"test_pictures_spec: {x}" for x in got]
    for x in failures:
        print(f"FAIL - {x}")
    if failures:
        return 1
    print("PASS - lb routes search-browse: similar-and-lookup-forward-images/"
          "pictures-routed-names-intact-cached-6h/502-passes-and-is-not-cached/"
          "partial-not-cached/images-in-cache-key/deezer-502-not-cached/spec-not-in-library-routes")
    return 0


if __name__ == "__main__":
    sys.exit(main())
