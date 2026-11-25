#!/usr/bin/env python3
"""
Follow an artist (2026-11-25, lane H, Task H1): three routes, no hub logic.

`GET /lb/follows`, `POST /lb/follows` and `POST /lb/follows/remove` forward to
lb-bot's `/api/follows`, `/api/follows` and `/api/follows/remove`. lb-bot shapes the
GET by the caller's NAME (a user's own follows), so the hub never caches and never
coalesces it, for anyone, and it rides the fast pool (a SQLite read must not queue
behind a source search). A 2xx write flushes the cached Fresh answer (lb-bot's Fresh
cut keeps every followed artist's rows: the cut moves); a 4xx flushes nothing.

Real hub subprocess, the fake Navidrome for sign-in (owner admin and primary; carol
and dave admins who are not; alice and bob not admins), and a stub lb-bot with a
strict bearer, `identity: 1` and `X-Worbus-Identity: 1` on every /api answer.

  test_each_route_forwards_exactly_its_names   GET takes no params (a `?user=` is
                                               dropped); the POSTs forward mbid,
                                               name, types (the list as sent), auto
                                               and drop `user`, `admin`, `evil`
  test_reads_not_cached_not_coalesced          alice and bob at once: two upstream
                                               calls, each with its own
                                               X-Worbus-User; one user twice: two
  test_write_flushes_fresh_only_on_2xx         a 2xx follow and unfollow flush the
                                               cached Fresh; a 400 and a 409 do not
  test_refusals_pass_through                   409 follows_limit and 400 bad_types
                                               reach the client byte for byte
  test_old_lbbot_404_passes_through            a code-less 404 stays a 404
  test_routes_advertised                       the three are in /lb/status `routes`
  test_get_rides_the_fast_pool                 in process: the spec says pool "fast",
                                               cache False, coalesce False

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
import time
import traceback
from concurrent.futures import ThreadPoolExecutor

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)

from fake_navidrome import FakeNavidrome  # noqa: E402
from test_signin import ALL_FRAMES, PASSWORDS, TOKEN, HubProc  # noqa: E402

PASSWORDS = {**PASSWORDS, "dave": "dave-pass-15"}
USERS = {"owner": (PASSWORDS["owner"], True), "alice": (PASSWORDS["alice"], False),
         "bob": (PASSWORDS["bob"], False), "carol": (PASSWORDS["carol"], True),
         "dave": (PASSWORDS["dave"], True)}
LIMIT = {"code": "follows_limit", "error": "You follow 500 artists. Unfollow one first."}
BAD_TYPES = {"code": "bad_types", "error": "Pick Album, EP or Single."}
OLD_404 = {"error": "stub: no such lb-bot route"}  # not the hub's own "unknown route"
MBID = "11111111-2222-3333-4444-555555555555"


class StubLbBot:
    def __init__(self) -> None:
        self.slow_s = 0.0
        self.old = False  # an older lb-bot: no /api/follows at all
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

            def _answer(self, method: str) -> None:
                path, _, query = self.path.partition("?")
                body = None
                if method == "POST":
                    raw = self.rfile.read(int(self.headers.get("Content-Length") or 0))
                    try:
                        body = json.loads(raw or b"{}")
                    except Exception:  # noqa: BLE001
                        body = {"_raw": raw.decode("latin-1")}
                raw_user = self.headers.get("X-Worbus-User")
                user = None if raw_user is None else raw_user.encode("latin-1").decode("utf-8")
                with stub.lock:
                    stub.seen.append({"method": method, "path": path, "query": query,
                                      "user": user, "body": body})
                if self.headers.get("Authorization") != f"Bearer {TOKEN}":
                    self._send(401, {"code": "signin_required"})
                    return
                if path == "/api/health":
                    self._send(200, {"ok": True, "epoch": "1-a", "headSeq": 3, "identity": 1})
                elif path == "/api/fresh-releases":
                    self._send(200, {"releases": [], "n": len(stub.calls(path))})
                elif path.startswith("/api/follows") and stub.old:
                    self._send(404, OLD_404)
                elif path == "/api/follows" and method == "GET":
                    if stub.slow_s:
                        time.sleep(stub.slow_s)
                    self._send(200, {"follows": [], "releases": [], "reader": user, "max": 500})
                elif path == "/api/follows" and method == "POST":
                    if (body or {}).get("mbid") == "limit":
                        self._send(409, LIMIT)
                    elif (body or {}).get("types") == ["Remix"]:
                        self._send(400, BAD_TYPES)
                    else:
                        self._send(200, {"ok": True, "followed": (body or {}).get("mbid"),
                                         "follows": [], "releases": []})
                elif path == "/api/follows/remove" and method == "POST":
                    self._send(200, {"ok": True, "removed": True,
                                     "follows": [], "releases": []})
                else:
                    self._send(404, {"error": "not found"})

            def do_GET(self):  # noqa: N802
                self._answer("GET")

            def do_POST(self):  # noqa: N802
                self._answer("POST")

        class S(socketserver.ThreadingMixIn, http.server.HTTPServer):
            daemon_threads = True
            allow_reuse_address = True

        self.server = S(("127.0.0.1", 0), H)
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        self.url = f"http://127.0.0.1:{self.server.server_address[1]}"

    def calls(self, path: str, method: str | None = None) -> list[dict]:
        with self.lock:
            return [r for r in self.seen if r["path"] == path
                    and (method is None or r["method"] == method)]

    def stop(self) -> None:
        self.server.shutdown()
        self.server.server_close()


async def _secrets(h: HubProc) -> dict:
    out = {}
    for u in ("owner", "alice", "bob", "carol", "dave"):
        st, p = await h.signin(u, password=PASSWORDS[u])
        if st != 200:
            raise RuntimeError(f"{u}'s sign-in answered {st} {p}")
        out[u] = p["deviceSecret"]
    return out


def _get(h: HubProc, path: str, bearer: str) -> tuple[int, object]:
    return h.http("GET", path, None, bearer)


def _n(lb: StubLbBot, path: str, method: str = "GET") -> int:
    return len(lb.calls(path, method))


async def _fresh_cached(h: HubProc, lb: StubLbBot, bearer: str) -> int:
    """A Fresh read, then a second one that must be the cache's."""
    await asyncio.to_thread(_get, h, "/lb/fresh-releases?days=30&limit=5", bearer)
    n = _n(lb, "/api/fresh-releases")
    await asyncio.to_thread(_get, h, "/lb/fresh-releases?days=30&limit=5", bearer)
    if _n(lb, "/api/fresh-releases") != n:
        raise RuntimeError("precondition: the Fresh read was not cached")
    return n


async def t_forwards_names(h, lb, sec):
    f = []
    n = _n(lb, "/api/follows")
    st, p = await asyncio.to_thread(_get, h, "/lb/follows?user=mallory&admin=1&evil=1", sec["alice"])
    sent = lb.calls("/api/follows", "GET")[n:]
    if st != 200 or len(sent) != 1:
        f.append(f"alice's read answered {st}; {len(sent)} upstream call(s)")
    elif sent[0]["query"] != "":
        f.append(f"the read went upstream with the query {sent[0]['query']!r}, not none")
    elif sent[0]["user"] != "alice":
        f.append(f"the read went upstream as {sent[0]['user']!r}, not alice")
    body = {"mbid": MBID, "name": "Artist", "types": ["Album", "Single"], "auto": True,
            "user": "mallory", "admin": True, "evil": "x"}
    want = {"mbid": MBID, "name": "Artist", "types": ["Album", "Single"], "auto": True}
    n = _n(lb, "/api/follows", "POST")
    st, p = await asyncio.to_thread(h.http, "POST", "/lb/follows", body, sec["bob"])
    sent = lb.calls("/api/follows", "POST")[n:]
    if st != 200 or not isinstance(p, dict) or p.get("followed") != MBID:
        f.append(f"bob's follow answered {st} {p}")
    if len(sent) != 1:
        f.append(f"the follow reached lb-bot {len(sent)} times, not once")
    elif sent[0]["body"] != want:
        f.append(f"lb-bot received {sent[0]['body']}, not exactly {want}")
    elif sent[0]["user"] != "bob":
        f.append(f"the follow went upstream as {sent[0]['user']!r}, not bob")
    n = _n(lb, "/api/follows/remove", "POST")
    st, p = await asyncio.to_thread(h.http, "POST", "/lb/follows/remove",
                                    {"mbid": MBID, "user": "mallory", "evil": 1}, sec["bob"])
    sent = lb.calls("/api/follows/remove", "POST")[n:]
    if st != 200 or not isinstance(p, dict) or p.get("removed") is not True:
        f.append(f"bob's unfollow answered {st} {p}")
    if len(sent) != 1 or sent[0]["body"] != {"mbid": MBID}:
        f.append(f"lb-bot received {[s['body'] for s in sent]} on remove, not {{mbid}} once")
    # A body with only the mbid sends only the mbid (nothing is invented).
    n = _n(lb, "/api/follows", "POST")
    await asyncio.to_thread(h.http, "POST", "/lb/follows", {"mbid": MBID}, sec["bob"])
    sent = lb.calls("/api/follows", "POST")[n:]
    if len(sent) != 1 or sent[0]["body"] != {"mbid": MBID}:
        f.append(f"a mbid-only follow reached lb-bot as {[s['body'] for s in sent]}")
    return f


async def t_not_cached(h, lb, sec):
    f = []
    # One user twice: two upstream calls.
    n = _n(lb, "/api/follows")
    for _ in range(2):
        st, p = await asyncio.to_thread(_get, h, "/lb/follows", sec["alice"])
        if st != 200 or p.get("reader") != "alice":
            f.append(f"alice's read answered {st} {p}")
    if _n(lb, "/api/follows") - n != 2:
        f.append(f"two reads by alice made {_n(lb, '/api/follows') - n} upstream call(s), not 2 "
                 "(a follows read was served from the cache)")
    # Two non-admins of one class at the same moment: two calls, each their own.
    lb.slow_s = 1.0
    n = _n(lb, "/api/follows")
    try:
        with ThreadPoolExecutor(2) as ex:
            futs = {w: ex.submit(_get, h, "/lb/follows", sec[w]) for w in ("alice", "bob")}
            res = {w: fu.result() for w, fu in futs.items()}
    finally:
        lb.slow_s = 0.0
    sent = lb.calls("/api/follows", "GET")[n:]
    if len(sent) != 2 or sorted(s["user"] for s in sent) != ["alice", "bob"]:
        f.append(f"alice and bob at once made {[s['user'] for s in sent]} upstream, "
                 "not one call each")
    for who, (st, p) in res.items():
        if st != 200 or not isinstance(p, dict) or p.get("reader") != who:
            f.append(f"{who} at the same moment as the other was answered {st} {p}")
    # Two admins of one class too.
    lb.slow_s = 1.0
    n = _n(lb, "/api/follows")
    try:
        with ThreadPoolExecutor(2) as ex:
            futs = {w: ex.submit(_get, h, "/lb/follows", sec[w]) for w in ("carol", "dave")}
            res = {w: fu.result() for w, fu in futs.items()}
    finally:
        lb.slow_s = 0.0
    if _n(lb, "/api/follows") - n != 2:
        f.append("carol and dave at once did not make two upstream calls")
    for who, (st, p) in res.items():
        if not isinstance(p, dict) or p.get("reader") != who:
            f.append(f"{who} was answered {st} {p}")
    return f


async def t_flush(h, lb, sec):
    f = []
    # The owner (admin, primary) and alice (neither) are two cache classes: both
    # classes' cached Fresh must go on a 2xx write, and neither on a refusal.
    classes = (("owner", sec["owner"]), ("alice", sec["alice"]))
    for what, path, body, who, want in (
            ("follow", "/lb/follows", {"mbid": MBID, "name": "A"}, "alice", 200),
            ("unfollow", "/lb/follows/remove", {"mbid": MBID}, "alice", 200),
            ("409 follows_limit", "/lb/follows", {"mbid": "limit", "name": "A"}, "alice", 409),
            ("400 bad_types", "/lb/follows", {"mbid": MBID, "types": ["Remix"]}, "alice", 400)):
        for _c, bearer in classes:
            await _fresh_cached(h, lb, bearer)
        st, p = await asyncio.to_thread(h.http, "POST", path, body, sec[who])
        if st != want:
            f.append(f"{what} answered {st} {p}, not {want}")
        for c, bearer in classes:
            n = _n(lb, "/api/fresh-releases")
            await asyncio.to_thread(_get, h, "/lb/fresh-releases?days=30&limit=5", bearer)
            got = _n(lb, "/api/fresh-releases") - n
            if got != (1 if want == 200 else 0):
                f.append(f"after {what} {c}'s Fresh made {got} upstream call(s), "
                         f"not {1 if want == 200 else 0}")
    return f


async def t_passthrough(h, lb, sec):
    f = []
    for path, body, want, payload in (
            ("/lb/follows", {"mbid": "limit"}, 409, LIMIT),
            ("/lb/follows", {"mbid": MBID, "types": ["Remix"]}, 400, BAD_TYPES)):
        st, _p = await asyncio.to_thread(h.http, "POST", path, body, sec["alice"])
        raw = ALL_FRAMES[-1]
        if st != want or raw != json.dumps(payload):
            f.append(f"{path} answered {st} {raw!r}, not lb-bot's {want} "
                     f"{json.dumps(payload)!r} byte for byte")
    st, p = await asyncio.to_thread(_get, h, "/lb/status", sec["owner"])
    if st != 200 or p.get("upstreamReachable") is not True:
        f.append(f"after the refusals /lb/status says {st} {p}")
    return f


async def t_old_lbbot(h, lb, sec):
    f = []
    lb.old = True
    try:
        for what, path, method, body in (("read", "/lb/follows", "GET", None),
                                         ("follow", "/lb/follows", "POST", {"mbid": MBID}),
                                         ("unfollow", "/lb/follows/remove", "POST", {"mbid": MBID})):
            up = "/api" + path[3:]
            n = _n(lb, up, method)
            if method == "GET":
                st, p = await asyncio.to_thread(_get, h, path, sec["alice"])
            else:
                st, p = await asyncio.to_thread(h.http, "POST", path, body, sec["alice"])
            if _n(lb, up, method) - n != 1:
                f.append(f"an older lb-bot's {what} never reached the stub "
                         f"({_n(lb, up, method) - n} upstream call(s), not 1)")
            if st != 404 or p != OLD_404:
                f.append(f"an older lb-bot's {what} answered {st} {p}, not the stub's own "
                         f"code-less 404 {OLD_404}")
    finally:
        lb.old = False
    return f


async def t_advertised(h, lb, sec):
    f = []
    for who in ("alice", "owner"):
        st, p = await asyncio.to_thread(_get, h, "/lb/status", sec[who])
        routes = p.get("routes") if isinstance(p, dict) else None
        if st != 200 or not isinstance(routes, list):
            f.append(f"{who}'s /lb/status answered {st} {p}")
        elif not {"GET /lb/follows", "POST /lb/follows", "POST /lb/follows/remove"} <= set(routes):
            f.append(f"{who}'s routes lack the follow routes: {routes}")
    return f


def t_fast_pool() -> list[str]:
    os.environ.setdefault("HUB_TOKEN", "test-token")
    import hub  # noqa: PLC0415
    f = []
    spec = hub.LB_ROUTES.get(("GET", "/lb/follows"))
    if not spec:
        return ["GET /lb/follows is not in LB_ROUTES"]
    if spec.get("pool") != "fast":
        f.append(f"GET /lb/follows pool is {spec.get('pool')!r}, not 'fast'")
    if spec.get("cache") is not False or spec.get("coalesce") is not False:
        f.append(f"GET /lb/follows cache/coalesce are {spec.get('cache')!r}/"
                 f"{spec.get('coalesce')!r}, not False/False")
    if spec.get("path") != "/api/follows" or tuple(spec.get("params") or ()) != ():
        f.append(f"GET /lb/follows path/params are {spec.get('path')!r}/{spec.get('params')!r}")
    for key, body in ((("POST", "/lb/follows"), ("mbid", "name", "types", "auto")),
                      (("POST", "/lb/follows/remove"), ("mbid",))):
        s = hub.LB_ROUTES.get(key)
        if not s:
            f.append(f"{key} is not in LB_ROUTES")
            continue
        if tuple(s.get("body") or ()) != body or s.get("cache") is not False:
            f.append(f"{key} body/cache are {s.get('body')!r}/{s.get('cache')!r}")
        if ("GET", "/lb/fresh-releases") not in set(s.get("invalidates") or ()):
            f.append(f"{key} does not invalidate GET /lb/fresh-releases")
    for key in (("GET", "/lb/follows"), ("POST", "/lb/follows"), ("POST", "/lb/follows/remove")):
        if key in hub.LB_LIBRARY_ROUTES:
            f.append(f"{key} is in LB_LIBRARY_ROUTES (nothing of it is cached)")
    return f


async def main_async() -> list[str]:
    nd = FakeNavidrome(USERS).start()
    lb = StubLbBot()
    failures: list[str] = []
    h = HubProc(nd.url, LBBOT_URL=lb.url)
    try:
        await h.up()
        sec = await _secrets(h)
        await asyncio.sleep(0.5)
        for name, fn in (("test_each_route_forwards_exactly_its_names", t_forwards_names),
                         ("test_reads_not_cached_not_coalesced", t_not_cached),
                         ("test_write_flushes_fresh_only_on_2xx", t_flush),
                         ("test_refusals_pass_through", t_passthrough),
                         ("test_old_lbbot_404_passes_through", t_old_lbbot),
                         ("test_routes_advertised", t_advertised)):
            try:
                got = await fn(h, lb, sec)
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
        got = t_fast_pool()
    except Exception:  # noqa: BLE001
        got = [f"raised:\n{traceback.format_exc()}"]
    failures += [f"test_get_rides_the_fast_pool: {x}" for x in got]
    for x in failures:
        print(f"FAIL - {x}")
    if failures:
        return 1
    print("PASS - lb follows: three-routes-forward-exactly-their-names(types-list-kept,"
          "extras-dropped)/read-never-cached-never-coalesced(one-user,two-nonadmins,"
          "two-admins)/2xx-write-flushes-fresh-4xx-flushes-nothing/409-follows_limit-and-"
          "400-bad_types-pass-through/code-less-404-passes/advertised/get-on-the-fast-pool")
    return 0


if __name__ == "__main__":
    sys.exit(main())
