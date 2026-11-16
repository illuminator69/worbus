#!/usr/bin/env python3
"""
Non-admin asks (plan 2026-11-15, Task H1): the admin decide route, and a
non-admin's wishlist read is read for them alone.

lb-bot now shapes `GET /api/wishlist` by the caller's NAME (a non-admin sees the
`asked` and `declined` rows that are theirs, `mine`, `askedAt`, their own note),
so the hub's cache key, which carries the caller's class and never the name,
must not hand one non-admin's answer to another: for a caller who is not an
admin the route neither reads nor writes the cache and is not coalesced
(`"shared": "admin"`). An admin's answer does not depend on the name and is
still cached per class.

Real hub subprocess, the fake Navidrome for sign-in (owner is the admin and
primary user; alice and bob are not admins), and a stub lb-bot frame copied from
test_lb_identity's: strict bearer, `identity: 1`, `X-Worbus-Identity: 1` on
every /api answer. Its wishlist answer names the X-Worbus-User it received.

  test_nonadmin_reads_go_upstream_each_time   alice and bob each read twice:
                                              four upstream calls, each answer
                                              names its reader
  test_nonadmin_reads_not_coalesced           alice and bob at the same moment:
                                              two upstream calls, each their own
  test_admin_read_still_cached                owner reads twice: one upstream call
  test_decide_forwards_three_keys             POST /lb/wishlist/decide: exactly
                                              rgid, decision, note go upstream
                                              (an extra `user` is dropped); not
                                              cached; a 2xx flushes the owner's
                                              cached wishlist and attention; a
                                              non-admin's call is forwarded and
                                              lb-bot's 403 relayed, flushing nothing
  test_decide_route_advertised                in /lb/status's `routes`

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
from test_signin import PASSWORDS, TOKEN, HubProc  # noqa: E402

# alice is NOT an admin here (test_signin's alice is): two non-admins of one class.
USERS = {"owner": (PASSWORDS["owner"], True), "alice": (PASSWORDS["alice"], False),
         "bob": (PASSWORDS["bob"], False)}


class StubLbBot:
    def __init__(self) -> None:
        self.slow_s = 0.0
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
                path = self.path.partition("?")[0]
                body = None
                if method == "POST":
                    raw = self.rfile.read(int(self.headers.get("Content-Length") or 0))
                    try:
                        body = json.loads(raw or b"{}")
                    except Exception:  # noqa: BLE001
                        body = {"_raw": raw.decode("latin-1")}
                raw_user = self.headers.get("X-Worbus-User")
                user = None if raw_user is None else raw_user.encode("latin-1").decode("utf-8")
                row = {"method": method, "path": path, "user": user, "body": body,
                       "admin": self.headers.get("X-Worbus-Admin")}
                with stub.lock:
                    stub.seen.append(row)
                if self.headers.get("Authorization") != f"Bearer {TOKEN}":
                    self._send(401, {"code": "signin_required"})
                    return
                admin = row["admin"] != "0"
                if path == "/api/health":
                    self._send(200, {"ok": True, "epoch": "1-a", "headSeq": 3, "identity": 1})
                    return
                if stub.slow_s and path == "/api/wishlist" and method == "GET":
                    time.sleep(stub.slow_s)
                if path == "/api/wishlist" and method == "GET":
                    # lb-bot's answer depends on the reader's name (a non-admin's
                    # own asks and notes): the stub names the reader.
                    self._send(200, {"wishlist": [{"rgid": f"r-{user}", "state": "asked",
                                                   "mine": True}],
                                     "reader": user, "total": 1, "asksWaiting": 1})
                elif path == "/api/attention":
                    self._send(200, {"counts": {"asks": 1}, "albums": [], "folders": []})
                elif path == "/api/wishlist/decide":
                    if not admin:
                        self._send(403, {"code": "admin_only",
                                         "error": "Only an admin can do this."})
                    else:
                        self._send(200, {"ok": True, "changed": True,
                                         "row": {"rgid": (body or {}).get("rgid"),
                                                 "state": "declined"},
                                         "wishlist": []})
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
    for u in ("owner", "alice", "bob"):
        st, p = await h.signin(u, password=PASSWORDS[u])
        if st != 200:
            raise RuntimeError(f"{u}'s sign-in answered {st} {p}")
        out[u] = p["deviceSecret"]
    return out


def _get(h: HubProc, path: str, bearer: str) -> tuple[int, object]:
    return h.http("GET", path, None, bearer)


async def t_nonadmin_each_time(h: HubProc, lb: StubLbBot, sec: dict) -> list[str]:
    f = []
    n = len(lb.calls("/api/wishlist", "GET"))
    for who in ("alice", "bob", "alice", "bob"):
        st, p = await asyncio.to_thread(_get, h, "/lb/wishlist", sec[who])
        if st != 200 or not isinstance(p, dict) or p.get("reader") != who:
            f.append(f"{who}'s read answered {st}, reader {p.get('reader') if isinstance(p, dict) else p!r}")
    got = len(lb.calls("/api/wishlist", "GET")) - n
    if got != 4:
        f.append(f"alice and bob reading twice each made {got} upstream calls, not 4 "
                 "(a non-admin's read was served from the cache)")
    return f


async def t_nonadmin_not_coalesced(h: HubProc, lb: StubLbBot, sec: dict) -> list[str]:
    f = []
    lb.slow_s = 1.0
    n = len(lb.calls("/api/wishlist", "GET"))
    try:
        with ThreadPoolExecutor(2) as ex:
            futs = {w: ex.submit(_get, h, "/lb/wishlist", sec[w]) for w in ("alice", "bob")}
            res = {w: fu.result() for w, fu in futs.items()}
    finally:
        lb.slow_s = 0.0
    got = len(lb.calls("/api/wishlist", "GET")) - n
    if got != 2:
        f.append(f"alice and bob at the same moment made {got} upstream call(s), not 2")
    for who, (st, p) in res.items():
        if st != 200 or not isinstance(p, dict) or p.get("reader") != who:
            f.append(f"{who} at the same moment as the other was answered {st}, "
                     f"reader {p.get('reader') if isinstance(p, dict) else p!r}")
    return f


async def t_admin_cached(h: HubProc, lb: StubLbBot, sec: dict) -> list[str]:
    f = []
    n = len(lb.calls("/api/wishlist", "GET"))
    for _ in range(2):
        st, p = await asyncio.to_thread(_get, h, "/lb/wishlist", sec["owner"])
        if st != 200 or p.get("reader") != "owner":
            f.append(f"owner's read answered {st} {p}")
    got = len(lb.calls("/api/wishlist", "GET")) - n
    if got != 1:
        f.append(f"owner reading twice made {got} upstream calls, not 1 (an admin's read "
                 "must still be cached)")
    return f


async def t_decide(h: HubProc, lb: StubLbBot, sec: dict) -> list[str]:
    f = []
    owner = sec["owner"]
    # Prime the owner's cached wishlist and attention.
    for path in ("/lb/wishlist", "/lb/attention"):
        await asyncio.to_thread(_get, h, path, owner)
    nw, na = len(lb.calls("/api/wishlist", "GET")), len(lb.calls("/api/attention"))
    for path in ("/lb/wishlist", "/lb/attention"):
        await asyncio.to_thread(_get, h, path, owner)
    if (len(lb.calls("/api/wishlist", "GET")), len(lb.calls("/api/attention"))) != (nw, na):
        f.append("precondition: the owner's wishlist and attention were not cached")

    nd = len(lb.calls("/api/wishlist/decide"))
    body = {"rgid": "rg-1", "decision": "decline", "note": "not this one",
            "user": "mallory", "admin": True}
    st, p = await asyncio.to_thread(h.http, "POST", "/lb/wishlist/decide", body, owner)
    if st != 200 or not isinstance(p, dict) or p.get("changed") is not True:
        f.append(f"the owner's decide answered {st} {p}")
    sent = lb.calls("/api/wishlist/decide")[nd:]
    if len(sent) != 1:
        f.append(f"the decide reached lb-bot {len(sent)} times, not once")
    elif sent[0]["method"] != "POST" or sent[0]["body"] != {
            "rgid": "rg-1", "decision": "decline", "note": "not this one"}:
        f.append(f"lb-bot received {sent[0]['method']} {sent[0]['body']}, not the three keys")
    elif sent[0]["user"] != "owner":
        f.append(f"the decide went upstream as {sent[0]['user']!r}, not the caller")

    for path, up, n in (("/lb/wishlist", "/api/wishlist", nw), ("/lb/attention", "/api/attention", na)):
        await asyncio.to_thread(_get, h, path, owner)
        got = len([c for c in lb.calls(up) if c["method"] == "GET"]) - n
        if got != 1:
            f.append(f"after the decide the owner's {path} made {got} upstream call(s), "
                     "not 1 (the cached answer survived the decision)")

    # Not cached: the same decide again is a second upstream call.
    nd = len(lb.calls("/api/wishlist/decide"))
    st, p = await asyncio.to_thread(h.http, "POST", "/lb/wishlist/decide",
                                    {"rgid": "rg-1", "decision": "decline"}, owner)
    if st != 200 or len(lb.calls("/api/wishlist/decide")) - nd != 1:
        f.append(f"a second decide answered {st}; "
                 f"{len(lb.calls('/api/wishlist/decide')) - nd} upstream call(s), not 1")

    # A non-admin's decide: the hub forwards; lb-bot's access table refuses; a
    # refusal flushes nothing.
    await asyncio.to_thread(_get, h, "/lb/wishlist", owner)
    nw = len(lb.calls("/api/wishlist", "GET"))
    nd = len(lb.calls("/api/wishlist/decide"))
    st, p = await asyncio.to_thread(h.http, "POST", "/lb/wishlist/decide",
                                    {"rgid": "rg-1", "decision": "approve"}, sec["bob"])
    if st != 403 or not isinstance(p, dict) or p.get("code") != "admin_only":
        f.append(f"bob's decide answered {st} {p}, not lb-bot's 403 admin_only")
    if len(lb.calls("/api/wishlist/decide")) - nd != 1:
        f.append("bob's decide was not forwarded (lb-bot decides who may)")
    await asyncio.to_thread(_get, h, "/lb/wishlist", owner)
    if len(lb.calls("/api/wishlist", "GET")) != nw:
        f.append("a refused decide flushed the owner's cached wishlist")
    return f


async def t_advertised(h: HubProc, lb: StubLbBot, sec: dict) -> list[str]:
    st, p = await asyncio.to_thread(_get, h, "/lb/status", sec["owner"])
    routes = p.get("routes") if isinstance(p, dict) else None
    if st != 200 or not isinstance(routes, list) or "POST /lb/wishlist/decide" not in routes:
        return [f"/lb/status answered {st}; routes {routes}"]
    return []


async def main_async() -> list[str]:
    nd = FakeNavidrome(USERS).start()
    lb = StubLbBot()
    failures: list[str] = []
    h = HubProc(nd.url, LBBOT_URL=lb.url)
    try:
        await h.up()
        sec = await _secrets(h)
        await asyncio.sleep(0.5)
        for name, fn in (("test_nonadmin_reads_go_upstream_each_time", t_nonadmin_each_time),
                         ("test_nonadmin_reads_not_coalesced", t_nonadmin_not_coalesced),
                         ("test_admin_read_still_cached", t_admin_cached),
                         ("test_decide_forwards_three_keys", t_decide),
                         ("test_decide_route_advertised", t_advertised)):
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
    for x in failures:
        print(f"FAIL - {x}")
    if failures:
        return 1
    print("PASS - lb wishlist asks: nonadmin-reads-go-upstream-each-time/"
          "nonadmin-reads-not-coalesced/admin-read-still-cached/"
          "decide-forwards-three-keys-uncached-flushes-wishlist-and-attention/"
          "nonadmin-decide-forwarded-refusal-flushes-nothing/decide-route-advertised")
    return 0


if __name__ == "__main__":
    sys.exit(main())
