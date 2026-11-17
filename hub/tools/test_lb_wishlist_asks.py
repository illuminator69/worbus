#!/usr/bin/env python3
"""
Non-admin asks (plan 2026-11-15, Task H1, and its fix round, Ruling 10): the admin
decide route, and a wishlist read that is never shared.

lb-bot shapes `GET /api/wishlist` by the caller's NAME: a non-admin sees their own
`asked` and `declined` rows and notes, and every row, an admin's included, carries
the caller's own `mine` and `askedAt`. The hub's cache key carries the caller's
class, never the name, so the hub neither caches nor coalesces the read for anyone
(Ruling 10): each read is the caller's own upstream call.

Real hub subprocess, the fake Navidrome for sign-in (owner is the admin and primary
user; carol and dave are admins who are not; alice and bob are not admins), and a
stub lb-bot frame copied from test_lb_identity's: strict bearer, `identity: 1`,
`X-Worbus-Identity: 1` on every /api answer. Its wishlist answer names the
X-Worbus-User it received.

  test_nonadmin_reads_go_upstream_each_time   alice and bob each read twice: four
                                              upstream calls, each names its reader
  test_nonadmin_reads_not_coalesced           alice and bob at the same moment: two
                                              upstream calls, each their own
  test_admin_reads_go_upstream_each_time      owner reads twice: two upstream calls
  test_admins_reads_not_coalesced             carol and dave (one class) at the same
                                              moment: two calls, each their own
  test_callerless_reads_go_upstream           in process, `LB.call` with no caller
                                              twice: two upstream calls
  test_decide_forwards_three_keys             POST /lb/wishlist/decide: exactly
                                              rgid, decision, note go upstream (an
                                              extra `user` is dropped); not cached;
                                              a 2xx flushes the owner's cached
                                              attention; a non-admin's call is
                                              forwarded and lb-bot's 403 relayed,
                                              flushing nothing
  test_writes_flush_attention                 a non-admin's add and withdrawal (2xx)
                                              flush the owner's cached attention
                                              (`counts.asks` moved); a 409 asks_limit
                                              and a 403 not_yours flush nothing
  test_refusals_pass_through                  lb-bot's 409 asks_limit and 503
                                              wishlist_decide_failed reach the client
                                              byte for byte, flush nothing, and do not
                                              mark lb-bot down (no `lb` frame)
  test_decide_route_advertised                in /lb/status's `routes`
  test_add_passes_kind                        (gaps-and-clips H1) an add's `kind` reaches
                                              lb-bot; no `kind` sends none (lb-bot
                                              reads "album"); an unlisted key is still
                                              dropped, for an admin and a non-admin
  test_welcome_features_wishlist_kind         (Ruling 3) `welcome.features` holds
                                              "wishlistKind": an app offers a gaps ask
                                              only to a hub that forwards `kind`
  test_gap_answer_carries_rgid                `GET /lb/gap` hands lb-bot's `rgid` on
  test_gap_auto_advertised_to_nonadmin        a non-admin's /lb/status lists
                                              `POST /lb/gap/auto` (the route list is
                                              role-independent)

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
from test_signin import ALL_FRAMES, PASSWORDS, TOKEN, HubProc, Sock  # noqa: E402

# alice is NOT an admin here (test_signin's alice is): two non-admins of one class;
# carol and dave: two admins of one class (admin, not primary).
PASSWORDS = {**PASSWORDS, "dave": "dave-pass-15"}
USERS = {"owner": (PASSWORDS["owner"], True), "alice": (PASSWORDS["alice"], False),
         "bob": (PASSWORDS["bob"], False), "carol": (PASSWORDS["carol"], True),
         "dave": (PASSWORDS["dave"], True)}
ASKS_LIMIT = {"code": "asks_limit",
              "error": "You have 20 albums waiting for an admin. Withdraw one or wait for an answer."}
NOT_YOURS = {"code": "not_yours",
             "error": "Only the person who asked, or an admin, can remove this."}
DECIDE_FAILED = {"code": "wishlist_decide_failed", "error": "Could not save the decision. Try again."}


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
                elif path.startswith("/api/gaps/") and method == "GET":
                    self._send(200, {"id": path.rsplit("/", 1)[1], "rgid": "rg-gap-1",
                                     "tracks": [], "sources": []})
                elif path == "/api/wishlist" and method == "POST":
                    if (body or {}).get("rgid") == "limit":
                        self._send(409, ASKS_LIMIT)
                    else:
                        self._send(200, {"ok": True, "added": True, "rgid": (body or {}).get("rgid"),
                                         "state": "asked", "wishlist": []})
                elif path == "/api/wishlist/remove":
                    if (body or {}).get("rgid") == "notmine":
                        self._send(403, NOT_YOURS)
                    else:
                        self._send(200, {"ok": True, "removed": True, "withdrawn": True,
                                         "rgid": (body or {}).get("rgid"), "wishlist": []})
                elif path == "/api/wishlist/decide" and (body or {}).get("rgid") == "fault":
                    self._send(503, DECIDE_FAILED)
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


async def _each_time(h: HubProc, lb: StubLbBot, sec: dict, who: tuple) -> list[str]:
    f = []
    n = _n(lb, "/api/wishlist")
    for w in who:
        st, p = await asyncio.to_thread(_get, h, "/lb/wishlist", sec[w])
        if st != 200 or not isinstance(p, dict) or p.get("reader") != w:
            f.append(f"{w}'s read answered {st}, reader "
                     f"{p.get('reader') if isinstance(p, dict) else p!r}")
    got = _n(lb, "/api/wishlist") - n
    if got != len(who):
        f.append(f"{', '.join(who)} made {got} upstream calls, not {len(who)} "
                 "(a wishlist read was served from the cache)")
    return f


async def _at_once(h: HubProc, lb: StubLbBot, sec: dict, a: str, b: str) -> list[str]:
    f = []
    lb.slow_s = 1.0
    n = _n(lb, "/api/wishlist")
    try:
        with ThreadPoolExecutor(2) as ex:
            futs = {w: ex.submit(_get, h, "/lb/wishlist", sec[w]) for w in (a, b)}
            res = {w: fu.result() for w, fu in futs.items()}
    finally:
        lb.slow_s = 0.0
    got = _n(lb, "/api/wishlist") - n
    if got != 2:
        f.append(f"{a} and {b} at the same moment made {got} upstream call(s), not 2")
    for who, (st, p) in res.items():
        if st != 200 or not isinstance(p, dict) or p.get("reader") != who:
            f.append(f"{who} at the same moment as the other was answered {st}, "
                     f"reader {p.get('reader') if isinstance(p, dict) else p!r}")
    return f


async def t_nonadmin_each_time(h, lb, sec):
    return await _each_time(h, lb, sec, ("alice", "bob", "alice", "bob"))


async def t_nonadmin_not_coalesced(h, lb, sec):
    return await _at_once(h, lb, sec, "alice", "bob")


async def t_admin_each_time(h, lb, sec):
    return await _each_time(h, lb, sec, ("owner", "owner"))


async def t_admins_not_coalesced(h, lb, sec):
    return await _at_once(h, lb, sec, "carol", "dave")


def t_callerless() -> list[str]:
    """In process: the hub's own (caller-less) `LB.call` is not cached either."""
    os.environ.setdefault("HUB_TOKEN", "test-token")
    import hub  # noqa: PLC0415 — the subprocess cases do not need it
    calls = []

    def up(method, url, payload, token, timeout, label):
        calls.append(url)
        return 200, json.dumps({"wishlist": [], "n": len(calls)}).encode(), "application/json"

    original, original_up = hub._proxy_upstream_blocking, type(hub.LB).upstream
    hub._proxy_upstream_blocking = up
    type(hub.LB).upstream = property(lambda self: "http://lb.invalid")
    try:
        hub.LB._cache.clear()
        route = ("GET", "/lb/wishlist")

        async def two():
            for _ in range(2):
                await hub.LB.call(route, hub.LB_ROUTES[route], [], None)
        asyncio.run(two())
    finally:
        hub._proxy_upstream_blocking = original
        type(hub.LB).upstream = original_up
    return [] if len(calls) == 2 else [f"two caller-less reads made {len(calls)} upstream "
                                       "call(s), not 2"]


async def _attention_cached(h: HubProc, lb: StubLbBot, owner: str) -> int:
    """The owner's attention read, then a second one that must be the cache's."""
    await asyncio.to_thread(_get, h, "/lb/attention", owner)
    n = _n(lb, "/api/attention")
    await asyncio.to_thread(_get, h, "/lb/attention", owner)
    if _n(lb, "/api/attention") != n:
        raise RuntimeError("precondition: the owner's attention read was not cached")
    return n


async def t_decide(h: HubProc, lb: StubLbBot, sec: dict) -> list[str]:
    f = []
    owner = sec["owner"]
    na = await _attention_cached(h, lb, owner)
    nd = _n(lb, "/api/wishlist/decide", "POST")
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
    await asyncio.to_thread(_get, h, "/lb/attention", owner)
    if _n(lb, "/api/attention") - na != 1:
        f.append(f"after the decide the owner's attention made {_n(lb, '/api/attention') - na} "
                 "upstream call(s), not 1 (the cached answer survived the decision)")

    # Not cached: the same decide again is a second upstream call.
    nd = _n(lb, "/api/wishlist/decide", "POST")
    st, p = await asyncio.to_thread(h.http, "POST", "/lb/wishlist/decide",
                                    {"rgid": "rg-1", "decision": "decline"}, owner)
    if st != 200 or _n(lb, "/api/wishlist/decide", "POST") - nd != 1:
        f.append(f"a second decide answered {st}; "
                 f"{_n(lb, '/api/wishlist/decide', 'POST') - nd} upstream call(s), not 1")

    # A non-admin's decide: the hub forwards; lb-bot's access table refuses; a
    # refusal flushes nothing.
    na = await _attention_cached(h, lb, owner)
    nd = _n(lb, "/api/wishlist/decide", "POST")
    st, p = await asyncio.to_thread(h.http, "POST", "/lb/wishlist/decide",
                                    {"rgid": "rg-1", "decision": "approve"}, sec["bob"])
    if st != 403 or not isinstance(p, dict) or p.get("code") != "admin_only":
        f.append(f"bob's decide answered {st} {p}, not lb-bot's 403 admin_only")
    if _n(lb, "/api/wishlist/decide", "POST") - nd != 1:
        f.append("bob's decide was not forwarded (lb-bot decides who may)")
    await asyncio.to_thread(_get, h, "/lb/attention", owner)
    if _n(lb, "/api/attention") != na:
        f.append("a refused decide flushed the owner's cached attention")
    return f


async def t_writes_flush_attention(h: HubProc, lb: StubLbBot, sec: dict) -> list[str]:
    f = []
    owner, alice = sec["owner"], sec["alice"]
    for what, path, rgid, want in (("add", "/lb/wishlist", "rg-7", 200),
                                   ("withdrawal", "/lb/wishlist/remove", "rg-7", 200),
                                   ("409 asks_limit add", "/lb/wishlist", "limit", 409),
                                   ("403 not_yours removal", "/lb/wishlist/remove", "notmine", 403)):
        na = await _attention_cached(h, lb, owner)
        body = {"rgid": rgid, "artist": "A", "title": "T"} if path == "/lb/wishlist" else {"rgid": rgid}
        st, p = await asyncio.to_thread(h.http, "POST", path, body, alice)
        if st != want:
            f.append(f"alice's {what} answered {st} {p}, not {want}")
        await asyncio.to_thread(_get, h, "/lb/attention", owner)
        got = _n(lb, "/api/attention") - na
        if got != (1 if want == 200 else 0):
            f.append(f"after alice's {what} the owner's attention made {got} upstream call(s), "
                     f"not {1 if want == 200 else 0}")
    return f


async def t_passthrough(h: HubProc, lb: StubLbBot, sec: dict) -> list[str]:
    f = []
    owner = sec["owner"]
    watcher = await Sock().hello(h.ws_url, {"id": "w-asks", "name": "W"}, token=TOKEN)
    try:
        for who, path, body, want, payload in (
                ("alice", "/lb/wishlist", {"rgid": "limit", "artist": "A", "title": "T"},
                 409, ASKS_LIMIT),
                ("owner", "/lb/wishlist/decide", {"rgid": "fault", "decision": "approve"},
                 503, DECIDE_FAILED)):
            na = await _attention_cached(h, lb, owner)
            nf = len(watcher.frames)
            st, _p = await asyncio.to_thread(h.http, "POST", path, body, sec[who])
            raw = ALL_FRAMES[-1]
            if st != want or raw != json.dumps(payload):
                f.append(f"{who}'s {path} answered {st} {raw!r}, not lb-bot's {want} "
                         f"{json.dumps(payload)!r} byte for byte")
            await asyncio.to_thread(_get, h, "/lb/attention", owner)
            if _n(lb, "/api/attention") != na:
                f.append(f"lb-bot's {want} on {path} flushed the owner's cached attention")
            await asyncio.sleep(0.3)
            lbf = [fr for fr in watcher.frames[nf:] if fr.get("t") == "lb"]
            if lbf:
                f.append(f"lb-bot's {want} on {path} sent an `lb` frame: {lbf}")
        st, p = await asyncio.to_thread(_get, h, "/lb/status", owner)
        if st != 200 or p.get("upstreamReachable") is not True:
            f.append(f"after the refusals /lb/status says {st} {p}")
    finally:
        await watcher.close()
    return f


async def t_advertised(h: HubProc, lb: StubLbBot, sec: dict) -> list[str]:
    st, p = await asyncio.to_thread(_get, h, "/lb/status", sec["owner"])
    routes = p.get("routes") if isinstance(p, dict) else None
    if st != 200 or not isinstance(routes, list) or "POST /lb/wishlist/decide" not in routes:
        return [f"/lb/status answered {st}; routes {routes}"]
    return []


async def t_add_kind(h: HubProc, lb: StubLbBot, sec: dict) -> list[str]:
    f = []
    for who in ("alice", "owner"):
        # `kind: "gaps"` goes upstream; `user`, `admin` and `evil` (unlisted) do not.
        n = _n(lb, "/api/wishlist", "POST")
        body = {"rgid": "rg-k1", "artist": "A", "title": "T", "kind": "gaps",
                "evil": "x", "user": "mallory", "admin": True}
        st, p = await asyncio.to_thread(h.http, "POST", "/lb/wishlist", body, sec[who])
        sent = lb.calls("/api/wishlist", "POST")[n:]
        if st != 200:
            f.append(f"{who}'s gaps add answered {st} {p}")
        if len(sent) != 1:
            f.append(f"{who}'s gaps add reached lb-bot {len(sent)} times, not once")
        elif sent[0]["body"] != {"rgid": "rg-k1", "artist": "A", "title": "T", "kind": "gaps"}:
            f.append(f"{who}: lb-bot received {sent[0]['body']}, not rgid/artist/title/kind only")
        # No `kind`: none is invented on the way (lb-bot's default is "album").
        n = _n(lb, "/api/wishlist", "POST")
        await asyncio.to_thread(h.http, "POST", "/lb/wishlist",
                                {"rgid": "rg-k2", "artist": "A", "title": "T"}, sec[who])
        sent = lb.calls("/api/wishlist", "POST")[n:]
        if len(sent) != 1 or sent[0]["body"] != {"rgid": "rg-k2", "artist": "A", "title": "T"}:
            f.append(f"{who}: a kind-less add reached lb-bot as {[s['body'] for s in sent]}")
    return f


async def t_welcome_wishlist_kind(h: HubProc, lb: StubLbBot, sec: dict) -> list[str]:
    w = await Sock().hello(h.ws_url, {"id": "w-kind", "name": "K"}, token=TOKEN)
    try:
        feats = (w.first("welcome") or {}).get("features")
        if not isinstance(feats, list) or "wishlistKind" not in feats:
            return [f"welcome.features lacks \"wishlistKind\": {feats!r}"]
        return []
    finally:
        await w.close()


async def t_gap_rgid(h: HubProc, lb: StubLbBot, sec: dict) -> list[str]:
    st, p = await asyncio.to_thread(_get, h, "/lb/gap?group_id=g1", sec["alice"])
    if st != 200 or not isinstance(p, dict) or p.get("rgid") != "rg-gap-1":
        return [f"alice's /lb/gap answered {st} {p}, without lb-bot's rgid"]
    return []


async def t_gap_auto_advertised(h: HubProc, lb: StubLbBot, sec: dict) -> list[str]:
    f = []
    for who in ("alice", "owner"):
        st, p = await asyncio.to_thread(_get, h, "/lb/status", sec[who])
        routes = p.get("routes") if isinstance(p, dict) else None
        if st != 200 or not isinstance(routes, list):
            f.append(f"{who}'s /lb/status answered {st} {p}")
        elif not {"POST /lb/gap/auto", "GET /lb/gap", "POST /lb/wishlist"} <= set(routes):
            f.append(f"{who}'s routes lack the gaps box's: {routes}")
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
        for name, fn in (("test_nonadmin_reads_go_upstream_each_time", t_nonadmin_each_time),
                         ("test_nonadmin_reads_not_coalesced", t_nonadmin_not_coalesced),
                         ("test_admin_reads_go_upstream_each_time", t_admin_each_time),
                         ("test_admins_reads_not_coalesced", t_admins_not_coalesced),
                         ("test_decide_forwards_three_keys", t_decide),
                         ("test_writes_flush_attention", t_writes_flush_attention),
                         ("test_refusals_pass_through", t_passthrough),
                         ("test_decide_route_advertised", t_advertised),
                         ("test_add_passes_kind", t_add_kind),
                         ("test_welcome_features_wishlist_kind", t_welcome_wishlist_kind),
                         ("test_gap_answer_carries_rgid", t_gap_rgid),
                         ("test_gap_auto_advertised_to_nonadmin", t_gap_auto_advertised)):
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
        got = t_callerless()
    except Exception:  # noqa: BLE001
        got = [f"raised:\n{traceback.format_exc()}"]
    failures += [f"test_callerless_reads_go_upstream: {x}" for x in got]
    for x in failures:
        print(f"FAIL - {x}")
    if failures:
        return 1
    print("PASS - lb wishlist asks: wishlist-never-cached-never-coalesced(nonadmins,admins,"
          "one-admin-class-at-once,callerless)/decide-forwards-three-keys-uncached-flushes-attention/"
          "nonadmin-decide-forwarded-refusal-flushes-nothing/add-and-withdrawal-flush-attention/"
          "409-and-403-flush-nothing/409-asks_limit-and-503-decide_failed-pass-through/"
          "decide-route-advertised/add-passes-kind-drops-unlisted/gap-rgid-passes/"
          "gap-auto-advertised-to-nonadmin/welcome-features-wishlistKind")
    return 0


if __name__ == "__main__":
    sys.exit(main())
