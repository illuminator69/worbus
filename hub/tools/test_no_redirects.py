#!/usr/bin/env python3
"""
B-554: the hub follows no redirect on any upstream call.

Two local servers on 127.0.0.1: A answers every request 302 to B; B records
every request it gets. The hub's URL is pointed at A. For each outgoing site
(the savePlayQueue mirror, the sign-in getUser check, the native API, and the
shared proxy call used by the lb-bot / AudioMuse proxies and the stations'
Navidrome calls) B must get nothing, the outcome is the ruled one, and the
one log line names B's origin and nothing secret (no query, no path).

  no_site_follows_a_redirect         B receives nothing, from any site
  outcomes                           signin "redirect", native "unreachable",
                                     proxy passes 302 and no Location, mirror quiet
  log_names_origin_only              origin yes; t= s= p= u=, the planted secrets, the path no
  log_is_rate_limited                one line per service+origin per 10 minutes
  redirect_origin_pure               scheme://host[:port] only; relative resolves to the asked origin
  no_bare_urlopen_in_hub_source      source guard

Exits non-zero on failure.
"""
from __future__ import annotations

import contextlib
import io
import os
import re
import sys
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

os.environ.setdefault("HUB_TOKEN", "test-token")
os.environ.setdefault("NAVIDROME_URL", "http://127.0.0.1:9")
HERE = os.path.dirname(os.path.abspath(__file__))
HUB_DIR = os.path.dirname(HERE)
sys.path.insert(0, HUB_DIR)

import hub as H  # noqa: E402

PASS_PLANTED = "planted-pass-5521"
JWT_PLANTED = "planted-jwt-8830"
BEARER_PLANTED = "planted-bearer-1947"
SALT, TOKEN = "saltsalt1234", "tokentoken0123456789abcdef012345"


class _Rec(BaseHTTPRequestHandler):
    log_message = lambda *a, **k: None  # noqa: E731

    def _do(self):
        n = int(self.headers.get("Content-Length") or 0)
        if n:
            self.rfile.read(n)
        if self.server.role == "B":
            self.server.got.append((self.command, self.path))
            self.send_response(200)
            self.send_header("Content-Length", "2")
            self.end_headers()
            self.wfile.write(b"{}")
        else:
            self.send_response(302)
            self.send_header("Location", f"{self.server.target}/elsewhere/secretpath?x=1")
            self.send_header("Content-Length", "0")
            self.end_headers()
    do_GET = do_POST = do_PUT = _do


def _serve(role: str, target: str = ""):
    s = ThreadingHTTPServer(("127.0.0.1", 0), _Rec)
    s.role, s.target, s.got = role, target, []
    threading.Thread(target=s.serve_forever, daemon=True).start()
    return s


def main() -> int:
    f: list[str] = []
    B = _serve("B")
    b_origin = f"http://127.0.0.1:{B.server_address[1]}"
    A = _serve("A", b_origin)
    a_url = f"http://127.0.0.1:{A.server_address[1]}"

    H.NAVIDROME_URL = a_url
    H.ND_USER, H.ND_PASS = "owner", PASS_PLANTED
    H.MIRROR_PLAYQUEUE = True

    def reset():
        getattr(H, "_REDIRECT_LOGGED", {}).clear()

    out = {}
    buf = io.StringIO()
    reset()
    with contextlib.redirect_stdout(buf):
        H._nd_save_play_queue_blocking(["s1", "s2"], "s1", 1000)
        reset()
        out["signin"] = H._nd_check_signin_blocking("bob", SALT, TOKEN)
        reset()
        out["native"] = H._nd_native_blocking(
            "POST", "/auth/login", {"username": "owner", "password": PASS_PLANTED})
        out["native2"] = H._nd_native_blocking("GET", "/api/user", None, JWT_PLANTED)
        reset()
        q = "t=" + TOKEN + "&s=" + SALT + "&u=owner"
        out["proxy"] = H._proxy_upstream_blocking(
            "GET", f"{a_url}/rest/getOpenSubsonicExtensions.view?{q}", None,
            BEARER_PLANTED, 5.0, "navidrome")
        reset()
        out["proxy_lb"] = H._proxy_upstream_blocking(
            "POST", f"{a_url}/api/thing", b'{"k":1}', BEARER_PLANTED, 5.0, "lb-bot")
    text = buf.getvalue()

    if B.got:
        f.append(f"no_site_follows_a_redirect: B received {B.got}")
    if out["signin"][0] != "redirect":
        f.append(f"outcomes: sign-in check answered {out['signin']!r}, not 'redirect'")
    for k in ("native", "native2"):
        if out[k] != ("unreachable", None, None):
            f.append(f"outcomes: native {k} answered {out[k]!r}")
    for k in ("proxy", "proxy_lb"):
        if out[k][0] != 302:
            f.append(f"outcomes: {k} status {out[k][0]}, not 302")
    if b_origin not in text:
        f.append(f"log_names_origin_only: B's origin {b_origin} is not in the log: {text!r}")
    for bad in ("t=", "s=", "p=", "u=", PASS_PLANTED, JWT_PLANTED, BEARER_PLANTED, TOKEN,
                SALT, "secretpath", "elsewhere", "x=1", "?"):
        # "?" would be a query; the proxy's other log lines carry none either
        if bad in text:
            f.append(f"log_names_origin_only: the log holds {bad!r}: {text!r}")
    if "follows no redirect" not in text:
        f.append("log_names_origin_only: the line does not say the hub follows no redirect")

    # rate limit: the same service and origin again within 10 minutes: no new line
    reset()
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        for _ in range(5):
            H._proxy_upstream_blocking("GET", f"{a_url}/rest/ping.view", None, "", 5.0, "navidrome")
    lines = [ln for ln in buf.getvalue().splitlines() if b_origin in ln]
    if len(lines) != 1:
        f.append(f"log_is_rate_limited: {len(lines)} lines for 5 refusals, not 1")
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        H._proxy_upstream_blocking("GET", f"{a_url}/api/x", None, "", 5.0, "lb-bot")
    if b_origin not in buf.getvalue():
        f.append("log_is_rate_limited: another service's refusal was swallowed by the first")

    # the pure helper
    ro = getattr(H, "_redirect_origin", None)
    if ro is None:
        f.append("redirect_origin_pure: no _redirect_origin")
    else:
        cases = [(("http://a:1/x?q=1", "https://u:p@h.example:8443/p/q?z=1"), "https://h.example:8443"),
                 (("http://a:1/x", "/rel?z"), "http://a:1"),
                 (("http://a:1/x", ""), "no address"),
                 (("http://a:1/x", None), "no address")]
        for args, want in cases:
            got = ro(*args)
            if got != want:
                f.append(f"redirect_origin_pure: {args!r} gave {got!r}, not {want!r}")

    src = open(os.path.join(HUB_DIR, "hub.py"), encoding="utf-8").read()
    n = len(re.findall(r"urllib\.request\.urlopen\(", src))
    if n:
        f.append(f"no_bare_urlopen_in_hub_source: {n} urllib.request.urlopen( left in hub.py")

    A.shutdown(); B.shutdown()
    for x in f:
        print(f"FAIL - {x}")
    if f:
        return 1
    print("PASS - no_redirects: no-site-follows/outcomes/log-origin-only/rate-limited/"
          "origin-pure/no-bare-urlopen")
    return 0


if __name__ == "__main__":
    sys.exit(main())
