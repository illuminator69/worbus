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
                                     proxy answers its own 502 down+redirect, no body/Location, mirror quiet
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
import urllib.error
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
            self.send_response(getattr(self.server, 'code', 302))
            self.send_header("Location", f"{self.server.target}/elsewhere/secretpath?x=1")
            body = (f"Found. Redirecting to {self.server.target}/x"
                    f"?t=PLANTEDT&s=PLANTEDS").encode()
            self.send_header("Content-Type", "text/plain")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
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
        if out[k][0] != 502:
            f.append(f"outcomes: {k} status {out[k][0]}, not 502")
        body = out[k][1].decode("utf-8", "replace")
        if '"redirect": true' not in body or '"down": true' not in body:
            f.append(f"outcomes: {k} body is not the hub's own redirect answer: {body!r}")
        for bad in ("PLANTEDT", "PLANTEDS", "t=", "s=", "elsewhere"):
            if bad in body or bad in out[k][2]:
                f.append(f"echo_body_never_passes: {k} answer holds {bad!r}")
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
    # the one opener's definition is the only line allowed to build one
    rest = "\n".join(ln for ln in src.splitlines()
                     if not ln.startswith("_UPSTREAM_OPENER = urllib.request.build_opener("))
    for pat in (r"\burlopen\s*\(", r"import[^\n]*\burlopen\b", r"\bbuild_opener\s*\(",
                r"\bOpenerDirector\s*\(", r"\binstall_opener\b",
                r"\bHTTPS?Connection\b", r"\bhttp\.client\b"):
        n = len(re.findall(pat, rest))
        if n:
            f.append(f"no_bare_urlopen_in_hub_source: {n} match(es) of {pat} in hub.py")
    for m in re.finditer(r"([\w.]+)\.open\(", rest):
        if m.group(1) not in ("_UPSTREAM_OPENER",) and "urllib" in m.group(1):
            f.append(f"no_bare_urlopen_in_hub_source: {m.group(0)}")

    # M1/M2/M3: the log table is bounded; a 300 and a 304 are not redirects
    reset()
    H._REDIRECT_LOGGED.clear()
    with contextlib.redirect_stdout(io.StringIO()):
        for i in range(H.REDIRECT_LOG_MAX + 50):
            e = urllib.error.HTTPError("http://x/", 302, "Found", {"Location": f"http://h{i}.example/"}, None)
            H._note_redirect("navidrome", "http://x/", e)
    if len(H._REDIRECT_LOGGED) > H.REDIRECT_LOG_MAX:
        f.append(f"log_table_bounded: {len(H._REDIRECT_LOGGED)} entries")
    A.code = 304
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        st = H._proxy_upstream_blocking("GET", f"{a_url}/rest/x", None, "", 5.0, "navidrome")
        sg = H._nd_check_signin_blocking("bob", SALT, TOKEN)
        reset()
    if "redirect" in buf.getvalue() or st[0] != 304 or sg[0] != "unreachable":
        f.append(f"only_301_302_303_307_308: a 304 was treated as a redirect: {st[0]} {sg} {buf.getvalue()!r}")
    A.code = 302

    # M4: the station engine reads that answer as AudioMuse not answering
    A.code = 302
    st = H._proxy_upstream_blocking("GET", f"{a_url}/x", None, "", 5.0, "AudioMuse")
    if H.StationEngine._tier2_verdict(st[0], st[1]) is not False:
        f.append("station_probe_302_not_healthy: a refused redirect reads as AudioMuse answering")

    A.shutdown(); B.shutdown()
    for x in f:
        print(f"FAIL - {x}")
    if f:
        return 1
    print("PASS - no_redirects: no-site-follows/outcomes/log-origin-only/rate-limited/"
          "origin-pure/no-bare-urlopen/echo-body-dropped/log-bounded/304-not-redirect/probe-302-unhealthy")
    return 0


if __name__ == "__main__":
    sys.exit(main())
