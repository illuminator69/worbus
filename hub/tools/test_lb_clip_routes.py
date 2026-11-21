#!/usr/bin/env python3
"""
Clips, stage A (design §3): `GET /lb/clip` and `GET /lb/clip/audio`.

Serves a stub lb-bot and drives the real `LbProxy.handle`, proving:

  - `/lb/clip` reaches `/api/clip` with exactly `artist`, `title`, `album`,
    `durationMs` and the identity five (`rgid`, `release`, `recording`, `disc`,
    `position`; only the ones sent), and `/lb/clip/audio` reaches `/api/clip/audio` with exactly
    `id`; an unlisted param is dropped (a forgotten param is silently lost, so
    each listed one is asserted by name);
  - the audio body is byte-identical through the hub (SHA-256 compared; the
    bytes are not valid UTF-8) and its Content-Type stays `audio/mpeg`;
  - neither route is cached: two identical calls reach upstream twice;
  - lb-bot's 404 `{"error": "no clip"}` and its 502 pass through, and a 500
    whose body is a traceback comes out as `{"error": "lb-bot answered 500"}`;
  - both routes are advertised;
  - a JSON 500 passes through (the hub is no second lock on lb-bot's error text),
    `error` cut at 200 characters;
  - an audio body one byte past PROXY_MAX_RESPONSE is the hub's own 502 and no
    audio bytes come back.

Exits non-zero on failure.
"""
from __future__ import annotations

import asyncio
import hashlib
import http.server
import json
import os
import sys
import threading
import urllib.parse

os.environ.setdefault("HUB_TOKEN", "test-token")
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import hub  # noqa: E402

HITS: list[tuple[str, dict]] = []     # (path, query)
MODE = ["ok"]                          # ok | 404 | 502 | 500 | json500 | long500 | big

FOUND = {"found": True, "id": "dz:138539981", "title": "Karma Police",
         "artist": "Radiohead", "album": "OK Computer", "seconds": 30,
         "mime": "audio/mpeg", "source": "Deezer"}
# 480,000 bytes (a 30 s clip at 128 kbit/s is about 480 KB) that are not valid
# UTF-8 and hold every byte value, so a decode/encode on the way shows.
AUDIO = bytes((i * 7 + (i >> 8)) % 256 for i in range(480_000))
assert len(AUDIO) == 480_000
try:
    AUDIO.decode("utf-8")
    raise SystemExit("test audio must not be valid UTF-8")
except UnicodeDecodeError:
    pass
TRACEBACK = ('Traceback (most recent call last):\n  File "/app/lb_bot.py", line 1, in clip\n'
             'KeyError: \'/data/secret.json\'\n').encode()


JSON_500_TEXT = "x failed"
LONG_500_TEXT = "e" * 300


class Handler(http.server.BaseHTTPRequestHandler):
    def _send(self, status: int, raw: bytes, ctype: str) -> None:
        self.send_response(status)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def do_GET(self):  # noqa: N802
        path, _, query = self.path.partition("?")
        HITS.append((path, dict(urllib.parse.parse_qsl(query))))
        mode = MODE[0]
        if path not in ("/api/clip", "/api/clip/audio"):
            self._send(404, b"{}", "application/json")
        elif mode == "404":
            self._send(404, json.dumps({"error": "no clip"}).encode(), "application/json")
        elif mode == "502":
            self._send(502, json.dumps({"error": "Deezer did not answer"}).encode(),
                       "application/json")
        elif mode == "500":
            self._send(500, TRACEBACK, "text/plain")
        elif mode == "json500":
            # What the real lb-bot's /api catch-all sends: JSON {"error": str(e)}.
            self._send(500, json.dumps({"error": JSON_500_TEXT}).encode(), "application/json")
        elif mode == "long500":
            self._send(500, json.dumps({"error": LONG_500_TEXT}).encode(), "application/json")
        elif path == "/api/clip":
            self._send(200, json.dumps(FOUND).encode(), "application/json")
        elif mode == "big":
            self._send(200, b"\xff" * (hub.PROXY_MAX_RESPONSE + 1), "audio/mpeg")
        else:
            self._send(200, AUDIO, "audio/mpeg")

    def log_message(self, *_args):
        pass


def sha(b: bytes) -> str:
    return hashlib.sha256(b).hexdigest()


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

    def ctype_of(headers) -> str:
        return dict(headers).get("Content-Type", "")

    try:
        # --- param allowlists
        MODE[0] = "ok"
        HITS.clear()
        status, _h, _b = get("/lb/clip?artist=A&title=T&album=L&durationMs=1000&secret=leak")
        if status != 200:
            failures.append(f"/lb/clip should answer 200, got {status}")
        want = {"artist": "A", "title": "T", "album": "L", "durationMs": "1000"}
        if HITS != [("/api/clip", want)]:
            failures.append(f"/lb/clip should reach /api/clip with exactly {want}, got {HITS}")

        # The album and track identity (clips by identity): all five pass, beside
        # the old four; an unlisted param is still dropped.
        HITS.clear()
        status, _h, _b = get(
            "/lb/clip?artist=A&title=T&album=L&durationMs=1000"
            "&rgid=11111111-1111-1111-1111-111111111111"
            "&release=22222222-2222-2222-2222-222222222222"
            "&recording=33333333-3333-3333-3333-333333333333"
            "&disc=1&position=7&secret=leak")
        want9 = {"artist": "A", "title": "T", "album": "L", "durationMs": "1000",
                 "rgid": "11111111-1111-1111-1111-111111111111",
                 "release": "22222222-2222-2222-2222-222222222222",
                 "recording": "33333333-3333-3333-3333-333333333333",
                 "disc": "1", "position": "7"}
        if status != 200:
            failures.append(f"/lb/clip with identity should answer 200, got {status}")
        if HITS != [("/api/clip", want9)]:
            failures.append(f"/lb/clip should reach /api/clip with exactly the nine {want9}, got {HITS}")

        # An older app sends only the old four: the hub invents nothing (no empty rgid=).
        HITS.clear()
        get("/lb/clip?artist=A&title=T&album=L&durationMs=1000")
        if HITS != [("/api/clip", want)]:
            failures.append(f"/lb/clip with the old four should reach lb-bot with only those, got {HITS}")

        HITS.clear()
        status, _h, _b = get("/lb/clip/audio?id=dz:1&x=y")
        if status != 200:
            failures.append(f"/lb/clip/audio should answer 200, got {status}")
        if HITS != [("/api/clip/audio", {"id": "dz:1"})]:
            failures.append(f"/lb/clip/audio should reach /api/clip/audio with exactly id, got {HITS}")

        # --- the find's body is lb-bot's
        status, h, body = get("/lb/clip?artist=A&title=T")
        if json.loads(body) != FOUND:
            failures.append(f"the find body changed in transit: {body[:200]!r}")
        if "json" not in ctype_of(h):
            failures.append(f"the find lost its JSON Content-Type: {ctype_of(h)!r}")

        # --- the audio is byte for byte, and keeps its type
        status, h, body = get("/lb/clip/audio?id=dz:138539981")
        if status != 200:
            failures.append(f"audio should answer 200, got {status}")
        if sha(body) != sha(AUDIO) or len(body) != len(AUDIO):
            failures.append(f"audio body not byte-identical: {len(body)} bytes "
                            f"sha {sha(body)[:12]} want {len(AUDIO)} sha {sha(AUDIO)[:12]}")
        if ctype_of(h) != "audio/mpeg":
            failures.append(f"audio Content-Type should be audio/mpeg, got {ctype_of(h)!r}")

        # --- never cached: a second identical call reaches upstream again
        for route in ("/lb/clip?artist=A&title=T", "/lb/clip/audio?id=dz:5"):
            proxy._cache.clear()
            HITS.clear()
            get(route)
            get(route)
            if len(HITS) != 2:
                failures.append(f"{route} should reach upstream twice, reached it {len(HITS)}x")
            if proxy._cache:
                failures.append(f"{route} left {len(proxy._cache)} entries in the cache")

        # --- failures pass through as lb-bot said them
        MODE[0] = "404"
        for route in ("/lb/clip/audio?id=dz:1", "/lb/clip?artist=A&title=T"):
            status, _h, body = get(route)
            if status != 404 or json.loads(body) != {"error": "no clip"}:
                failures.append(f"{route}: a 404 should pass as-is, got {status} {body[:120]!r}")
        MODE[0] = "502"
        for route in ("/lb/clip/audio?id=dz:1", "/lb/clip?artist=A&title=T"):
            status, _h, body = get(route)
            if status != 502 or json.loads(body) != {"error": "Deezer did not answer"}:
                failures.append(f"{route}: a 502 should pass as-is, got {status} {body[:120]!r}")
        MODE[0] = "500"
        for route in ("/lb/clip/audio?id=dz:1", "/lb/clip?artist=A&title=T"):
            status, _h, body = get(route)
            if status != 500 or json.loads(body) != {"error": "lb-bot answered 500"}:
                failures.append(f"{route}: a 500 traceback should be narrowed, got "
                                f"{status} {body[:120]!r}")
            if b"Traceback" in body or b"secret" in body:
                failures.append(f"{route}: the traceback reached the client")

        # --- a JSON 500 is NOT rewritten: the hub is no second lock on error text
        # (PROTOCOL §19); lb-bot keeps its own errors clean. `error` is cut at 200.
        MODE[0] = "json500"
        for route in ("/lb/clip/audio?id=dz:1", "/lb/clip?artist=A&title=T"):
            status, _h, body = get(route)
            if status != 500 or json.loads(body) != {"error": JSON_500_TEXT}:
                failures.append(f"{route}: a JSON 500 should pass through unchanged, got "
                                f"{status} {body[:120]!r}")
        MODE[0] = "long500"
        for route in ("/lb/clip/audio?id=dz:1", "/lb/clip?artist=A&title=T"):
            status, _h, body = get(route)
            if status != 500 or json.loads(body) != {"error": LONG_500_TEXT[:200]}:
                failures.append(f"{route}: a JSON 500 error should be cut at 200 characters, "
                                f"got {status} {len(body)}B {body[:60]!r}")

        # --- advertised
        for r in ("GET /lb/clip", "GET /lb/clip/audio"):
            if r not in proxy.advertised_routes():
                failures.append(f"{r} is not in advertised_routes()")

        # --- one byte over the cap is the hub's own 502
        MODE[0] = "big"
        status, _h, body = get("/lb/clip/audio?id=dz:1")
        try:
            j = json.loads(body)
        except Exception:  # noqa: BLE001
            j = {}
        if status != 502 or "exceeded" not in str(j.get("error", "")):
            failures.append(f"an oversize audio body should be the hub's 502, got "
                            f"{status} {body[:120]!r}")
        if len(body) > 1000:
            failures.append(f"an oversize audio body leaked {len(body)} bytes to the client")
        # What this proves is the hub's own 502 and no audio bytes. Whether the
        # `tooLarge` flag survives `error_keys` is not asserted either way.
    finally:
        hub.LBBOT_URL = original_url
        server.shutdown()

    if failures:
        print("FAIL")
        for f in failures:
            print("  -", f)
        return 1
    print("PASS: lb clip routes (params, byte-identical audio, not cached, errors, advertised, cap)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
