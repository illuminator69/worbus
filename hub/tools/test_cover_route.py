#!/usr/bin/env python3
"""
`GET /cover/release-group/<rgid>` (PROTOCOL §20): the cover of an album the library lacks,
for a client that cannot speak HTTPS.

A stub Cover Art Archive on 127.0.0.1 that redirects to its storage, as the real one does,
and the real `_handle_cover`. Proves:

  - a signed-in caller gets the picture's own bytes and type, through two redirects;
    without a bearer it is 401, and nothing is asked;
  - anything that is not a MusicBrainz id is 400, and nothing is asked;
  - no bearer, cookie or other header of the caller goes out;
  - a second request is answered from memory, and several at once ask once;
  - no cover is 404 and remembered; an outage is 502 and is not;
  - a redirect to any other host is not followed, and neither is an endless one;
  - a body that is no picture, or one that is too large, is 502;
  - the memory is bounded in bytes;
  - `_cover_next` keeps to archive.org over HTTPS, and lifts its http addresses to it;
  - the hub says `outsideCovers` in `welcome.features`.

Exits non-zero on failure.
"""
from __future__ import annotations

import asyncio
import http.server
import json
import os
import sys
import threading

os.environ.setdefault("HUB_TOKEN", "test-token")
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import hub  # noqa: E402

JPEG = b"\xff\xd8\xff\xe0" + bytes(range(256)) * 40
PNG = b"\x89PNG\r\n\x1a\n" + b"x" * 500
HITS: list[tuple[str, dict]] = []
DOWN = [False]


def rgid(n: int) -> str:
    return f"00000000-0000-4000-8000-{n:012d}"


GOOD, IMAGE_PNG, NONE, ELSEWHERE, LOOP, TEXT, LARGE = (rgid(n) for n in range(1, 8))


class Archive(http.server.BaseHTTPRequestHandler):
    def _send(self, status, body=b"", ctype="text/plain", location=None):
        self.send_response(status)
        if location:
            self.send_header("Location", location)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):  # noqa: N802
        HITS.append((self.path, {k.lower(): v for k, v in self.headers.items()}))
        own = f"http://127.0.0.1:{self.server.server_address[1]}"
        what = self.path.split("/")[2] if self.path.count("/") >= 2 else ""
        if DOWN[0]:
            self._send(503, b"busy")
        elif self.path.startswith("/release-group/"):
            assert self.path.endswith("/front-500"), self.path
            if what == NONE:
                self._send(404, b"no cover")
            elif what == ELSEWHERE:
                self._send(307, location=f"http://localhost:{self.server.server_address[1]}/stored/{GOOD}")
            elif what == LOOP:
                self._send(307, location=self.path)
            else:
                self._send(307, location=f"{own}/download/{what}")
        elif self.path.startswith("/download/"):
            self._send(302, location=f"/stored/{what}")
        elif what == IMAGE_PNG:
            self._send(200, PNG, "image/png")
        elif what == TEXT:
            self._send(200, b"<html>", "image/jpeg")
        elif what == LARGE:
            self._send(200, JPEG + b"x" * hub.COVER_MAX_BYTES, "image/jpeg")
        else:
            self._send(200, JPEG, "image/jpeg")

    def log_message(self, *_):
        pass


async def ask(path: str, bearer: str = "test-token", method: str = "GET"):
    headers = {"Authorization": f"Bearer {bearer}", "Cookie": "secret=1"} if bearer else {}
    answer = await hub._handle_cover(None, path, headers, method)
    if answer is None:
        return None
    status, head, body = answer
    return int(status), dict(head), body


async def run() -> list[str]:
    bad: list[str] = []

    def check(ok, what):
        if not ok:
            bad.append(what)

    url = "/cover/release-group/"
    check(await ask("/lb/status") is None, "another path is not its own")

    status, _, _ = await ask(url + GOOD, bearer="")
    check(status == 401 and not HITS, f"no bearer: {status}, {len(HITS)} asked")
    for wrong in ("", "x", GOOD + "/front", "..%2f..%2fx", GOOD[:-1], "https://example.org"):
        status, _, _ = await ask(url + wrong)
        check(status in (400, 404) and not HITS, f"{wrong!r}: {status}, {len(HITS)} asked")
    status, _, _ = await ask(url + GOOD, method="POST")
    check(status == 405 and not HITS, f"POST: {status}")

    answers = await asyncio.gather(*(ask(url + GOOD) for _ in range(6)))
    check(all(a[0] == 200 and a[2] == JPEG and a[1]["Content-Type"] == "image/jpeg" for a in answers), "the picture as it is")
    check(len(HITS) == 3, f"six at once ask once: {[h[0] for h in HITS]}")
    check(all("authorization" not in h and "cookie" not in h for _, h in HITS), "nothing of the caller goes out")
    status, _, body = await ask(url + GOOD.upper())
    check(status == 200 and body == JPEG and len(HITS) == 3, "the second time from memory")
    status, head, _ = await ask(url + IMAGE_PNG)
    check(status == 200 and head["Content-Type"] == "image/png", "a PNG says so")

    HITS.clear()
    for _ in range(2):
        status, _, body = await ask(url + NONE)
        check(status == 404 and json.loads(body)["error"], f"no cover: {status}")
    check(len(HITS) == 1, f"no cover is remembered: {len(HITS)}")

    for what, name in ((ELSEWHERE, "another host"), (LOOP, "an endless redirect"), (TEXT, "no picture"), (LARGE, "too large")):
        HITS.clear()
        status, _, _ = await ask(url + what)
        check(status == 502, f"{name}: {status}")
        check(what != ELSEWHERE or len(HITS) == 1, f"{name} was asked")
        check(len(HITS) <= 6, f"{name}: {len(HITS)} hops")

    DOWN[0] = True
    status, _, _ = await ask(url + rgid(20))
    check(status == 502, f"an outage: {status}")
    DOWN[0] = False
    status, _, _ = await ask(url + rgid(20))
    check(status == 200, f"and after it: {status}")

    hub.COVER_CACHE_BYTES = 3 * len(JPEG)
    for n in range(30, 40):
        await ask(url + rgid(n))
    held = sum(len(entry[2]) for entry in hub.COVERS._kept.values())
    check(held <= hub.COVER_CACHE_BYTES, f"{held} bytes kept")
    HITS.clear()
    await ask(url + rgid(39))
    check(not HITS, "the newest stays")

    hub.COVER_ART_URL = "https://coverartarchive.org"
    base = f"https://coverartarchive.org/release-group/{GOOD}/front-500"
    for location, want in (("https://archive.org/download/a/b.jpg", "https://archive.org/download/a/b.jpg"),
                           ("http://archive.org/download/a/b.jpg", "https://archive.org/download/a/b.jpg"),
                           ("https://ia800.us.archive.org/1/b.jpg", "https://ia800.us.archive.org/1/b.jpg"),
                           ("/other", "https://coverartarchive.org/other"),
                           ("https://archive.org.example.com/x", None), ("https://notarchive.org/x", None),
                           ("https://a@127.0.0.1/x", None), ("http://192.168.1.1/x", None), ("file:///etc/passwd", None),
                           ("https://archive.org:8443/x", None), ("https://archive.org:x/", None), ("", None), (None, None)):
        got = hub._cover_next(base, location)
        check(got == want, f"{location!r}: {got!r}, not {want!r}")
    check("outsideCovers" in hub.HUB_FEATURES, "the feature is announced")
    return bad


def main() -> int:
    archive = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Archive)
    threading.Thread(target=archive.serve_forever, daemon=True).start()
    hub.COVER_ART_URL = f"http://127.0.0.1:{archive.server_address[1]}"
    bad = asyncio.run(run())
    archive.shutdown()
    for line in bad:
        print("FAIL", line)
    print("test_cover_route:", "FAILED" if bad else "ok")
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(main())
