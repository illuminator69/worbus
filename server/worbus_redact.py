"""
The shared redaction rule v3 (Worbus bug-fix round 2026-12-16, B-438, contract C1), for the
launcher. Standard library only.

The launcher applies `redact` to every line it relays from the hub and lb-bot, so
`docker logs worbus-server` carries no password, token or Subsonic login (design §4).
lb-bot, Feishin and Navic hold the same rule; all four are tested against the same vectors
(`tools/redaction-vectors.json`, 48 cases, byte for byte the round's file). Per line, in
this order:

  a'  a sensitive field inside escaped JSON: \\"name\\" : \\"value\\"
  a   a quoted field, the name and the value each in double or single quotes:
      "name" : "value", 'name': 'value', "name": 'value'
  b   an unquoted name with = or :, the value bare or in double or single quotes:
      name=value, name: value, name="value", name='value', name=''
  c   a bare bearer:                          Bearer <cred>
  d   Subsonic query parameters:              ?u= &t= &s= &p=
  e   userinfo in a URL: scheme://user:pass@ (a password with no whitespace), or a
      password holding spaces or tabs (1 to 64 characters, none of / @ " CR LF), unless
      the user starts with `[` (an IPv6 host) or the password starts with 1 to 5 digits
      and a non-word character (a port followed by words)

A redacted value keeps the quotes it had. Character classes are ASCII on purpose, so the
four copies agree: whitespace is space, tab, CR, LF, FF, VT; a word character is
[A-Za-z0-9_]; names match ASCII case-insensitively; "any character" never crosses CR or LF.
A sensitive name contains (any case) password, secret, token, apikey, key or
authorization. The mark is `[removed]`.

Known limits, pinned by vectors: a credential split across two lines, or a bare value
printed with no name beside it, is not caught; a bare value ends at whitespace
(`password: hunter two` gives `password: [removed] two`); an unclosed single quote is left
alone; `None` is not a value; a URL password that starts like a port and holds a space
(`1234 abc`) is not removed.
"""
from __future__ import annotations

import re

MARK = "[removed]"
_W = r"(?:password|secret|token|apikey|key|authorization)"
# Linear time (fix round 2, ruling R18). The reference spells a name as
# `[name chars]* W [name chars]*`; every place it is used is preceded and followed by
# a character outside the name class, so a match is always one whole run of name
# characters that contains W. Spelled that way here, a lookahead finds W once and a
# possessive run takes the rest, instead of trying every split of a long run (which is
# quadratic on `key-key-key…` or `a.b.c-…`). Same matches, same output.
_NAME = r"(?=[A-Za-z0-9_.\-]*?" + _W + r")[A-Za-z0-9_.\-]++"
_WS = r"[ \t\r\n\f\v]"
_F = re.A | re.I
_A2 = re.compile(r'\\"(' + _NAME + r')\\"(' + _WS + r'*:' + _WS + r'*)\\"(?:(?!\\")[^\r\n])*\\"', _F)
_A = re.compile(r'(["\'])(' + _NAME + r')\1(' + _WS + r'*:' + _WS + r'*)'
                r'(?:(")(?:[^"\\\r\n]|\\[^\r\n])*"|(\')(?:[^\'\\\r\n]|\\[^\r\n])*\')', _F)
_B = re.compile(r'(?<![A-Za-z0-9_.\-"])(' + _NAME + r')(' + _WS + r'*[:=]' + _WS + r'*)'
                r'(?:(")(?:[^"\\\r\n]|\\[^\r\n])*"|(\')(?:[^\'\\\r\n]|\\[^\r\n])*\''
                r'|(?:(?:bearer|basic)' + _WS + r'+)?[^ \t\r\n\f\v&,;"\']+)', _F)
_C = re.compile(r'(?<![A-Za-z0-9_])(bearer)' + _WS + r'+[A-Za-z0-9._~+/=\-]+', _F)
_D = re.compile(r'([?&])([utsp])=([^& \t\r\n\f\v"\'\\#<>]+)', re.A)
# Rule (e). As one regex it retries the scheme from every word start inside a long dotted
# or dashed run; here the tail after `://` is found first (every part bounded or possessive)
# and the scheme is checked by walking back over its run once. Whether some start in that
# run is valid is all that matters: an ASCII letter at a word boundary.
_E_TAIL = re.compile(r'://(?:[^/ \t\r\n\f\v:@"]++:[^/ \t\r\n\f\v@"]++@'
                     r'|(?!\[)[^/ \t\r\n\f\v:@"]++:(?!\d{1,5}[^A-Za-z0-9_])[^/@"\r\n]{1,64}?@)', re.A)
_SCHEME = frozenset("ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+.-")
_LETTER = frozenset("ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz")
_WORDCH = frozenset("ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789_")


def _e(s: str) -> str:
    out = []
    last = pos = 0
    while True:
        m = _E_TAIL.search(s, pos)
        if m is None:
            break
        i = m.start()
        j = i
        while j > last and s[j - 1] in _SCHEME:
            j -= 1
        if any(s[k] in _LETTER and (k == 0 or s[k - 1] not in _WORDCH)
               for k in range(j, i)):
            out.append(s[last:i] + "://" + MARK + "@")
            last = pos = m.end()
        else:
            pos = i + 1
    out.append(s[last:])
    return "".join(out)


def _a(m: "re.Match[str]") -> str:
    q = m.group(1)
    vq = m.group(4) or m.group(5)
    return f"{q}{m.group(2)}{q}{m.group(3)}{vq}{MARK}{vq}"


def _b(m: "re.Match[str]") -> str:
    vq = m.group(3) or m.group(4) or ""
    return m.group(1) + m.group(2) + vq + MARK + vq


def redact(line: str) -> str:
    s = _A2.sub(lambda m: '\\"%s\\"%s\\"%s\\"' % (m.group(1), m.group(2), MARK), line)
    s = _A.sub(_a, s)
    s = _B.sub(_b, s)
    s = _C.sub(lambda m: m.group(1) + " " + MARK, s)
    s = _D.sub(lambda m: m.group(1) + m.group(2) + "=" + MARK, s)
    return _e(s)
