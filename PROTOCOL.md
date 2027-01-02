# Worbus protocol — Specification (v0.1 draft)

A Spotify-Connect-style control layer for a personal Navidrome setup. A small
**headless relay** ("the hub") runs on Unraid; each music client (Worbus for desktop,
Worbus for Android) connects out to it and is simultaneously a
**controller** and a **receiver**. The hub never touches audio — each receiver
streams directly from Navidrome by track id. The hub only shuttles a small JSON
session (`queue + index + positionMs + isPlaying + activeDevice`) between devices
and fans out state to controllers.

> **Scope of this doc:** the wire protocol only. It defines the transport, the
> message catalog, the session model, and the transfer-with-resume flow, plus how
> each side maps onto the code the two apps were forked from (Feishin and Navic). No client code is
> changed yet — this is the design to review first.

---

## 1. Design principles

1. **The active receiver is the single source of truth for live playback.** It
   owns local progression (auto-advance, gapless) and reports `positionMs /
   index / isPlaying`. The hub mirrors that truth; controllers mirror the hub.
   This matches how Spotify Connect works and avoids the hub guessing position.
2. **The hub owns the *intent* (the session): queue, order, repeat/shuffle,
   which device is active.** Controllers mutate intent; the hub translates intent
   into directives for the active receiver.
3. **Audio never flows through the hub.** Receivers resolve `/rest/stream` from
   Navidrome themselves (both clients already do). The hub moves track *ids* and
   metadata only.
4. **One space per Navidrome user** (Worbus project 2). A device signs in with the
   Navidrome account it already holds (§3.3) and gets its own credential; each user
   has their own session, devices, saved queues, mixes, stations, play history and
   sleep timer, and never sees or moves another's. Rights are Navidrome's: lb-bot
   learns who is calling (§15) and applies its own admin rules. The **primary user**
   is the account the hub runs as (`HUB_ND_USER`); the shared `HUB_TOKEN` is still
   accepted as that user while `HUB_ACCEPT_SHARED_TOKEN` is on.
5. **Survives restarts.** The hub persists session + device registry to disk
   (like the existing bot's `lb_bot_state.json`). Optional mirror to Navidrome
   `savePlayQueue` for interop with other Subsonic clients (§9).

---

## 2. Roles

| Role | Who | Responsibility |
|------|-----|----------------|
| **Hub** | headless container on Unraid | device registry, session state, command routing, transfer orchestration, persistence |
| **Receiver** | the *active* device | plays the queue from Navidrome, owns progression, reports progress |
| **Controller** | any device's UI (or a future bot/web UI) | mutates session intent: setQueue, play/pause, next, seek, transfer, … |

A single device is a receiver **only while it is the active device**; otherwise
it is purely a controller. Every device is always a potential controller.

---

## 3. Transport

- **WebSocket**, JSON **text** frames, one JSON object per frame.
- Every frame has a string field **`t`** (the message type). All other fields are
  type-specific (flat, no `{event,data}` nesting).
- Hub listens on a single port (proposed **`4790`**). Path `/connect` or `/` (both accepted, §3.4). The same
  port also answers plain HTTP on `/sonic/*` — the AudioMuse Tier-2 proxy (§14) —
  and `/lb/*`, the lb-bot proxy (§15), and `/hub/signin`, `/hub/signout` (§3.3) and
  `/hub/info` (§3.4): the last is open, and is how a client that holds no credential
  asks which server an address is.
- **Heartbeat:** WS ping/pong every 10 s (mirrors Feishin's existing
  `PING_TIMEOUT_MS`). A receiver missing 2 pongs is marked `online:false` and, if
  it was active, the session is auto-paused (queue/index/position retained).
- **Reconnect:** clients reconnect with exponential backoff and re-send `hello`
  with their persisted `deviceId` to reclaim their registry slot. When the OS
  reports the network back, or the machine wakes from sleep, a client should
  reconnect at once rather than wait out the backoff it had reached.

**Close codes.**

| Code | Meaning | Client response |
|---|---|---|
| `4001` | bad shared token (or the shared token while `HUB_ACCEPT_SHARED_TOKEN` is off) | stop; do not retry until settings change |
| `4002` | protocol violation (bad first frame, malformed JSON) | reconnect with backoff |
| `4003` | superseded — another socket registered this same `device.id` | **stand down**; for a cast bridge that means 5 minutes (§12.2) |
| `4004` | bad path (not `/connect`) | fix the URL; do not retry |
| `4005` | signed out: the device secret is unknown or revoked (signed out, swept, re-signed-in elsewhere, the user deleted from Navidrome), or the hello carried no credential | preceded by `error {code:"signed_out"}`; make **one** silent sign-in (§3.3) with the stored Navidrome account, then show "Signed out of the Worbus Server" |

### 3.1 Connection handshake

```
Client → Hub : { "t":"hello", "auth": { "deviceSecret":"<from §3.3>" },   // or, legacy:
                 "token":"<HUB_TOKEN>",
                 "device": { "id":"<persisted-uuid|null>", "name":"Desk-PC",
                             "platform":"desktop|android", "kind":"computer",
                             "caps":["receiver","controller"],
                             "bridgedBy":"<owning-device-id|absent>" } }
Hub → Client : { "t":"welcome", "deviceId":"<assigned-uuid>",
                 "features": ["cmdEcho", "actAck", "volumeTarget", "sleepTimer", "station",
                              "stationEdits", "playOrder", "wishlistKind",
                              "outsideCovers"],
                 "user": { "name":"bob", "admin":false, "primary":false },  // §3.3
                 "server": { "id":"<32 hex>", "name":"Worbus Server",
                             "publicUrl":"wss://hub.example.org",           // §3.4; optional
                             "version":"0.4.0 (678af87)" },                 // Worbus P4; optional
                 "session": <Session>, "devices": [<DeviceInfo>...],
                 "savedQueues": [<SavedQueue>...],    // §8.3
                 "lb": { "available":true, "routes":["GET /lb/…"], "webUrl":"http://…:8899",
                         "downloads":"off" },                          // §15.3; `downloads` §15.7
                 "lbIndex": { "seq":42, "epoch":"1-…",
                              "progress":{ "unindexed":412, "total":2337, "current":"…" } } }
                                                     // §15.3, once heard; `progress` §15.7
```

- **Credentials (Worbus P2).** `auth.deviceSecret` binds the connection to the
  space of the user the secret was issued to (§3.3). An unknown or revoked secret,
  or a hello with no credential at all, gets
  `{"t":"error","code":"signed_out","message":"Signed out of the Worbus Server."}`
  and close `4005`. The legacy `token` is still accepted as the **primary user**
  while `HUB_ACCEPT_SHARED_TOKEN` is true (the default); a wrong one, or any one
  while it is false, gets `{ "t":"error", "code":"auth", ... }` and close `4001`.
  (A hub started with no `HUB_TOKEN`, loopback only, takes a hello with no
  credential as the primary user, as before.)
- **The secret decides the id.** With `auth.deviceSecret`, `device.id` is the id
  the secret is bound to, whatever the hello claims; the one exception is a
  `cast-` id whose `bridgedBy` is that bound id, which registers that cast id in
  the same user's space (§12.2: a bridge per speaker per user). So no secret can
  claim another user's device or register a speaker for another user, and another
  socket on the same id is superseded (`4003`) only within that user's space.
- `welcome.user` is who the connection acts for: Navidrome's username, its
  `adminRole` (`admin`) and whether it is the primary user. A legacy-token socket
  is `{name: <HUB_ND_USER>, admin: true, primary: true}` until the hub has read
  the primary user's real flag from Navidrome. When the flags change (§3.3) the
  hub sends `{"t":"user","user":{name, admin, primary}}` to that user's sockets;
  clients apply it like `welcome.user`, so admin actions appear or vanish in
  place. An older hub sends neither: a client then behaves as today.
- `welcome.server` (Worbus P3) is which server this is and where it may be reached
  from away: `id` is the `serverId` of §3.4 (the same as `GET /hub/info` answers),
  `name` is `HUB_NAME`, and `publicUrl`, present only when `HUB_PUBLIC_URL` is set, is
  that address as `wss://…` (§3.4). It is the same for every user. It is the only
  place the hub gives out an address, so only a signed-in device learns it. An older
  hub sends no `server`: a client then behaves as before.
- `welcome.server.version` (Worbus P4) is the Worbus release the server belongs to, as
  the clients show it: `<version> (<7-character commit>)`, for example
  `"0.4.0 (678af87)"`, or `"0.4.0-dev (abc1234)"` for a build that is not a release. The
  hub joins the env `WORBUS_VERSION` and `WORBUS_COMMIT`, which the Worbus Server image's
  build args set (with no commit, the version alone). **Absent when `WORBUS_VERSION` is
  unset** (a hub run from source, an older hub): a client then shows no server version
  and writes "server version unknown" in its logs file. It is a display string, never
  parsed or compared, and the same for every user. `GET /hub/info` does not carry it
  (§3.4).
- If `device.id` is null the hub mints a UUID; the client persists it and reuses
  it on every future `hello` (so reconnects don't create duplicate devices).
- `kind` says what the device is, for the icon a picker draws: `computer`, `phone`,
  `tablet`, `speaker`, `tv` or `group`. Optional. The hub does not interpret it: it
  keeps any string of 1 to 16 lowercase letters, stores it with the device (an
  offline row keeps its icon, also across a hub restart) and relays it in every
  DeviceInfo (§3.2). Anything else is dropped as if it had not been sent, and a
  `hello` without one leaves the stored value alone. A client that meets a value it
  does not know, or `null`, draws its generic icon. No feature flag: an older hub
  ignores the key.
- `caps` is also how a client opts into optional behaviour. `"loadAck"` means this
  receiver answers a transfer's `do:load` with a `loaded` frame (§7.1); a receiver
  that does not advertise it is never held to the timeout. `"transferAckV2"` means it
  also echoes the directive's `transferId` on `loaded` and `released`, so the hub can
  match a reply to the attempt that asked for it (§7.2). `"cmdEcho"` means it echoes
  the number of the last directive it has carried out in every `report` and keeps
  the five duties of §5.3; the hub then numbers its directives for it (§5.2).
  `"idleVolume"` means it applies a `do:setVolume` whenever one arrives, also while
  it is not the playing device; only such a device can be the `target` of a `volume`
  act (§5.1).
- `features` lists what this hub understands beyond the base protocol, so a client
  can tell a hub that honours a cap from an older one that ignores it. Absent means
  none. `"cmdEcho"`: the hub stamps `do.seq` and judges reports by `applied`.
  `"actAck"`: the hub answers an act that carries a `cid` with an `ack` (§5.1,
  §5.4) and holds acts during a transfer (§7.3). A controller that does not find
  it must not wait for acks. `"volumeTarget"`: the hub reads `target` on a `volume`
  act (§5.1). A hub without it ignores the key and sets the **active** device's
  volume, so a client sends `target` only when it finds this. `"sleepTimer"`: the
  hub holds the session's sleep timer (§5.1); one without it answers the act with
  `bad_action`, and a client keeps its local timer. `"wishlistKind"`: the hub forwards the
  `kind` of a `POST /lb/wishlist` add (§15 "Gaps asks"). A hub without it drops the
  key, so a gaps ask would land as an album ask; a client offers no gaps ask unless
  it finds this. `"outsideCovers"`: the hub answers `GET /cover/release-group/<rgid>` (§20).
- `welcome` is the first frame the hub writes on a connection: no `do` precedes it.
  It is the one reset point of the command echo, for both sides (§5.2).
- A `hello` for a `device.id` whose previous socket is still open **replaces** that
  socket: the hub answers `welcome` at once, closes the old socket (`4003`) without
  waiting for it, and drops every frame that still arrives on it. A `released` or
  `loaded` in flight there is lost with the rest, and its phase times out (§7).
- `bridgedBy` is set only by a **virtual** device — a receiver whose socket is held
  on behalf of hardware the hub cannot reach itself (today: a Chromecast, §12.2).
  It names the client process holding the bridge.

### 3.2 DeviceInfo

```json
{ "id":"cast-abc", "name":"Living Room", "platform":"chromecast", "kind":"tv",
  "caps":["receiver","loadAck"], "online":true, "isActive":false,
  "lastSeen":1755500000000, "volume":40,
  "reachable":true, "appRunning":true, "bridgedBy":"desk-pc" }
```

`kind` is what the device said it is in `hello` (§3.1), or `null` if it never said.

`volume` is the level the device last **reported** (`deviceState.volume`, §5.3),
else the level it was last **told** (`act:volume`), else 100. Always an integer
0–100, never `null`. A device applies a level in its own steps (a phone has 15 to
25) and reports what it actually set, so a row told 37 may come to say 36.

**`online` and `reachable` answer different questions, and conflating them is a
bug.** `online` means *a WebSocket claiming this id is attached right now*. For a
bridged device that is the **bridge's** socket — it says nothing about whether the
speaker is powered on, on this network, or answering. `reachable` is the bridge's
verdict on the hardware:

| `reachable` | Meaning | Picker |
|---|---|---|
| `true` | the bridge reached the device recently | available |
| `null` | unknown / not applicable — every ordinary client, and a bridge that hasn't reported yet | available |
| `false` | the bridge is connected but the device did not answer | shown, greyed, **not** selectable |

A verdict expires: if the asserting bridge stops renewing it (90 s), the hub
demotes it back to `null` rather than keep asserting a speaker is up — or down —
on the strength of a report from a bridge that may itself be wedged.

### 3.3 Signing a device in (`/hub/signin`, `/hub/signout`) — Worbus P2

Plain HTTP on the hub's main port, like the proxies (§14). Every client is already
signed in to Navidrome; the Navidrome account is the key.

```
POST /hub/signin   {"username","salt","token","deviceId"?,"name","platform","kind"?}
  -> 200 {"deviceId","deviceSecret","user":{"name","admin","primary"}}
```

- `token = md5(password + salt)`, lower-case hex, and `salt` is at least 6 random
  characters: Subsonic token auth, so the password itself never reaches the hub.
- The hub checks the pair with **the user's own** `GET {NAVIDROME_URL}/rest/getUser.view`
  authenticated as that user (off its event loop, 8 s). `status: ok` and the user
  record are the proof, and give the canonical (stored, lower-case) name and
  `adminRole`. The pair is then dropped: never stored, never logged.
- `deviceSecret` is `token_urlsafe(32)`. The hub keeps only its SHA-256, bound to
  `(user, deviceId)`. A re-sign-in of the same device replaces the old secret.
- **Which `deviceId`:** one this user already has is kept (an upgraded client keeps
  its name, volume and place in the picker); an unknown one, or another user's,
  is replaced by a freshly minted id. Clients **adopt and persist** the returned
  id and use it in `hello.device.id` and as their cast bridge's `bridgedBy`.
- Sign-in creates no device row; the first hello does.

| Status | Body | When | Client says |
|---|---|---|---|
| 400 | `{"code":"bad_request"}` | a field missing or malformed | — |
| 401 | `{"code":"navidrome_refused"}` | Navidrome rejected the pair (code 40, 50, any `failed`) | "This Worbus Server's Navidrome doesn't know this account. It may use a different Navidrome server." |
| 503 | `{"code":"navidrome_unreachable"}` | Navidrome did not answer as Navidrome (refused, timeout, 5xx, not a Subsonic body); **not counted** | "The Worbus Server can't reach its Navidrome right now." |
| 429 | `{"code":"too_many_attempts"}` | 5 **refused** sign-ins for this (remote address, lower-cased username) in the last 600 s; Navidrome is not asked | "Too many attempts. Try again in a few minutes." |

**A 3xx from Navidrome (B-554).** The hub follows no redirect on any upstream call (Navidrome, lb-bot, AudioMuse): a redirect would carry the sign-in pair, `HUB_ND_PASS`'s token or lb-bot's bearer to another host. At sign-in a 3xx answers `503 navidrome_unreachable` like any unreachable Navidrome (not counted) with one more key, `error`: "Navidrome answered with a redirect, which the Worbus Server does not follow. The server's admin must set NAVIDROME_URL to the address it ends at." Clients map the `code` and may ignore `error`. The hub log gets one line per service and origin per 10 minutes naming the origin the redirect points at (scheme, host, port), never a path, query or header. A proxied lb-bot or AudioMuse call that gets a 3xx passes that status and body through, never its `Location`.

An older hub answers `405` (a POST outside its proxies) or `404`: on 404, 405, or a
reply that is not this route's JSON, a client falls back to the token field.

```
POST /hub/signout   Authorization: Bearer <deviceSecret>
  -> 200 {}          (unknown secret: 401 {"code":"signed_out"})
```

Forgets that device's credential; the device row stays, so a later sign-in by the
same user keeps its id. A socket still open on it is closed with `4005`.

**Using the secret.** In `hello.auth.deviceSecret` (§3.1), and as the bearer on
every HTTP route (`Authorization: Bearer <deviceSecret>`, §14, §15, §18). The
legacy `HUB_TOKEN` bearer is the primary user while `HUB_ACCEPT_SHARED_TOKEN` is
on; off, it is `401` on client routes (lb-bot's inbound pushes, §15.1, keep using
`HUB_TOKEN`: it is the service secret).

**Expiry and freshness.**
- A credential lasts while its device row does: the 7-day idle sweep removes both,
  and a credential whose device never said hello expires 7 days after sign-in.
- A Navidrome password change does not revoke devices; deleting the user does.
- The hub re-reads every signed-in user's `adminRole` with its service account
  (Navidrome's native API: `POST /auth/login` once, then `GET /api/user`) on a
  user's connect or lb call when the flags are older than 10 minutes, and every
  10 minutes while any socket is open. A changed flag sends the `user` frame
  (§3.1); a user the list no longer holds is signed out (`4005`), and their space
  (queues, devices, mixes, stations, play history) is archived, never deleted and never
  handed on: a new account of the same name starts empty. The primary user is never
  archived. The list's `id` tells two accounts of one name apart: a space keeps the id
  it was first listed under, and a later list naming it under another id (the account
  deleted and re-created between two reads) is treated as a deletion. A failed read
  changes nothing. A service account Navidrome refuses (not an admin) leaves the
  flags as they were at sign-in.
- **At most one read is attempted per 10 minutes, whatever its outcome.** A read
  that failed (Navidrome down, its login answering `429`, the service account
  refused) is retried at the next interval, not on the next connect or lb call;
  the login itself happens only when the hub holds no token or Navidrome answered
  `401`.
- **A partial list signs nobody out.** When `GET /api/user` answers with an
  `X-Total-Count` larger than the rows it holds (one page of a paginated list),
  the users it holds are updated and nobody missing from it is signed out.

### 3.4 Finding a server and choosing an address — Worbus P3

A client keeps one record per server and has to decide, on every (re)connect, which
of the addresses it knows to dial. The hub's part is small: a stable identity, an
open question that answers it, and one optional public address. Everything else in
this section is the clients' contract, identical in both.

#### `GET /hub/info`

```
GET /hub/info     (no authentication; a bearer, if sent, is ignored)
  -> 200 Content-Type: application/json
     {"service":"worbus","serverId":"<32 lower-case hex>","name":"<HUB_NAME>","signin":true}
```

- On the hub's main port, next to `/hub/signin` and `/hub/signout`. **Any other
  method** is `405 {"error":"method not allowed"}`. No CORS headers.
- **A constant of the process.** It reads no state, calls neither Navidrome nor
  lb-bot, and is the same bytes for every caller: with no bearer, a device secret, the
  legacy token or garbage. It is cheap enough for a sweep of a /24.
- **It carries no address**, neither `HUB_PUBLIC_URL` nor the one it was asked at: a
  server the person has not chosen must not be able to point a client anywhere
  (`welcome.server.publicUrl`, §3.1, reaches signed-in devices only). **Nor a version**
  (Worbus P4): `welcome.server.version` reaches signed-in devices only, so a stranger's
  sweep learns nothing about which release a server runs.
- `service` is a wire constant that is never shown and never renamed. `signin: true`
  says `POST /hub/signin` (§3.3) exists. `name` is for display.
- **`serverId`** is 16 random bytes as 32 lower-case hex characters, minted on the
  hub's first start and never changed. It lives in its own file beside the state,
  `<HUB_STATE>.server-id` (one line), not inside `state.json`, so a hub rolled back to
  project 2, which rewrites `state.json`, cannot drop it: the next upgrade keeps the
  same id. A file that exists but does not hold exactly that stops the hub at start,
  with a message naming it; it is never silently replaced, because a new id makes every
  client see a new server. Deleting the state directory makes a new server, which is
  true.
- With `HUB_DEBUG=true` the hub logs `hub/info from <remote address>` for each request.
- **A project 2 hub** knows no such route and answers it `426 Upgrade Required` (the
  WebSocket handshake refusing a plain GET); a reverse proxy that passes only
  WebSocket upgrades may answer `404`. A client treats both as **older** (below).

#### Addresses

Every address is stored normalised, and the record says where it came from.

- **Normalising** (one function per client): trim; no scheme becomes `ws://`;
  `http://` becomes `ws://` and `https://` becomes `wss://`; a trailing `/` is dropped, then a trailing
  `/connect`, then a trailing `/` again (so `…/connect/` and `…/connect` both give the
  base, and `…/connect/` is never left as `…/connect`); **the path is kept**, so a hub behind a reverse
  proxy at a subpath works. Every derived URL appends to that base: `<base>/hub/info`,
  `<base>/hub/signin`, `<base>/lb/…`, and the socket at `<base>` (the hub accepts `/`
  and `/connect`).
- **Where an address came from** (`source`): `typed` and `found` are the person's
  (typed by them, or tapped after the client found it); `learned` came from an
  authenticated `welcome.server.publicUrl`. A `learned` address is added, replaced or
  removed to match each `welcome.server.publicUrl`, is only ever `wss://`, and is not
  added back once the person removed it.
- **Private** is a test on the normalised address's host: IPv4 `127.0.0.0/8`,
  `10.0.0.0/8`, `172.16.0.0/12`, `192.168.0.0/16`, `169.254.0.0/16`; IPv6 `::1`,
  `fc00::/7`, `fe80::/10`; the names `localhost` and `*.local`. Tailscale also counts as
  private: `100.64.0.0/10` and `*.ts.net`. Everything else, any other DNS name
  included, is public.
- **Plain text only where it is safe.** A `ws://` address is used, or offered as found,
  only when it is private (a `learned` address is never `ws://`, above). A found `http://` answer on any other host
  is not offered. A **typed** public `ws://` address is the person's own choice and
  still works, marked "not encrypted".

**Choosing an address, on every (re)connect:**

1. **Order:** private addresses first, then the rest; within each group, the one that
   worked last first.
2. **Check, then connect.** For each address in turn, `GET <base>/hub/info` (timeout
   1500 ms for a private address, 5000 ms for any other). It must answer
   `service: "worbus"` and, once the record holds a `serverId`, that same id. Only then
   is the WebSocket opened there and the device secret sent. The first address that
   passes is the **active address** and is stamped `lastOkAt`. **Nothing secret goes
   to an address that has not passed** (the one exception is the rollback fallback of
   step 4): no device secret, Navidrome password, salt or token, in a probe or after one.
3. **Another server's id is skipped,** never removed: it is a different network where
   the same LAN address belongs to someone else. The client logs it once.
4. **An older server** (`/hub/info` answers 426 or 404) while the record has no
   `serverId`: the typed address is used exactly as before, alone; failover starts once
   the server has said who it is. **The same answer once the record has a `serverId`**
   means the hub was rolled back to project 2, or a proxy passes only WebSocket
   upgrades: a `typed` or `found` address that last passed with this id is then used
   without the check, and a `learned` one never is. (The accepted residual risk: a
   project 2 hub at the same private address on someone else's network.)
5. **None passes:** "Can't reach the Worbus Server", and the backoff of §3 retries the
   whole list each time.

**A working socket is never moved.** An active receiver pauses when its socket drops
(§7), so the order is re-evaluated only when a socket has dropped: on reconnect, on a
network change, and on wake. A changed `welcome.server`, a newly found home address or
coming home does not move a live socket.

**HTTP calls follow the socket.** Every proxied call (lb-bot, AudioMuse, stations,
moods, previews), sign-in and sign-out use the socket's active address, never a choice of their
own, so one device never splits across two routes; the cast bridges' sockets use it
too.

**Per-server data is keyed by `serverId`,** not by address: a client re-keys what it
held under an address on the first `welcome` that carries `server.id`, and wipes only
when the id is a different one. (This `serverId` is the hub's identity. It is unrelated
to the `serverId` on tracks and saved queues, §4.1 and §8.3, which names a Navidrome
server inside a client.)

**What this protects.** The `serverId` check stops a device secret going to the wrong
server by accident, such as a friend's network that reuses the same LAN address. It
does not stop a deliberate impostor on the person's own LAN, who can copy the id from
`/hub/info`; plain `ws://` on a LAN never could be protected. A `wss://` address is
protected by its certificate.

**Looking for a server** is the clients' side. Only `GET /hub/info` is sent, and only to
these candidates, in this order:

1. **The Navidrome host, port 4790,** over `http://`.
2. **Sibling names,** when Navidrome's host is a DNS name of at least three labels
   (`music.example.com`): `https://hub.<parent>` and `https://worbus.<parent>`
   (`https://hub.example.com`, `https://worbus.example.com`), that is two requests to
   the person's own domain.
3. **The device's own /24, port 4790, only on a tap** (**Look on this network**, or
   **Find home address** for a set server that has no private address): at most 32
   probes at a time, 700 ms each, 10 s in all, only on Wi-Fi or Ethernet.

#### Configuration

| Env (on the hub) | Meaning |
|---|---|
| `HUB_NAME` | optional; the name clients show, trimmed, 1 to 40 characters, default `Worbus Server`. Longer, or blank while set, stops the hub at start |
| `WORBUS_VERSION`, `WORBUS_COMMIT` | Worbus P4; set by the Worbus Server image's build args. `welcome.server.version` is their display form; the hub's first log line is `Worbus Server <that>`. Unset `WORBUS_VERSION`: no `version` key and no such line |
| `HUB_PUBLIC_URL` | optional; the address clients may use away from home, given to signed-in devices as `welcome.server.publicUrl`. `wss://host[:port][/path]`, or `https://…`, which is stored as `wss://…`; a trailing `/` and a trailing `/connect` are dropped, a path is kept. **Must be `wss://`:** `ws://` or `http://` (a device secret would cross the internet in plain text), a value with no host, one that does not parse and `.env.example`'s placeholder `wss://hub.example.com` all stop the hub at start, naming the setting |

The hub never learns its own LAN address (in a Docker bridge container it cannot see
the host's), so there is no setting for it: the home address is what the person typed
or the client found.

---

## 4. Data model

### 4.1 Track (minimal — receivers re-resolve audio from Navidrome by `id`)

```jsonc
{
  "id": "tr-123",            // Navidrome/Subsonic song id (authoritative)
  "serverId": "nd-main",     // which configured server (multi-server safe)
  "title": "Song",
  "artist": "Artist",
  "album": "Album",
  "durationMs": 213000,      // needed by Navic to convert ms↔normalized seek
  "coverArtId": "al-99"      // for controller UI; resolved via getCoverArt
}
```

### 4.2 Session (hub-owned intent; mirrored to all)

```jsonc
{
  "rev": 42,                 // monotonically increasing; bump on every change
  "activeDeviceId": "uuid|null",
  "queue": [ <Track>... ],
  "index": 6,                // current item in queue (pre-shuffle order)
  "order": [ ... ],          // optional: shuffled index order; null = sequential
  "positionMs": 32000,       // last reported by active receiver
  "isPlaying": true,
  "repeat": "none|all|one",
  "shuffle": false,
  "updatedAt": 1730000000000,
  "savedQueueId": "q_...|null",  // history record this queue IS (§8.3); null = untracked
  "sourceKind": "album|playlist|radio|moodFlow|journey|manual",
  "sourceName": "Album One|null", // display name of what was played
  "sleepTimer": null,            // or { remainingMs, minutes, setBy } — below, and §5.1
  "stationId": null              // the station this queue continues as (§18.2); hub with "station" only
}
```

> **`sleepTimer`** is `null` when no timer is set, else
> `{ "remainingMs":1799000, "minutes":30, "setBy":"<deviceId>" }` (§5.1).
> **`remainingMs` is true at the instant the frame was built**, and the hub sends
> nothing while the timer counts down: a client counts down from the frame's arrival,
> on its own clock. `minutes` is what was asked for; `setBy` is the device that set
> it, which may have gone since. The field is in every session snapshot,
> `welcome.session` included; a hub without `"sleepTimer"` in `welcome.features`
> sends no such key.

> **`volume` is intentionally NOT in the session** — like Spotify, volume is a
> per-device property of the receiver, controlled via the `volume` action but
> not part of transferable intent.

### 4.3 DeviceInfo (registry; mirrored to all)

```jsonc
{ "id":"uuid", "name":"Desk-PC", "platform":"desktop", "kind":"computer",
  "caps":["receiver","controller","loadAck"], "online":true,
  "isActive":false, "lastSeen": 1730000000000, "volume": 100,
  // presence (`online`) and reachability are different questions — see §3.2
  "reachable": null, "appRunning": null, "bridgedBy": null }
```

Full field semantics — in particular why `online:true` on a Chromecast row does
**not** mean the speaker is on — are in **§3.2**.

---

## 5. Message catalog

Three logical channels, all over the one socket, disambiguated by `t`.

### 5.1 Controller → Hub: **actions** (`t:"act"`, field `action`)

These express user intent. The hub validates, updates the session, bumps `rev`,
issues directives to the active receiver (§5.2), then broadcasts the new session.

| `action` | Fields | Meaning |
|----------|--------|---------|
| `play` / `pause` / `playpause` | — | transport on active device |
| `next` / `previous` | — | advance/retreat queue |
| `seek` | `positionMs` | seek active device |
| `jump` | `index` | jump to a queue item |
| `setQueue` | `tracks[]`, `index?`(0), `positionMs?`(0), `play?`(true) | replace queue (e.g. user picked an album) |
| `enqueue` | `tracks[]`, `at?`("end"\|"next") | add without replacing |
| `remove` | `index` | remove a queue item |
| `clear` | — | empty the queue and stop the active device |
| `move` | `from`, `to` | reorder queue |
| `repeat` | `mode` | none/all/one |
| `shuffle` | `on` | toggle shuffle (hub computes `order`) |
| `volume` | `level`(0–100), `target?` | set the active device's volume, or with `target` that of a device that is not playing (below) |
| `sleepTimer` | `minutes`(0–1440) | pause the session in that many minutes; 0 = off (below) |
| `transfer` | `target`, `play?`(true) | hand playback to another device (§7) |
| `favorite` | `id`, `favorite` | star/unstar (passthrough to receiver→Navidrome) |
| `rating` | `id`, `value` | 0–5 |
| `renameSavedQueue` | `id`, `name` | rename a saved-queue history record (§8.3) |
| `deleteSavedQueue` | `id` | delete a saved-queue history record (§8.3) |
| `deleteSavedQueues` | `ids[]` | delete several records in one act — one broadcast (§8.3) |
| `syncSavedQueues` | `queues[]`, `deleted[]?` | push a client's local/offline history **and its offline deletions** up (§8.3) |
| `saveMix` | `id?`, `name`, `kind`, `seedId?`, `seedName?`, `moodCharacter?`, `character?`, `count?`, `coverArtId?` | create (no `id`) or update one "Mixed for You" recipe (§17) |
| `renameMix` | `id`, `name` | rename a recipe (§17) |
| `deleteMix` | `id` | delete a recipe (§17) |
| `touchMix` | `id` | record that a recipe was just played — bumps `lastPlayedAt` only (§17) |

`setQueue` additionally accepts optional `savedQueueId`, `sourceKind`
(`album|playlist|radio|moodFlow|journey|manual`), `sourceName`, `coverImageUrl`, `serverId`
— see §8.3. With `"station"` in `welcome.features` it also takes `stationId`, which binds the new
queue to a station (§18.2); a `setQueue` without one unbinds it.

If there is **no active device** when a controller sends a playback action, the
hub applies it to the session and, for `play`/`setQueue`, auto-promotes the
**sending device** to active (it then receives a `do:load`).

**`cid` — asking for an answer.** Any act may carry `"cid"`: a string of at most 64
characters, minted by the client, unique on its connection. The hub then answers
that act with exactly one `ack` (§5.4), sent to the sender only:

```jsonc
{ "t":"act", "action":"seek", "positionMs":91000, "cid":"a42" }
{ "t":"ack", "cid":"a42", "ok":true, "rev":118 }
```

An act without `cid` is handled as it always was and gets no `ack`. The field is
never called `id`: eight actions use `id` for a track, a saved queue or a mix. A
longer `cid` is cut to 64 characters in the ack; one that is not a string is not a
`cid`. Needs `"actAck"` in `welcome.features` (§3.1).

The hub reads an act's fields before it changes anything, with or without a `cid`:
an act it cannot read (`tracks` that is not a list of objects, a missing or
non-numeric `index`, `positionMs`, `from`, `to`, `level`, a `target` that is not a
string, `minutes` that is not an integer 0–1440) changes nothing.

**`volume` with a `target` — a device that is not playing.** So that a speaker can
be turned down *before* music is sent to it. Needs `"volumeTarget"` in
`welcome.features` (§3.1).

```jsonc
{ "t":"act", "action":"volume", "level":35, "target":"<deviceId>", "cid":"a44" }
```

- `target` absent, `null` or naming the active device: the active device, exactly
  as without the field. It needs no cap.
- `target` naming another device: the hub records the level on that device's row,
  sends **that device** `do:setVolume` and broadcasts `devices`. The active device
  hears nothing and the session is untouched, so it works with nothing playing at
  all (no `no_active_device`).
- Refused, with nothing recorded and nothing sent: `target_offline` (no such device,
  or it has no socket), `target_unreachable` (a bridge says the hardware is gone,
  §3.2), `not_supported` (the device did not advertise `"idleVolume"`). In the `ack`
  when the act carried a `cid`, else an `error` frame to the sender alone (§5.4).
- A receiver takes the cap `"idleVolume"` only if it applies `do:setVolume` whenever
  it arrives. It must not take that directive for the start of hub-driven playback,
  and it reports the level it ended up at (`deviceState.volume`, §5.3), so the row
  says what the device set and not what it was asked.
- A client offers the control on the row of a device that is online, not
  `reachable:false`, has the cap, and is neither the playing device nor itself. It
  commits on release; a refusal leaves the row at its old level.

**`sleepTimer` — one timer for the session, held by the hub.** Set on any device,
shown on all, and it runs out whether or not the device that set it is still awake.
Needs `"sleepTimer"` in `welcome.features` (§3.1).

```jsonc
{ "t":"act", "action":"sleepTimer", "minutes":30, "cid":"a45" }      // 0 = off
```

- `minutes` 1–1440 sets the timer and replaces a running one. 0 clears it, and
  changes nothing when none is set. Anything else (a string, a fraction, out of
  range, missing) is `bad_request`.
- Setting and clearing bump `rev` and broadcast `session`, whose `sleepTimer` field
  carries it (§4.2). Nothing is broadcast while it counts down.
- When it runs out the hub does what a `pause` act does: `do:pause` to the active
  device, and **one** `session` frame that says both "not playing" and
  `sleepTimer: null`. With nothing playing it sends no directive, only that frame.
- That pause is held by a transfer like any other pause (§7.3), so it is never sent
  to the device being abandoned and never undone by the commit.
- Only the act and its own end clear it. It survives a pause, a queue change, a
  `clear`, a transfer, and the device that set it leaving.
- It survives a hub restart: the state file holds its wall-clock end. If that has
  passed when the hub comes back, the timer is dropped and pauses nothing.
- Timed only. Modes that act at a track boundary (end of this song, end of the
  album, a song count) stay local to the playing device.
- A client on a hub with the feature sends the act for its timed option, arms no
  local timer, and shows the session's timer on every device; cancel is
  `minutes: 0`.
- The playing device guards it. While it is the active device and the session has a
  timer, it pauses itself 5 s after the timer's end if it is still playing and no
  frame has cleared or replaced the timer. That is what stops the music when the
  link to the hub has dropped.

### 5.2 Hub → active receiver: **directives** (`t:"do"`, field `cmd`)

| `cmd` | Fields | Receiver action |
|-------|--------|-----------------|
| `load` | `tracks[]`, `index`, `positionMs`, `play` | build queue, resolve streams from Navidrome, seek, (play/pause). **The transfer/setQueue primitive.** |
| `play` / `pause` | — | transport |
| `seek` | `positionMs` | seek |
| `jump` | `index` | play queue item `index` from 0 |
| `queueChanged` | `tracks[]`, `index` | reconcile queue edits **without restarting the current track** if its id is unchanged |
| `clear` | — | empty the queue and stop. Distinct from `queueChanged` because that command carries a track list, and receivers can't tell an empty one from "nothing to apply" |
| `setVolume` | `level` | set local volume. Also sent to a device that is **not** active, if it advertised `idleVolume` (§5.1); never the start of playback |
| `setRepeat` / `setShuffle` | `mode` / `on`, `order?` | apply mode |
| `release` | — | send one final `report` then stop audio and drop active role (used during transfer / shutdown) |

**`seq` — the directives that change what a report says** (to a receiver advertising
`cmdEcho` only). `load`, `play`, `pause`, `seek`, `jump`, `queueChanged` and `clear`
carry a number:

```jsonc
{ "t":"do", "cmd":"pause", "seq":57 }
```

`seq` is an integer from one counter in the hub process, starting at 1, so on a
connection a later stamped directive always has the larger number. It means nothing
across connections: both sides forget it at `welcome`, and nothing is persisted.
`setVolume`, `setRepeat`, `setShuffle`, `favorite`, `rating` and `release` never carry
one, and a receiver without the cap is never sent one.

### 5.3 Receiver → Hub: **reports** (`t:"report"`)

```jsonc
{ "t":"report", "positionMs":33000, "index":6, "isPlaying":true,
  "ended":false }   // ended:true when the whole queue finished
```

- Sent **once per second while playing**, and **immediately** on any state change
  (play/pause, track change via local auto-advance, seek completion).
- The hub updates `session.positionMs/index/isPlaying` from this and rebroadcasts
  (throttled; position-only updates need not bump `rev`). The throttle
  (`PROGRESS_THROTTLE`, 1 s) is for a playing receiver's 1 Hz stream: a report
  received while the session is **not** playing is fanned out as `progress`
  unthrottled, so the one report a receiver sends at a pause reaches controllers
  with the position it actually stopped at.

**`moveCause` — how the device arrived at this index** (B-316). A device may say why it is at
the index it reports: `"user"` (its user moved it: next, previous, a row tapped, a media-session
or notification control, a headset button), `"end"` (the track ended, or the decoder said so, and
the player moved on by itself) or `"error"` (the player could not play the track and moved on by
itself). It is **sticky per index**: the device sends it on every report at that index until the
index changes, and leaves it out when it cannot tell. The hub reads it only on a report that moves
the session's index, so a repeat is harmless and a moving report dropped whole (`applied < need`,
below) loses nothing. A move the hub ordered (`do:load`, `do:jump`) is not the device's to explain:
leave it out, or send `"user"` if the device cannot tell. Any other value reads as absent. Only
station judging (§18.3) reads it. A hub that predates it ignores it, so it needs no feature flag and
either side can deploy first.

**`applied` — the command echo** (receivers advertising `cmdEcho`):

```jsonc
{ "t":"report", "index":6, "positionMs":33000, "isPlaying":false, "applied":57 }
```

`applied: N` asserts: every stamped directive (§5.2) up to N has been carried out or
given up on, **and the fields of this report were read from the player after that**.
Absent means 0. A receiver that takes the cap MUST:

1. Move `applied` forward only, only for directives received on the current
   connection, and for every one of them on every exit: carried out, refused, failed
   or superseded. Set it to 0 on reading `welcome`.
2. Move it only once the directive's effect is in the player's state. Arrival is not
   enough.
3. Send any report that leaves before that with the previous number.
4. When it moves, send a report at once, read from the player at that moment and not
   from values cached by change events, whether or not it believes it is the active
   device (the hub decides that). Two exceptions: none after `do:release`, whose
   final report (which carries `applied`) and `released` are read from the player the
   same way; and none after a **transfer's** load (one with a `transferId`) that it
   answered `loaded{ok:false}`, because the hub rolls that back. Any other load that
   fails is echoed, and the receiver pauses first, so the echo says "not playing".
5. Give up after a short deadline of its own (well under the hub's 12 s, below) on a
   directive whose effect it cannot observe, and move `applied` anyway. From then on
   its reports are simply the truth.

What the hub does with it. Per device, *need* is the `seq` of the last stamped
directive sent to it since its `welcome`; for a transfer target (§7) it is raised to
the load's number the moment the target is made active, before the load is written.

- `applied < need`: the report is **dropped whole**. Duty 4 guarantees a fresh one.
- `applied >= need`: `index` and `isPlaying` are believed at once, with no clock.
- Backstop: a receiver that leaves a directive unconfirmed for 12 s is logged
  (device, `seq`) and judged by the clock rule below until `applied` reaches *need*.
  The 12 s run from the **oldest** unconfirmed directive; later ones do not restart
  them. A guard against a receiver that breaks its contract, not the mechanism.

A device without the cap is judged by the clock, as it always was: for 2 s after a
play/pause intent a report that contradicts it is ignored for `isPlaying`, and for 2 s
after a skip or jump to **another** index a report still naming the index just left
is ignored for `index`.

Three rules hold for every device, with or without the cap:

- For 2 s after a seek, skip or jump, a `positionMs` within 1.5 s of the position
  just left (and not of the new one) is ignored. The echo cannot see this one: a
  position *poll* inside the receiver can straddle the seek.
- A report never turns the session to playing while the session's queue is empty.
- A device that answered a transfer's load with `loaded{ok:false}` is not believed
  from that frame until the hub has rolled the slot back (§7.1).

The hub's `/health` JSON counts both outcomes: `staleReports` (reports dropped for
`applied < need`) and `echoBackstops` (times the 12 s ran out).

**`t:"loaded"` — transfer acknowledgement** (receivers advertising `loadAck` only):

```jsonc
{ "t":"loaded", "transferId":"t7", "ok":false, "error":"no route to host" }
```

Answers a `do:load` that arrived as part of a transfer (§7). `ok:true` means audio
is actually running (or paused at the requested spot, if `play:false`) — the receiver
must have *observed* that, not merely called its player's API; `ok:false` means it
could not start. Silence for the directive's `timeoutMs` (10 s) counts as failure.
`transferId` echoes `do:load` and is required from receivers advertising
`transferAckV2`. See §7.1-7.2.

**`t:"deviceState"` — what a device says about itself.** Every key is optional and
each stands on its own:

```jsonc
{ "t":"deviceState", "volume":35 }                                        // any device
{ "t":"deviceState", "reachable":true, "appRunning":true, "volume":35 }   // a bridge
```

`volume` (integer 0–100) is the device's own level, accepted from **every** device,
receiver or not. The hub stores it as the row's `volume` (§3.2) and broadcasts
`devices` only when the level changed. It is a report, not a request: the hub never
answers it with a `do:setVolume`. A value out of range is clamped, and one that is
not a number changes nothing.

- A device reports its level once after `welcome` and then on every change, at most
  4 times a second, the last value always sent. The hub does not throttle it.
- A device that applies a `do:setVolume` sees its own level change and reports that
  too. That is wanted: the row then says what the device set, not what it was asked.

`reachable` / `appRunning` are a bridge's verdict on its hardware, sent on change
and at least every 30 s. Only meaningful from a device with `bridgedBy` set: an
ordinary client *is* its own hardware, so its socket already proves reachability.
`reachable:false` while that device holds the session makes the hub pause and
relinquish the active slot — nothing else can notice, because the bridge's own
socket stays perfectly healthy. See §3.2 and §12.2.

### 5.4 Hub → all: **broadcasts**

| `t` | Payload | When |
|-----|---------|------|
| `session` | `<Session>` | any intent change (new queue, index, repeat…), and the sleep timer being set, cleared or running out |
| `progress` | `{ positionMs, index, isPlaying }` | throttled live position from active receiver |
| `devices` | `[<DeviceInfo>...]` | device joins/leaves/goes active, or a row changed (reachability, volume) |
| `savedQueues` | `{ queues:[<SavedQueue>...] }` | saved-queue history changed (§8.3); also in `welcome` |
| `mixes` | `{ mixes:[<Mix>...] }` | "Mixed for You" recipes changed (§17); also in `welcome` |
| `library` | `{ event, releaseMbid?, rgid?, artist?, album?, ndArtistId?, ndAlbumIds?, row? }` | lb-bot placed an album (`albumPlaced`), Navidrome indexed it (`albumIndexed`), or an artist's discography scan ended (`artistScanned`), or the wishlist changed (`wishlistChanged`, nothing else in it: re-read the wishlist only) (§15.1). Empty fields are omitted, so an `artistScanned` frame has no `releaseMbid` |
| `fill` | **admin users' sockets only** (Worbus P2; a legacy-token socket is the primary user's). `{ kind, key, ... }` — for `kind: "album"` the `album/status` view minus `files[]`, keyed by `rgid`; for `kind: "gap"` a gap summary keyed by review-group id; for `kind: "wishlist"` a landing keyed by `rgid` | lb-bot's ledger moved (state or throttled progress) (§15.1). Touches nothing in the library, so clients update one ledger row and refetch nothing |
| `index` | `{ seq, epoch, progress? }` | lb-bot's library-index head moved, or its first-run build's `progress` did (§15.3, §15.7). Carries no rows: clients pull `/lb/index/changes` from their own cursor. Not a library event either — nothing is refetched |
| `station` | `{ stationId, seq, rev, character, exhausted, stopped, name, origin }` | a station's cursor, steering, character or exhaustion changed (§18.2). Only with `"station"` in `welcome.features` |
| `user` | `{ user: {name, admin, primary} }` | that user's flags changed in Navidrome (§3.3). Only to that user's sockets |
| `lb` | `{ available, routes, webUrl, downloads?, identity? }` — the same object as `welcome.lb` | the object **changed**: the hub's verdict on lb-bot's availability, or lb-bot's downloads mode (§15.3, §15.7). Clients apply it exactly like `welcome.lb` |
| `error` | `{ code, message }` | auth, bad target, etc. Codes: `bad_action`, `target_offline`, `target_unreachable` (§3.2), `not_a_receiver`, `not_supported` (§5.1), `load_failed` (§7.1), `no_active_device`, `unknown_saved_queue` (§8.3), `unknown_mix` / `bad_mix` (§17). All but `auth` and `load_failed` answer an act, and are sent only when that act carried no `cid`: with one, the code is in its `ack` (below) |

Controllers render `session` + `progress`; receivers ignore `progress` for their
own id.

**Who hears what (Worbus P2).** `session`, `progress`, `devices`, `savedQueues`,
`mixes`, `station` and a transfer's `error`s go only to the sockets of the user
whose space they belong to; a `transfer` can only target a device in the sender's
own space. `library`, `index` and `lb` are library facts and go to every user;
`fill` goes to admins only.

**`t:"ack"` — the answer to an act that carried a `cid`** (to its sender only):

```jsonc
{ "t":"ack", "cid":"a43", "ok":false, "rev":118,
  "code":"target_offline", "message":"target device is not connected" }
```

- **Order.** The ack is written to the sender's socket **after** every `session`,
  `devices`, `savedQueues` and `mixes` frame the act caused. When it arrives, the
  sender's mirror already holds the hub's answer. Acks of different acts are not
  ordered among themselves (a transfer's can follow a later act's).
- `ok:true`: the hub applied the act and will not undo it. It says nothing about the
  receiver; whether the device carried the directive out is what `report` says.
- `ok:false`: **the act changed nothing**, and `code` (with a `message`) says why.
- `rev`: the `rev` of the newest session this socket had been sent, in `welcome` or
  a `session` frame, when the ack was written. The act's effect is in it.
- With a `cid`, a failure is in the ack **only**: no `error` frame is sent to
  anyone. Without one, the `error` frames go where they always went (a refused
  **transfer**'s `target_offline` and `target_unreachable` to every client, its
  `not_a_receiver` to the target, the rest to the sender, a refused `volume`
  included).
- Every act with a `cid` is acked, also one the hub cannot read or that fails
  inside the hub: `ok:false`, `code:"bad_request"`.
- A `transfer` is acked when the handoff is committed (the `session` naming the new
  device is out and its `do:load` written) or refused, not when the target has
  loaded. A load that then fails is still the broadcast `error{code:"load_failed"}`.

| `code` | `ok` | Meaning |
|--------|------|---------|
| — | `true` | applied |
| `no_active_device` | `true` | applied to the session, but no device is active to hear it (`pause`, `playpause`, `next`, `previous`, `jump`, `seek`) |
| `no_active_device` | `false` | `volume`: there is no device whose volume to set |
| `bad_request` | `false` | a field is missing or of the wrong type |
| `bad_action` | `false` | unknown `action` |
| `target_offline`, `target_unreachable`, `not_a_receiver` | `false` | a `transfer` was refused (§7) |
| `target_offline`, `target_unreachable`, `not_supported` | `false` | a `volume` with a `target` was refused (§5.1) |
| `unknown_saved_queue`, `unknown_mix`, `bad_mix` | `false` | §8.3, §17 |

---

## 6. State ownership summary

```
 user taps "next" on phone
        │  t:act action:next
        ▼
      [HUB]  index←index+1 (respecting repeat/shuffle), rev++
        │  t:do cmd:jump index:7        ──────────────►  [ACTIVE RECEIVER = Desk-PC]
        │                                                 loads/seeks, starts track 7
        │  t:session (rev 43) ──► all controllers          │ t:report index:7 positionMs:0
        ◄───────────────────────────────────────────────── ┘
      [HUB] mirrors report → t:progress → all controllers
```

The receiver is authoritative for *what is actually happening*; the hub is
authoritative for *what should happen*. They converge via `do`/`report`.

---

## 7. Transfer-with-resume flow (the Spotify handoff)

Goal: move playback from device A to device B and continue from the exact spot.

```
Controller → Hub : { t:act, action:transfer, target:"<B>", play:true }

1. Hub → A : { t:do, cmd:release }
   A pauses, emits a FINAL { t:report, positionMs:P, index:I, isPlaying:false },
   stops audio, drops active role, then { t:"released" }.
   (Hub uses the final report's P/I; if A is offline/unresponsive it falls back
    to the last known session.positionMs/index — so transfer works even from a
    dead device.)

2. Hub : activeDeviceId ← B ; session.positionMs ← P ; session.index ← I ; rev++

3. Hub → B : { t:do, cmd:load, tracks:<session.queue>, index:I, positionMs:P, play:true }
   B resolves stream URLs from Navidrome by id, builds its queue, SEEKS to P,
   and plays.

4. Hub → all : { t:session } (activeDeviceId=B) ; { t:devices } (isActive flags)
   B begins { t:report } at 1 Hz.
```

Because the queue is just track ids and B is already a full Subsonic client,
B reconstructs identical audio and resumes seamlessly — no media proxied through
the hub.

**Edge cases**
- *Transfer from an offline device:* step 1 times out (≈1.5 s) → hub uses last
  known position. Still resumes correctly within ~1 s of granularity.
- *Target offline:* hub replies `error{code:"target_offline"}`, no state change.
- *Target unreachable:* its bridge is connected but the hardware is not answering
  (§3.2) → `error{code:"target_unreachable"}`, no state change. This is the check
  that stops "cast to the TV in the other house" from silently committing.
- *Target is already the active device:* **no-op**. The hub does NOT re-issue
  `do:load` — `session.positionMs` trails the live position by up to a report
  interval, so reloading would visibly rewind playback. If `play` differs from the
  current state the hub sends only `do:play`/`do:pause`.
- *Target lacks the `receiver` cap:* rejected with `error{code:"not_a_receiver"}`.
- *Late `released`:* only honoured from the current active device or one with a
  handoff in flight; a straggler from a device that handed off earlier is dropped
  (it would otherwise rewind the session to that device's stale position).
- *Taking over an orphaned session:* when no device is active, an `act:play` promotes
  the sender **and hands it `do:load {tracks, index, positionMs, play:true}`** — not a
  bare `do:play`. The new device knows nothing of the session, so a bare play would
  resume its own stale local queue instead of where the dead device left off.
- *Active receiver disappears mid-playback:* hub marks it offline, sets
  `isPlaying:false`, **clears `activeDeviceId` to null**, and retains
  queue/index/position. With no live receiver, any still-open client auto-adopts the
  last-known queue locally (paused) and can resume by pressing play (which claims the
  active slot); an explicit transfer still works too. A device that was genuinely still
  playing re-claims active via its normal reporter on reconnect.
- *Active receiver reconnects while its old socket is still open* (Wi-Fi to mobile:
  the old socket is dead but not yet timed out): it keeps the active slot and the
  session is not paused. `welcome` is immediate (§3.1), the command echo starts from
  0 on both sides, and nothing sent on the old socket counts any more.

### 7.1 Confirming the handoff (`loaded`)

Step 2 commits `activeDeviceId` **before** step 3's `do:load` on purpose: the target
must know it is active before its load side effects fire, or it misroutes them. The
cost is that a load which then fails is invisible — every client shows a playing bar
over a silent device until a human presses something. A Chromecast makes that
failure both likely (the speaker is off, asleep, or on another network) and slow
(connect + LAUNCH + first-byte timeouts stack to ~20 s).

So a receiver advertising `caps:["loadAck"]` must answer every transfer `do:load`:

```
3.  Hub → B : { t:do, cmd:load, ... }
3a. B   → Hub: { t:loaded, ok:true }            // audio is actually running
    …or  { t:loaded, ok:false, error:"…" }      // could not start
```

If the answer is `ok:false`, or none arrives within **10 s**, the hub **rolls the
active slot back** to the previous device — or to `null` if that device is gone,
which is the orphaned-session signal every client already knows how to read — sets
`isPlaying:false`, and broadcasts `error{code:"load_failed"}`.

Two deliberate limits:
- The rollback is skipped if a newer transfer or takeover already moved the active
  slot. That later decision wins; this ack is stale by then.
- A receiver that does **not** advertise `loadAck` is never held to the timeout, so
  an older client's transfers are unaffected.

The wait runs off the issuing socket's read loop, as does the `release` handshake in
step 1 — the common case is the active receiver transferring away from *itself*, and
awaiting inside its own read loop means the hub cannot read the very `released`
frame it is waiting for.

### 7.2 Correlating the handoff (`transferId`, `timeoutMs`)

§7.1 correlates a reply to a **device**. That is not enough, because a transfer is a
two-phase transaction and a device outlives any one attempt at it. Three failures
follow from device-only correlation, all ending with the hub holding a state no
speaker agrees with:

- A `loaded` delayed past its own 10 s deadline satisfies the **next** transfer to
  the same device. The hub calls that load good on the strength of an answer to a
  question it stopped asking.
- **ABA.** Transfer A → X times out; B moves to Y; C moves back to X. A's expired
  rollback sees "X is active" — true again, for an unrelated reason — and undoes C.
- A duplicate `released` from an earlier handoff completes the release future armed
  for the current one, ending phase 1 early *and* rewinding the session to where that
  device stood two transfers ago.

So every handoff gets an opaque hub-minted `transferId`, carried on all four frames:

```
1.  Hub → A : { t:do, cmd:release, transferId:"t7" }
1a. A   → Hub: { t:released, transferId:"t7", index:I, positionMs:P }
3.  Hub → B : { t:do, cmd:load, transferId:"t7", timeoutMs:10000, tracks:[…], … }
3a. B   → Hub: { t:loaded, transferId:"t7", ok:true }
```

A receiver advertising `caps:["transferAckV2"]` **must** echo the id it was given;
an ack whose id does not match the phase currently pending is discarded, and the
phase runs its own course (timeout, rollback) as if nothing had arrived. A receiver
without the cap is correlated by device exactly as in §7.1 — it was never told to
echo anything, and holding it to a rule it cannot know about would fail every
transfer it wins.

Two further hub-side rules make the id sufficient rather than merely present:

- **The active slot carries a generation.** Every assignment to `activeDeviceId`
  bumps it, so a rollback can require *the exact assignment it made* to still stand,
  not just the same id. This is what actually kills ABA — and the reconnect case
  underneath it, where a dropped device takes its own orphaned session back (§7,
  "Active receiver disappears") and an id-only check would let an abandoned load's
  deadline tear that down.
- **A superseded wait is cancelled, not left running.** Arming a new load future for
  a device cancels the previous one, so two waiters never race to roll the same slot
  back.

**`timeoutMs`** is the receiver's share of the same deadline, measured from dispatch.
The hub owns `LOAD_TIMEOUT`; without being told it, a receiver picks its own — Navic's
Cast bridge allowed 25 s per connect attempt, and made two — and a load that lands
after the rollback is audio on a speaker no client believes is active. A receiver must
answer inside the budget, reserving enough of it to send the ack, and must guarantee
that an attempt abandoned on expiry cannot still start playback afterwards.

Delivery of `do:release` and `do:load` is checked rather than assumed. A send that
fails immediately ends its phase immediately, instead of the hub sitting the full
timeout waiting for an answer to a frame that never left the process.

### 7.3 Acts that arrive during a transfer are held

A pause, seek, skip or queue edit that arrived while the hub waited for the old
device's `released` (step 1, up to 1.5 s) used to be applied at once, sent to the
device being abandoned, and overwritten when the handoff committed: accepted, then
undone.

So from the arrival of a `transfer` act until its `do:load` has been written, every
act that changes the session is **held**, with or without a `cid`: `setQueue`,
`enqueue`, `clear`, `remove`, `move`, `play`, `pause`, `playpause`, `next`,
`previous`, `jump`, `seek`, `repeat`, `shuffle`, and a further `transfer`. Then:

- `play`, `pause`, `playpause` and `seek` that arrived **ahead of any other held
  act** are folded into the handoff: once the old device has released, the hub
  applies them to the play state and the position that step 3's load carries. The
  new device loads paused, or at the sought position. They get no directive of
  their own, and nothing is sent to the old device.
- Everything else runs after the load has been written, in arrival order, as
  ordinary acts on the new device. That includes a `seek` or `pause` that arrived
  behind a skip, a queue change or another transfer: there it refers to what that
  act produces, so it is not folded.
- Acks follow: a folded act's after the `session` frame of the commit, the others'
  as usual (§5.4).
- A refused transfer, and one to the device that is already active, release what
  queued behind them at once, in order.
- An act whose sender's connection ended while it was held is dropped.

`volume`, `sleepTimer`, `favorite`, `rating` and the saved-queue and mix acts are
not held. The pause of a sleep timer that runs out during a transfer **is**: it is a
`pause` act like a controller's, folded into the handoff or run behind it, and while
a transfer is under way it is queued even if nothing is playing at that instant,
because a held `play`, or the transfer's own `play:true`, may be about to start it.
No socket is ever blocked by a hold: a device can send `transfer`, further acts and the
`released` the transfer is waiting for on the same connection.

---

## 8. Mapping onto existing client code

### 8.1 Worbus for desktop (a fork of Feishin; Electron, upstream branch `feishin-development`)

Feishin **already** runs a WS *server* for its web-remote
(`src/main/features/core/remote/index.ts`, port 4333) with auth + heartbeat and a
transport event set. We do **not** reuse that server (it's a per-instance remote,
single-song, no queue). Instead add a small **hub *client*** in the main process
that speaks this protocol and bridges to the renderer over the existing IPC.

| Protocol directive | Existing Feishin hook |
|--------------------|------------------------|
| `do:load` (queue+index+pos) | `player.store.ts` → **`setQueue(songs, index, position)`** — already takes all three |
| `do:play`/`pause`/`jump`/`seek` | existing IPC `renderer-player-play` / `-pause` / `-next`/`-previous`, `request-position` |
| `do:setVolume` | `request-volume` IPC / `setVolume` |
| `do:setRepeat`/`setShuffle` | `setRepeat` / `setShuffle`, `renderer-player-toggle-*` |
| `report` (progress) | renderer already pushes song/state via `update-remote-song.tsx` (`window.api.remote.updateSong`) + `update-position`; extend to also push **queue+index** |
| `favorite`/`rating` | existing `request-favorite` / `request-rating` IPC |

New work: (a) a `hub-client.ts` in `src/main/features/core/` (WS out to hub,
backoff, hello/welcome); (b) extend the renderer→main bridge to publish the whole
queue + index (today it publishes only the current song); (c) handle `do:load`
by calling `setQueue`. ~Most of the protocol's transport half already exists.

### 8.2 Worbus for Android (a fork of Navic; Kotlin Multiplatform, `composeApp`)

Kotlin sources live under `composeApp/src/commonMain/kotlin/app/worbus/` (the package was
`paige.navic` before Worbus 0.5; upstream Navic keeps that name, so older notes and the
upstream branch `Navic-master` use it).

No remote layer yet, but the seams are clean and Ktor (WebSocket client) +
media3 are already dependencies.

| Protocol directive | Existing Navic API (`MediaPlayerViewModel`) |
|--------------------|----------------------------------------------|
| `do:load` (queue+index+pos) | **`syncPlayerWithState(PlayerUiState)`** — same path `restoreState()` uses: build a `PlayerUiState{queue, index, positionMs, isPaused}` and apply |
| `do:play`/`pause` | `resume()` / `pause()` |
| `do:jump` | `playAt(index)` |
| `do:seek` | `seek(normalized)` — **convert `positionMs / track.durationMs`** |
| `do:next`/`previous` | `next()` / `previous()` |
| `do:setRepeat`/`setShuffle` | `toggleRepeat()` / `toggleShuffle()` |
| queue edits | `addToQueue`, `removeFromQueue`, `moveQueueItem`, `clearQueue` |
| `report` (progress) | collect `uiState: StateFlow<PlayerUiState>` and emit on change + 1 Hz tick |

New work: a `HubClient` in `commonMain` (Ktor `WebSocketSession`, hello/welcome,
backoff), wired to `MediaPlayerViewModel`; persist `deviceId` next to the existing
`PlayerStateRepository` DataStore. Android needs the playback **foreground
service** to stay alive as a receiver (media3 already implies one).

> **`PlayerUiState` is `@Serializable`** — so the on-wire Track/queue shape can be
> derived from it, minimizing translation on the Navic side.

### 8.3 Saved-queue history (Continue Listening) — hub-owned, shared

The hub owns a **rolling saved-queue history** (Symfonium-style "Continue Listening"),
so every client shows the *same* list and the *same* current-vs-previous distinction.

- **Record shape** (`SavedQueue`): `{ id, serverId?, songs:[<Track>], songCount,
  currentIndex, positionMs, sourceKind, sourceName?, coverImageUrl?, name?, shuffle,
  repeat, createdAt, updatedAt }`. Capped at **20**, evict oldest by `updatedAt`,
  persisted in the hub state.
- **Identity on the session:** the live `Session` carries `savedQueueId` + `sourceKind` +
  `sourceName`. The record whose `id == session.savedQueueId` is the **current** queue
  (clients highlight it "Now Playing", first). A `setQueue` adopts the client's
  `savedQueueId` (or the hub mints one) and **upserts** a record from the live queue; a
  re-publish of the same id just refreshes it (no fork). `enqueue`/`remove`/`move` grow /
  edit that same record — this is what makes "the current queue updates dynamically".
- **Broadcast:** on any change the hub emits `savedQueues { queues:[...] }` (whole capped
  list); it's also embedded in `welcome`.
- **Offline reconciliation:** a client keeps its own local store as an offline cache. On
  (re)connect it sends `act:syncSavedQueues { queues, deleted? }` with its local rows and
  the ids it deleted while offline. **`deleted` is applied before `queues`** — a client that
  deleted a row offline still holds it in `queues` (it had no way to re-fetch), so merging
  first would re-add what it just removed. The hub then **union-merges by id (newest
  `updatedAt` wins)**, caps, and rebroadcasts, so queues captured while a client was offline
  are preserved and everyone converges, newest-first.
  The merge is **field-level and non-destructive**: a whitelisted set of fields is taken,
  and a client copy that lacks `name`/`sourceName`/`coverImageUrl` never blanks the hub's.
  The record backing the live session is reconciled **metadata-only** — its songs and cursor
  are never overwritten by an incoming copy, though a genuinely newer `name` is accepted (an
  offline rename of the queue you are listening to is otherwise unable to sync back). If the
  hub has *lost* the live record but still names it, the record is rebuilt from the live
  session, never from the client copy.
- **Limits.** Client-supplied records are coerced on the way in — they are persisted and
  rebroadcast, so a bad value would outlive the frame that carried it. `syncSavedQueues`
  accepts at most 20 records per frame (accepting more let one reconnecting device evict a
  history another device was looking at); each record is capped at 1000 tracks; each track is
  whitelisted to the §4.1 fields plus `imageUrl`, `streamUrl` and `mime` (the hub's
  `SQ_TRACK_FIELDS`), with `streamUrl` then dropped as below; and
  `currentIndex`/`positionMs`/`createdAt`/`updatedAt` are coerced to integers with
  `currentIndex` clamped into the track list.
- **History carries no credentialed `streamUrl` or cover-art URL.** An ordinary
  track's `streamUrl` and `imageUrl`, and a record's `coverImageUrl`, are Subsonic URLs with
  the publishing client's salted-token (or plain-password) credentials in their query, and
  history is persisted and broadcast to every device. So every track that enters a saved
  queue, from `setQueue`/`enqueue`/edits and from `syncSavedQueues` alike, **loses its
  `streamUrl` and `imageUrl`**, and a record's `coverImageUrl` is dropped the same way (by
  detecting Subsonic-style credential params — `u`/`t`/`s`/`p`/`apiKey` — in the query string,
  not by host, so a self-hosted Navidrome under any domain is caught and a public cover
  survives). The one exception is an `ext:` preview track (§16.2): both its `streamUrl` (a
  short-lived signed capability, not a credential, and the only way to play it) and its
  `imageUrl` (a public Cover Art Archive URL, not a Subsonic address, and the only source for
  its art) survive untouched. **Clients must rebuild an ordinary track's stream URL and cover
  art from its `id`** on restore (`getSongDetail`/their own stream-URL and cover-art
  builders), never expect either in a `SavedQueue.songs` entry or a record's `coverImageUrl`
  — both clients already do this unconditionally for every saved-queue card, own or peer's,
  since a peer's authed URL points at *its* server with *its* credentials and cannot be
  rendered here regardless. The live session queue is untouched: `do:load` is built from
  `s.queue`, which still carries each track's `streamUrl`/`imageUrl` for a cast bridge
  (§12.2). A state file written by an older hub is scrubbed in memory when it loads; the copy
  on disk keeps the old URLs until the hub's next state save rewrites it.
- **Deletions are tombstoned:** `deleteSavedQueue`/`deleteSavedQueues` remember the id
  (capped, persisted) **whether or not the hub currently holds the record** — a client can
  delete a row it captured offline before the hub ever merged it. A tombstoned id is then
  inert everywhere: a client that still holds the row can't resurrect it via
  `syncSavedQueues`, and a `setQueue` naming a tombstoned `savedQueueId` **mints a new id**
  rather than re-creating the record (the device that kept playing knows nothing of a delete
  made elsewhere). Deleting the *current* record also clears `session.savedQueueId`.
  Clients keep their own local tombstones for deletions made while disconnected and replay
  them in `syncSavedQueues.deleted` on the next connect.
- **Naming/art:** `sourceKind`, `sourceName` and `coverImageUrl` are set when the queue is
  born and are not clobbered by later re-publishes — but a **null is not an established
  value**: a later publish carrying a real value backfills it (clients often publish the
  queue before the collection metadata resolves). Nothing about a record's identity tracks
  playback, so a card's origin name never changes as the queue advances. **Its art does:
  a card shows the resume track** — `songs[currentIndex]`, rendered **by song id** with the
  client's own credentials (a peer's `coverImageUrl` carries that peer's server and auth),
  and its title is that track's unless the user named the queue. Every client derives both
  from the record's own cursor, so one shared record still looks the same everywhere;
  `coverImageUrl` is only a fallback. (Until 2026-09-30 the art was the **birth** track,
  which read as a thumbnail always a track behind the song playing.)
  Records are broadcast only when a queue is edited, and the hub touches the live record's
  cursor at most every `SQ_PROGRESS_THROTTLE` (5 s), so a client keeps **the live session's
  record** on the session's own `index` from `session`/`progress` frames, checked against
  the session queue by track id, and re-applies it after each `savedQueues` merge.
- **Identity is a session, not a track list.** A client mints a new `savedQueueId` only
  when the user starts playing something new (an album/playlist/radio/journey/Mood Flow
  play, a `Play.NOW`, or a restore — which reuses the restored record's id). Every edit to
  the queue being listened to — reorder, remove, play-next, autoplay top-up, shuffle —
  re-publishes the **same** id, so the record is refreshed rather than duplicated. Matching
  on queue membership instead forks a near-identical record on every edit.
- **Management:** `act:renameSavedQueue`/`deleteSavedQueue` mutate the shared history;
  `deleteSavedQueues { ids }` is the batched form used by "clear all" / "delete others" (one
  broadcast and one state write instead of one per row). `renameSavedQueue` for an id the hub
  doesn't hold answers `error { code: "unknown_saved_queue" }` — the client has already
  applied the rename locally, so silence would leave the two permanently disagreeing.
  "Save as Navidrome playlist" stays a **client-local** action (no hub involvement).
- **Lifecycle:** `act:clear` flushes the resume cursor, then detaches the session
  (`savedQueueId → null`) — the record stays in the history and remains resumable. A
  `setQueue` with an empty track list mints no record at all.

Client mapping: Feishin `store/saved-queues.store.ts` + `features/hub/hooks/use-hub.tsx`;
Navic `SavedQueueRepository`/`SavedQueueDao` + `HubManager`.

---

## 9. Optional: Navidrome interop (durable resume for *other* clients)

Independently of the hub, the hub MAY mirror session changes to Navidrome's
native `savePlayQueue` (queue ids + `current` + `position`). This is **not**
required for Worbus's own transfer (the hub already persists), but it lets
unmodified Subsonic clients (Symfonium, DSub) pick up "where you left off" via
`getPlayQueue`. Pull-only, not real-time — purely a courtesy bridge. Toggle:
`HUB_MIRROR_PLAYQUEUE=true`.

---

## 10. Security

- **Per-device credentials** (Worbus P2, §3.3): a device signs in with its
  Navidrome account and holds its own secret; the hub stores only its SHA-256.
  `HUB_TOKEN` stays required: it is the hub ↔ lb-bot service secret, and, while
  `HUB_ACCEPT_SHARED_TOKEN` is on, the legacy credential of the primary user.
- **What Navidrome credentials the hub holds or sees.** It runs as a Navidrome
  service account (`NAVIDROME_URL`, `HUB_ND_USER`, `HUB_ND_PASS`, all required):
  for the `savePlayQueue` mirror (§9, the primary user's session only), the Sonic
  Fingerprint it asks AudioMuse for (§14, the primary user's listening only), the
  stations' Navidrome lookups, and re-reading users' flags. At sign-in it sees a
  user's salt and token pair once, uses it for one `getUser`, and keeps nothing
  of it. Stream URLs in a session carry the receiving client's own Navidrome
  token, and stay inside that user's space.
- Never written to state, logged (beyond a length) or broadcast: a password, a
  salt, a Subsonic token, a device secret, the service account's JWT.
- If exposed beyond LAN, front with TLS (reverse proxy): secrets are bearer
  credentials and must not cross plaintext WAN.

---

## 11. Resolved decisions

1. **Hub port `4790`** — confirmed.
2. **Shuffle authority = hub** — confirmed. Hub computes `order` and sends it so
   every controller's "up next" agrees.
3. **Mirror to Navidrome `savePlayQueue` = ON** by default (`HUB_MIRROR_PLAYQUEUE=true`, §9).
4. **Hub language = Python** (`websockets`/asyncio) — matches the existing bot's
   runtime and Unraid `docker run` pattern; one stack to maintain. The hub is
   **independent of upstream Feishin/Navic releases** — it never tracks their
   versions, so it has no rebasing concern. Fork-maintenance only affects the
   *client* changes, which are kept as small, isolated modules (see §13) to make
   rebasing onto upstream `feishin-development` / `Navic-master` easy.
5. **iOS = out of scope for v1.** `HubClient` still lives in Navic `commonMain`,
   so iOS remains a near-free future add.
6. **`serverId`** retained in the payload (cheap, single-server-safe).

---

## 12. Device types & roles (output selection + Chromecast)

A device's `caps` and an optional `output` descriptor let the picker show
Spotify-style targets. Three receiver kinds:

| Kind | Plays where | Notes |
|------|-------------|-------|
| `local` | the device's own audio output | default for Feishin / Navic |
| `bridge-cast` | a Chromecast on the LAN, driven by a bridging client | implemented (§12.2); registers as `platform: "chromecast"` |

### 12.1 Local output device selection (per-receiver)

Output selection is a **receiver-local** concern, not session intent. Optional
protocol additions so it can also be driven remotely:

- Receiver advertises outputs in `hello`/`devices`:
  `"outputs":[{"id":"sink-3","name":"Speakers (Realtek)"}...], "activeOutput":"sink-3"`.
- Controller action `act{action:"setOutput", outputId}` → hub `do{cmd:"setOutput"}`.
- **Feishin:** maps to web-audio `HTMLMediaElement.setSinkId(outputId)` (or mpv
  `--audio-device`) — real per-output switching on Windows.
- **Navic/Android:** output routing is OS-controlled (speaker/BT/wired follow the
  system route); `outputs` may be a single "System" entry. Lower fidelity by
  platform design.

### 12.2 Chromecast (implemented — bridged virtual receiver)

The hub does **not** speak Google Cast, and needs no changes for this: a bridged
Chromecast is simply another client. A bridging client discovers Cast devices over
mDNS and opens **one hub WebSocket per speaker**, registering it as

```json
{"t":"hello","auth":{"deviceSecret":"<the bridging client's own secret>"},"device":{
  "id":"cast-<txt.id>","name":"<txt.fn>","platform":"chromecast","kind":"tv",
  "caps":["receiver","loadAck"],"bridgedBy":"<bridging client's device id>"}}
```

**Speakers are per user (Worbus P2).** The bridge authenticates with its own
client's device secret, and `bridgedBy` must be that client's bound device id
(§3.1); the speaker then registers in that user's space. So one bridge per speaker
becomes one per speaker **per user**, under the same wire id `cast-<id>`; if two
users cast to one speaker, the last LOAD wins, and the losing bridge notices the
foreign content in `RECEIVER_STATUS`/`MEDIA_STATUS` and reports the speaker
released. A legacy-token bridge registers in the primary user's space.

so it joins the ordinary device picker and transfer flow. Casting is therefore a
normal `transfer`, and transfer-with-resume (§7) works unmodified. Audio never
passes through the bridging client — the speaker fetches the track's `streamUrl`
directly, which is why every published track carries `streamUrl` + `mime`.

Neither client uses a Cast SDK; both speak castv2 (TLS to port 8009) directly.
**Feishin** uses `bonjour-service` + `castv2-client`; **Navic** uses `NsdManager`
+ its own castv2 implementation (`composeApp/src/androidMain/kotlin/app/worbus/domain/manager/cast/`).

**Reachability.** The bridge's hub socket lives in a client process on the LAN; the
speaker does not. So `online` on a `cast-<id>` row means *the bridge is up*, which is
a different and much weaker claim than *the speaker is up* — see §3.2. The bridge is
the only party that can tell the difference, and it must say so:

- Assert `deviceState {reachable, appRunning}` on change and at least every 30 s.
  Reachability is a cheap TCP connect to port **8009** with a short budget; do not
  LAUNCH the receiver app to find out, because launching seizes the speaker's audio
  output (a speaker playing over Bluetooth would go silent just from being probed).
- Do not report `reachable:false` on the first miss. A speaker genuinely powered off
  mid-session should carry a grace window (~90 s) plus a failed probe before the
  bridge gives up on it; a phantom receiver for 90 s is much cheaper than dropping a
  live one.
- Read the LAUNCH reply before acting on it. A `LAUNCH_ERROR` carries `reason` and
  no `status`, and a `RECEIVER_STATUS` routinely arrives *before* the receiver app
  is up, so a bridge that takes the first reply and looks for its appId reports a
  refusal and a merely-slow launch identically — and discards the device's own
  explanation while doing it. Wait for the status that carries the app, and put the
  reason in `loaded.error`.
- Answer `do:load` with `loaded` (§7.1). This is what turns "transferred to a TV that
  has been off for days" from a 20-second silent lie into an immediate, visible
  failure with the session handed back.
- Tear the bridge down once the speaker is gone for good — an unplugged Chromecast
  emits no mDNS goodbye, so a bridge that waits for one waits forever, and its
  healthy socket keeps advertising a dead speaker to every client on every network.

**Kind and volume.** The bridge says what the hardware is with `kind` (§3.1), read
from the `ca` capability bits of the Cast TXT record it already holds: bit 32 set is
a `group`, else bit 1 (video out) a `tv`, else bit 4 (audio out) a `speaker`, else no
`kind` at all. The name is the bare `fn`: the icon comes from `kind`, and the device
id does not change. Whenever it holds a connection to the receiver the bridge reports
the receiver's volume in `deviceState` (§5.3), from `RECEIVER_STATUS`:
`status.volume.level` (0..1) as 0–100, and `muted` as 0.

**Ownership.** Both clients can see the same speaker and would register the same
`cast-<id>`. The hub closes the older socket with **`4003 superseded`** (§3), so
without arbitration the two would kick each other off indefinitely. The rule:

1. Before registering, check the hub's `devices` for an **online** `cast-<id>`;
   if present, stand down.
2. Re-evaluate on every `devices` frame, so a bridging client quitting hands the
   speaker over.
3. Delay a random 0–3 s before claiming, then re-check — this settles a
   simultaneous start without any frames being exchanged.
4. On being closed with `4003`, **stay down for 5 minutes**. This is the circuit
   breaker; a client that reconnects immediately recreates the war.
5. A **reconnect is a claim**. Re-run steps 1-3 before *every* re-registration,
   not only the first — the hub evicts on any re-registration of the id, so a
   bridge that dials straight back in after an ordinary socket blip kicks off
   whoever took the speaker while it was away. Standing down for this reason
   carries no 5-minute penalty: nobody was evicted, so there is no war to break,
   and the bridge should be free to pick the speaker back up the moment the
   holder lets go.

**Adoption.** The bridge lives inside a client process, so restarting that client
kills it while the speaker keeps playing. On reconnect a bridge must re-join the
running receiver session rather than orphan it. It adopts when the hub still names
it active **or** when the session is orphaned (`activeDeviceId == null` and a
non-empty queue) — the latter is the common case, because the hub relinquishes the
active slot whenever the active device drops. Claiming an orphaned slot must be
earned: only if the receiver's current `contentId` matches a track in that
session's queue. The claim is an `act setQueue` carrying the session's own
`savedQueueId` — a `report` from a non-active device is discarded, and reusing the
id keeps the saved-queue history record from forking (§8.3).

---

## 13. Deliverables roadmap (after this spec is approved)

1. **Hub** container — Python (`websockets`/asyncio), session/registry/persistence,
   `savePlayQueue` mirror, Dockerfile + Unraid `docker run` snippet.
2. **Feishin** main-process `hub-client.ts` + renderer queue-publish + `do:load`,
   kept as an isolated module for easy upstream rebasing.
3. **Navic** `commonMain` `HubClient` + `MediaPlayerViewModel` wiring + device-id
   persistence + Android foreground-service keepalive.
4. Reference **controller test harness** (CLI) to exercise transfer/resume before
   touching UI.
5. **Device picker UI** in both clients (transfer button + local-output submenu).
6. Chromecast bridge (§12.2) — done in both clients, each speaking castv2 directly.

---

## 14. AudioMuse Tier-2 HTTP proxy (`/sonic/*`)

Not part of the WebSocket message catalog: these are plain HTTP requests served on
the **same port** (`4790`) by the same listener, so the clients can reach the
AudioMuse-AI core through the one component that is already authenticated and
remotely reachable.

Enabled when `AUDIOMUSE_URL` is set **and** `HUB_TOKEN` is non-empty (an empty
token would make it an open relay). Otherwise `/sonic/*` answers `503` — except
the probe, which answers `{"configured": false}`.

**Auth:** `Authorization: Bearer <deviceSecret>` (§3.3), or the legacy
`HUB_TOKEN` (the primary user, while `HUB_ACCEPT_SHARED_TOKEN` is on; compared
with `hmac.compare_digest`). Missing/wrong → `401`, no upstream call.

**Routes** (a whitelist — an unlisted path or method is `404` with no upstream
call, and unlisted parameters/body keys are dropped rather than relayed):

| Hub route | Upstream | Forwarded |
|---|---|---|
| `GET /sonic/fingerprint` | `POST /api/sonic_fingerprint/generate` (JSON body) | `n` |
| `POST /sonic/alchemy` | `POST /api/alchemy` | `items[] {op,id,type}`, `n`, `temperature`, `subtract_distance` |
| `POST /sonic/clap/search` | `POST /api/clap/search` | `query`, `limit` |
| `GET /sonic/clap/stats` | `GET /api/clap/stats` | — |
| `GET /sonic/score` | `GET /external/get_score` (retried at `/get_score` on a 404, for an older AudioMuse) | `id` |

The hub injects `Authorization: Bearer $AUDIOMUSE_TOKEN` and, on the fingerprint
route, `navidrome_user` / `navidrome_password` from `HUB_ND_USER` / `HUB_ND_PASS`.
It sends that call upstream as a **POST with a JSON body** `{"n", "navidrome_user",
"navidrome_password"}` (`n` an int), never with the account in a URL, where
AudioMuse's access log and any proxy's would keep it. That relies on AudioMuse reading
those fields from a POST body, read in AudioMuse **3.7.1**'s `app_sonic_fingerprint.py`
(methods GET and POST); an AudioMuse that reads only the GET query would not see the
account (not measured on any other version). The client route stays `GET /sonic/fingerprint?n=`.
An AudioMuse that refuses the POST (`405`, or a `400`/`415` whose body is not JSON) is answered

```json
503 {"code":"audiomuse_too_old","need":"3.7.1","error":"This Worbus Server's AudioMuse is too old for
the listening fingerprint: it needs AudioMuse 3.7.1 or later."}
```

never cached, logged once by the hub; the hub never retries it as a GET (that would put the account in a
URL). A client shows it as "AudioMuse needs updating" rather than as an empty fingerprint; Your mix reads
it as AudioMuse unavailable (§18.1). An `n` that is not 1-6 ASCII digits is the hub's own
`400 {"code":"bad_request"}`, with no AudioMuse call.
So the fingerprint is the **primary user's** listening: any other caller gets
`403 {"code":"primary_only"}` with no upstream call (Worbus P2), and so does the
station source Your mix (§18.1). Clients hide both, and the `fingerprint` kind of
mix, for a user who is not primary.
**Clients never send any of those** — a client-supplied `navidrome_password` is
dropped like any other unlisted parameter.

**Probe.** `GET /sonic/clap/stats` doubles as the Tier-2 liveness probe and always
returns `200`: the upstream stats body (`clap_enabled`, `song_count`, `loaded`)
plus the hub's own view, so both clients agree on Tier-2 state from one source.

```json
{ "clap_enabled": true, "song_count": 1234, "loaded": true,
  "configured": true, "upstreamReachable": true }
```

**Other statuses are passed through unchanged** (`503` cold index, `404`
unanalyzed track, `400` feature disabled), so the clients' existing fail-soft
branches work untouched. `502` = the hub could not reach AudioMuse.

**Limits.** At most 4 upstream calls in flight (a hung core must not stall the
1 Hz progress fan-out); 20 s timeout; successful `GET` responses and CLAP
searches are cached ~60 s and shared by all clients. `/sonic/alchemy` is **not**
cached — it is stochastic and Mood Flow re-asks with the same seeds.

---

## 15. lb-bot HTTP proxy (`/lb/*`)

The same mechanism as §14 — plain HTTP on port `4790`, whitelist, `HUB_TOKEN`
bearer, shared cache — pointed at lb-bot, which knows what is *missing* from the
library. Both proxies subclass one
`HttpProxy`; `process_request` tries each in turn and falls through to the
WebSocket handshake when neither claims the path.

One extra reason the proxy is mandatory here: lb-bot's API exposes delete-file,
trash and prefs routes, and the whitelist is what keeps `HUB_TOKEN` from unlocking
them. **Before Worbus P1 (2026-10-28) lb-bot had no authentication of any kind**;
from it on, lb-bot's web UI and API sit behind the Navidrome login, and the hub is
its trusted **service caller**: every upstream call, the hub's own probe included,
carries `Authorization: Bearer <HUB_TOKEN>`. That is the one shared secret: lb-bot
holds the same value as `LB_BOT_HUB_TOKEN` and already sends it on its pushes into
the hub (§15.1), and it treats the bearer as an admin caller. An older lb-bot
ignores the header. lb-bot's login is a second boundary, not a replacement: the
whitelist stays the only thing a device can reach through the hub, and since
Worbus project 2 lb-bot learns which user is calling (below). The bearer is never put in a URL or a log line. An lb-bot whose
`LB_BOT_HUB_TOKEN` is not the hub's `HUB_TOKEN` answers `401` on every route while
its open `/api/health` still reads it as available: the hub relays that `401` (lb-bot's
`{"code": "signin_required"}`, like its `403 {"code": "admin_only"}`) as it came, on the two
screen reads of §15.6 too, and names the setting to fix in its own log, at most every 10 minutes.

**Who is calling (Worbus P2).** Every proxied lb call carries, besides the bearer,
`X-Worbus-User: <Navidrome username>` (UTF-8 bytes), `X-Worbus-Admin: 1|0` and
`X-Worbus-Primary: 1|0`, always all three, for the caller the request's credential
names (§3.3; a legacy `HUB_TOKEN` client is the primary user). lb-bot trusts them
only with the service bearer and applies its own rights table: a non-admin gets
`403 {"code":"admin_only"}` from lb-bot, a non-primary user `403
{"code":"primary_only"}` on listening; the hub relays both as they come. lb-bot
advertises that it reads the headers with `"identity": 1` in `/api/health`; the
hub reads it in its probe and adds `"identity": true` to `welcome.lb` and the `lb`
frame. **While lb-bot has no `identity`** (an older lb-bot, which would treat every
caller as an admin), every lb call from anyone but the primary user answers `503
{"code":"lbbot_too_old","error":"This Worbus Server's lb-bot is too old for
signed-in users."}`, admins included, and the client renders lb-bot as
unavailable. The hub's cache and in-flight coalescing are keyed by the caller's
class `(admin, primary)` on every lb route, never by name, so an answer lb-bot
shapes by role (fills, Fresh's `artistPlays`, the wishlist's `addedBy`, Scan
now's limits) never crosses roles. **One answer is shaped by the name:**
`GET /lb/wishlist` (a non-admin's own asks, and on every row, an admin's too, the
caller's own `mine` and `askedAt`; §15 "Asks"), which the hub therefore neither
caches nor coalesces, for anyone.

**Identity is proved per answer, not per probe.** lb-bot (this round on) puts
`X-Worbus-Identity: 1` on **every** `/api` answer, refusals and errors included.
lb-bot can be swapped for an older one between two health reads, so the hub
does not trust the last read alone:
- **Reads.** A non-primary caller is served an lb-bot answer only when it carries
  the header. One without it (an older lb-bot answered, as an admin) is replaced
  by the `503 lbbot_too_old` above and is never cached. The hub then drops
  `identity` (an `lb` frame without it goes out), drops every cached lb answer of
  a non-primary class, and reads `/api/health` at once. A primary user's answer without the header is
  served, as from any older lb-bot, and has the same effect on `identity`.
- **Writes.** A non-primary caller's call on any lb route that is not a `GET` is
  forwarded only when lb-bot proved `identity` (an answer with the header, or a
  health read saying `identity: 1`) within the last **10 s**. Otherwise the hub
  reads `/api/health` first, and forwards only if it says `identity: 1`: else
  `503 lbbot_too_old` (or the hub's own `502 {"down": true}` when lb-bot did not
  answer), and the write never reaches lb-bot. (The per-answer proof alone would
  arrive after an older lb-bot had already run the write as an admin.)
- **Availability.** lb-bot seen going away (a failed health read, or the hub's
  own `502 {"down": true}`) drops `identity` too, so whatever comes back proves
  itself again; and whenever lb-bot becomes available without a health read (its
  push to `/lb/notify`, `/lb/fill` or `/lb/index`), the hub reads `/api/health`
  at once rather than at the next 60 s probe. Every change of `identity` while
  lb-bot answers drops every cached lb answer of a non-primary class; the primary
  user's and the hub's own are kept (lb-bot answers them as the primary user
  whatever its identity), and no read in flight is voided by it. A health read naming
  another lb-bot revision (`build`) than the last one, i.e. a deploy, drops every cached
  lb answer, the primary user's too, and voids the reads in flight.

Enabled when `LBBOT_URL` is set **and** `HUB_TOKEN` is non-empty. Otherwise
`/lb/*` answers `503` — except `/lb/status`, which answers `{"configured": false}`.

`/lb/status`, `welcome.lb` and the `lb` frame all carry **`webUrl`**: where a
*person* opens lb-bot's own web UI, so a client screen that has to hand the user
over to lb-bot's workspace (Fill gaps with nothing left to pick) can link straight
to it, e.g. `webUrl + "/#/gaps/" + groupId`. It is `LBBOT_WEB_URL` when set, else
`LBBOT_URL` (the same address on a LAN install) **unless `LBBOT_URL` is loopback**
(`localhost`, `127.0.0.0/8`, `::1`; Worbus P4), which is never offered; `""` then,
and while the proxy is disabled; never anything but an `http(s)` URL. In the Worbus
Server, where the hub reaches lb-bot at `http://127.0.0.1:8899`, `webUrl` is therefore
`""` unless `LBBOT_WEB_URL` is set, and **a client builds the link itself:** from the
host of its active address (§3.4), `http://<host>:8899`, but only while that address
is private (§3.4's test); otherwise there is no link, and a screen that would offer
one says to open lb-bot's page on the home network instead. It is only a link. Nothing is proxied
through it, and it grants nothing: an lb-bot from Worbus P1 on asks the person for
their Navidrome login there (an older one has no auth, so whoever can reach that
address can already use it). With the default, the link works only on the LAN;
set `LBBOT_WEB_URL` to a reachable hostname for away-from-home use. Clients
validate it again (http(s) only) and hide the link when it is empty. Added
2026-09-24; an older hub omits it and clients treat that as `""`.

| Hub route | Upstream | Forwarded | Cache |
|---|---|---|---|
| `GET /lb/status` | `GET /api/health` (on a 404, once more on `GET /api/summary`) | — | 60 s |
| `GET /lb/index/changes` | `GET /api/index/changes` | `since`, `epoch` | **never**, and never coalesced (sync pool, §15.3) |
| `GET /lb/index/keys` | `GET /api/index/keys` | — | **never**, and never coalesced (sync pool, §15.3) |
| `GET /lb/artist/discography` | same | `nd_id`, `mbid` | 60 s (cleared by `/lb/notify`, by `/lb/index` and by a 2xx `POST /lb/artist/discography`); an answer whose `scan.state` is `running` is **never** cached (§15.7) |
| `POST /lb/artist/discography` | same | `mbid`, `name`, `nd_id`, `external`; `{nd_id}` alone scans an artist with no MBID (§15.7) | — (may answer `task_id: ""` with `covered: true`, §15.4) |
| `POST /lb/artist/release` | same | `rgid`, `mbid`, `nd_id`, `name`, `external`, `title`, `artist`, `type`, `year` | — |
| `GET /lb/fresh-releases` | same | `days`, `limit` | 60 s |
| `GET /lb/album/releases` | same | `rgid` | 6 h |
| `GET /lb/album/tracklist` | same | `release_mbid`, `album_ids`, `group_id` | 6 h |
| `GET /lb/album/similar` | same | `artist_mbid`, `artist_name`, `rgid`, `limit` | 6 h |
| `GET /lb/artist/similar` | same | `mbid`, `name`, `limit`, `images` | 60 s |
| `GET /lb/artist/related` | same | `mbid`, `name`, `limit` | 60 s (cleared by `/lb/notify`) |
| `GET /lb/deezer/chart` | same | `limit`, `genre` | 6 h (cleared by `/lb/notify`) |
| `GET /lb/deezer/editorial` | same | `limit`, `genre` | 6 h (cleared by `/lb/notify`); a Deezer failure with no list is lb-bot's **502** `{error: "Deezer unavailable: …"}`, as for the chart, and the hub stores only 200s, so a failure is never cached |
| `GET /lb/deezer/genres` | same | — | 6 h (**not** cleared by `/lb/notify`) |
| `POST /lb/resolve-link` | same | body `url` | — |
| `GET /lb/wishlist` | same | — | **never, and never coalesced, for anyone** (every row carries the caller's own `mine`/`askedAt`; a non-admin's list holds their own asks) |
| `POST /lb/wishlist` | same | `rgid`, `artist`, `title`, `kind` (`album` default, or `gaps`) | — (a non-admin's add is an ask; `409 asks_limit`) |
| `POST /lb/wishlist/remove` | same | `rgid` | — (a non-admin withdraws their own ask; `403 not_yours`) |
| `POST /lb/wishlist/decide` | same | `rgid`, `decision` (`approve`/`decline`), `note` | — (admins; lb-bot answers a non-admin `403 admin_only`) |
| `GET /lb/follows` | `GET /api/follows` | — | **never, and never coalesced, for anyone** (the caller's own follows and releases; fast pool; §15 "Follows") |
| `POST /lb/follows` | `POST /api/follows` | `mbid`, `name`, `types` (a list), `auto` | — (a 2xx flushes the cached `/lb/fresh-releases`; `400 bad_mbid`/`bad_types`/`bad_auto`/`nameless`, `409 follows_limit`) |
| `POST /lb/follows/remove` | `POST /api/follows/remove` | `mbid` | — (a 2xx flushes the cached `/lb/fresh-releases`) |
| `GET /lb/artist/lookup` | same | `q`, `images` | 60 s |
| `GET /lb/artist/pictures` | `GET /api/artist/pictures` | `names` (newline-joined, at most 20) | 6 h (**not** cleared by `/lb/notify`; a picture does not move when a fill lands; an answer with `partial: true` is **not** cached, so a re-ask of the same list reaches lb-bot) |
| `GET /lb/album/lookup` | same | `q` | 60 s (cleared by `/lb/notify`) |
| `GET /lb/meta/artist` | `GET /api/meta/artist` | `mbid`, `name`, `refresh` | 6 h |
| `GET /lb/meta/album` | `GET /api/meta/album` | `rgid`, `release_mbid`, `refresh` | 6 h (carries `findIt`, §15.7) |
| `GET /lb/album/sources` | same | `rgid`, `release_mbid`, `artist`, `album`, `total` | 60 s |
| `POST /lb/album/download` | same | `rgid`, `release_mbid`, `artist`, `title`, `total_tracks`, `sourceUsername`, `sourceFolder`, `quality`, `excludeUsers`, `allowMp3`, `allFiles` (boolean, §15.5), `overruleNames` (§15.5) | — (45 s timeout) |
| `GET /lb/album/status` | same | `release_mbid`, `rgid` | **never** (fast pool) |
| `GET /lb/fills` | `GET /api/fills` | `release_mbids`, `group_ids` (comma-separated, ≤ 32 each) | **never** (fast pool) |
| `POST /lb/album/cancel` | `POST /api/album/cancel` | `release_mbid` | — (fast pool) |
| `POST /lb/album/allow-mp3` | `POST /api/gaps/{group_id}/allow-mp3` | `group_id`, `allow` | — |
| `GET /lb/gap` | `GET /api/gaps/{group_id}` | `group_id`, `sourcePage` | **never** (fast pool); the answer carries `rgid` |
| `GET /lb/gap/source-files` | `GET /api/groups/{group_id}/sources/{source_index}/files` | `group_id`, `source_index` | 60 s |
| `POST /lb/gap/search` | `POST /api/groups/{group_id}/sources` | `group_id`, `force` | — (45 s timeout) |
| `POST /lb/gap/auto` | `POST /api/gaps/{group_id}/auto` | `group_id` | — |
| `POST /lb/gap/fetch` | `POST /api/gaps/{group_id}/fetch` | `group_id`, `sourceId` | — |
| `POST /lb/gap/cancel` | `POST /api/gaps/{group_id}/cancel` | `group_id` | — (fast pool) |
| `POST /lb/gap/rescan` | `POST /api/gaps/{group_id}/rescan` | `group_id` | — |
| `GET /lb/overrides` | same | — | 60 s (cleared by any override or merge POST on a 2xx, by `/lb/notify`, by `/lb/index`, and by every answer of the two polled job routes, §15.5) |
| `POST /lb/artist/override` | same | `nd_id`, `mbid`, `name` | — (45 s timeout) |
| `POST /lb/artist/override/remove` | same | `nd_id` | — (45 s timeout) |
| `GET /lb/album/override` | `GET /api/album/override` | `album_id`, `id` | **never** (fast pool when the request carries `id`, §15.5) |
| `GET /lb/album/covers` | same | `rgid`, `release_mbid` | 6 h (45 s timeout) |
| `POST /lb/album/override/preview` | same | `album_id`, `release_mbid` | — (45 s timeout) |
| `POST /lb/album/override` | same | `album_id`, `release_mbid`, `cover_url`, `force` (boolean) | — (45 s timeout) |
| `POST /lb/album/cover` | same | `album_id`, `cover_url` | — (45 s timeout) |
| `POST /lb/album/override/remove` | same | `id` | — (45 s timeout) |
| `GET /lb/artist/merge/preview` | same | `nd_id`, `from_nd_id` | **never** (45 s timeout) |
| `POST /lb/artist/merge` | same | `nd_id`, `from_nd_id` | — (45 s timeout) |
| `GET /lb/artist/merge` | same | `id` | **never** (fast pool) |
| `POST /lb/artist/merge/undo` | same | `id` | — (45 s timeout) |
| `GET /lb/listening/status` | same | — | **never** (fast pool) |
| `GET /lb/listening/summary` | same | `period`, `tz` | **never**, and never coalesced (§15.4) |
| `GET /lb/listening/unowned` | same | `period`, `kind`, `limit` | **never**, and never coalesced (§15.4) |
| `GET /lb/listening/recent` | same | `before`, `limit` | **never** |
| `POST /lb/listening/sync` | same | — (any body is dropped) | — |
| `GET /lb/attention` | `GET /api/attention` | — | 20 s (fast pool; cleared by a settling `fill` push and by `/lb/notify`, §15.6) |
| `GET /lb/activity` | `GET /api/activity` | — | 20 s (fast pool; cleared like `/lb/attention`, §15.6) |
| `GET /lb/artist/popularity` | `GET /api/artist/popularity` | `mbid` | 1 h (cleared by `/lb/notify`: lb-bot's `popular` mark depends on what the index holds; §15.8) |
| `GET /lb/charts/listenbrainz` | `GET /api/charts/listenbrainz` | `range`, `limit` | 10 min; an answer with `ready: false` is never kept (cleared by `/lb/notify`; 45 s timeout; §15.8) |
| `GET /lb/playlists/missing` | `GET /api/playlists/missing` | — | 60 s (fast pool; cleared like `/lb/attention`: a settling `fill` push and `/lb/notify`; primary user only, §15.8) |
| `GET /lb/clip` | `GET /api/clip` | `artist`, `title`, `album`, `durationMs`, `rgid`, `release`, `recording`, `disc`, `position` | **never** (§19) |
| `GET /lb/clip/audio` | `GET /api/clip/audio` | `id` | **never**; the body is audio bytes, not JSON (§19) |

The hub injects `Authorization: Bearer <HUB_TOKEN>` on every upstream call (above);
nothing else, and never the client's own headers. The routes that start, need or
steer a download (`album/sources`, `album/download`, the `gap` actions that search,
fetch or list a peer's files, the retries) answer **409
`{"code": "downloads_off", …}`** on an lb-bot with downloading off; the hub relays
that unchanged and caches none of it (§15.7). `POST /lb/album/download` may also answer
**409 `{"ok": false, "code": "owned" | "owned_in_part", "error": "…"}`** when the library already holds
the album in whole or in part; the hub relays it unchanged, and a client shows `error` whatever the code.

**Three slot pools.** Every route above shares `PROXY_MAX_INFLIGHT` (4) upstream slots
per proxy, first come first served — except the routes marked *fast pool* (six, plus the two polled job routes of §15.5, the two screen reads of §15.6, `/lb/playlists/missing` of §15.8 and `/lb/follows`), which have
two slots of their own (`PROXY_FAST_INFLIGHT`), and the two marked *sync pool*, which
have one (`PROXY_SYNC_INFLIGHT`, §15.3). A status poll used to queue behind four `album/sources`
fan-outs (150 s each) until the handshake deadline dropped its socket with no
answer at all. Waiting for a slot times out (`PROXY_QUEUE_TIMEOUT_FAST`, 10 s on the
fast and sync pools; the route's own timeout on the default one) into `503 {"error": …,
"busy": true}` rather than a dropped connection; identical `GET`s in flight share
one upstream call (except the two sync routes and the listening `summary` / `unowned`, whose specs say `coalesce: False`); a timed-out upstream is `504 {"busy": true}` and a refused one
`502 {"down": true}`, so a client can say which. `POST /lb/wishlist`,
`/lb/wishlist/remove`, `/lb/wishlist/decide` and `/lb/artist/release` invalidate the cached reads they make
stale on success (the three wishlist writes `/lb/attention`, whose `counts.asks` they move; the wishlist read
itself is never cached) — `/lb/notify` covers a landing, not the user's own action.

**Two TTLs that look wrong and are not.** `/lb/album/similar` is cached for six
hours and `/lb/artist/similar` for sixty seconds, from the same upstream
similarity merge. The difference is what each answer contains: the albums route
returns records the library already holds, which do not change; the artists route
marks each row `owned`/`indexed`, lb-bot recomputes that marking per call, and it
is the only part of the answer that moves. A six-hour TTL there would freeze the
badges that decide whether a row offers a download. For the same reason
`/lb/artist/similar` is in the set `/lb/notify` invalidates and
`/lb/album/similar` is not — a fill changes who you own, and nothing about
editions or tracklists.

**The two `lookup` routes are not symmetric either.** Both are a live
MusicBrainz search on lb-bot's global 1 req/sec lock, so both are short-TTL and
both expect the client to send only a debounced term of three characters or
more. But `/lb/album/lookup` additionally marks each candidate `releaseOwned`
with the Navidrome album id behind it (`releaseAlbumId`) — resolved from the
library index, at no MusicBrainz cost — so it is in the invalidation set and
`/lb/artist/lookup` is not. A client renders an owned candidate as a library
row that opens the album, never as a download; a stale badge there is the
"the tile said the library holds it and the tap opened the download page" bug
that the Fresh tab and the similar-albums shelf have each paid for once.

**The Deezer rows are cached long and invalidated anyway**, which looks
contradictory and is not. Their *content* — a chart, an editorial selection —
barely moves, so six hours is right. What moves is the ownership marking on each
row, and a six-hour-old "you don't own this" badge outlives the fill that makes it
false; a stale badge is a tile that offers to fetch a record already on disk.
`/lb/artist/related` is in the same invalidation set but is **not** cached long:
it keeps the 60 s default, like its sibling `/lb/artist/similar` and for the same
reason (the expensive half is cached upstream, the marking is recomputed per call).
`/lb/wishlist`, which a landing changes too (it takes a row *off* it), is not in the
set because the hub never caches it (§15 "Asks").

**Asks (non-admin asks, 2026-11-15).** A non-admin's wishlist add is an *ask* that
nothing downloads until an admin approves it; lb-bot decides all of it (its access
table and the read's shape), the hub only forwards. Each row of `GET /lb/wishlist`
carries, besides `rgid, artist, title, addedAt, lastTriedAt, attempts, lastReason`:
`state` (`wanted` | `asked` | `declined`), `mine` (the caller asked for it or added
it), `askedAt` (the caller's own ask time, `0` when not `mine`) and `note` (the
decline note, `""` unless `declined`; a non-admin sees it only on a `mine` row). An
admin's rows also carry `addedBy`, `askers` (`[{user, askedAt}]`, oldest first),
`decidedBy`, `decidedAt`. A non-admin's list holds every `wanted` row plus their own
`asked` and `declined` rows; an admin's holds all. The envelope adds
`asksNeedApproval` (lb-bot's setting, default `true`), `asksWaitingMax` (20) and
`asksWaiting` (the caller's own `asked` rows; for an admin all of them).
`POST /lb/wishlist` by a non-admin with approval on makes a new row `asked`, or adds
the caller as one more asker on an existing row without moving its `state`. Only an
add that would make a **new** waiting ask for the caller counts against the limit:
when they already have `asksWaitingMax` rows `asked`, it answers `409 {"code":
"asks_limit", "error": "You have 20 albums waiting for an admin. Withdraw one or wait
for an answer."}`; asking again for a row they already asked for, or joining a
`wanted` or `declined` row, is never refused. By an admin it approves
an `asked` or `declined` row. `POST /lb/wishlist/decide {rgid, decision, note?}`
(admins) answers `{ok, changed, row, wishlist}`: `approve` makes an `asked` or
`declined` row `wanted`, `decline` makes an `asked` row `declined` with the note
(≤ 500 characters); anything else is `changed: false`; `404 not_found`, `400
bad_decision`, and `503 {"code": "wishlist_decide_failed"}` for a server fault
(nothing changed: try again). **Three different 503s** can answer these routes —
the hub's own `{"busy": true}` (no slot), `{"code": "lbbot_too_old"}` and lb-bot's
`wishlist_decide_failed` — so a client reads `code` (and `busy`), never the status
alone. `POST /lb/wishlist/remove` by a non-admin withdraws their own ask
(`withdrawn: true`; the row goes too when nobody else asks and it is not `wanted`)
and answers `403 {"code": "not_yours", …}` on a row that is not `mine`.
`/lb/attention`'s `counts.asks` is the number of `asked` rows. After every change
lb-bot sends `/lb/notify {"event": "wishlistChanged"}` (§15.1). An lb-bot without
asks sends no `state`: a client reads that as `wanted`, `mine` false. A hub without
`POST /lb/wishlist/decide` in `routes`: a client shows no Approve/Decline.

**Gaps asks (`kind`, 2026-11-17).** `POST /lb/wishlist` takes `kind`: `"album"` (the
default; absent means `"album"`) asks for a whole album, `"gaps"` asks for the missing
tracks of an album the library owns incompletely. The hub forwards `kind` and, as
for every body, drops any key it does not list; it sends no `kind` when the client
sent none. lb-bot decides the rest: a `"gaps"` add whose `rgid` has no incomplete
album in the review answers `409 {"code": "no_gaps"}`, and an `"album"` add for an album
it holds as incomplete answers `409 {"code": "owned_in_part"}` (the app re-reads the
gap and offers the gaps ask instead); approval and the 20-ask limit
are as for albums; there is one row per `rgid`, so a `"gaps"` add on an `"album"` row
turns it into `"gaps"` keeping its askers and state. Each row of `GET /lb/wishlist`
then carries `kind` (`"album"` on rows from before; an lb-bot without gaps asks sends
none, and a client reads that as `"album"`). A `wanted` `"gaps"` row is filled by the
sweep through the auto gap fill, and leaves the list (with `wishlistChanged`) when its
group is complete or no longer incomplete. `GET /lb/gap` carries the group's `rgid`,
so an app finds the gaps row in the wishlist it already reads. An app that does not
know `kind` shows a `"gaps"` row as an album row and never decides it as gaps.
`advertised_routes` is role-independent: a non-admin's `/lb/status` and `welcome.lb`
list `POST /lb/gap/auto` and the rest of the gaps box.

**Follows (follow an artist, 2026-11-25).** `GET /lb/follows` answers the caller's own
follows, the releases lb-bot's watcher recorded for them (`upcoming`, `out`,
`waiting`, `added`, `removed`, `owned`) and the server's adding state
(`autoAddOn`, `autoMeans`, `checkedAt`, `lastError`); lb-bot shapes it by the
caller's NAME, so the hub neither caches nor coalesces it, for anyone, and it takes
the fast pool (a SQLite read must not queue behind a source search). `POST
/lb/follows {mbid, name?, types?, auto?}` creates a follow or updates only the keys
given and answers that body plus `ok` and `followed`; `POST /lb/follows/remove
{mbid}` answers it plus `removed`. The hub forwards exactly those keys (`types` as
the list sent), validates nothing, and relays lb-bot's refusals byte for byte
(`409 follows_limit`, `400 bad_types`); an older lb-bot's code-less `404` stays a
`404` and an app shows no Follow control. **Fresh carries no per-user field:** its
body is the same for a follower and a non-follower of one class, and lb-bot's cut
keeps every followed artist's rows whoever follows them. An app marks a Fresh row
followed iff one of its `artistMbids` is in the caller's `follows`, read from
`GET /lb/follows`. A 2xx follow or unfollow flushes the cached `/lb/fresh-releases`
(the cut moved); a `4xx` flushes nothing.

**`/lb/artist/related` is deliberately not more rows on `/lb/artist/similar`.**
Deezer is a third similarity source beside ListenBrainz Labs and Last.fm, but the
merge behind `similar` is a ranking those two agree on; folding a third provider
into it would move every existing row's position for the sake of adding some. A
client that wants both asks for both and says which is which.

**`POST /lb/resolve-link`** turns a pasted streaming URL into the MBIDs behind
it, so "share this to the app" lands on a real album page:

```jsonc
{ "kind": "artist|album|track|unknown", "mbid": "", "rgid": "",
  "artist": "", "title": "",
  "provider": "spotify|deezer|apple|ytmusic|tidal|qobuz|musicbrainz",
  "confidence": 0.0-1.0 }
```

`confidence` is on the wire because the providers resolve differently: a
MusicBrainz URL resolves directly with no network call, a Spotify or Deezer id
resolves through that provider's API, and an Apple/YT-Music/Tidal/Qobuz URL is
resolved by *searching* MusicBrainz for the artist and title scraped from the URL
or its page title. Not cached — it is a one-shot the user initiated.

**`refresh` is not part of the cache key.** On the two `meta` routes it means
"do not answer this from a cache", so the hub bypasses its own copy *and* writes
the fresh answer under the ordinary key — where the next plain read finds it.
Keying on it instead would give a refresh its own slot and leave the stale copy
every other caller reads untouched, for the full six hours.

**The `gap` group** fills the holes in an album the library already partly has —
a different pipeline from `album/download`, which acquires a release it lacks
entirely. Every route is scoped to one review group, and the client always has
that id already: lb-bot's discography scan *builds* the review group as it
classifies a release `incomplete`, and emits its `group_id` on the row. That holds
for every scan — manual build, per-artist scan and lb-bot's background auto-index
worker alike — so a `group_id` on a row from the index feed (§15.3) resolves here
too. `auto`
searches, ranks and enqueues in one shot; `fetch` queues a hand-picked source by
its index in the `sources` list; `rescan` re-reads the album from Navidrome and
walks its folder, so it gets the 45 s timeout.

**`search` and `auto` are the two halves of one operation, split on purpose.**
`auto` searches, ranks and commits to the top folder in one shot; `search` stops
after ranking so a client can show the candidates. Gap fills need the review step
more than whole-album downloads do, not less: the tracks land *inside* a record
the user already owns, so a different pressing contaminates the album rather than
merely disappointing — and a source covering 12 of 17 slots is a perfectly normal
ranking result that looks like a bug once it has happened.

**`search` flips the group to `picking` before it has found anything.** The POST
approves the pending missing tracks and *then* starts the background search, so
the very next poll reads `picking` with an empty `sources` list. A client that
treats `picking` as terminal — as "lb-bot wants a decision in its own web UI",
which is what that state means in every other context — stops polling one tick
after asking, and the results arriving thirty seconds later are never read. Gate
every terminal judgement on `sourceTask.status`: while it is `running` (or
`queued`) nothing the group says about itself is final. Note the task's own end
states are `complete` and `error`, never `finished`.

`search` also carries the 45 s timeout, and not because the search is slow — the
POST returns at once. A search already in flight holds lb-bot's process-wide
review lock in bursts, so a *second* press blocks inside the handler; on the
default 20 s that surfaced to the user as a bare 502 for what is really "busy".
Clients should disable the button while `sourceTask` is running regardless.

**Both answer with a `task_id`, and clients must ignore it.** The `GET` carries
`sourceTask` — the same background search's `{status, current, summary, error}` —
precisely so nothing needs `/api/tasks`, which is not whitelisted (see below) and
must stay that way. Gap *download* progress is likewise not a task: a gap fill is
per-track, so it is counted off `tracks[].state` in the same `GET`.

**`gap/source-files` is the counterpart to stripping `gap`.** The poll can't carry
peer file listings every five seconds, but coverage counts alone never settle
"does this peer have my seventeen missing tracks, or twelve from another
pressing". So the listing is fetched once, on demand, when a source is opened —
each file tagged with the tracklist slot it would fill, and a file matching no
slot marking the folder as the wrong album however plausible its name. Upstream
expands the peer's directory for real, hence the long timeout; `expanded: false`
means the peer was unreachable and the rows are search hits rather than the real
folder, which clients must say rather than imply otherwise.

**`GET /lb/gap` is projected.** Its upstream embeds every ranked source's entire
peer file listing, ten sources to a page: hundreds of KB on a path a phone polls
every 5 s, into a cache bounded by entry count rather than bytes. The hub strips
`sources[].files`, `sources[].filesTruncated`, `tracks[].placeFolder`,
`tracks[].placeFile` and `tracks[].manualPick` (`spec["strip"]`), keeping the
per-source summaries the pickers actually render — peer, format, bitrate,
coverage, risk flags, score.
`placeFolder`/`placeFile` are lb-bot HOST paths (an absolute `/downloads/<folder>`
path and a peer's raw filename) that only lb-bot's own SPA needs, reading them
directly rather than through the hub. `manualPick` (stripped since 2026-10-12) is
lb-bot's record of the file picked by hand for a track; its `filename` is a
peer's raw slskd path, and neither client reads any key of the object, so the
whole of it goes. It is a projection with two reasons —
bandwidth (`sources[].files`) and path hygiene (`placeFolder`/`placeFile`,
`manualPick`) — not an access control (the whitelist is that). A non-200, a
non-JSON body or an unexpected shape passes through untouched: a projection must
never fail a request.

**`placeFolder`/`placeFile` are stripped a second time, lb-bot-side, on the poll.**
`GET /lb/gap` is one read of one group; both clients also poll `GET /lb/fills`
(`?release_mbids=&group_ids=`) every 30 s for everything they are watching, and
until 2026-09-28 lb-bot's own `_fills_view` answered each gap with
`frame.pop("summary")` — the full `_gap_detail_view` minus `sources`, with
`placeFolder`/`placeFile` still on every track — so the two fields reached
devices unstripped on the most-polled route even though the hub was already
scrubbing the far less-polled single-group read. `_fills_view` now drops them
from every track of a gap summary before answering (a copy, not the same dicts
`GET /api/gaps/<id>` — lb-bot's own SPA's route — hands back with them intact).
The hub has no rule of its own on `/lb/fills`: what a gap summary's tracks carry
there, `manualPick` included, is `_fills_view`'s to decide.
**The POST replies that echo a gap are projected too** (since 2026-10-02).
`/lb/gap/fetch` (both its success and `alreadyActive` replies),
`/lb/gap/auto`, `/lb/gap/cancel`, `/lb/gap/rescan` and `/lb/album/allow-mp3`
nest the gap view under `gap`; their `strip` rules are the `GET /lb/gap` rules
with a `gap.` prefix (`_strip` walks a dotted key), derived from the same tuple so
the two cannot drift. No client reads `gap` from these replies — they read `ok`,
`error`, `alreadyActive` — so the projection removes nothing anyone renders. Still
unstripped, as for every route: an error body (a failed fetch is a 400 whose
`nextSource` carries a peer's filenames) — the projection only touches a 200.

**`album/status` says what kind of failure it was.** Alongside the free-text
`reason` — which stays verbatim, because "103 peers offered 2,047 files, but none
in FLAC, OPUS" is the evidence and paraphrasing it loses the answer — a failed
fill carries `failureKind` (`no_source` | `format_rejected` | `transfer_failed` |
`placement_failed` | `mb_unavailable` | `filed_elsewhere`; lb-bot may add kinds, the hub
forwards the value as a string without checking it, and a client shows its generic
failure line for a kind it does not know), `retryable` and `attempts`. All three are
present and falsey on anything that has not failed, so a client reads them
unconditionally. `retryable` means *a plain Retry is worth offering*: it is
deliberately **false** for a format rejection that MP3 would fix, because
re-running the identical search against the identical peers under the identical
format policy is not a retry — Allow-MP3-and-retry is the action, and
`mp3WouldHelp` is what says so; `allowMp3` on `album/download` is how a client
takes it on the whole-album path, which has no review group to set the opt-in on.
Only `mb_unavailable` and `transfer_failed` auto-retry upstream, once per
user-initiated fill; `no_source` never does, since lb-bot already walked its whole
ranked source list and the user asking again is the new information. `attempts`
counts fills **started** (the user's and lb-bot's own automatic retries) and
survives an lb-bot restart, so a client can tell one failure from four; `retryAt`
(epoch seconds, 0 when none) says when the automatic retry fires, so a client
renders a countdown rather than a dead "failed" that then quietly comes alive.

**`cancelled` is a state, not a failure kind.** `state: "cancelled"` is terminal,
with `retryable: false` and no `failureKind`; a cancel is the user's verdict and
neither client offers a Retry on it — a cancelled album is started again from the
album page. lb-bot marks the row and detaches the transfers before it talks to
slskd, refuses every later write over a cancelled row, and claims a row for
placement atomically against the cancel, so nothing cancelled is ever placed. The
cancel routes answer `cancelled: false` (still `ok: true`) with the current status
when it is too late — placement has begun — or when nothing was running; a client
shows lb-bot's status then, never a row claiming a cancel that did not happen.
(An lb-bot from before 2026-09-23 wrote a cancel as `failed` + `failureKind:
"cancelled"`; both clients still read that shape as `cancelled`.)

**The rest of the view is honest, and states the Cancel rule.** `done` is files
**completed**, never completed+failed (`failed` sits beside it); `percent` is
byte-based when the transfers report sizes and 100 on `placing`/`placed`/
`verified`; `bytesDone`, `bytesTotal`, `speedBps` and `activeFiles` come off the
transfer records lb-bot's poller already keeps; `updatedAt` moves on state changes
*and* transfer progress; `serverTime` is lb-bot's clock, for "last checked Ns ago"
without trusting the client's; `verifyGaveUp` marks a `placed` row past the
verifier's deadline (on disk, not in Navidrome); and **`cancellable`** is the one
Cancel rule, stated by the server — `searching`, `queued` or `downloading`, or a
`failed` row whose `retryAt` is in the future — so both clients render the button
from it rather than each keeping a list of states (one of them offered Cancel on a
row already being placed). `files[]` (title, slskd state, percent; ≤ 40) rides on
the single-item read only, never on `/lb/fills` or the `fill` frame. lb-bot's
poller — the only clock any of these counters move on — runs every 5 s while a
transfer is live and every 60 s idle, one slskd listing per tick whatever the
number of clients watching; the request path never touches slskd.

**`/lb/fills` is the poll.** `?release_mbids=a,b&group_ids=g1` (≤ 32 each) answers
`{ albums: { <release_mbid>: <status minus files> }, gaps: { <group_id>: <gap minus
sources> }, serverTime }` — every fill a client watches, in one read on the fast
pool. A Download Center with eight rows used to make eight requests per tick.
Both clients read it every 30 s while the hub socket is up and `fill` frames have
arrived within the last minute, and at 5 s backing off to 10/20 s on identical
answers otherwise; the modal or sheet on one album keeps its 5 s single-item
`album/status` read while open, for the file list.

**`artist/release` is the single-row index refresh.** The only other writers into
lb-bot's `release_groups` table are a whole-artist delete-and-reinsert (reachable
only from a full scan) and a flip-to-`present`, so the smallest unit of refresh
used to be an entire artist at one MusicBrainz request per second per
release-group. Since a stored discography is served immediately even when stale
*by design*, a release published last week is simply absent — which is what made
every Fresh row lead to an artist page that did not list the album it came from.
This adds or re-classifies one release-group for one or two MusicBrainz calls,
using the same classifier the full scan runs per row, so an `incomplete` result
gets a real `group_id` and the gap-fill workspace is reachable from it. Call it
when a rgid is not in the artist's discography; never offer a full rescan for one
album. It appears in `GET /lb/status`'s `routes`, which is how a client that
ships ahead of its hub finds out the button would do nothing.

Note the status value it can store: **`present` is a fifth value no scan ever
produces** (the scanner emits only `complete` / `incomplete` / `untagged` /
`missing`). Every status map must tolerate it, and it is the documented reason no
client may filter discography rows on `status === 'missing'`.

It also takes an **optional caller override** — `title` (required for the
override to apply), plus `artist`, `type`/`primary_type` and `year` — used only
when MusicBrainz does not answer. lb-bot caches a transient failure for five
minutes *per exact query string* and returns `{}` inside that window without
asking again, so one 503 turned this route into a hard 502 on that album for
everyone who asked next. Every caller reaches it from a Fresh row or an album
page that already holds all four fields, which is the same escape hatch
`album/sources` and `album/download` have. (The narrower half of that trap is
gone too: the index add now asks MusicBrainz with the *same* `inc=` string the
album page sends, so the two share a cache entry and a page that rendered cannot
fail to index. `GET /lb/album/releases` returns `primaryType` and `year`
alongside `title`/`artist` so a client has the override to hand.)

**It can refuse with `409 {"error", "code": "artist_conflict", "artistKey"}`.**
Navidrome keys artists by name, so an `mbid` plus a same-name library
artist's `nd_id` used to file the release under the *wrong* artist's discography.
lb-bot now answers 409 when the artist MBID the caller named (`mbid`, or the MBID
inside an `mb:` `nd_id`) disagrees with the MBID already on record for the artist
row it would file under; `artistKey` is that row's key. A row with no MBID on
record is not a conflict. The hub passes the 409 through unchanged. It is a
refusal, not a transient failure: retrying the same body gets the same answer.

**`album/releases` also names the artist's MBID (`artistMbid`).** It always
fetched the release-group with `inc=artist-credits` to build the display credit
and dropped the id sitting in the same payload, which mattered because of where
an album page is reached from: a **Deezer** browse row carries no MBIDs at all,
so a client arriving from one had the artist's *name* and no way to open their
page — and the artist page is the only route to "scan this artist's
discography". It is the **first** credited artist, not a merge: a tap has to land
on somebody, the display credit still carries the whole thing, and the lead
credit is the only defensible answer for a collaboration. Additive, and costs no
MusicBrainz request.

**lb-bot backfills the Navidrome album ids of `present` rows.**
Placement can only flip a row to `present`; nothing on that path knows the album
ids, and only a full rescan otherwise filled them in. But a `present` row counts
as owned, so a filled album badged "in library" carried `navidrome_album_ids:
[]` — and every "open the real album" path in both clients reads exactly that.
lb-bot resolves those rows against the cached Navidrome album index by normalized
title within the artist (no MusicBrainz) and persists what it finds. Until
2026-09-24 it did so on every `GET /lb/artist/discography`; it now runs right after
`albumIndexed` for that artist and from a 300 s sweep, so the read is pure SQLite
and the ids reach the §15.3 mirrors through the feed like any other write. A row
that matches nothing keeps its ids empty and stays
`present`: Navidrome may genuinely not have scanned yet, which is what Navic's
`pendingSync` state is for.

**`fresh-releases` is capped, and the cap is not cosmetic.** Unbounded, the route
answers with the entire site-wide ListenBrainz window for the period — routinely
past the proxy's `PROXY_MAX_RESPONSE` ceiling. Clients send `limit` (400 is
plenty; the page filters and buckets locally) and read back `total` and
`truncated` alongside `releases`, so they can say "showing N of M". lb-bot keeps
**every row whose artist is in the library** whatever the limit and fills the
remainder by listen count, so `truncated` never means "we dropped something you
own" — an obscure artist you have is exactly the row a plain popularity cut would
lose. The route also carries `PROXY_SLOW_TIMEOUT`: a cold call is a ListenBrainz
fetch plus a full Navidrome artist walk, which outlasts the default 20 s.

Each row carries **three** ownership fields, and they are not interchangeable:
`artistOwned` (+ `artistId`) says the artist is in the library, `releaseOwned`
says this exact release-group is on disk, and **`releaseAlbumId`** is the
Navidrome album behind `releaseOwned` — the handle a tile badged "in library"
opens. Without it a client could only send such a row to its virtual album page
and rely on that page's own redirect, which reads the index's album ids; an album
lb-bot filled itself has none until the backfill above runs, so a tile that said
the library holds the record opened a *download* page.

**An oversized upstream body is a 502, never a truncated 200.** `read(n)` on the
upstream response truncates *silently* — the status stays 200 and the body is a
half-finished JSON document, which every client then fails to parse and reports
as "couldn't reach the service". The proxy reads one byte past the ceiling and
refuses with `{"error": …, "tooLarge": true}` instead. This was invisible on
every route until the fresh feed grew past 4 MB and took both clients' tabs down
at once; a corrupt success is worse than a clean error.

**TTLs are not uniform, deliberately.** `artist/discography` is an instant SQLite
read upstream, so 60 s is plenty. `album/releases` / `tracklist` / `similar` sit on
rate-limited MusicBrainz and ListenBrainz calls and return immutable answers, so
they get 6 h and a 45 s timeout. `album/status` is the download-progress poll and
is never cached.

**`quality`** overrides lb-bot's global Source preference for one album only —
`flac-any` | `flac-16-44` | `highest-bitrate` | `prefer-opus`, or omitted for the
global setting. lb-bot rejects an unknown value with `400` rather than ignoring
it: quietly fetching 24-bit/96 kHz after being asked not to is the failure that
matters. The hub only whitelists the key; the enum lives upstream.

**Path parameters.** `allow-mp3` and the `gap` group are the upstream routes with
an id in the URL. Clients send it in the **body** (or, for the `GET`, as a query
parameter) so the route table stays a table of exact paths; the hub validates it
against `^[A-Za-z0-9_.:-]{1,64}$` before interpolating and removes it from what
is forwarded. A non-token id is `400`, not an escaped attempt to leave the
whitelist.

**`album/sources` is what makes a download reviewable.** It returns the ranked
slskd folders with coverage paired against the *canonical MusicBrainz tracklist*
rather than counted — a folder holding a different album with enough files in it
used to report as a complete match — plus `albumMatch`/`albumMatchOk`,
`artistMatch`, `yearInPath` and live/compilation risk flags. A client shows these
before committing, then passes the chosen `sourceUsername` + `sourceFolder` to
`album/download`, which floats that peer to the front of its own ranked list and
keeps the rest as failover. So the pick is a strong preference, not a guarantee:
if the peer has gone by transfer time, the best ranked folder wins.

Unlike `/lb/gap` this route is **not** stripped. It is a one-shot read the user
asked for, and the per-file `matchedTo` rows are the evidence being judged;
`_source_files_view` already caps the list upstream. Different cost profile from a
5-second poll, deliberately different rule.

**`artistVerified` on source rows.** Every source row, on
`album/sources` and in `/lb/gap`'s `sources`, may carry `artistVerified`:
whether lb-bot found evidence in the folder that it is the right *artist*, not
just a matching title. **A missing field means verified** (an lb-bot older than
the field, and every row that has the evidence). Both clients read it the same
way:

- A row with `artistVerified: false` is labelled **"Artist unverified"**.
- The picker **never preselects** an unverified row. When every row is
  unverified, nothing is preselected and the user must choose.
- **One-tap acquire never takes an unverified source** (Feishin
  `useAcquireAlbum`, Navic `LbBotManager.acquire`): it answers "needs review" and
  the user picks, whatever else the top row says. lb-bot's own `recommended` is
  already only true on a verified rank 1, and `album/sources` adds `verifiedCount`.
- A user's explicit pick of an unverified row is consent, for that source only.
  lb-bot's unattended paths (gap Auto, failover to another source) never pick one
  themselves.

**Probe.** `GET /lb/status` always returns `200` with just the verdict. Its upstream
is lb-bot's `GET /api/health` (`{ok, epoch, headSeq}`, no Navidrome and no
MusicBrainz behind it). Its `headSeq` is the head lb-bot has already **recorded** in
its high-water mark for that epoch (0 before one is), never a higher live one, and
it answers `200` even when that record cannot be written: a disk fault that only
affects the index mirror must not read as lb-bot down (the feed routes keep their
`503`, §15.3). An lb-bot older than that route answers it `404`, and the
hub then asks `/api/summary` once instead (the route spec's `fallback`) — a hub
deployed before its lb-bot must not report a healthy lb-bot down. Neither body is
passed through; the summary in particular is a large object about the Fill-gaps
workspace. Every `/lb/status` read that went upstream (a cache hit does not) also
sets the hub's own availability verdict, which `welcome.lb` and the `lb` frame
carry (§15.3):

```json
{ "configured": true, "upstreamReachable": true, "routes": ["GET /lb/gap", "…"],
  "webUrl": "http://…:8899" }
```

`routes` is every route this hub can proxy. Clients ship independently of the hub
and the hub is a long-running process, so "the client is newer than the hub" is a
permanent condition rather than an edge case — and without this it surfaces as a
button that does nothing, because an unknown route is an ordinary `404` and not an
error any HTTP client raises. A client that finds its route missing can say the hub
needs restarting instead of failing silently. Absent from an older hub, so treat an
empty list as "assume supported".

**Not proxied, on purpose:**

- **`/api/cover/<id>`** — it serves *Navidrome* art keyed by a *Navidrome album
  id*, which a release the library lacks does not have. Art for unowned releases is
  `https://coverartarchive.org/release-group/<rgid>/front-250`, fetched directly by
  the client (one that has no TLS asks the hub: §20). It would also put multi-megabyte bodies in a cache bounded by entry
  count, not bytes.
- **`/api/tasks` and `/api/tasks/<id>`** — both go through lb-bot's
  `_review_snapshot()`, a deep copy of its entire multi-MB review state under a
  process-wide lock. Polling that would be the single most expensive thing a client
  could do. Download progress comes from `/lb/album/status`, which reads only the
  one album's transfer group, and gap progress from `/lb/gap`, which reads one
  review group.
- **`GET /api/gaps`** (no id) — the whole-library gap list, unbounded in size and
  needed by nobody: a client only ever acts on a group whose id arrived on a
  discography row. The per-group routes above are whitelisted; the list is not.
- **The placement / match workspace**, `/api/gaps/<id>/duplicate-files`, prefs,
  delete-file, trash and the beets import paths. `picking` *with no sources* is
  three different cases, and only the first is a hand-off: **a pending match**
  (lb-bot's `needs_match` bucket — some track reads `downloaded`) is lb-bot's own
  match workspace's to decide, so the clients make Open in lb-bot prominent and
  still offer search, fetch and Auto for the tracks not `downloaded` (§15.2), rather
  than growing a second copy of that workspace; **a search that
  found nothing** (`noSourceReason` set) shows lb-bot's reason and offers a search
  again; **sources that aged out** (neither — the tracks were picked by a search
  whose results lb-bot no longer holds) say so and offer a search again.
  `picking` *with* sources is the ordinary "your move" of the picker above and
  must not be worded as a hand-off.

### 15.1 `POST /lb/notify` and `POST /lb/fill` — the two inbound routes

Everything else under `/lb/*` is the hub calling lb-bot. These are lb-bot calling
the hub. (A third inbound route, `POST /lb/index`, carries the index head rather
than a library or ledger event; it is specified with the mirror in §15.3, and the
auth and "answered whether or not `LBBOT_URL` is set" rules below apply to it
too.) **`/lb/notify`**: when a fill is placed into the library, lb-bot POSTs
`{event, release_mbid, rgid, artist, album}` and the hub rebuilds it, field by
field, into a `library` broadcast (§5.4) to every connected device.
**`/lb/fill`**: when a fill's ledger row moves — any state transition, and transfer
progress throttled to ≥ 5 points or ≥ 10 s — lb-bot POSTs the `album/status` view
(minus `files[]`) with `kind: "album"` and `key: <rgid>`, or a gap summary with
`kind: "gap"` and `key: <group_id>` (also sent when a gap's source search **starts**
and when it **ends**, finished, failed or cancelled, the closing one carrying the final
`taskStatus`; a gap frame with `status: "picking"` counts as settled and flushes the
hub's attention caches, which is harmless), or `{kind: "wishlist", key: <rgid>, state:
"landed"}` when a wishlist row's record arrives. The hub rebuilds it, typed and
bounded (strings ≤ 200, `ndAlbumIds` ≤ 16, unknown keys dropped, unknown kinds
`400`), into a **`fill` broadcast** — its own frame, deliberately: a `library`
event makes every client refetch its discographies and flushes the hub's library
caches, which is right for a landing and wrong for "3 of 12 downloaded". A fill
push flushes nothing except the cached `album/sources` ranking when the fill ended
(`failed` or `cancelled`), so "try another source" is not handed the peer that
just failed. Nothing is replayed on `welcome`: the push accelerates the poll
(§15, `/lb/fills`) and never replaces it. Both clients hand a `fill` frame and a
poll answer to the **same** apply function, so push cannot disagree with poll.
`/lb/notify` also drops the hub's cached `GET /lb/overrides` since 2026-10-12 (§15.5). The frame's typed
fields include the per-fill `leftOut` and `allFiles`, and `refusal`, `forceable` and `overruleNames` (§15.5).

- Configured **on lb-bot**: `LB_BOT_HUB_URL` + `LB_BOT_HUB_TOKEN` (the same
  `HUB_TOKEN`). **Required since Worbus P1** (lb-bot names them at start-up when
  they are empty): without them lb-bot sends no `index` push, so there is no index
  progress on any client and Scan now falls back to the 15-minute mirror pull, and
  an lb-bot behind its login refuses the hub's calls unless `LB_BOT_HUB_TOKEN` is
  the hub's `HUB_TOKEN`. A missing push is still never an error — the placement path
  never waits on it and never fails because of it.
- Answered whether or not `LBBOT_URL` is set, because nothing is forwarded. It is
  handled ahead of the proxy dispatch for exactly that reason: `LbProxy` would
  404 it against its outbound route table.
- Bearer-authed like every other route, so any device token can send one. That is
  fine: the frame carries no authority, it only tells clients to re-read what they
  can already read. One side effect to know: since 2026-09-24 an authenticated
  call to any of the three inbound routes also marks lb-bot **available** in the
  hub's verdict (only ever towards true — a push is proof lb-bot is up), so a
  device posting here can flip `welcome.lb.available` to true, and broadcast one
  `lb` frame, until the next 60 s probe says otherwise (§15.3).

**Four `library` events.** `albumPlaced` is sent at placement, *before* Navidrome's scan — a
client re-reading the library then mostly sees it as it was. `albumIndexed` is sent
by lb-bot's verifier once Navidrome's scan has finished and a placed track is found
in it (it polls every 2 s for the first minute, then every 30 s). Only that event carries:

- `ndAlbumIds` — the Navidrome album ids the matched tracks belong to (≤16 strings);
- `ndArtistId` — the matched song's Navidrome artist id;
- `row` — the release's updated discography row, in exactly the snake_case shape
  `GET /lb/artist/discography` returns (rebuilt field by field, bounded).

**The hub clears its cached lb-bot answers before broadcasting a `library` frame**
(the routes in `LB_LIBRARY_ROUTES`: discography, fresh-releases, status, the
two lookups' ownership-marked one, `artist/similar`, `artist/related`, the two
Deezer rows and `overrides`; the long-TTL MusicBrainz routes are left alone; the
wishlist is never cached), and bumps
those routes' cache generations so a read already in flight cannot write its
pre-landing answer back. It also stops new reads from **joining** such a read: a
re-read sent on the frame is its own upstream call, not a share of the answer from
before the notice. Generations are **per route**: an invalidation voids only
in-flight reads of the routes it names, and a read of any other route still caches. Without that, every client's re-read was served the hub's own 60 s old copy.

Clients: Feishin re-reads the discography on either event, re-reads its Navidrome
album/album-artist queries on `albumIndexed` (on `albumPlaced` only after a 20 s
fallback, for an lb-bot that never sends the second event). Navic's `SyncManager`
answers `albumIndexed` + `ndAlbumIds` with `DbRepository.syncAlbumsById` (one
`getAlbum` per id, straight into Room — it used to buy a full library pull behind a
90 s debounce), falls back to a bounded `newest` walk for events without ids, and
then bumps `libraryRevision`, which makes the artist page re-read Room and the
discography.

**`wishlistChanged`** carries nothing else, deliberately (no album, no name: it goes
to every user): lb-bot sends `{"event": "wishlistChanged"}` after a wishlist add, a
decision that changed a row, or a removal or withdrawal, and the hub broadcasts
exactly `{"t": "library", "event": "wishlistChanged"}` after dropping its cached
attention answers like any notice (the wishlist is never cached). A client re-reads its wishlist (an
admin also its To fix counts) and **nothing else**: it is not a library change, and
an app that answers every `library` frame with a library refresh does one per ask.

**`artistScanned`** carries only `ndArtistId` and `artist`: a discography scan
(`POST /lb/artist/discography`) finished or failed. It changes lb-bot's index and
nothing in Navidrome, so clients re-read that artist's discography and nothing else.
The discography read now carries the scan's outcome — `scan: {state: running|done|failed,
error, taskId, startedAt, finishedAt}` — because a scan MusicBrainz failed used to
store an **empty** discography over the real one and report success, which every
client rendered as "no releases". lb-bot now retries MusicBrainz, fails the scan
with its reason and keeps what it had; a client matches `scan.taskId` against the
id its POST returned and shows `error` verbatim. A POST while that artist's scan is
running answers the running task's id instead of starting a second walk.

**Not every landing is announced.** Anything placed without a tracked fill (lb-bot's
own page, files matched by hand) or while the hub was down reaches Navidrome with
no frame at all. Navic therefore also watches `getScanStatus` every 30 s and, when a
scan ends or its count moves, runs `DbRepository.syncChangedAlbums`: the album list
(a few paged requests) diffed against Room by track count and cover id, re-reading
only what differs. Id-less `library` frames take the same sweep, which unlike the
old `newest` walk also sees a gap fill — an album that is not new, only longer.

Without the ping nothing breaks. lb-bot marks its own index row `present` at
placement, so the next discography read on any client is already correct — the
broadcast only closes the window where a page is *already open* somewhere else.

### 15.2 The acquisition vocabulary — what a fill row says and offers

Both clients render every fill — the Download Center / `/downloads` row, the
sheet or modal footer, the tile badge — from this table, implemented as a pure
module in each (`FillVocabulary.kt`, `fill-vocabulary.ts`). There is no shared
build, so this table is the contract and a side-by-side walk is the check. The
ledger outcomes are `running`, `done`, `failed`, `needsPick`, `cancelled`,
`gaveUp` (Navic persists the last two as `needs_pick` / `gave_up`).

| state / outcome | Headline | Sub-line(s) | Progress | Buttons |
|---|---|---|---|---|
| running · `searching` (and `unknown` inside the grace) | Looking for a source | lb-bot's switch note, if any | indeterminate | Cancel |
| running · `queued` | Waiting for the peer | `@peer` | indeterminate | Cancel |
| running · `downloading` | Downloading {done} of {total} | `{MB} of {MB} · {MB/s} · @peer`, `{n} failed` when > 0 | determinate (`percent`) | Cancel |
| running · `placing` | Adding to the library | — | 100 | — |
| running · `placed` | Added — waiting for the library scan | — | 100 | Open album |
| done (`verified`) | In your library | — | — | Open album · Dismiss |
| done (`placed` + `verifyGaveUp`) | Added — Navidrome hasn't indexed it yet | — | — | Open album · Dismiss |
| failed · `needs_match` | Downloaded, but needs sorting out in lb-bot | `reason` | — | Dismiss |
| failed · `refusal` is `other_versions` | This source's files are named as other versions | `reason` verbatim · "Tried {n} times" when n > 1 | — | Download it anyway… (only with `forceable`) · per the rules below, never Add to wishlist · Dismiss |
| failed, by `failureKind` | `no_source` → Nobody is sharing this one · `format_rejected` → No copy in an allowed format · `transfer_failed` → The download itself failed · `placement_failed` → Downloaded, but couldn't be filed into the library · `filed_elsewhere` → Filed as a different album (the downloaded folder was filed into the library as another album; the request is still open; `reason` is the detail line) · `mb_unavailable` → Downloaded — MusicBrainz wouldn't answer, so it couldn't be tagged · else → Couldn't get this one | `reason` verbatim · "Tried {n} times" when n > 1 · "Retrying automatically in {N}s" while `retryAt` is ahead · one explanatory line (below) | — | per the rules below · Dismiss |
| cancelled | Cancelled | — | — | Open album · Dismiss |
| gaveUp | Stopped tracking this one | the reason ("lb-bot no longer knows this download" / "No progress for 20 minutes") | — | Open album · Dismiss |
| needsPick (gap) | Waiting for you to pick a source | "Open the album to pick a source." | — | Dismiss |
| any running row, ≥ 2 unanswered polls | (unchanged) | Can't reach lb-bot — last checked {N}s ago | (unchanged) | (unchanged) |

Button rules, identical in both:

- **Cancel** iff not settled and `cancellable` (the server's field), or a failed row
  whose `retryAt` is ahead. Never on `placing` or `placed`.
- **Retry** iff outcome is `failed` and (`failureKind` is empty or `retryable`).
- **Try another source** iff outcome is `failed`, not a gap, and a peer is known to exclude.
- **Allow MP3 and retry** iff outcome is `failed` and `mp3WouldHelp` — through the
  review group when the row has one, else through `allowMp3` on the download. The
  retry runs only if the opt-in took.
- **Add to wishlist** iff outcome is `failed`, `failureKind` is `no_source`, `refusal` is
  not `other_versions` and the row has an `rgid`; on success the row is dismissed — the
  wishlist is where it lives now.
- **Download it anyway…** iff outcome is `failed`, `refusal` is `other_versions` and
  `forceable` is true (§15.5). It opens the one confirmation, then sends
  `POST /lb/album/download` with `overruleNames: true` and no source fields.
- **Open album** → the external album page, where "Download" lives; a cancel is
  started again from there, never with a Retry on the row.
- **Dismiss** iff settled.

Explanatory lines: "Asking again would hit the same problem — this one needs fixing
in lb-bot." when nothing above is offered; "Nobody had it this time. The swarm
changes — add it to the wishlist and lb-bot will keep looking every few hours."
above a wishlist button, so never on a `refusal: "other_versions"` row. That row's
headline is checked before `failureKind`'s (its `failureKind` stays `no_source`), and
is the same wherever a client draws the fill, a row only lb-bot knows from
`/lb/activity` included. Three ledger rules go with the table: a **failed poll is
not an answer** (the row keeps its state and gains the "can't reach" line;
`unknown` is never inferred from an error), `unknown` from lb-bot is **bounded
patience on the clock** (a 30 s grace after the tap, then two minutes continuous
before `gaveUp`), and **expiry is a settle, never a delete**, measured from the
row's last progress.

**A stalled placement is the `needs_match` row.** lb-bot
marks a gap whose tracks downloaded but were never filed into the album (no track
has entered `downloaded` for 30 min) as `status: "failed"` with
**`stalledPlacement: true`**, `failReason: "stalled_placement"` and a `failDetail`
sentence saying what to do; the flat fill summary carries them as `failureKind` and
`reason`, and the `/lb/gap` view as they are. Both clients map such a gap onto the
"failed · `needs_match`" row of the table above, whatever the `failureKind` rules
would otherwise say: `failDetail` is the sub-line (never the raw
`stalled_placement` token), Dismiss, **no Retry**. In the gap sheet or modal it
offers **no search, fetch, fill or auto action** (no "Search again", no "Fill
{n} tracks", no Auto / "Pick the best source for me"): the files are already here,
so a fresh source search would only fetch them again. The remedies are **Recheck**
(`POST /lb/gap/rescan`, for files that are in fact already in place) and **Open in
lb-bot** (`webUrl`), where the Reconcile and Pick-the-release actions live.
`stalledPlacement` absent means false.

**So is a pending match.** A gap at `status: "picking"`
with some track `downloaded` is lb-bot's `needs_match` bucket, not a picker waiting on
the user: once no search and no transfer is in flight, it settles into the same
"failed · `needs_match`" ledger row (never needsPick; Dismiss, no Retry). The gap sheet or
modal makes **Open in lb-bot** the prominent action, but — unlike a stalled placement —
still offers search, fetch and Auto for the tracks that are still missing. A `picking`
gap with no `downloaded` track is still needsPick. lb-bot ranks a failed or needs_match
bucket above in-flight transfers, so a gap can read `failed` or `picking` while tracks are
still `queued`/`downloading`: both clients hold the settle until the transfer ends.
**Announcing it:** a row that settles into needs_match —
stalled placement, pending match, or an album fill's own `needs_match` — is announced
"Downloaded {album} — needs sorting out in lb-bot", never "Couldn't get {album}"; the
link goes to lb-bot's `#/gaps/<groupId>` for a gap and to `#/downloads` for an album
fill (whose key at `needs_match` is an import-record id, not a review group).

**Gap track states.** A gap view's `tracks[].state` (lb-bot `_TRACK_STATE_BY_DECISION`)
is one of: `present` (in the library, not part of the gap), `missing` (not yet
picked), `picked` (approved, or picked and waiting on a source), `queued`,
`downloading`, `downloaded` (fetched, not yet filed — this is also lb-bot's
`needs_match`), `failed`, `cancelled`, `skipped`, `done` (placed or verified).
`cancelled` is the user's verdict, not a failure (it used to arrive as `failed`):
clients label it "Cancelled" and count it as finished for progress, but as neither
a success nor a failure.

**Progress counts** (one rule in both clients' gap sheet and Download Center row):
"{done} of {total}" and the percent count `downloaded`, `done`, `skipped` and `cancelled`
as finished; `total` is every track that isn't `present`; `failed` is counted apart; the
percent rounds half up.

**Gap track numbers** (one rule in both clients' gap sheet or modal). A gap view's
`tracks[]` rows carry `disc` beside `position` since 2026-10-10: an integer, always sent
by a current lb-bot, `0` when the disc is not known; an older lb-bot sends no field, and
a client reads that as `0`. `position` is the track's number on its own disc, so a
two-disc gap listed by position alone reads 1, 2, 1, 2. A gap shows the disc only when
some row has `disc > 1`: a row with `disc >= 1` is then labelled `<disc>-<position>`
(`2-1`), and a row with `disc == 0` keeps its bare position rather than claim a disc
lb-bot did not name. With no row above disc 1 nothing changes: a single-disc gap, and
any gap from an older lb-bot, reads as it did. The hub passes `disc` through untouched:
its projection of the gap view (§15, "`GET /lb/gap` is projected") only removes the
fields it names, `/lb/fills` is relayed as lb-bot answers it, and the `fill` frame
(§15.1) — the one gap shape the hub rebuilds field by field — is a flat summary with no
`tracks`.

### 15.3 The index mirror — `/lb/index/*`, `POST /lb/index`, and the `index` and `lb` frames

Every client keeps a **local copy of lb-bot's library index** (its `artists` and
`release_groups` tables: ~2.3k artists and ~68k rows on the library this was built
against) and keeps it current by pulling deltas. It exists so an artist page paints
its missing albums in the same frame as the owned ones, offline too, instead of
~10 s later behind a status probe and a discography read. lb-bot's side of the feed
(triggers, epoch, high-water mark) is documented in the
[lb-bot](https://github.com/illuminator69/lb-bot) repository's `CLAUDE.md`,
§ "The index change feed".

**Only lb-bot writes the index.** A client never writes a mirror row from a user
action: index, rescan and acquire go to lb-bot, and the mirror changes only when
the result comes back through the feed. Anything optimistic (a fill in flight)
stays in the fill ledgers of §15.1–15.2.

**The version is a sequence, not a clock.** lb-bot's SQLite triggers bump one
counter on every row written and stamp the new value on the one artist the row
belongs to (`seq`); a deleted artist leaves a tombstone with its own seq. Every
seq value belongs to exactly one key. The **epoch** is `"<WIRE_VERSION>-<16 hex>"`
and changes when seqs stop meaning what a cursor assumes — a new index DB, a
`WIRE_VERSION` bump (the shape or meaning of a wire row changed, including the
code-derived `effective_type`), or an index DB that went backwards (restored, or
lost commits to a power cut; lb-bot detects that with a high-water mark it writes
before any seq leaves the process). A client whose epoch differs throws its mirror
away.

#### `GET /lb/index/changes?since=<int>&epoch=<str>` → `GET /api/index/changes`

`since` defaults to 0; a non-integer or negative one is `400`. `epoch` is the
client's, or empty for "no check".

```jsonc
{ "epoch": "1-a1b2c3d4e5f6a7b8", "headSeq": 42, "scanVersion": 2, "ttlDays": 30.0,
  "items": [
    { "type": "artist", "key": "<artist mbid | nd:<navidrome id>>", "ndArtistId": "",
      "mbid": "", "name": "", "scannedAt": 0.0, "scanVersion": 0, "seq": 41,
      "rows": [ /* every release_groups row, in GET /lb/artist/discography's
                   snake_case row shape, ordered year, title -- unless
                   rowsTruncated, see below */ ] },
    { "type": "tombstone", "key": "nd:7", "seq": 42 } ],
  "nextSince": 42, "more": false, "artistCount": 2, "seqSum": 83 }
```

- `items` is every artist and tombstone with `seq > since`, in one stream
  **ordered by seq**, so a tombstone and the artist that supersedes it never arrive
  out of the order they happened in.
- A page is capped by **bytes**, not artists (lb-bot's `INDEX_CHANGES_MAX_BYTES`,
  2 MB, under the hub's 4 MB `PROXY_MAX_RESPONSE`), and always carries at least one
  item when any exist. `more` says items with a higher seq remain; `nextSince` is
  the last item's seq when `more`, else `headSeq`.
- **A single artist can itself be over the cap.** The "always at least one
  item" rule above otherwise had nothing to stop one prolific artist's own `rows`
  from exceeding `INDEX_CHANGES_MAX_BYTES`, and past that the hub's
  `PROXY_MAX_RESPONSE`, which no retry could ever clear. When that happens, `rows`
  is cut to fit the same page budget and the item additionally carries
  **`rowsTruncated: true`** and **`rowsTotal: <n>`** (the full, untruncated count).
  Both are absent on every normal-sized item. lb-bot logs a warning server-side
  when this fires; **neither client stores or renders these fields yet** — a
  truncated artist's mirror entry is silently incomplete there (missing its
  newest release-groups, since rows are cut in `ORDER BY year, title` order) until
  something re-fetches its full discography. That is a known, accepted gap on the
  client side, not something the feed hides.
- `artistCount` and `seqSum` (`COUNT(*)` and `SUM(seq)` over `artists`) are for the
  drift check below. Head, items, count and sum are one snapshot.
- **Nothing computed at read time is on the wire as a fact.** There is no `stale`:
  the envelope carries `scanVersion` and `ttlDays`, each artist its `scannedAt` and
  `scanVersion`, and a client computes
  `now − scannedAt > ttlDays·86400 || scanVersion ≠ envelope.scanVersion` itself,
  so it cannot drift while nothing is written. lb-bot's own background worker
  rescans an aged row somewhere between 1× and 1.25× the TTL (a stable per-key
  jitter, so one bulk build does not age out on one day), so a client may show a
  row stale for up to a quarter-TTL before its rescan arrives. That is expected,
  not drift.
- **Resync.** When `epoch` is non-empty and not the server's, or `since > headSeq`,
  the answer is `{ "resync": true, "epoch", "headSeq", "scanVersion", "ttlDays" }`
  with no items. The client clears its whole mirror, adopts the new epoch, sets its
  cursor to 0 and pulls again from `since=0`. This is the **only** answer that wipes
  a mirror.
- **`503 {"error": …}` from lb-bot** means it could not record its high-water mark
  (a read-only `/config`). Treat it like the hub's `503 busy`: back off, cursor
  untouched.

An artist with no scan behind it is still an artist on the feed: lb-bot gives any
release row it holds without a parent (a fill landing for an artist it never
scanned) a stub parent with `scannedAt: 0, scanVersion: 0`, which reads as stale
and is what its background worker rescans next.

#### `GET /lb/index/keys` → `GET /api/index/keys`

`{ "epoch", "headSeq", "keys": [ {"key", "seq"}, … ] }` — every artist, no
tombstones (a tombstoned key is simply absent). ~120 KB. Read only when the drift
check fails.

#### How the hub proxies them

Both routes are `cache: False` **and** `coalesce: False` (a spec key these two
introduced; absent means the usual sharing of identical in-flight `GET`s). A client
pulls because it was just told the head moved; a cached page, or an in-flight read
it joined that started before the write, answers with the *old* head and leaves
the client one push behind until the next trigger. An up-to-date pull is ~100 B, so
sharing buys nothing worth that. They run in their own one-slot **sync pool**
(`PROXY_SYNC_INFLIGHT = 1`): not the default pool, where a pull would queue behind
150 s source searches, and not the fast pool, where a client pulling its mirror
from zero — dozens of 2 MB pages back to back — would starve the status polls that
pool protects. A second device pulling at the same moment waits
`PROXY_QUEUE_TIMEOUT_FAST` for the slot and is then told `503 {"busy": true}`, and
backs off with its cursor untouched.

#### `POST /lb/index` — lb-bot's head moved (inbound)

lb-bot POSTs `{ "seq": <int ≥ 0>, "epoch": <non-empty string ≤ 64 chars>,
"progress"?: {"unindexed", "total", "failed"?, "current"} }` (`progress` since Worbus P1, §15.7;
`failed` since B-332) from one
dedicated sender thread: it polls its head every second, sends on the leading
edge at most once per 2 s (a trailing debounce would never fire during a steady
bulk build), retries until a 2xx, and sends once at boot even if nothing changed.
It is deliberately **not** `/lb/notify`: that clears every library cache on the
hub and makes both clients refetch their whole library, which during a bulk index
build would happen every 2 s — and its field whitelist would drop these fields
anyway.

- Same bearer check as `/lb/fill` (`401` on a bad token), exact-path match (so the
  proxied `/lb/index/changes` and `/keys` fall through), `405` on anything but
  POST, `400` on a malformed body (a `bool` is not a seq).
- When the head moved (`seq` or `epoch` differs from the stored hint), the hub invalidates
  **only** `GET /lb/artist/discography` — the clients' network
  fallback when an artist is not mirrored — and, since 2026-10-04, `GET /lb/overrides`
  (its `toCheck` list depends on scan results, §15.4); never `LB_LIBRARY_ROUTES`. A push
  that moved only `progress` invalidates nothing. `index`
  is not a library event, any more than `fill` is. Because cache generations are
  per route (§15.1), a push voids only a discography read in flight: a 45–150 s
  `/lb/album/sources` or a six-hour MusicBrainz read that is upstream across a push
  still caches. (With the original proxy-wide generation, a build's push every 2 s
  stopped every read slower than 2 s from ever being cached.)
- It stores the hint (`lbIndex`, persisted in `state.json`; saved at once are a new
  epoch and a `progress` that appears, goes or reaches `unindexed: 0`; other pushes
  at most every `LB_INDEX_SAVE_THROTTLE` = 10 s, with one trailing save that long
  after the last throttled push, so a crashed hub loses at most 10 s of hint; a
  graceful stop flushes the rest) and broadcasts
  `{ "t": "index", "seq", "epoch", "progress"? }`, rebuilt from the validated hint.
  The hint is what the **last** push said: a push without `progress` leaves none,
  and a push that moved only `progress` (same seq) is stored and broadcast all the
  same. A malformed `progress` is dropped and the push still accepted (§15.7). A
  client may skip its pull on an `index` frame whose `seq` (same `epoch`) is not
  past its own cursor: only the progress moved.
- Like the other two inbound routes, the bearer check alone marks lb-bot available
  (below) — before the body is validated.

#### What `welcome` carries: `lb` and `lbIndex`

- **`lb: { available, routes, webUrl, downloads? }`** is always present on a hub that has the
  mirror: the hub's own verdict on lb-bot, exactly the `routes` list `/lb/status`
  returns, the `webUrl` link (§15) and, when lb-bot's health reported it, its
  `downloads` mode (§15.7), so a client can gate its lb-bot surfaces
  without first awaiting a `/lb/status` round trip. With `LBBOT_URL` unset it is
  `{ available: false, routes: [], webUrl: "" }` — and `/lb/status`'s
  `{configured: false}` answer carries the same `routes: []`, so the two never
  disagree.
- **`lbIndex: { seq, epoch, progress? }`** appears once the hub has heard a push, and survives
  a hub restart (`progress` with it, until lb-bot's next push says otherwise). The hub keeps
  `progress` while lb-bot is unavailable; a client shows the bar only while `lb.available`. It is **only a hint**: a client pulls on **every** `welcome`
  regardless, because an up-to-date pull costs ~100 B and a push missed while the
  hub was down would leave the hint stale. This is the "client closed for days"
  path.
- An **older hub** sends neither. A client then keeps probing `/lb/status` as
  before, and a `404` from `/lb/index/changes` means "this hub has no feed" —
  skip quietly until the next `welcome`, and serve every page from the network
  path.

Right after a hub restart, the first `welcome`s wait up to
`LB_PROBE_STARTUP_WAIT` (3 s) for the hub's first probe, so a client reconnecting
the instant the hub listens is not told a healthy lb-bot is down. A wait that
expires ends the waiting for everyone; the late verdict then arrives as an `lb`
frame.

#### The `lb` frame — the verdict changed

`{ "t": "lb", "available": bool, "routes": [...], "webUrl": "...", "downloads"?: "on"|"off" }`,
the same object as `welcome.lb`, broadcast **only when that object changes** (the
verdict, or since Worbus P1 lb-bot's `downloads` mode); an unchanged object sends
nothing. Without it `welcome.lb` would be a connect-time snapshot,
and a client that trusts it (and so stops probing `/lb/status`) would never notice
lb-bot coming up or going away while it stays connected. Clients apply it exactly
like `welcome.lb`. The verdict moves from **three** sources, all through one
function (`LbProxy._set_available`):

1. **The hub's own probe**, at start and every `LB_PROBE_INTERVAL` (60 s): the
   `/lb/status` upstream with its 404 fallback, but with no pool slot and no cache
   (through the default pool it would queue behind four source searches and a
   probe that cannot tell busy from down would call lb-bot down), and
   `LB_PROBE_TIMEOUT` = 4 s on `/api/health` so an lb-bot that *hangs* reads as
   down in seconds. The `/api/summary` fallback keeps the route's own timeout: on
   an older lb-bot it is a genuinely heavy read.
2. **An authenticated inbound call** — `/lb/notify`, `/lb/fill` or `/lb/index`.
   This only ever moves the verdict to *true*; the probe is what notices lb-bot
   going away. The token is the shared `HUB_TOKEN`, so **any holder of it** (every
   device) can flip `available` to true, and broadcast one `lb` frame, by posting
   to an inbound route; the next probe corrects it within 60 s. Harmless — the
   frame grants nothing a device could not already read — but know it when a log
   says lb-bot "came back" while it was down.
3. **A client's `/lb/status` read** that went upstream (not a cache hit).

So a flapping lb-bot can produce two `lb` frames close together (a probe saying
down, then a push or a client read saying up). They are built at the moment of
the change and arrive in order.

`downloads` moves only with sources 1 and 3, and only on a 200 health answer: that
answer's `"on"`/`"off"` is taken, anything else (absent, another value, a body that
is not a JSON object) removes the key. A failed probe or a dropped connection says
nothing about the mode, so it is **kept** while lb-bot is unreachable, and a push
that marks lb-bot alive again (source 2) advertises the mode it had. A hub that has
not yet had a 200 from lb-bot since it started sends no `downloads`; it is not
persisted.

#### How a client applies the feed

- **When to pull:** on **every** `welcome`, on **every** `index` frame, and every
  15 minutes as the backstop. One sync in flight at a time; a trigger arriving
  during one queues one follow-up.
- **Apply a page in one local transaction.** Per artist, replace *all* its rows at
  once, so a client never holds a half-updated artist — and only if the item's
  `seq` is greater than the seq held locally for that key, which makes duplicates
  and out-of-order delivery harmless. A tombstone deletes the key only if its `seq`
  is greater than the local one. After the commit, `cursor = max(cursor,
  nextSince)`; loop while `more`. A page that says `more` but does not move the
  cursor ends the pass.
- **Failure:** on `503` (busy), `502`/`504` or a network error, back off and leave
  the cursor and the rows exactly as they were.
- **Drift check**, once per pass after the final page: compare the local artist
  count and seq sum with that page's `artistCount`/`seqSum` (the final page's
  snapshot, so a bulk build running meanwhile does not cause repair loops). On a
  mismatch fetch `/lb/index/keys`, delete local keys the server no longer lists,
  and for keys whose server seq differs from the local one (or that are missing
  locally) rewind `cursor` to `min(their server seqs) − 1` and pull again — at most
  once per sync. There is no per-key fetch route, so the repair re-reads everything
  above that point; on a large mirror one drifting low-seq key means most of the
  index again. **Never wipe for drift.**
- **Lookup by Navidrome id** must reproduce lb-bot's `_index_get_artist` exactly:
  the mbid key first when the caller has an mbid; otherwise the rows where
  `key == "nd:" + id` or `ndArtistId == id`, ordered `scannedAt` descending then
  `key` (binary order). That is what makes the brief two-row state during an
  `nd:` → mbid key swap resolve the same way on every client and on the server.
  An empty id must match nothing.
- `stale` is computed on the client (above). A mirror row carries no `scan` record:
  rescan progress and a failed scan's reason still come from
  `GET /lb/artist/discography` and the `artistScanned` library event.
- **The mirror is local data and renders whatever `available` says** — offline, or
  with lb-bot down, an artist page still shows what the last pull knew. Only a
  disabled or unconfigured hub means "forget what the hub said".
- An artist the mirror does not hold falls back to `GET /lb/artist/discography`,
  as it did before the mirror existed.

### 15.4 Artist MBID overrides and the listening mirror

Added 2026-10-04; route rows are in the §15 table.

**Artist MBID overrides.** A library artist's MusicBrainz id normally comes from Navidrome's file
tags, or from lb-bot's own name-search guess when there is no tag. An override is the user's pick, stored in
lb-bot (`artist_overrides`) and followed by every consumer there. `GET /lb/overrides` answers
`{"artists": [{ndArtistId, mbid, name, tagMbid, setAt}], "toCheck": [{ndArtistId, name, kind, mbid, albums}]}`.
`toCheck` lists untagged album artists whose guess matched none of their owned albums (`kind: "unmatched"`)
or that have no MBID at all (`"unresolved"`); it is **absent**, not empty, from an older lb-bot and whenever
Navidrome's artist list is unavailable, and a client then shows no list. The client rule is
`effectiveArtistMbid(ndId, tagMbid) = overrides[ndId]?.mbid ?? tagMbid`, used wherever an artist MBID feeds
an lb-bot call.

A set carries a bare UUID (a URL is a 400) and answers `{ok, mbid, name, task_id}`; the answered `mbid` is
the one to use (MusicBrainz merges artists). lb-bot starts the discography scan itself.
**`task_id: ""` means lb-bot deliberately started no scan, and the client must not start one**: it answers
that when the MBID's discography is already held by another live library artist (a scan from this artist
would re-file that row against the wrong albums), when a remove leaves nothing resolvable, and for an artist
Navidrome no longer lists. `POST /lb/artist/discography` applies the same check **for an artist that has an
override** and answers `task_id: ""` with `covered: true`; only `covered: true` supports the sentence "this
discography is shared", and a blank `task_id` without it says only that lb-bot did not start the scan.
Errors pass through the hub unchanged: 400; 404 `code: "unknown_mbid"` /
`"no_override"`; 409 `code: "busy"` (a fill for that artist is in flight, including a placed fill not yet
verified, so up to about 11 minutes); 502 `retryable: true` (MusicBrainz or Navidrome's artist list
unavailable — nothing stored).

**Listening.** lb-bot mirrors the configured user's ListenBrainz listens into its own SQLite file
(`listens.db`) with one background writer: a first backfill (paged, resumable across a restart), a pull
every 10 minutes, and a daily catch-up of the trailing 14 days for listens submitted late. The routes only
read. `period` is one of `7d`, `30d`, `90d`, `365d`, `all`; `tz` is an IANA zone name from the client
(lb-bot's container runs in UTC). `status.state` is `off` (no ListenBrainz user), `importing`, `ready` or
`error` (the last sync failed; stored rows are still served). `owned` on a listening row means the library
holds the album: lb-bot's index says so, or Navidrome's album list has it by release MBID or by the same
artist and title. A route that cannot decide ownership answers 503 rather than a 200 that reads as
"nothing".

**Why `summary` and `unowned` are neither cached nor coalesced.** The hub cannot know when lb-bot's mirror
changes. A cached or joined answer taken mid-import was handed to a client that re-read at the moment the
import ended, which then showed partial totals as final. lb-bot keeps its own consistent memo of the
aggregation and joins ownership per answer, so the hub's copy bought nothing. `status` and `recent` stay
coalesced (two clients' polls share one fast-pool slot).

**Fresh rider.** Rows of `GET /lb/fresh-releases` gain `artistPlays` (int): all-time plays of the row's
artists in the listens mirror, 0 when none or while the mirror is off or importing. The route is still
cached 60 s, so the field can lag the mirror by that long. A client offers its "Artists you play" scope only
when some row has `artistPlays > 0`: the wire cannot tell "none of your artists released" from "the mirror
is off".

**Version skew.** An lb-bot older than the hub answers the new GETs `404` with no `code` and the new POSTs
`405` (its catch-all route is GET-only); the hub relays both, caches neither and invalidates nothing.
A client treats a code-less 404 or a 405 as "this lb-bot is older": a screen opens to one plain sentence, a
control inside a page is hidden after the first such answer. A newer lb-bot behind an older hub is simply
not advertised, and the surfaces stay hidden. A hub timeout on a write is `504 {"busy": true}` and does not
say whether lb-bot stored it; the overrides map heals on the next `index` frame. The Worbus P1 fields (`downloads`,
`progress`, `unresolved`, `scan` counts, `findIt`, a scan by `nd_id`) follow the same rule from the other
side: absent means an older lb-bot or hub, and the client behaves as before (§15.7).

**Refresh About.** `GET /lb/meta/artist|album` with `refresh=1` bypasses the hub's cache and coalescing for
that read and stores the fresh answer under the ordinary key. lb-bot answers 502 `retryable` and keeps its
stored entry when a source did not answer; `found: false` is stored and answered only when the sources
answered and had nothing.

### 15.5 Album release override, cover, artist name merge, "download all files" and "download it anyway"

Added 2026-10-12; route rows are in the §15 table. The wire is **additive**:
an older lb-bot answers the new GETs `404` with no `code` and the new POSTs `405`, and a client treats that as
§15.4 does ("this lb-bot is older": a screen says so in one muted sentence, a control inside a page hides after
the first such answer, never an error state). A `404` that carries a `code` is lb-bot's own answer. Every error
body has an `error` string a client may show as is. Request keys are snake_case, response fields camelCase; ids
are `album_id` / `albumId` (a **Navidrome album id**), `nd_id` / `ndArtistId` (a Navidrome artist id),
`release_mbid`, `rgid`, `mbid` (bare UUIDs; a URL is a 400) and `id` (an override or merge id lb-bot mints,
opaque). No filesystem path is ever on the wire: files are named by title, albums by artist and title.
Clients gate the album surface on the advertised string `POST /lb/album/override` and the merge surface on
`POST /lb/artist/merge`.

**What it is.** *Album override:* for an album the library owns, the user picks which MusicBrainz release
it is. lb-bot **retags the album's files** to that release (release id, disc and track numbers and totals,
titles, date: tags only, never a rename or a move), keeps the previous tags so the change can be undone, and can
save a chosen Cover Art Archive image as the album's `cover.jpg`. *Name merge:* Navidrome keys artists by
**name**, so "Belle & Sebastian" and "Belle and Sebastian" are two artists even with one MusicBrainz id; lb-bot
retags the variant spelling's files to the kept name (undoable) when both entries resolve to the same
MusicBrainz artist. State lives in lb-bot (`library_index.db`) and is reached through the proxy.

**Navidrome must report real paths.** Navidrome hands a Subsonic client a *synthesized* path per song unless
"Report Real Path" is on for that client's player. `preview`, `apply`, `cover` and `remove` (and the merge's
preview and apply) answer **409 `{"code":"files_unreachable","reachable":n,"total":m}`** when lb-bot cannot find
every one of the album's files inside its own music folder; the `error` text names the remedy (turn the setting
on for the lb-bot player in Navidrome's Players settings). All or nothing: a retag of part of an album would
split it in two. A client shows lb-bot's `error` text as for any code it does not know.

#### Album override

```
AlbumState = {albumId, artist, album, releaseMbid ("" when untagged), rgid ("" when lb-bot cannot tell),
              tracks: [{disc, track, title, duration}] (as tagged, ordered), override: null | OverrideRow}
OverrideRow = {id, state: "applying"|"applied"|"failed"|"removing", releaseMbid, prevReleaseMbid ("" when the
              album was untagged), rgid, artist, album, albumId (the album's CURRENT id, "" while Navidrome
              has not indexed the retagged album), coverUrl ("" when none was chosen), setAt (epoch s),
              done, total (files written / to write), failures: [{title, reason}]}
Cover   = {thumb, full, releaseMbid ("" for a release-group image), source: "release"|"release-group"}
Preview = {albumId, releaseMbid, release: {title, disambiguation, year, country, format, trackCount, discCount},
           files: [{from: {disc, track, title}, to: {disc, track, title} | null, basis, changed}],
           matched, unmatched, missing: [{disc, track, title}]}
```

| Route | In | 200 body |
|---|---|---|
| `GET /lb/album/override` | `album_id` **or** `id` | `AlbumState` |
| `GET /lb/album/covers` | `rgid`, `release_mbid` (either or both) | `{"covers": [Cover]}` |
| `POST /lb/album/override/preview` | `album_id`, `release_mbid` | `Preview` |
| `POST /lb/album/override` | `album_id`, `release_mbid`, `cover_url`?, `force`? | `{ok, id, state: "applying"}` |
| `POST /lb/album/cover` | `album_id`, `cover_url` | `{ok, id}` |
| `POST /lb/album/override/remove` | `id` | `{ok, id, state: "removing"}` |

- **`GET album/override`**: with `album_id` it describes that album and carries the override row whose album it
  is; with `id` it describes the row's album, which is what a client **polls** after apply or remove, because
  the album id it started from is dead. 404 `unknown_album` when Navidrome has no such album; 404
  `no_override` for an unknown `id`: **after a remove finishes the row is gone, so this 404 is how a poll learns
  the remove completed.** `rgid` may be `""` (an untagged album of an artist lb-bot has not indexed); the client
  then resolves a release group through `GET /lb/album/lookup` (answer validated against artist and title;
  declining is fine) before listing editions with `GET /lb/album/releases?rgid=` and
  `GET /lb/album/tracklist?release_mbid=`, which are unchanged. A pasted release MBID or a
  `musicbrainz.org/release/<uuid>` URL is accepted by the picker (the client extracts the UUID).
- **`covers`**: the chosen release's own front first, then the release group's fronts, de-duplicated, at most
  12. `[]` means the Archive has none; 502 `retryable` that it did not answer. `thumb` / `full` are public Cover
  Art Archive URLs the client loads directly. For a release that is not one of the listed editions (a pasted id)
  a client asks with `release_mbid` alone; lb-bot then derives that release's own group. `cover_url` on apply or
  cover must be one of the `full` URLs `covers` answered (lb-bot fetches only from `coverartarchive.org` /
  `archive.org`; anything else is a 400).
- **`preview` writes nothing.** `basis` says how a file was matched to its slot: `mbid` (recording id tag),
  `exact` / `prefix` / `contained` / `fuzzy` (title), `duration`, or `""` for a file with `to: null`. `changed`
  is false when the file already carries exactly the slot's numbers, title and release id. A file with no slot
  is **left untouched** by an apply; Navidrome will list it as an album of its own, and the client says so
  before the user applies.
- **`apply`** answers at once and works in the background. Applying to an album that already has an override
  replaces the release on the **same row**; the undo record keeps the tags from before the first apply.
  `applied` with a non-empty `failures` is a partial result. A job that wrote **nothing** (`done == 0` after its
  last write) ends `failed` at once. **`cover`** changes the cover alone (the release stays), creates or updates
  the row, so the change is listed and undoable like any other; it is synchronous. **`remove`** restores every
  tag it changed and the previous cover (or deletes the `cover.jpg` it wrote when there was none), in the
  background; a remove that restored some files but not all ends `failed` after the same closing steps.
- **`applying` becomes `applied`** once every file is written **and** Navidrome has indexed the album again, or
  60 seconds after the last write, whichever comes first; so usually `applied` already carries the new
  `albumId`. While lb-bot waits for the index, `done == total` and the state is still `applying`. A client must
  still handle `applied` with `albumId` `""` (the 60 s ran out). A remove's row disappears (404 `no_override`)
  on the same condition. lb-bot then sends the ordinary **library notification** (`/lb/notify`, the `library`
  frame); there is no new frame.
- **Errors**: 400 missing or malformed id / MBID / `cover_url`; 404 `unknown_album`, `no_override`,
  `unknown_release` (MusicBrainz has no such release); 409 `busy` (a fill for the album is in flight); 409
  `in_progress` (an apply or remove is already running for it); 409 `poor_match` with `matched` and `total`
  (fewer than half the album's files have a slot on the chosen release and `force` was not `true`: the client
  asks for a confirmation that names both numbers and resends with `"force": true`); 409 `files_unreachable`;
  502 `retryable` (MusicBrainz or Navidrome did not answer, nothing written). `force` is a **JSON boolean**; the
  hub forwards body values untouched.
- **Restart.** lb-bot restarted mid-apply: the row reads `failed` ("interrupted") and `remove` restores what was
  written.

#### Artist name merge

```
MergePreview = {into: {ndArtistId, name}, from: {ndArtistId, name}, mbid, albums, files,
                sample: [{album, tracks}] (at most 10 albums)}
MergeRow     = {id, state: "merging"|"merged"|"failed"|"undoing", into: {ndArtistId, name},
                from: {ndArtistId, name}, mbid, done, total, failures: [{album, title, reason}], setAt}
```

| Route | In | 200 body |
|---|---|---|
| `GET /lb/artist/merge/preview` | `nd_id`, `from_nd_id` | `MergePreview` |
| `POST /lb/artist/merge` | `nd_id`, `from_nd_id` | `{ok, id, state: "merging"}` |
| `GET /lb/artist/merge` | `id` | `MergeRow` |
| `POST /lb/artist/merge/undo` | `id` | `{ok, id, state: "undoing"}` |

`nd_id` is the entry whose **name is kept**; `from_nd_id` the spelling that is rewritten. (`from.ndArtistId` is
the rewritten spelling's id at merge time, dead once Navidrome re-indexes; it lets a second device tell which
local artist to re-read, and a client may ignore it.) lb-bot merges only two library artists whose **effective**
MusicBrainz id (the user's override first, the tag second) is the same and not empty, so an artist override is
how two differently-tagged entries become mergeable. A merge is a **substitution of values and nothing else**:
in every key the merge reads (canonical and alias, album-artist and track-artist) each value that folds equal to
the `from` name becomes the kept name; other values and their order stay; no key is added or deleted. Folders
are not renamed; what changes is what Navidrome lists, and the library notification follows. `merging` becomes
`merged` on the same rule as `applying` (writes done and a scan finished, or 60 s); an undo's row disappears
(404 `no_merge`) likewise, and the poll ends on that 404.

Errors: 400; 404 `unknown_artist` (Navidrome lists neither), `no_merge`; 409 `different_artists` (the effective
MBIDs differ or are empty), 409 **`collaboration`** (the two entries are not in one merge set, below), `busy`
(a fill for either is in flight), `in_progress`, `files_unreachable` (the `from` artist's albums); 502
`retryable`. A job that wrote no file ends `failed` at once.

#### `GET /lb/overrides` gained three fields

```
"albums":   [OverrideRow]   every album override, newest first
"merges":   [MergeRow]      every merge that can still be undone, newest first
"siblings": [{"mbid", "artists": [{ndArtistId, name, albums, collab}]}]
```

**Absent is not empty.** Each of the three is absent when lb-bot could not work it out (a client reads a missing
field as "no list") and `[]` when there is nothing; an older lb-bot sends none. `artists` and `toCheck` are
unchanged (§15.4). A **`siblings` group is a merge set**: two or more library artists with the same effective
MBID that can be merged into one another. Names that fold alike are always in one set; an entry that is a
*collaboration credit* of another same-MBID entry (its name splits into several acts and one act is the other's
whole name: "JPEGMAFIA × Danny Brown" beside "JPEGMAFIA"; "and", "×", "&", "、", "と" and a leading "The" are
read as joiners) forms its own set per fold-equal name, and among the non-credits a name of several acts is
never in one set with a name of one act. An artist id is in at most one group, but **two groups may carry the
same `mbid`**, so a client finds a group by the artist id it contains, never by `mbid`. Within a group the entry
with the most albums comes first. `collab` is absent (false) on every listed entry of a current lb-bot and is
kept for a build before this rule; a client offers "Merge into one name" only between entries that are not
`collab`. The `409 collaboration` refusal uses the same definition and also asks the two names directly.

**How the hub treats them.** `GET /lb/album/override` and `GET /lb/artist/merge` are polled, so they are never
cached; the hub does flush its `GET /lb/overrides` copy on **every** answer lb-bot gives to either (200 and 404
alike: a 404 `no_override` / `no_merge` is how a finished remove or undo is seen), but not on a 5xx or the hub's
own error. So the list a client reads when its job ends is read fresh, including after a `failed` end that no
notice announces. `GET /lb/overrides` is also flushed by `/lb/notify` (the `library` frame), by `/lb/index`
(§15.3) and by any 2xx of the five mutating POSTs (`album/override`, `album/cover`, `album/override/remove`,
`artist/merge`, `artist/merge/undo`; they also flush `GET /lb/artist/discography`); `preview` flushes nothing.
`GET /lb/album/override` takes the fast pool only when the request carries `id` (a status poll); with `album_id`
it is an album read from Navidrome that can cost a MusicBrainz request and shares the default pool.
`GET /lb/artist/merge` is on the fast pool. Both polls keep the default timeout; every other new route takes
`PROXY_SLOW_TIMEOUT` (45 s), the two undo POSTs and `POST /lb/artist/merge` included: lb-bot plans the whole merge, or stats every file on record
before an undo, before it answers, and a hub 504 would leave a running job that no client follows.
Error statuses and bodies (400/404/409/502 with `code`, `matched`, `total`, `reachable`) pass through unchanged. While a client follows a job, other reads of `/lb/overrides` therefore go upstream instead of to the
60 s copy; that is the stated cost.

**`covered` beside a blank `task_id`.** `POST /lb/artist/override` and `.../remove` (§15.4) answer
`"covered": true` beside a blank `task_id` when no scan was started because the MusicBrainz artist the library
artist now resolves to is a row another live library artist holds. It is absent in every other case. A client
may say "shares its discography with another artist" of a blank `task_id` **only** when it reads this.

#### "Download all files in this folder"

A whole-album download used to ask a source folder for every file in it. lb-bot now asks a folder **only for the
release's tracks when the folder has them all**, and reports when a source has more.

- **`GET /lb/album/sources`**: each source row may carry **`extraFiles`** (integer): the audio files lb-bot has
  seen in that folder that a plain download will not ask for. It is `0` unless every track of the release is
  paired with a file of the folder, then the seen files less the paired ones. **Absent** when the tracklist is
  not known; a client reads absent as "nothing to say". It counts the files the search returned, which can be
  fewer than the folder holds. `fileCount`, `coverage`, `coverageFull`, `coverageDetail` and `files` are
  unchanged. A client computes nothing from `files` or `fileCount` itself.
- **`POST /lb/album/download`** body gains **`allFiles`** (boolean, default false): ask the folder I picked for
  every audio file in it. Only with `sourceUsername` (a click on a source); `allFiles: true` without it is a
  400 `{"error": "allFiles needs a picked source (sourceUsername)"}` and nothing starts. It is consent for **that
  folder only**: after a switch to another source the new source is asked for the release's tracks only. What is
  *filed* does not change: the import files an extra only when the album was shown and the file's own tags name
  the album.
- **The answer echoes `allFiles`** (boolean) on every 200 of this route: for a new fill what was asked; for
  `existing: true` (a fill already running) what **that** fill was started with. An older hub drops the key from
  the body without a word, so the echo is how a client knows: it asked for all and reads `allFiles` false or
  absent, so it says lb-bot is downloading the album's tracks only and never claims "all files".
- **The fill view** (`GET /lb/album/status`, each album in `GET /lb/fills`, and the pushed `fill` frame below)
  gains `allFiles` (the fill's current source was asked for every audio file at the user's request; false after
  a switch) and `leftOut` (integer: audio files of the current source's folder, the peer's full listing read at
  the download, that were not asked for; `0` when the folder was asked whole). `total` stays "files asked
  for". Old ledger rows read `false` / `0`.
- **The pushed frame.** `_lb_fill_frame` (§15.1) rebuilds a fill push field by field, so a field reaches a client
  in a frame only if it is listed: `leftOut` is in the integer fields and `allFiles` in the boolean ones
  (2026-10-12; before that they arrived on polls only). Semantics unchanged: a key the push does not carry is
  **omitted** from the frame (absent is not `0` or `false`), and a non-numeric `leftOut` is dropped like the other
  integers.
- The client rows: with `extraFiles > 0` the row keeps its primary download ("the album's tracks") and adds a
  quiet "N more files in this folder" (singular "1 more file") and a second, visibly secondary action "Download
  all M files" (`M = fileCount`) that sends the same request plus `allFiles: true`. Where a client already shows
  a status line for a running or finished album download, `leftOut > 0` adds "N other files in the folder were
  left out".

#### "Download it anyway"

Added 2026-12-17. A whole-album download passes over a folder whose audio files are **all named as other versions
of the release's tracks** (live takes, demos and the like). When that folder is the one a person **picked**, the
fill fails `no_source` and its row says why in `refusal: "other_versions"`; an automatic fill that passes over
every folder fails `no_source` with `refusal: ""`. "Download it anyway" is an admin's explicit word that such a folder is wanted all the
same. It is never inferred, and never set by the wishlist, the automatic retry, a source switch or failover, a
plain Retry or Pin.

- **`POST /lb/album/download`** body gains **`overruleNames`**: JSON `true` and nothing else (any other value is
  not the request; the hub passes the key as sent and lb-bot decides). It comes in exactly two shapes:
  - *the picker's row*: with `sourceUsername` **and** `sourceFolder`. `sourceUsername` without `sourceFolder` is a
    400 `{"error": "overruleNames needs the picked folder (sourceUsername and sourceFolder)"}`. A folder is never
    forced by a peer's name alone.
  - *the failure card*: with **neither**. lb-bot takes the peer and the folder from that release's ledger row, read
    before the new fill clears it, and only when the row is `forceable`. Otherwise 409 `{"ok": false, "code":
    "force_stale", "error": "That source is no longer on record. Search again and pick it."}` and nothing starts.
- **What it changes.** For the picked folder only: it is asked for every audio file (as `allFiles` asks, so the row
  reads `allFiles: true`, `leftOut: 0`), and its files are filed even where their names say another version. Each
  such file is filed in the album as `<number> - <title>` under **its own title**: its own title tag when that tag
  itself names another version of the track, or when the file's name does not; otherwise the title its file name
  gives (the reading that begins with the track's title and names another version: "Deep Diving (Live)" from
  `After - Deep Diving (Live).flac`; else the name's most literal reading); the track's own title only when the
  name gives no title text. It is never filed under the track's bare title while its name names another version.
  It carries the album's release ids, disc and track number, and the track's recording id only when its own id tag
  or its fingerprint confirms it. A file of the folder that pairs without the override is filed as any file is.
  So a forced album of live takes is in the library holding them under their own titles, and the album's own
  tracks may still count as missing (takes as long as the tracks can be counted as the tracks by the next scan).
  While its files keep their own recordings, a later request for the same album is not refused 409 `owned` on
  those files' say-so and the album's wishlist row stays; when every such file carries its track's own recording,
  the album is held and the row is removed, as for any fill. Fewer than half of the album paired files nothing,
  as without it. A folder the fill moves on to (another of the walk's folders, a switch, a failover) is asked as usual.
- **The answer echoes `overruleNames`** (boolean) on every 200 of this route: for a new fill what was asked; for
  `existing: true` what **that** fill was started with. `allFiles` keeps its own echo. A client reads it so:
  `existing: true` with the echo false → "This album is already downloading. That download was not changed.";
  the echo **absent** (an older server, or a hub that dropped the key) → "This server did not take the request to
  download it anyway." and it claims nothing about how the files are filed; 409 `force_stale` → lb-bot's `error`.
- **The fill view** (`GET /lb/album/status`, each album in `GET /lb/fills`, and the pushed `fill` frame) gains
  `refusal` (string: `"other_versions"` when the picked folder was passed over for its names, `""` otherwise; every
  caller), `forceable` (boolean: lb-bot still holds that folder, so the request with no source can take it; **admins
  only**, removed from a non-admin's answer, and the frame goes to admins only) and `overruleNames` (boolean: the
  fill's current source was taken at the person's word; false after a switch, like `allFiles`). Old ledger rows read
  `""` / `false`. `GET /lb/activity`'s request rows gain `refusal` (and no `forceable`: those rows carry no buttons).
- **The pushed frame.** `forceable` and `overruleNames` are in the frame's boolean fields. `refusal` is a string
  with a rule of its own: it is copied **whenever the push has the key, the empty string included** (the other
  strings drop an empty value), cut at 200 characters, and dropped when it is not a string. A client keeps a
  field's last said value while a frame leaves it out, so a refusal that has ended has to be sayable as `""`.
  An lb-bot that sends none of the three adds none.
- **What a client keeps.** A field **absent** from a frame keeps the last said value; a value present (`false`
  and `""` included) replaces it; a poll's value is the truth. The kept values are reset where `leftOut`'s are: a
  new fill of the release, another source.
- **`GET /lb/album/sources`** rows gain **`otherVersions`** (boolean, on every row). A row whose title count is
  full and whose audio files are all named as other versions has `otherVersions: true`, the label **"files named
  as other versions of the album's tracks"** appended to its risk `flags` (a list of strings), `coverageFull:
  false`, and is never `recommended`. The rows come in this order, and `rank` and `recommended` are computed on
  it, so the first clean row is rank 1: rows asked and clean (in the usual order), then rows lb-bot ran out of
  time to ask (a 1.5 s budget per request; these also read `coverageFull: false` and are never `recommended`),
  then flagged rows. A client knows a flagged row by `otherVersions === true`, never by matching the label, and a
  one-tap download never takes a flagged or not-asked first row.
- **The folder never leaves lb-bot.** The folder a failed row keeps for the request with no source
  (`forceFolder` inside lb-bot) is on no route, frame, task row, history record or log line.
- **What both clients do.** A flagged picker row shows lb-bot's label as sent, and its action, in place of the
  ordinary download, is **"Download it anyway…"** (the request with `sourceUsername` and `sourceFolder`). The
  failure card is the §15.2 row. Both open **one** confirmation: title **"Download it anyway?"**, body **"These
  files' names say they are other versions of the album's tracks. They will be filed in this album under their
  own titles, and the album's own tracks may still count as missing."**, buttons **"Download anyway"** /
  **"Cancel"**. A row whose fill has `overruleNames` true says, where it says what was asked: **"Filed under
  their own titles."**, only while the files are being fetched or once they are filed, never on a failed row
  (`overruleNames` stays true on a failed row's wire). None of these sentences names lb-bot or Worbus.

#### What both clients do (there is no shared build; this is the contract)

"Fix album match" (entry points: the owned album's page or menu, and a "Wrong edition?" link on the gap-fill
surface; only when `POST /lb/album/override` is advertised): open reads `GET /lb/album/override?album_id=` and
shows what the album is tagged as now and, when `override` is set, that lb-bot changed it, with **Undo**; picking
an edition runs `preview` and shows the release line, a from-to table (unchanged rows collapsed or dimmed) and
three counts (files that change, files with no slot, tracks still missing); the cover step is a grid from
`covers` with **"Keep the current cover" as the default**, and is skipped when there are no candidates; apply,
poll, then on `applied` say what was written and leave the dead album id (open `albumId` when non-empty, else the
artist page). The one fixed sentence before apply: "lb-bot rewrites the tags of N files and keeps the previous
ones, so this can be undone." Every sentence states only what lb-bot answered; **a client never says whether a
favourite, rating or play count survives** (not measured for this route). "Merge into one name", inside the
artist match surface, is shown when `siblings` has a group containing the artist and `POST /lb/artist/merge` is
advertised: the other spellings with their album counts, the kept name defaulting to the one with the most
albums, `merge/preview` giving "N files in M albums", apply, poll, done. The "lb-bot data" panel lists `albums`
and `merges` beside the artist overrides, each with Undo.

- A remove or undo that fails at once is seen: lb-bot flips the row to `removing` / `undoing` before it
  answers and can reach `failed` before the first poll, so the poll starts with "the active state has been seen"
  taken from the POST's own `state`; a row already `failed` at the first tick ends the job as failed.
- The give-up clock measures silence, not length: the three-minute bound restarts whenever the row's
  `state` or `done` differs from the previous tick (a poll every 2 s). A job that advances never times out.
- A job that timed out is not settled later; the surface says lb-bot is still working and that "lb-bot
  data" in Settings shows the result. A job that ended and was dismissed is remembered (`id@setAt`) and not
  followed again in that process.
- The wait for Navidrome reads as a wait: the writes are over when `total > 0 && done + failures.length
  >= total` while the state is still an active one; then the surface says the tags are written and lb-bot is
  waiting for Navidrome to index them (up to a minute), with no determinate bar.
- A client offers "Merge into one name" only between entries that are not `collab`.
- A preview refusal of any kind offers Try again, except "this lb-bot is older"; inside the merge block
  an older lb-bot hides the block.
- Undoing a cover-only change (`releaseMbid == prevReleaseMbid`, non-blank) stays on the album page; its
  id did not change.
- Covers for a release that is not a listed edition are asked with `release_mbid` alone.
- The result sentence counts problems, not files: a cover that could not be saved is a `failures` entry
  titled "Cover image"; say how many files were written, then "N problems" above the list.
- The override lists are re-read on the hub's `library` frame as well as on `index`.
- The dead id is the client's to forget: when a job ends and the album's id changed, a client keeping albums in
  a local store removes the dead id's row itself; the job outlives the surface that started it.

**Not measured, so not claimed:** what an album retag does to a Navidrome favourite, rating or play count. A
move with unchanged tags keeps track and album ids; a retag to another release changes the album id.

### 15.6 Needs attention and Source history — `/lb/attention`, `/lb/activity`

Added 2026-10-21 (P6). Two **read-only** screen reads; **no write route comes with them**. The wire is additive:
an lb-bot older than them answers `404` with no `code` (passed through untouched and never cached), and a
client treats that as §15.5 does: the page lists what its own fill ledger holds and says in one muted sentence
that the rest cannot be listed, never "Nothing to fix" or `0`. A hub older than them does not advertise them;
clients gate on `GET /lb/attention` and `GET /lb/activity`.

**`GET /lb/attention`** → `{version: 1, serverTime, counts, albums, folders, truncated}`.

- `counts`: `{failedGaps, failedRequests, folders, foldersUnidentified, picks, imports}`, the same numbers as lb-bot's
  `/api/summary` (`gaps.failed`, `requests.failed`, `transfers.needsPlacement`, `transfers.unidentified`) plus
  `picks`, the groups waiting at `picking`. **The to-fix number is `failedGaps + failedRequests + folders + imports`**, lb-bot's
  web UI's own (`needs.js`); it is not sent, every client adds them. `picks`, `foldersUnidentified` and the
  artists to check are listed, never counted into it.
- `counts.imports` (Worbus P4, an integer; absent means 0, an older lb-bot): the import records whose `status` is
  `needs_review` or `failed`, the albums lb-bot could not finish filing; lb-bot's own page lists them under
  Needs you, with their actions. No rows come with it and no import action is on the wire: a client shows one row,
  "**N imports need you**" (singular "**1 import needs you**"), the line "lb-bot couldn't finish filing these
  albums." and **Open in lb-bot**, which opens `<base>/#/needs/imports`, `<base>` being `webUrl` when non-empty,
  else, only while the active address is private, `http://<its host>:8899` (§15); with no link the line becomes
  "Open lb-bot's page on your home network to fix them." and there is no button. The hub passes the key
  through like the others.
- `albums` (≤ 50; failed first, then picking, newest `updatedAt` first): `{kind: "gap"|"request", key, groupId,
  releaseMbid, rgid, albumId, artist, album, coverUrl, state: "failed"|"picking", missingCount, total, updatedAt}`.
  A request lb-bot cannot name (no ledger name, no review group covering its release) is left out.
- `folders` (≤ 50): `{id, fileCount, formats, matchLabel, confidence, canConfirm, groupId, releaseMbid, identified}`.
  `id` is lb-bot's 12-character folder id; `matchLabel` is "Artist — Album" or `""`. **Never a folder's `name` or
  `path`** (host paths): a client says "Artist — Album · 11 files" or "Unidentified folder · 11 files", and files
  one only in lb-bot's web UI (`webUrl + "/#/place/" + id`), because filing retags and moves files.
- `truncated`: `{albums, folders}`, how many rows the caps cut; a client says "and N more in lb-bot".

**`GET /lb/activity`** → `{version: 1, serverTime, requests, transfers}`.

- `requests` (≤ 200, newest first): every row lb-bot's fill ledger still holds, live or terminal (it keeps a
  `verified` row 6 h and a `failed` or `cancelled` one 24 h), as `{releaseMbid, rgid, groupId, albumId, artist,
  album, state, percent, done, total, failureKind, reason, retryable, gapFill, updatedAt}`. `state` is the §15.2
  ledger's server state. A client joins them with its own ledger by `releaseMbid`, else `groupId`; lb-bot's row
  wins the state, the device's row keeps what lb-bot has forgotten. A row only lb-bot knows offers **Open album**
  and nothing else (no Retry, no Cancel, no Dismiss).
- `transfers` (≤ 100): `{id, kind, album, artist, groupId, state, pct, peer}`. Never a peer `filename`, a `path` or
  the composed `title`.

**What the hub does.** Both routes forward no parameter, are cached `LB_ATTENTION_TTL` (20 s) and coalesced
(lb-bot answers from the same gap view `/api/summary` builds, about a second), ride the fast pool, and are
dropped from the cache by a `fill` push whose `state` or `status` settles (`failed`, `cancelled`, `placed`,
`verified`, `picking`, `complete`) **or whose `state` begins a fill (`searching`)**, so a Retry, a new request
or a cancel reads through within one frame instead of up to 20 s; not by a progress push (`downloading`,
`placing` with a percent: they arrive every few seconds and move no count); and by `/lb/notify`. Belt and braces over lb-bot's own
allowlist, the hub strips `folders[].name`, `.path`, `.identifyError`, `.coverUrl` and `transfers[].filename`,
`.path`, `.title`. **A failed read forwards only its error** (2026-10-24): lb-bot's `500` body is `str(e)` and the
strip above runs on a `200` only, so a non-200 answer from either route is cut to `{error, code}` (plus the
`down` and `busy` flags the hub's own `502`/`504` carry, kept only as booleans), `error` at 200
characters and `code` at 64; a body that is not a JSON
object with a string `error` or a string `code` becomes `{"error": "lb-bot answered <status>"}`, and one with
a `code` and no `error` (Worbus P1: lb-bot behind its login answers `401 {"code": "signin_required"}` and
`403 {"code": "admin_only"}`) reaches the client as that `code`. A `404` that already is
`{error}` with no `code` is passed byte for byte, so "an lb-bot older than the routes" still reads as a 404
with no `code`. `/api/downloads` (its review rows carry an owner's credentials on older lb-bots) and every
placement or transfer write stay off the wire.

**When a client reads them.** On `welcome`, on a `fill` or `lb` frame, when the avatar menu or either page
opens, never more than once in 30 s unless a frame forces it (a failed state does), one read in flight at a
time; nobody watching, no read.

### 15.7 Worbus P1: the downloads mode, index progress, Scan now for any artist, Find it

Added 2026-10-28 ("the server works for strangers"): lb-bot runs with only Navidrome configured (no
slskd), downloading is an opt-in mode, and a first index build is visible and steerable. Every
field below is **additive**; its absence is an older lb-bot or hub and means exactly what it meant before.

**The downloads mode.** lb-bot's `GET /api/health` (the hub's probe) and `GET /api/summary` carry
`"downloads": "on" | "off"`: `"on"` iff lb-bot was started with an slskd API key, fixed for lb-bot's process
life. The hub relays it as `welcome.lb.downloads`, on the `lb` frame (broadcast when it changes) and on
`GET /lb/status`, present only when lb-bot's last 200 health answer said `"on"` or `"off"` (§15.3). Any
change of that object also drops `/lb/status`'s cached answer, so the two never disagree. The health
answer's `missingConfig` (names of empty required settings) is **not** relayed: the hub logs it once each
time it changes, names only.
**Absent = `"on"`** for every client. While it is `"off"`, lb-bot makes no slskd call at all and every route
that would start or need a download answers

```json
409 { "code": "downloads_off", "error": "Downloading is not set up on this server." }
```

which the hub relays unchanged and caches nothing of. A client that still believes `"on"` (an older hub, or
an advert from before a reconnect) treats the first such 409 as the off state: no spinner, no red error.
When the hub relays a 409 `downloads_off`, it reads lb-bot's health at once and sends `t:"lb"` with the
result to the asking user's devices, whether or not its own view changed (a change goes to every user, as
always), so a client that went "off" on a 409 hears "on" again without waiting for its next welcome (B-298).
One such read is pending per user at a time, and the same frame goes to a user at most once every 2 s
(`LB_TELL_MIN_INTERVAL`), so a client that keeps getting the 409 does not flood its user's devices.
Read-only routes answer as usual with empty download sections; the wishlist (`/lb/wishlist*`) works in both
modes.

**Index progress.** An `index` push may carry `progress: {"unindexed": int, "total": int, "current": str}`:
lb-bot's first-run build, where `unindexed` counts the library artists its worker will still attempt and
that have no index row yet (artists covered by another's row and artists in failure backoff are left out,
so a real library reaches 0), `total` the library's artists and `current` the one being scanned (a name).
Every head push (at most one per 2 s, §15.3) carries the current `progress` while the build runs;
a push that only moved the progress, with the head unchanged, is sent at most every 5 s; and none carries
it with `LB_BOT_AUTO_INDEX=0`. The hub keeps it in its hint, so it reaches `welcome.lbIndex`, the `index` frame and
`state.json`: `unindexed` and `total` must be ints from 0 to 2³¹−1, `current` a string (cut at 200
characters; missing or `null` reads as `""`), and anything else drops `progress` from that push without
refusing it. **`failed`** (B-332): the artists in lb-bot's auto-index queue with no stored row whose last
MusicBrainz lookup failed (in back-off or due again); it never overlaps `unindexed`. lb-bot sends it on
every `progress` from that build on, an int ≥ 0; an older lb-bot or hub has none. The hub passes it
through when it is an int from 0 to 2³¹−1 and drops it alone otherwise (the rest of `progress` stands). **The hint is the last push's**, so lb-bot attaches `progress` to every push while its build
runs, and a push without it ends the bar. Clients show a bar while `unindexed > 0` and none at 0 or when
`progress` is absent, and only while `lb.available` (the hub keeps the last `progress` while lb-bot is away).
**`unindexed == 0 && failed > 0` is not done:** clients say "Couldn't look up {failed} artists" (an absent
`failed` reads as 0).

**Scan now for any artist.** `POST /lb/artist/discography {"nd_id"}` with no `mbid` is accepted: lb-bot
resolves the artist's MBID on the task thread (the same name search its worker uses), then scans at
interactive priority. A second request for an artist already scanning answers the running task; an older
lb-bot answers `400 mbid is required`. `GET /lb/artist/discography` gains:

- `scan: {"state": "running" | "done" | "failed", "done": int, "total": int, …}` for **any** scan of
  that artist, the background worker's included (counts may be 0 while unknown); **absent** when lb-bot holds
  no scan entry for the artist. A scan entry expires ten minutes after its last update, so a scan lost to an
  lb-bot restart does not read as running forever;
- `unresolved: true` when the artist's index row has no MBID (lb-bot found no MusicBrainz match); a resolved
  artist with no releases is `false`. A page offers Retry (the scan route again) and Match manually (the
  §15.4 override). A MusicBrainz outage writes nothing, so it never reads as `unresolved`.

The hub caches this read for 60 s as before, **except** an answer whose `scan.state` is `running`, which is
kept only `LB_SCAN_RUNNING_TTL` (2 s: a page polls it for the counts every few seconds, and many polling
clients still cost lb-bot one read). A 2xx `POST /lb/artist/discography` drops the cached read and, for
`LB_SCAN_FRESH_WINDOW` (10 s) after it, caches none of this route's answers, so the poll right after Scan now
gets neither the "never scanned" answer the page opened with nor an lb-bot answer given before its scan
registered. A scan writes the index only when it ends, so no `/lb/index` push clears that copy meanwhile.

**Find it.** `GET /lb/meta/album` gains `findIt: [{"service", "kind": "confirmed" | "search", "url"}]`:
`confirmed` are MusicBrainz links of the release group's releases (purchase, download, streaming), `search`
a search URL built from artist and title for each service in the fixed list (`bandcamp`, `qobuz`,
`apple-music`, `spotify`, `deezer`, `youtube-music`) that has no confirmed link. Confirmed links may also
name `tidal`, `amazon`, `beatport`, `soundcloud` or `other`. Clients render confirmed links first and label
search links as searches. Absent = no Find it section. It rides the route's 6 h cache like the rest of the
meta answer; no link carries a credential.

**Required configuration** (a stranger's server). On lb-bot: `NAVIDROME_URL`, `NAVIDROME_USER`,
`NAVIDROME_PASSWORD`, `LB_BOT_HUB_URL` and `LB_BOT_HUB_TOKEN` (= the hub's `HUB_TOKEN`); `SLSKD_API_KEY`
turns downloading on, optional. On the hub: `HUB_TOKEN` and `LBBOT_URL`. **In the Worbus Server (Worbus P4)**
the person sets only `NAVIDROME_URL`, `NAVIDROME_USER` and `NAVIDROME_PASSWORD`: the launcher fills every other
name here (one service secret, minted into `/data/hub/service-secret`, for both `HUB_TOKEN` and
`LB_BOT_HUB_TOKEN`; the two loopback addresses) wherever the env does not set it. **Deploy order for this change: the hub first**, then lb-bot: a hub that sends its token to an
older lb-bot is harmless, while an lb-bot that requires it from an older hub refuses every `/lb/*` call.

### 15.8 Discovery stage 2: three ListenBrainz reads

Three read routes, forwarded unchanged; lb-bot reads ListenBrainz and the library, the hub only lists them
(parameters named in the table above, anything else dropped, a non-200 cut to `error`/`code`/`down`/`busy`).
An lb-bot older than these answers `404`, which a client reads as "no such row". All three need a signed-in user;
`/lb/playlists/missing` is also the **primary user's only** (lb-bot answers anyone else `403 {"code": "primary_only"}`, and it
passes through; an lb-bot too old to read the caller makes the hub answer a non-primary caller `503 lbbot_too_old`).

- **`GET /lb/artist/popularity?mbid=`** (1 h) -> `{ mbid, source: "ListenBrainz", known, albums: [{ rgid, plays,
  listeners, type, secondaryTypes, popular }], fetchedAt }`. `albums` are ListenBrainz's order (by listens), at
  most 500, one row per release group; `popular` is true for the three highest `plays` of type `Album` with no
  secondary type. An artist ListenBrainz does not know is `200` with `known: false` and `albums: []`, cached
  like any answer. A missing or malformed `mbid` is `400`; ListenBrainz down or too slow is `502
  {error, code: "listenbrainz_unavailable"}`, never cached. Cleared by `/lb/notify` (an artist's scan or a landing changes which of the top three the index can label).
- **`GET /lb/charts/listenbrainz?range=week|month|year&limit=1..50`** (10 min, default `week` / `20`) ->
  `{ range, source: "ListenBrainz", albums: [{ rgid, title, artist, artistMbids, plays, coverUrl, releaseOwned,
  releaseAlbumId }], artists: [{ mbid, name, plays, owned, artistId }], ready, fetchedAt }`. Ownership is by
  release-group MBID (`releaseAlbumId` may be empty on an owned row) and artist MBID. `ready: false` with empty
  lists while ListenBrainz is still computing the range (the hub does not cache that answer). Any other `range` is `400`. Cleared by `/lb/notify`.
- **`GET /lb/playlists/missing`** (60 s) -> `{ albums: [{ groupId, rgid, artist, album, coverUrl, missingCount,
  total, playlists: [names] }], looseTracks, scannedAt, pendingRescan }`: the review's playlist-origin album
  groups, not hidden, that carry an `rgid`; `pendingRescan` counts those scanned before lb-bot recorded the id.
  Cleared like `/lb/attention`. No host path, peer or source name passes.

---

## 16. Preview sidecar (`/preview/*` + `ext:` track ids)

"What does this album I don't own sound like." A track the library does not have,
playable in the ordinary queue, alongside tracks it does.

### 16.1 The hub does not stream, and that is the decision

The obvious design is a third `PROXIES` entry relaying the audio. It is not
implementable on this transport, and the reasons are structural rather than
stylistic — they are written down here because this is exactly the kind of
decision that gets re-litigated in six months by someone who sees a proxy and
wonders why the media does not go through it.

- `HttpProxy.handle` terminates in `_http_response`, whose body is a single
  `bytes`. `process_request`'s return is coerced through `AbortHandshake` into a
  buffered body with a `Content-Length` computed by the library
  (`websockets/legacy/server.py:233`). There is no chunk-by-chunk path.
- `PROXY_MAX_RESPONSE` is 4 MB. A three-minute preview is larger — measured at
  11.9 MB for one four-minute track.
- `PROXY_MAX_INFLIGHT` is 4 slots per proxy, so one playing stream would hold a
  quarter of the preview proxy's for its whole duration.
  One playing stream would hold a quarter of them for its whole duration.
- Serving media on the WebSocket port at all would mean writing to
  `self.transport` by hand and raising `BrokenPipeError` to suppress the
  library's own write — and even then `open_timeout` (the handshake deadline,
  which the proxies answer from inside) truncates the
  body mid-stream. That is the exact bug class the slow lb-bot routes were just
  bitten by.

So the **sidecar is the media origin** and the hub keeps only the control plane,
which is ordinary buffered JSON and fits `HttpProxy` perfectly. The sidecar had
to be a separate process regardless — an extractor breaks when a site changes,
and that must not be able to take the session relay down — so serving its own
bytes costs nothing extra and deletes the whole problem.

```
client ──/preview/resolve──▶ hub (HttpProxy, buffered JSON) ──▶ sidecar /resolve
client ──────────────────── streamUrl ───────────────────────▶ sidecar /stream  (Range, 206)
```

### 16.2 `ext:` track ids

`ext:<provider>:<providerId>` — e.g. `ext:yt:1uYWYWPc9HU`. It extends the
`mb:<mbid>` convention lb-bot already uses for artists and albums. **Nothing
else in the stack may mint an `ext:` id.**

### 16.3 `GET /preview/resolve` → `GET /resolve`

Params: `artist`, `title`, `album`, `durationMs` (optional; used to *reject* a
bad match, not merely to rank one). Cached 6 h, `PROXY_SLOW_TIMEOUT`.

The answer is **queue-track-shaped**, because that is what both clients and the
hub already pass around:

```jsonc
{
  "id": "ext:yt:<vid>", "title": "...", "artist": "...", "album": "...",
  "durationMs": 213000, "imageUrl": "https://...",
  "streamUrl": "<PREVIEW_PUBLIC_URL>/stream?id=ext:yt:<vid>&exp=<unix>&sig=<hmac>",
  "mime": "audio/webm",
  "provider": "yt", "confidence": 0.0-1.0
}
```

**That shape needs no hub change at all**, which is the point of choosing it: the
hub's queue is opaque passthrough, and `SQ_TRACK_FIELDS` already whitelists
exactly `id, serverId, title, artist, album, durationMs, coverArtId, imageUrl,
streamUrl, mime`. An `ext:` track therefore survives saved-queue sanitisation,
`syncSavedQueues` and a state reload **unchanged** — so transfer, the device
picker and Continue Listening work with no protocol work.

**`{}` at HTTP 200 means "no preview found"**, a legitimate answer and never an
error — the same rule as lb-bot's `strict=False` metadata chain. Clients render
it as "no preview", not as a failure. A wrong preview is worse than none, so the
sidecar refuses a candidate whose length differs by more than
`PREVIEW_DURATION_TOLERANCE_MS` whatever its title claims (that is an album rip
or a different recording), and one scoring below `PREVIEW_MIN_CONFIDENCE`.

**`mime` is resolved, not assumed.** Both clients hand it to their Cast
`MediaItemConverter` and to their player, so a declared type that does not match
the bytes `/stream` will serve is a track that loads and then never plays. The
sidecar therefore extracts the format during `/resolve` and reports what it will
actually send — including `video/mp4` when no audio-only stream is on offer,
which is currently the common case on YouTube without a PO token (measured
2026-09-23: exactly one format, a muxed 360p MP4). A muxed container plays; one
mislabelled as audio does not.

### 16.4 `GET /preview/status`

The liveness probe, mirroring `/lb/status`:
`{configured, upstreamReachable, previewCastable, extractorBlocked, cookies}`.

`previewCastable` is the **hub's** answer, not the sidecar's — only the hub knows
whether it was given a publicly reachable address to sign stream URLs against.

`extractorBlocked` and `cookies` are the **sidecar's**, passed through. They
exist because "the extractor is being refused" and "nothing matched" are
otherwise the same thing to a client — both an empty resolve against a process
that reports itself healthy — so the whole feature can be dead while every probe
says fine. The sidecar additionally reports `consecutiveFailures` and
`lastExtractorError` on its own `/status`; the hub does **not** relay those, as
they are operator diagnostics rather than anything a client renders.

Both fields are additive: a client that does not read them behaves exactly as
before.

### 16.4.1 Cookies

Some egress addresses get *"Sign in to confirm you're not a bot"* from the
extractor. Measured 2026-09-23 on one host, in one second: the same code passed
over IPv6 and was challenged over IPv4. Where the address is challenged and the
network cannot be changed, `PREVIEW_COOKIES` points the sidecar at a
Netscape-format `cookies.txt` and yt-dlp authenticates with it.

Three things about it are load-bearing:

- **Use a throwaway account.** The file is bearer access to the account that
  exported it, it is stored unencrypted, and yt-dlp traffic can get an account
  rate-limited or terminated.
- **The player client changes when cookies are configured** — `web`/`mweb`
  instead of `android`. yt-dlp's guidance is not to send account cookies with the
  `android` client, and that pairing is the one most associated with accounts
  being limited. Without cookies `android` is still right, because `web`
  unauthenticated needs a challenge the sidecar deliberately does not solve.
- **Cookies expire**, which is the whole reason `extractorBlocked` exists. A
  missing file (a wrong bind mount) degrades to running without cookies and is
  logged and reported, rather than raising.

### 16.5 The stream URL is a capability, and the hub mints it

A Chromecast fetches `streamUrl` itself and sends no headers, so the credential
has to be in the URL — and `HUB_TOKEN` must never be, since it is the hub's
entire administrative surface. So there is a second secret, `PREVIEW_SECRET`,
shared by the two processes and **not** `HUB_TOKEN`. It authorises exactly one
thing: reading one `ext:` id's audio until `exp`.

```
sig = HMAC-SHA256(PREVIEW_SECRET, f"{id}\n{exp}")      # hex
exp = now + PREVIEW_TTL                                 # default 6 h
```

The newline matters: concatenated, `ext:yt:a` + `1` and `ext:yt:a1` + `` would
sign the same bytes. The sidecar verifies with `hmac.compare_digest`, checks the
signature **before** `exp` (so an unsigned request costs no clock read), and
refuses an expired one with 403.

**The sidecar returns `streamUrl` empty and the hub fills it in.** This is the
one place a proxy in `hub.py` transforms a body rather than relaying it, and the
reason is that `PREVIEW_SECRET` then never has to leave the two servers. It
happens *after* the cache, deliberately: a resolution is cached for six hours
because an `ext:` id is stable, but a capability is only good for
`PREVIEW_TTL` — signing before the cache would store the signature too, and
every hit past the TTL would serve a URL the sidecar rejects.

### 16.6 `GET /stream?id=&exp=&sig=` — Range, always

Answers `206` to a ranged request with a correct `Content-Range`, and `200` +
`Accept-Ranges: bytes` otherwise; `HEAD` answers the headers alone, which is how
a Chromecast and an iOS player ask whether a resource is worth committing to.
**iOS refuses to play a resource that does not answer Range, and seeking is
nothing but this header.**

Nothing is written to disk. The sidecar opens the upstream media URL with the
client's own `Range` header and relays the bytes, so Range support is the
upstream's rather than a cache that would then need a size bound. Only two
*resolutions* are cached, in memory, with different TTLs because they expire for
different reasons: the search result (long — an `ext:` id is stable) and the
direct media URL (short — those URLs are themselves signed upstream and expire,
and serving an expired one reads to the user as a track that plays for zero
seconds).

### 16.7 Casting a preview is decided, not discovered at the speaker

If `PREVIEW_PUBLIC_URL` is set, `streamUrl` is absolute and public and previews
cast. If it is unset the hub emits a LAN/internal URL and advertises
`previewCastable: false`, and **both clients must then refuse a transfer to a
cast target while any `ext:` track is in the queue**, with a stated reason.
Letting it fail at the speaker instead produces silence with a playing bar over
it, which is the failure this stack has paid for twice.

### 16.8 Configuration

| Env (on the hub) | Meaning |
|---|---|
| `PREVIEW_URL` | how the **hub** reaches the sidecar (an internal Docker name is normal). Unset = proxy disabled, clients hide previews |
| `PREVIEW_PUBLIC_URL` | how a **client or speaker** reaches it. Unset = `previewCastable: false`, **and** the hub falls back to signing `PREVIEW_URL` — which is normally a Docker-internal name no client can resolve, so in practice this is required unless `PREVIEW_URL` is itself a LAN address |
| `PREVIEW_SECRET` | the capability secret. Unset = proxy disabled, because an unsignable stream URL fails at *playback* rather than at configuration |
| `PREVIEW_TTL` | capability lifetime, seconds (default 21600) |

and on the **sidecar**, `PREVIEW_COOKIES` — see §16.4.1.

The sidecar takes `PREVIEW_SECRET` (the same value; it refuses to start without
one, since an unsigned `/stream` is an open media relay pointed at a third-party
extractor) plus its own tuning — see `preview/.env.example`.

---

## 17. "Mixed for You" — the hub stores recipes, the clients regenerate

**A saved queue stores a *result*; a mix stores a *recipe*.** That sentence is
the whole feature. Nothing in either client persisted one before: `RadioManager`
took `{mode, seedId, moodCharacter, count}` as arguments and dropped them,
`mixSig` and the Mood Flow centroid were in-memory only, and `playMix` exited
into a frozen `SavedQueueEntity` that replays rather than regenerates.

**The hub never generated anything — until §18.** Since 2026-10-16 radio and autoplay are
stations the hub computes (§18), and a `station` recipe plays through one. The other kinds below
are unchanged. The hub stores and broadcasts the recipe; each
client regenerates locally with the engine it already has (`RadioManager` /
`auto-dj/*`). That keeps the hub audio-free and AudioMuse-free, which is the
standing rule — and it is also why a second play of the same mix yields a
different queue, which is the observable difference from a saved queue.

**The name.** User-facing string "Mixed for You"; the noun in code is `mix`. It
deliberately avoids both occupied words: `Screen.RadioList` and Feishin's
create/edit-station forms are Subsonic internet radio, and
`SavedQueueSource.RADIO` / `RadioManager.startRadio` is the *ephemeral*
similarity mix. Navidrome's "Instant Mix" is ephemeral too, which is exactly
what these are not.

### 17.1 The record

```jsonc
{ "id": "mx_<ms>_<hex>", "name": "Your Mix",
  "kind": "similar|fingerprint|adaptive|genre|artist|station",
  "seedId": "", "seedName": "",
  "moodCharacter": "EchoMatch|SteadyVibes|TransitionMaestro",   // legacy; kept beside `character`
  "character": "close|balanced|explore",                         // §18
  "count": 50, "coverArtId": "",
  "seedIds": ["<artistId>", …],                                  // custom radio, ≤8 (below)
  "variety": "low|medium|high",                                  // custom radio (below)
  "moodFilter": "pump-up",                                       // custom radio, P7 (§18.5)
  "createdAt": 0, "updatedAt": 0, "lastPlayedAt": 0 }
```

`kind` is validated against a closed list and `moodCharacter` against AudioMuse's
three presets — they name a *generator on the client*, and an unknown one is a
recipe no client can run. A client meeting a `kind` it does not know hides the
row rather than guessing, so the list is additive-only. Optional strings are
absent rather than null, matching the saved-queue rule.

**`coverArtId` is the SEED's artwork, stamped once at save time** — not the cover
of whatever the recipe last produced. The seed is a fixed part of the recipe, so
it is still true on a second play; the tracklist is the one thing about a mix
guaranteed to change. The hub has always stored and fanned this field out
(`_sanitize_mix` copies it), and for a while no client wrote it, so every mix
rendered as bare text. A recipe with no seed — `fingerprint`, `adaptive` — has
none, and a client draws something from the `kind` instead.

**`station` and `character` (2026-10-16, §18).** A `station` recipe is a radio: `seedId` a
track (empty for Your mix), `character` its character, and a play starts a station from it
(§18.1). `character` is accepted on every kind; when a record arrives without one the hub
derives it from a legacy `moodCharacter` (EchoMatch → close, SteadyVibes → balanced,
TransitionMaestro → explore), and it writes the legacy name beside a new `character`, so a client
from before §18 still reads `moodCharacter`. When both arrive, `character` wins and `moodCharacter`
is rewritten to match; an unknown `character` is dropped and derived again from `moodCharacter`. Such a client hides `station` rows, as it hides any
kind it does not know. Without the engine a client plays `similar`, `fingerprint` and `adaptive`
the old way; with it, `similar` is a track radio on Balanced and `fingerprint` / `adaptive` are
Your mix.

**A custom radio (2026-10-20, P5)** is `kind: "artist"` with every artist in `seedIds` (at most
8 distinct strings of at most 128 characters; others dropped) and the first of them also in
`seedId`, plus an optional `variety` (§18.1; any other value is dropped). It is not a new kind, so
a client that predates `seedIds` plays its first artist's radio instead of hiding the row. A client
plays it as a `tracks` station seeded with `clamp(12 / artists, 1, 5)` songs of each artist,
interleaved, and skips an artist the library no longer holds. Both keys are absent, never empty,
on a recipe without them; `renameMix` keeps them. A custom radio may also carry `moodFilter` (P7):
a mood id of §18.5's catalogue, passed to `start` as the station's filter; anything else is
dropped. The clients' form for the other kinds is retired
(a Genre mix can no longer be created; an existing one still plays).

### 17.2 Acts

`saveMix` (mints when `id` is absent), `renameMix`, `deleteMix`, `touchMix`.
Each answers with a `mixes` broadcast, which is also embedded in `welcome`.

- **`saveMix` with an unknown `id` is not an error** — a client can have minted
  it offline — but a recipe with no name or an unknown `kind` is refused with
  `bad_mix`, because these records are persisted and fanned out to devices that
  never saw the sender.
- **`createdAt` and `lastPlayedAt` are the hub's to keep.** A client re-saving
  sends the recipe, not its history; taking its word would reset the age of a mix
  every time its `count` was edited.
- **`touchMix` bumps `lastPlayedAt` and NOT `updatedAt`.** `updatedAt` is the
  sort and eviction key, so folding "played" into it would reorder the user's
  list under them on every play, and let a mix they listen to evict one they just
  made.

### 17.3 Storage

Capped at `MIXES_MAX = 30`, evicted by `updatedAt` like saved queues. Additive in
exactly the way `savedQueues` is: there is no schema version and no migration
path in `hub.py`, only `data.get(key, default)` — so a `state.json` written
before mixes existed loads with zero of them, and an older hub reading a newer
file silently drops the key.

**No tombstones**, unlike a saved queue, and the asymmetry is deliberate rather
than an oversight. A saved queue is published concurrently by several devices —
every receiver stamps the one it is playing — so a delete races a re-publish and
needs a tombstone to win. A mix is only ever written by the user, on one device,
through an explicit act; nothing republishes it, so there is no race to arbitrate
and union-merge has nothing to merge.

---

## 18. Stations — radio and autoplay, generated by the hub

**This overturns §17's "the hub never generates anything"** (ruled 2026-10-16, I-040). Each client had
written its own radio and autoplay twice over, and the copies had drifted: different counts,
different fallbacks, different seeds. Each, after a radio's first batch, handed the queue to a
global autoplay mode that never saw the radio's seed, and filled any short answer with
whole-library random songs. The audit is `AUDIT-audiomuse-radio-2026-10-16.md`.

A **station** is a seed plus a *character*. The hub keeps what it served, what you skipped and
liked, and a play history across sessions, and answers "the next N tracks" from AudioMuse. It
holds no queue of its own. The clients put what it answers into theirs.

**Words.** In the UI a seeded station is a *radio* ("Cinnamon Girl radio") and the seedless one is
*Your mix*. `station` is the noun in code and on the wire only. "Station" already names Subsonic
internet radio in both clients, and "Mood Flow" is retired.

**Without the engine.** A hub without `"station"` in `welcome.features`, a probe that answers
`available: false`, or a `start` that answers 503 all mean the client uses its own fallback:
Feishin's upstream Auto DJ, or Navic's port of it, through Navidrome's similar-songs agent.
`exhausted` is **not** a failure. It is an answer: the station has nothing left that fits, so
autoplay stops and the client may offer Explore. No path in the engine falls back to random
songs.

### 18.1 Routes

Plain HTTP on port `4790` beside §14, same `HUB_TOKEN` bearer, same whitelist rule (unlisted
body keys are dropped). Enabled when `HUB_TOKEN` is set **and** either `AUDIOMUSE_URL` (Tier 2)
or `NAVIDROME_URL` + `HUB_ND_USER` + `HUB_ND_PASS` (Tier 1) is configured. Disabled, the probe
still answers (below, `configured: false`) and every other route answers `503 {fallback: true}`.

**`GET /sonic/station/characters`** is the probe and the shared catalogue. It always answers
200, so both clients render the same words:

```jsonc
{ "configured": true, "available": true, "engine": "tier2",   // tier2 | tier1 | null
  "default": "balanced",
  "characters": [
    { "id": "close",    "label": "Familiar", "legacy": "EchoMatch",
      "description": "Stays right next to what you started with." },
    { "id": "balanced", "label": "Blend",    "legacy": "SteadyVibes",
      "description": "Near what you started with, with room to move." },
    { "id": "explore",  "label": "Discover", "legacy": "TransitionMaestro",
      "description": "Wanders further, steered by what you skip and like." } ],
  "count": true,                              // P5: POST /sonic/station/count exists
  "varieties": ["low", "medium", "high"],     // P5: start takes `variety`
  "filters": ["mood"],                        // P5: custom-radio filters this hub obeys (P7: "mood")
  "moods": true }                             // P7: the mood service is available (§18.5)
```

- `configured` is false when the engine is disabled. `available` is false when no tier answered
  its last probe (re-probed every 10 min, and after a failure).
- `legacy` maps the old `MoodCharacter` names, so a stored preference or recipe migrates.
- The labels were Close / Balanced / Explore until 2026-10-20 (P5); the ids did not move. A
  client shows the catalogue's labels once it has answered.
- `count`, `varieties` and `filters` (P5) are absent on an older hub: a client then draws no
  variety control, says the count is unavailable, and draws no filter. A client draws a filter only
  when its id is listed, so a later hub adds filters without a client release.
- `moods` (P7) is true, and `filters` holds `"mood"`, only while the mood service is available
  (AudioMuse answers and its CLAP index is loaded; §18.5). Absent or false: no mood chips on the
  queue and no mood filter on the radio, with no gap.

**`POST /sonic/station/start`**

```jsonc
{ "seed": { "kind": "track",   "ids": ["<songId>"],         "name": "Cinnamon Girl" }
       // | { "kind": "tracks",  "ids": ["…", "…"] (1–12),  "name": "Norman Fucking Rockwell!" }
       // | { "kind": "yourMix" }   (the primary user only: else 403 {"code":"primary_only"}, §14)
  "character": "balanced",   // close | balanced | explore; absent = default
  "count": 20,               // 1–50, default 20
  "exclude": ["<songId>", …],// what is already queued (≤1000 ids)
  "bindSession": "<savedQueueId>",  // optional: bind this station to the live session (below)
  "origin": "radio",         // radio | continue; absent or anything else = radio (below)
  "variety": "medium",       // low | medium | high; absent = medium (below)
  "mood": "relax",           // P7: a mood as the station's source (§18.5); absent = none
  "moodFilter": "pump-up",   // P7: or a mood as a filter on its pool; never both
  "deviceId": "<deviceId>" }
```

Answers:

```jsonc
{ "stationId": "st_1760650000000_9f2c", "name": "Cinnamon Girl radio",
  "character": "balanced", "engine": "tier2", "origin": "radio", "bound": false,
  "stopped": false,
  "seed": { "kind": "track", "ids": ["…"], "name": "Cinnamon Girl" },
  "seq": 20, "rev": 0,
  "tracks": [ { "id": "…", "title": "…", "artist": "…", "album": "…",
                "why": "near", "rank": 3 } ],
  "exhausted": false, "partial": false }
```

- `variety` (Artist variety, P5) is kept with the station and governs every `next`, and the
  answer and the `station` frame echo it. It changes only the spacing rule (§18.3), never the
  pool: **Low** one more by an artist in any 10 (at most 3) and two fewer tracks between two by one
  artist (at least 1); **Medium** the character's own numbers (absent means this, so nothing that
  predates it changes); **High** one per artist in any 10 and at least 8 between. Every seed's
  artist counts as "the seed's artist" for `seed_artist_cap`, which matters with several. Anything
  else is `400 {code: "bad_variety"}`.
- `origin` says why the station was started, and is kept with it: `radio`, the user asked for
  it, so it keeps going with autoplay off; `continue`, autoplay continued a queue that ran out, so
  it stops when autoplay is turned off. It is echoed by `start` and `next`, and carried by the
  `station` frame and `welcome.station`.
- `bound` is true iff `bindSession` equals the live session's `savedQueueId` and the session is
  now bound to this station. A `bindSession` naming another queue is not an error, only
  `bound: false`.
- `tracks` never contains a seed. A radio's queue is the seed track(s), which the client
  already has, followed by `tracks`. With `bindSession` naming the live session, nothing in that
  session's queue is answered either, whatever `exclude` says.
- **Your mix** opens with the fingerprint's own top rows (§18.3) that were not played in the last
  14 days, then continues as a radio would.
- `seq` counts every track the station has served.
- `why` is one of:
  - `near`: the seed's own nearest neighbours.
  - `blend`: AudioMuse alchemy over the anchors.
  - `drift`: a played-through track's neighbours, still inside the seed's neighbourhood.
  - `artist`: a similar artist's track, likewise gated.
  - `tier1`: Navidrome.
- `rank` is the track's place in the nearest list of the anchor that admitted it.
- Refusals:
  - `400 {code: "bad_seed" | "bad_character" | "bad_variety"}`. More than 12 seed ids is
    `bad_seed` (the length is checked before any id).
  - `400 {code: "bad_mood"}`: `mood` or `moodFilter` is not a catalogue id, or both are given.
    `409 {code: "mood_unavailable"}`: the mood's list cannot be had (AudioMuse down or its CLAP
    index not loaded, Tier 1 only); no station is made. **`building: true`** (additive, §18.5) is
    added when the list is not built within the 12 s budget, or lands with under 2 s of it left:
    the build goes on, and asking again shortly finds it.
  - `404 {code: "seed_unknown"}`: no tier knows a seed track or has anything near it: AudioMuse
    answers 404 (or an empty list) for every seed and Navidrome has no similar songs for it.
  - `503 {fallback: true}`: no tier is usable. Also Your mix on a hub whose AudioMuse is unset
    or down: the fingerprint has no Tier 1 equivalent.
  - `409 {code: "session_bound", stationId}`: `bindSession` was asked and the session already has
    a station. The client then continues that one with `next`. This is how two devices reaching
    the end of one queue together end up on one station, not two.

**`POST /sonic/station/count`** (P5) — how many songs a seed set could draw from, for a custom
radio's pick screen. Read-only: it creates no station and records nothing.

```jsonc
{ "seed": { "kind": "tracks", "ids": ["…"] (1–12) },   // or "track"; not yourMix
  "character": "balanced",
  "moodFilter": "pump-up" }                            // P7, optional (§18.5)
```

Answers `200 {count, reach, character, moodFilter, engine, anchors, unknown: [ids], partial}`. With
`moodFilter` the count is the pool **intersected** with the mood's list (its first 1000), and a
mood that cannot be had is `409 {code: "mood_unavailable"}`:

- `count` is the size of the union of the seeds' nearest lists cut at the character's first
  ceiling (150 / 400 / 1000; Tier 1: Navidrome's similar songs, at most 500 per seed), the seeds
  themselves left out, **before** the 14-day play filter and the spacing rule. It is a pool, not a
  queue length, and `variety` does not change it, so a client asks again only when the seeds or the
  character change.
- **`reach`** (additive, 2026-10-24; absent from an older hub, which a client reads as "reach = count") is the
  same pool at the **ladder's top** (§18.3: the rank ceiling ×1.5 up to 1000, or 2000 for Explore; Tier 1's
  500). `count` stops where the ladder starts, so a radio whose first ceiling is small ("will run out
  quickly") may draw from a much larger pool when it is short (measured: a filtered radio counted 22 and the
  station served 50). The hub works `reach` out **only when `count` is under 30**, and otherwise it equals
  `count`, so a roomy radio costs nothing extra. A deeper list that was slow or failed leaves that seed at
  its first-ceiling list (`reach` is never below `count`) and the answer `partial`. It is the same
  intersection with `moodFilter`.
- `anchors` is how many seeds answered rows; `unknown` names the seeds no tier holds (they add
  nothing, the rest still count). `partial: true` means a list failed and the number may be low; a
  client never shows such a number as complete.
- `404 {code: "seed_unknown"}` when no seed is known; `503 {fallback: true}` when no tier answers
  or two counts are already computing (`busy: true`); `400 bad_seed | bad_character`.
- It has its own two slots, so counting never holds a `start` back, and it uses the engine's list
  cache, so a second count of the same seeds, and the `start` that follows, ask AudioMuse nothing.

**`POST /sonic/station/next`**

```jsonc
{ "stationId": "st_…", "after": 20, "count": 5, "exclude": [ … ], "deviceId": "…" }
```

Answers `{stationId, seq, rev, character, engine, origin, tracks, exhausted, partial, stopped,
servedElsewhere}`.

- **A stopped station** (`signal` `stop`, below) answers `next` with `200`, `tracks: []`,
  `stopped: true`, `exhausted: false`, `partial: false`, and its `seq` unchanged. It serves
  nothing, also a batch that was being computed when the stop arrived. A station from `start` is
  never stopped.

- **`after` is the `seq` the caller last applied.**
  - The same `after` from the same device as the last batch replays that batch (a retry).
  - An `after` below the station's `seq` from another device answers `servedElsewhere: true`
    with no tracks: someone already topped this station up. The caller learns the new `seq` from
    the `station` frame or from this answer.
  - Only `after == seq` computes a new batch. An `after` above `seq` (a hub that lost its last
    write) is answered as a new batch too.
  - `400 {code: "bad_after"}`: `after` missing, or not a non-negative integer.
- `count` is 1–25, default 5.
- `404 {code: "station_unknown"}`: an expired station, or a hub that lost it. The client starts
  again once, from the seed it keeps.

**`POST /sonic/station/signal`**

```jsonc
{ "stationId": "st_…", "trackId": "…",
  "kind": "like" | "unlike" | "dislike" | "skip" | "played" | "character" | "stop" | "mood",
  "value": "explore",        // only for `character`, and for `mood` (a mood id, "" = All)
  "apply": true }            // only for `character`, `mood` and `stop`, hub with "stationEdits" (§18.2)
```

Answers `{rev, applied, ignored?}`, and with `apply`, `edited: {removed, added, from} | false`
and on `false` a `reason` (§18.2).

- **Likes come only from here:** a star goes from the client straight to Navidrome, and the hub
  never sees it.
- `character` changes the station's character from its next batch. It needs no `trackId`; one
  sent with it is ignored. It also starts a stopped station again, whatever its `value` (the
  station's own character included), and moves `rev`.
- `stop` is autoplay turned Off, from any device: "Off ends any queue, radios included". The
  station becomes `stopped` until a `character` signal. It takes no `value`, and a `trackId` is
  not needed (one sent is ignored). It moves `rev` and sends the `station` frame; a repeated
  `stop` changes nothing. `stopped` persists with the station.
- `skip` and `played` are for a station whose queue is **not** the hub session. For a bound
  station the hub derives both itself (§18.3) and answers `ignored: "session"`.
- A track the station never served or seeded answers `ignored: "unknown_track"`.
- `unlike` takes a like back. `dislike` takes a like back, joins the subtract set and cools the
  track's artist at once (as that character's skip limit would). `played` on an unbound station
  also enters the play history (§18.4).
- `mood` (P7, §18.5) makes the mood the station's source from its next batch, or with `""`
  ("All") its own anchors again; with `apply` the unplayed tail is swapped as for `character`. Like
  a character it starts a stopped station again, moves `rev` and keeps the character. `400
  {code: "bad_mood"}` for an id the catalogue lacks, or for a station started with `moodFilter`
  (a filtered radio's identity is its filter); `409 {code: "mood_unavailable"}` when the mood's
  list cannot be had, and nothing changes.
- `400 {code: "bad_signal"}` for an unknown `kind`, `400 {code: "bad_character"}` for a
  `character` signal whose `value` is not one of the three.
- A signal that changes something moves `rev`, and so does a character change; repeating one that
  is already in effect (a second like) changes nothing and answers `applied: true`.

### 18.2 Binding to the session, and the `station` frame

`setQueue` takes an optional `stationId` (§5.1), and `start` takes `bindSession`. Either way
`session.stationId` (§4.2) names the station the live queue belongs to. It is cleared by the next
`setQueue` without one, and by `clear`.

- **Binding is what lets the hub hear the station.** Skips and play-throughs of that queue's
  tracks steer it (§18.3).
- A queue the user started from an album or a playlist has no station. When it runs out, the
  device driving autoplay calls `start` with `seed: {kind: "tracks", ids: <the last 1–3 tracks
  played through>}` and `bindSession`. The queue then continues as that station.

`{ "t": "station", "stationId": "st_…", "seq": 25, "rev": 2, "character": "balanced",
"exhausted": false, "stopped": false, "name": "Cinnamon Girl radio", "origin": "radio",
"variety": "medium", "mood": null, "moodFilter": null,
"seed": { "kind": "track", "ids": ["…"], "name": "Cinnamon Girl" } }` is
broadcast to every client whenever a station's `seq`, `rev`, `character`, `exhausted` or
`stopped` changes. It carries the seed so a device that adopted the station from the session can
start it again as itself if the hub loses it (a 404 on `next`). A `start` that binds the session sends this frame **before** the `session`
frame whose `stationId` names it, so no client meets a bound station it has no frame for. `name` and `origin`
never change; they are there so a device that learns of a station only from a frame can label it. That is how a second device learns `after`. Only a hub with
`"station"` in `welcome.features` sends it.

`welcome.station` carries the same object, plus `seed`, for the station the session is
bound to (`null` when none), so a device that connects mid-station knows `after` without a
round trip. The station is the session's: whichever device drives autoplay continues it with
`next`, and the `seq` cursor is what keeps two such devices from both adding a batch.

**The hub edits the bound queue (`stationEdits`, 2026-10-17).** A device can only swap the rows
it fetched itself, and the playing device never heard a change made elsewhere, so a character
change or Off from a controller, or after a transfer, left the old station rows in the queue. A
`character` or `stop` signal with `apply: true`, for the station `session.stationId` names, while
the session has a queue, makes the hub edit `session.queue` itself:

- **The cut** is a position in play order (`order` under shuffle): the playing track's + 1, or
  + 2 while it has under 20 s left or no known `durationMs` (the next one may be decoding). The
  playing track is never touched.
- **Removed:** every row from the cut on whose id this station served. A row it never served (a
  song the user added) stays.
- **`stop`** inserts nothing.
- **`character`** (a stopped station's included) computes a batch with the new character,
  `max(5, min(removed, 10))` tracks, excluding everything left in the queue. Without shuffle it
  goes where the first removed row was, or at the end when none was. With shuffle the rows are
  appended to the queue and placed in play order right after the cut, or at its end when none
  was removed. `seq` moves by the batch as for `next`.
- **Rows** are shaped as clients send them in `setQueue`: from Navidrome's `getSong` when the hub
  has Tier 1 (`id`, `title`, `artist`, `album`, `albumId`, `durationMs`, `coverArtId`), else the
  station's own (`id`, `title`, `artist`, `album`), with `serverId` copied from a queue track
  that carries one.
- **One session mutation,** computed against the session as it is when the batch is ready (the
  cut and the removals are found again then), one edit per station at a time. The playing device
  is sent `queueChanged` (never `load`: it keeps playing), then `session`, `savedQueues` (the
  current record follows the queue, as for `enqueue`) and the `station` frame.
- `edited: {removed, added, from}`: how many rows went and came, and the play-order position the
  new rows start at (the cut when none were added). `edited: false` with `reason`:
  `"transfer"` (a transfer is under way and acts are held; the signal itself still applies),
  `"busy"` (the 12 s budget ran out waiting), `"unbound"` (the session stopped being this
  station's while the batch was computed), `"empty"` (no queue), `"error"` (the edit failed in
  the hub; logged).
- Without `apply`, or for a station the session is not bound to, a signal answers as before
  and edits nothing. A hub without `"stationEdits"` ignores `apply` (it drops the key).

### 18.3 What steers a station

**From the session, for the bound station.** The hub judges the track just left at every index
change. It uses the position of the report **before** the change, because the report that moves
the index already carries the new track's position.

- **played through:** the track `ended`, or reached 85% of `durationMs`, or was left with under
  15 s to go (that last only past half the track, so a short track skipped at once is not
  played). Judged by position, whichever way the move goes. An `ended` report is judged once
  however many repeat it.
- **skipped:** a step forward in play order with position under min(30 s, 40% of `durationMs`),
  and a move the user made: a report whose `moveCause` (§5.3) is `end` or `error` is never a skip,
  so a file the player could not play is not held against its artist. Played through is still
  judged by position. A report without `moveCause` is judged by position alone.
- **neither:** a jump backwards or to a track that is not the next one, at a position that is not
  a play-through; a `setQueue`; a `clear`; a report dropped as stale.

So starting a new queue is never a skip. A `setQueue` or `clear` still enters the track it leaves
in the play history when that counts as a play (§18.4); it steers nothing.

- Only a session that was **playing on an active device** is judged at all. A `next` pressed on
  a paused or restored session carries a position nobody was listening at.
- A queue position is judged once: a skip or a play-through of the same `savedQueueId` and index
  steers the station once, so an index flipping back and forth (a stale report after the grace
  window) counts once. Signals are idempotent the same way: a retried `skip`, `played` or
  `dislike` for one track counts once.

**Per character.** `AUDIT-…` §"Phase 0 results" has the measurements behind these values. The
hub lane measured them again on the live library (2026-10-16, six seeds × three characters × 65
tracks, and 230 on Close): no repeats, no hip-hop-led track on the Lana Del Rey seed on any
character, and nothing that called for a change, so they stand as they were.

| | Close | Balanced | Explore |
|---|---|---|---|
| Gate: a candidate must be within this rank of an anchor's nearest list | 150 | 400 | 1000, or 200 of a played-through track's list when that track itself passed |
| Sources | the anchors' nearest lists, in order | the same, and alchemy over anchors + the last 3 played through (temperature 0.3) every other batch | the same, alchemy every batch (temperature 0.8, anchors + the last 5 played through or liked), played-through neighbours, similar artists |
| Artists: at most / minimum gap | 2 per 10 (the seed's artist 3) / 3 tracks | 2 per 10 / 4 tracks | 1 per 10 / 8 tracks |
| … with `variety: low` (P5) | 3 per 10 (seed artists 3) / 1 track | 3 per 10 / 2 tracks | 2 per 10 / 6 tracks |
| … with `variety: high` (P5) | 1 per 10 / 8 tracks | 1 per 10 / 8 tracks | 1 per 10 / 8 tracks |
| A like adds an anchor, at most | 2 | 4 | 6 |
| A skip | joins the subtract set (alchemy); 2 skips of one artist cool it for 2 h | same | 1 skip cools the artist |
| Lists asked for | nearest-first `similar_tracks` (`radius_similarity=false`, `eliminate_duplicates=false`), the ceiling rounded up to 150 / 200 / 400 / 1000 / 2000 rows, cached 30 min | same | same; a played-through track's list at 200 |
| Order of a batch | nearest first, a track held back only until its artist is far enough behind | among the next few the gate admits, the one whose six features change least | same as Balanced |

The gate is AudioMuse's own neighbourhood, not the six mood features. Those are compressed (every
value near 0.6), so a feature gate let Lana Del Rey → OsamaSon through. OsamaSon is not among
Lana's 1,000 nearest of 15,768 songs. The features order a batch so that transitions are smooth.

**Every character never serves:**
- a track this station served;
- a track in `exclude` or in the bound session's queue;
- a seed;
- a track, or the same title by the same primary artist, played in the last 14 days.

"The same title" is the title lowercased, with anything in brackets, a `feat.` tail, a dash tail
that says remaster or live, and punctuation dropped (a leading "Live", as in "Live Forever", stays).
The primary artist is the first act of the credit, split on `,` `&` `+` `feat.` `with` `vs` `x`,
never on `/` (AC/DC). A station never serves two versions of one song either.

A batch that comes up short widens before it gives up: deeper into the lists, the rank ceiling
×1.5 (up to 1000, or 2000 for Explore), the history window down to 3 days, played-through
tracks' neighbours, similar artists, then Tier 1 (Navidrome, at most 500 per anchor). Only when
all of those **answered** and the batch is still empty is it `exhausted`. (`/sonic/station/count`'s `reach` is
the pool at the top of this ladder's ceilings, §18.1.) A source that failed
(AudioMuse down, a timeout) makes the answer `partial`, never `exhausted`.

- Played-through neighbours and similar artists are Explore's sources from the first batch. On
  Close and Balanced every source is gated to the anchors' own lists, so those two rungs could only
  offer what the lists already hold, and they add no step of their own.
- Tier 1's rows carry no features, so its gate is the rank in Navidrome's own answer alone, and its
  tracks are answered `why: "tier1"`. Navidrome is asked once per anchor, at 500, and each rung
  cuts that list.
- Any source that does not answer (a 5xx, a 429, a refused token, a body that is not a list, a
  timeout) makes the batch `partial`. A batch the 12 s budget stopped is `partial` too.
- An AudioMuse the hub could not reach on its last call is skipped: batches go straight to Tier 1,
  `partial`, until the re-probe (15 s after the failure, and every 10 min) finds it again.
  "Could not reach" is a refused connection, a timed-out call, or a 401/403 (the hub's
  `AUDIOMUSE_TOKEN` is wrong, logged once, without the token). A 500 from AudioMuse is a failed
  source but not an unreachable one, and the hub's own "no slot free" is neither: it fails one
  request only.
- The stations call AudioMuse through §14's proxy but in a pool of their own (2 slots), so station
  load never makes an older client's `/sonic/*` call wait.

**Your mix** takes its anchors from AudioMuse's Sonic Fingerprint of the hub's Navidrome user
(`HUB_ND_USER`, `n=100`): its first rows, at distance 0, are that user's own most-played tracks,
and up to 5 of them become the anchors (the first 3 rows when none is at distance 0). Unlike a
radio's seed they are served, first, when not played in the last 14 days. Everything else is as
for a radio. It is that user's mix, whoever asks.

### 18.4 State, history, limits

- **Stations:** at most 8 (the least recently used is dropped, never the one the session is bound
  to), each expiring after 24 h unused, kept in a file of their own beside `state.json`
  (`<state>.stations`, written at most every 30 s and on a graceful stop) so a restart keeps them.
  `state.json` is rewritten on every session broadcast and no longer carries them. A queue bound
  to a station that is dropped is unbound (`session.stationId` → `null`).
- **Play history:** the last 2,000 plays from the last 14 days, in its own file beside
  `state.json` (`<state>.history`), written at most every 30 s and on a graceful stop. Each play is
  an id, a time and a hashed title key (8 bytes of BLAKE2b over the normalised title and primary
  artist), so the file holds no song names. Fed by every track of the session (a play is ≥50% or
  ≥4 min, or a play-through), and by `played` signals; the same id again within 30 min is the same
  play. Never in `health`, `welcome` or a log line. `HUB_STATION_HISTORY=0` keeps it in memory only.
  An entry that is not a finite time, a song-shaped id and a hex key is dropped on reading; a
  bad file never stops the hub.
- **Limits:**
  - A request has 12 s from its arrival; what is found by then is answered with
    `partial: true`. **A mood's list is inside that budget** (`start`, `count` and the `mood`
    signal wait for it too): a list not built in time is `409 mood_unavailable` with
    `building: true`, not a held request (§18.5). So is a `start`'s list that lands with
    less than 2 s of the 12 s left (`MOOD_LATE_S`): the ladder has no time to serve more than
    a thin `partial` station, or to answer anything but `503 "no tier answered"`, so the
    start says `building` and the next ask finds the list.
  - One computation per station at a time, two stations computing at once. A request that waits
    out its 12 s for either is answered without computing: `next` with no tracks and
    `partial: true`, `start` with `503 {fallback: true, busy: true}`.
  - At most two AudioMuse calls in flight per request, inside §14's pool.
- **Unchanged:** §14's `/sonic/alchemy` and `/sonic/fingerprint` stay for older clients.

### 18.5 Moods

A **mood** is a named list of the owner's own songs, ranked by AudioMuse's CLAP text search (P7,
2026-10-20). The catalogue is the hub's, in `hub.py` beside the characters (`MOODS`), so a prompt
is reworded without a client release. A mood's name alone is the wrong search for most moods;
each mood is **four short prompts that describe the sound**, merged one rank at a time with at
most 3 songs per artist (the 2026-10-19 spike, `SESSION-2026-10-19-mood-prompt-test.md`). The
similarity score is never read: rank only.

- **Ten Home moods** (Relax, Sleep, Romance, Sad, Energize, Feel good, Party, Workout, Commute,
  Focus) each have four **tiles**. A tile is ONE of the mood's prompts alone (or a prompt of its
  own: Party's fourth), so its songs are a single sound. Navic draws a mix of about 50 from a
  tile's list each time its page opens.
- **Three extra moods** (Pump-up, Upbeat, Downbeat) have prompts and no tiles: they exist for the
  queue's chips and the radio's filter.
- The **merged list** (the four rated prompts, its first 1000) is what the chips, autoplay and the
  filter use. A tile's own prompt never changes it.

Same port, bearer and whitelist rule as §18.1. Enabled when `HUB_TOKEN` and `AUDIOMUSE_URL` are
set; disabled, the catalogue answers `configured: false` and the other routes
`503 {fallback: true}`. **A hub older than this answers 404 on every route, which a client reads
as "no moods": no chip, no error.**

**`GET /sonic/mood/catalogue`**, always 200:

```jsonc
{ "configured": true,   // AUDIOMUSE_URL is set
  "available": true,    // AudioMuse answered and CLAP is loaded (clap/stats, re-asked ≤ every 10 min,
                        //   15 s after it did not answer, at once after a search said it is down)
  "ready": true,        // all 13 merged lists are built (the chips need them; tiles do not)
  "version": "2026-10-20",
  "moods": [
    { "id": "relax", "label": "Relax", "group": "home", "filter": true, "maxSeconds": 480,
      "depth": 300,
      "variants": [ { "id": "acoustic", "title": "Acoustic evenings", "hue": [32, 12] }, … ] },
    …
    { "id": "pump-up", "label": "Pump-up", "group": "extra", "filter": true, "maxSeconds": null,
      "depth": 300, "variants": [] } ] }
```

Moods come in display order. Ids are lowercase with hyphens; a variant id is unique within its
mood and a variant `title` across the catalogue (a saved queue is matched to its mood by name).
`filter` marks the eight words the radio's mood filter offers. `maxSeconds` is the owner's length
rule, applied by the client to its own durations (AudioMuse's stop at 600 s): `null` is no limit.
`depth` is how far into a tile's list a mix is drawn from (200 for Sleep and Focus). `hue` is
two hues for the tile's generated art.

**`POST /sonic/mood/list {mood, variant}`** → `200 {mood, variant, depth, version, ids}`: the
tile's songs, Navidrome ids in rank order, at most 3 per artist, the first `depth`.
`400 {code: "bad_request"}`; `404 {code: "mood_unknown" | "variant_unknown"}` (an extra mood has
no variant); `503 {fallback: true}` when the search failed (AudioMuse unreachable, CLAP not
loaded). The ids are what AudioMuse analysed: a client resolves them in its own library and
drops what it does not hold.

**`POST /sonic/mood/for {id}`** → `200 {ready, moods: [{id, rank}]}`: up to 3 moods whose merged
list holds the song within its first 600 (`MOOD_FOR_SONG_RANK`), best rank first. `ready: false`
and no moods while the lists are building, or after a build that failed.

**A mood ask never outlasts the station budget** (2026-10-24). `start {mood | moodFilter}`,
`count {moodFilter}` and the `mood` signal wait for the mood's merged list at most `STATION_BUDGET_S`
(12 s) from their arrival. A list not built by then answers **`409 {code: "mood_unavailable",
building: true}`** (`building` is additive: absent on an older hub, and absent on a 409 that is a
failure, not a build in progress). The build is not cancelled: it finishes in the background and is in
memory for the next ask, so asking again shortly gets the station. Before this, a restart's first ask
held the request for the whole build (27 and 31 s measured; CLAP takes 4 s a search and 13 moods are
52 searches, one at a time) and a plain `start` meanwhile answered `503 busy`. A client renders
`mood_unavailable` as it always did (the unavailable line with a retry) and need not read `building`;
it is there for logs and a later "still building" line. A station already running whose filter's list
cannot be had inside a batch's budget is `partial` and empty, as before (below).
**`start` also answers `409 mood_unavailable` with `building: true` when the list lands in
the last 2 s of its 12 s** (`MOOD_LATE_S`, 2026-10-28): what is left would not serve a station,
and the list is in memory for the next ask. This is `start` only: `count` and the `mood` signal
serve what they find (the signal's edit takes a fresh 12 s budget of its own, so its worst case
is about 24 s).

**Building.** One search per prompt (`/api/clap/search`, `limit` 600), one at a time in the
stations' pool, single-flight per prompt. A list lives 6 h and a stale one is served while it is
rebuilt. A mood's merged list is stored only when all four of its searches answered: a merge of
three is never served. **A search that answers 200 with no rows is a failed search** (2026-10-24):
nothing is stored, `ready` stays false and `catalogue.ready` says so until every merged list holds
rows, the mood is asked again after the same 60 s, and a `start` on it is `409 mood_unavailable`
(no `building`), never a `200` with `exhausted: true` and no tracks. The hub notes such a search
in its debug log (`HUB_DEBUG`) only. A failed build is tried again no sooner than 60 s later. All 13 are built
once the stations have probed AudioMuse, so the first Home visit after a restart usually finds
`ready`; the tiles do not wait for it.

**A mood steering a station (Part B).** Two ways, never both on one station:

- **Source** (`start {mood}` or the `mood` signal; the queue's chips): the station's gate is ONE
  virtual anchor, `mood:<id>`, whose "nearest list" is the mood's merged list, cut at the
  character's ceiling (Familiar 150, Blend 400, Discover 1000). A filter on the station's own pool
  would leave a median of 5 songs at Blend (measured 2026-10-20, one seed, the first 600 of a
  mood), so autoplay would run dry; as the source it cannot. The seed and the likes are still the
  anchors for alchemy, and the spacing, cooling and history rules apply as ever. Explore's drift
  and Navidrome (Tier 1) are not used: neither knows the mood. `""` returns to the anchors.
- **Filter** (`start {moodFilter}`, a custom radio's recipe; P5's Tune screen): every candidate
  must also be among the first 1000 of the mood's list. The live `count` is the honest answer to
  how much is left (three artists at Blend: a median of 70). An empty intersection is
  `exhausted`, never a relaxed filter.

Both persist with the station and are echoed by `start`, `next` and the `station` frame (`mood`,
`moodFilter`, null when unset). A mood whose list cannot be had during a batch (after a hub
restart with AudioMuse down) makes the batch `partial` and empty: never unfiltered, never the
seed's neighbours instead. A client that sends neither key gets exactly the station it got before.

---

## 19. Clips (`/lb/clip`, `/lb/clip/audio`)

A 30-second clip of a track the library lacks, for an app to play on a row it has no
file for. lb-bot finds the track on Deezer by whole-name equality (a wrong clip is
worse than none, so there is no fuzzy match) and fetches the clip from Deezer's clip
host; the hub proxies two routes to it. Both are open to any signed-in user, as
`/lb/deezer/chart` is, and neither is cached by the hub: lb-bot already keeps a find
(and knows an outage from a miss), so a hub copy would only add staleness, and the
audio is half a megabyte in a cache bounded by entries, not bytes.

**`GET /lb/clip?artist=&title=&album=&durationMs=&rgid=&release=&recording=&disc=&position=`**
(the only params the hub forwards; all but `artist` and `title` are optional, a
`durationMs` that is not a whole number is ignored by lb-bot)

The last five identify the album and the track, and all five are optional. The hub
forwards each one that is present and invents none (no empty `rgid=`), and does not
check their form: lb-bot ignores a malformed one.

| Param | Identifies | Where an app takes it |
|---|---|---|
| `rgid` | the MusicBrainz release group of the album | the not-owned album page's release group; in the gaps box, the gap answer's `rgid` |
| `release` | the release whose tracklist the app shows | the not-owned album page's release; in the gaps box, the gap answer's `canonicalMbid` |
| `recording` | the track's MusicBrainz recording | the tracklist row's recording MBID; in the gaps box, the row's `recordingMbid` |
| `disc`, `position` | the track's place on the release | the tracklist row's disc and position; in the gaps box, the row's `disc` and `position`. Only a tiebreak between two tracks of one title, never an identity |

Why: identity beats names. With them lb-bot uses the Deezer album that MusicBrainz
itself links and the track's ISRC, and falls back to the name-only search only when
nothing else can. An older app sends none of the five and an older hub drops them;
the result either way is today's name lookup, so there is no feature flag.

| Answer | Body |
|---|---|
| 200 | `{"found": true, "id": "dz:138539981", "title": "Karma Police", "artist": "Radiohead", "album": "OK Computer", "seconds": 30, "mime": "audio/mpeg", "source": "Deezer"}`: `title`, `artist` and `album` are Deezer's spellings of what was matched |
| 200 | `{"found": false}`: Deezer answered and nothing passed |
| 400 | `{"error": "artist and title are required"}` |
| 502 | `{"error": "Deezer did not answer"}`: an outage or lb-bot's deadline; never cached |

**`GET /lb/clip/audio?id=dz:<digits>`** (the only param; the route takes an id,
never an address)

| Answer | Body |
|---|---|
| 200 | the clip's bytes, `Content-Type: audio/mpeg`, passed through unchanged |
| 404 | `{"error": "no clip"}`: a malformed id, a track Deezer no longer has a clip for, or a clip answer that failed a check |
| 502 | `{"error": "Deezer did not answer"}` |

**What the hub does to a failure.** The two routes use the hub's usual screen-read
rule for an lb-bot failure (`LB_SCREEN_ERROR_KEYS`, §15). A non-200 answer keeps
only `error` (cut at 200 characters), `code`, `down` and `busy`. A body that is not a
JSON object with a string `error` or `code` (a text or HTML error page, a traceback)
becomes `{"error": "lb-bot answered <status>"}`. **A JSON `{"error": "..."}` body
passes through**, whatever its status: the hub does not rewrite lb-bot's own error
text. The hub is therefore not a second lock on what an error says; keeping the clip
address (and anything else private) out of every error text and exception message
that reaches these routes is lb-bot's job alone.

- **A clip is not an `ext:` track and never enters a queue.** No id from these
  routes is an `ext:` id (§16.2 stays the only place they are minted), and the `dz:`
  id means something to lb-bot's audio route alone. An app plays the bytes on this
  device only; they never enter the queue or the cast path.
- **§16.1 stands: the hub does not stream.** A clip is inside that decision, not an
  exception to it: the whole body is about 480 KB, far under `PROXY_MAX_RESPONSE`
  (4 MB), so `HttpProxy` reads it as one buffer and answers it in one piece, as it
  does any other route. A body over the cap is the hub's own 502 and no audio, never
  a truncated 200.
- **The hub announces these routes whether or not its lb-bot has them.**
  `advertised_routes()` lists what the hub can proxy, not what lb-bot answers; a new
  hub in front of an older lb-bot lists `GET /lb/clip` and lb-bot answers 404. An app
  must therefore read a 404 on `/lb/clip` as "no clips on this server", not as an
  error, and `GET /lb/clip/audio`'s 404 `{"error": "no clip"}` as "this clip is gone".

---

## 20. Covers of albums the library lacks (`/cover/release-group/<rgid>`)

For a client that cannot speak HTTPS, such as the PS5 app. Every other client fetches these
from the Cover Art Archive itself and should keep doing so. Offer it only when
`welcome.features` holds `"outsideCovers"`.

`GET /cover/release-group/<rgid>` with the device's bearer. `rgid` is the release group's
MusicBrainz id. There are no parameters: the caller never names an address.

| Answer | Body |
|---|---|
| 200 | the front cover, at most 500 pixels wide, `image/jpeg` or `image/png`, unchanged |
| 400 | `rgid` is not a MusicBrainz id |
| 401 | no valid bearer |
| 404 | `{"error": "no cover"}`; the hub asks again after six hours |
| 502, 504 | the archive did not answer, or not in time; never remembered |

The hub asks `coverartarchive.org` and follows its redirects only within `archive.org`, over
HTTPS, sending nothing of the caller's. At most four covers are fetched at once, and up to
32 MB of them stay in memory. lb-bot is not involved.
