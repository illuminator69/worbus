# Results: search-browse lane H (hub), 2026-12-10

Base f3f6351, branch feat/search-browse-2026-12-10. H1 commit 3288fe3.

## What changed
- `LB_ROUTES` `/lb/artist/similar` and `/lb/artist/lookup` forward `images` (opt-in upstream; part of the cache key).
- New `GET /lb/artist/pictures` -> `/api/artist/pictures`: param `names`, cached 6 h (PROXY_CACHE_TTL_LONG) except an answer with `partial: true`, which is never cached (route flag `skip_partial`, checked in LbProxy._cache_ttl), PROXY_SLOW_TIMEOUT, not in LB_LIBRARY_ROUTES.
- PROTOCOL.md §15 route table updated (params and the new row).
- New suite `hub/tools/test_lb_routes_search_browse.py`.

## Tests
- Red at base (new suite only): similar and lookup reached lb-bot without `images=1`; `/lb/artist/pictures` answered 404 unknown route. The other 62 suites printed PASS.
- Green: all 63 suites print PASS, no FAIL, 14m19s wall.

## Scratch curl (stub lb-bot, fake Navidrome, made-up token; scratch ports)
```
GET /lb/artist/similar?name=Radiohead&images=1 -> 200
GET /lb/artist/lookup?q=moth&images=1 -> 200
GET /lb/artist/pictures?names=Bj%C3%B6rk%0ATyler -> 200 {'pictures': {}, 'partial': False}
upstream: /api/artist/similar name=Radiohead&images=1
upstream: /api/artist/lookup q=moth&images=1
upstream: /api/artist/pictures names=Bj%C3%B6rk%0ATyler
```

## Old/new matrix
| hub | lb-bot | result |
|---|---|---|
| new | new | images forwarded, pictures routed |
| new | old | old lb-bot ignores `images` (no photos); `/lb/artist/pictures` is its 404, passed through as 404 |
| old | new | `images` dropped, pictures 404 "unknown route": client shows no photos |

## Not verified
Real lb-bot (lane S's) end to end through this hub; the old-lb-bot 404 for pictures is reasoned from the generic pass-through (covered for follows), not run here.

## Fix round 1 (review)
- A `/lb/artist/pictures` answer with `"partial": true` is not cached; a complete one stays cached 6 h. Tests: partial makes two upstream calls for two identical asks, complete makes one; `images=1` and no `images` on `/lb/artist/similar` are two cache entries.
- Red: with the hook absent the partial test failed (1 upstream call, not 2); with `images` removed from similar's params the key test failed (1 call, not 2).
- Green: all 63 suites print PASS, no FAIL, 14m19s.
