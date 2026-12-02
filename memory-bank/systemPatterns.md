# System Patterns

## Repository layout (relevant parts)

```
ds41f-4xgx10-switchless/
  engine/server/serve.cpp        rank-0 request server: sessions, slots, prefill, image injection
  engine/server/image_prefix.h   image span matching helpers (common/suffix/budget)
  engine/server/durable_images.h image checkpoint index (disk tier)
  engine/server/durable_config.h env parsing for the image cache switches
  frontend/src/session.rs        front-end session table: text and image prefix planning
  frontend/src/server.rs         OpenAI API: start_images, finish_session, release_sessions
  frontend/src/protocol.rs       wire format, FLAG_IMAGE_CACHE / FLAG_DURABLE_IMAGE_CACHE
  tools/vision/                  torch encoder (image -> embedding rows)
tools/deploy-switchless/        deployment script that starts engine + front end + encoder
```

## Key mechanisms

### Text prefix reuse (works)

`SessionTable::plan` matches by text, returns a `Plan` with `session_id`, `base_session_id`,
`reused`. The engine's `go()` finds the session (or its base), calls `choose()` for a restart point,
and reuses KV state.

### Image prefix reuse (broken)

`SessionTable::plan_images` matches by expanded token ids plus image span signatures
`(start, rows, hash)`. The engine's `go()` has a separate `image_request` branch that scans
`image_cache_enabled` sessions, calls `image_prefix::common`, and picks a restart point.

The engine keeps an image session only when `finish()` sees `image_cache_enabled(f.rq)` true;
otherwise it releases the session at the end of the request. `image_cache_enabled` requires:

- `DSGB10_ORDINARY_IMAGE_PREFIX_CACHE=1` in the engine process,
- `FLAG_IMAGE_CACHE` in the submit flags,
- `base_session_id == 0`,
- the row buffer under the cap.

### Image row transfer

`images()` sends only the spans at or after the restart point (`image_prefix::suffix`), so a reused
prefix does not re-send rows.

## Conventions

- Every new engine code path is gated on `!img_span.empty()` or the image flag.
- Logs are the primary observability: `serve: req N restart: ...`, `serve: req N images: ...`,
  `serve: req N session ...: prompt ..., reused ...`.
