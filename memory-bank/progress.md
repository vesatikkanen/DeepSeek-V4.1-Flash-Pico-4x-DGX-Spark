# Progress

## Status

| area | state |
|---|---|
| Text prefix reuse | works (logs show `reused 125367 (end)`) |
| Image prefix reuse | **broken: every image request is cold** |
| Vision encoder | works (rows are produced and injected) |
| Memory Bank | created 2026-12-04 |

## Known issues

1. `serve: req N restart: no base named, and this engine does not hold the session; reused 0 (cold)`
   for image requests, repeatedly, for the same session id across turns.
2. `serve: req N images: X of X spans, ...` — every span is re-sent, confirming `q == 0`.

## Evolution of decisions

- 2026-12-04: task opened. Hypothesis from the user: the image path is the cause. Plan written to
  `memory-bank/activeContext.md`; investigation of the exact gate is step 1.
