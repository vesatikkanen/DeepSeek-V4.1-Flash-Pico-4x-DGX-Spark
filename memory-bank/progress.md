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

## DeepSeek-V4.1-Flash-1214 release support

- Implemented on `feat/model-1214`: 1214 control-token spans and span-aware tokenization; separate
  1017/1214 checkpoint, tokenizer, and rank-weight paths in the switchless deployment; 1017's
  abliterated overlay remains restricted to 1017.
- Updated the Python encoding-case generator to preserve the reference's optional 1214 spans.
- Verified shell syntax, release/path mapping, generator syntax, and whitespace. The Windows Rust
  check remains blocked only by existing Unix-specific APIs; run the Rust tests and validate the
  shared Wave 12 confidence gate on the Linux/GPU ring before production use.
- 2026-12-14 ring run: `dsw_convert --plan` aborted (`index names 96085 tensors, shards hold 96079`)
  because the 1214 download was missing `model-00048-of-00048.safetensors` (101.5 GB, holds
  `layers.14.engram.*`). The checkpoint phase now checks every shard the index names and resumes
  the download when any is missing.
