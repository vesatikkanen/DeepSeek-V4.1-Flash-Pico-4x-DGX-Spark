# Project Brief

## What this repository is

A fork of the Pico v2 (`spark-max`) inference stack for **DeepSeek-V4.1-Flash-1017** running on
**4x NVIDIA DGX Spark (GB10)** over a switchless 200G ConnectX-7 RoCEv2 ring.

- Engine: C++/CUDA (`ds41f-4xgx10-switchless/engine/`), rank 0 acts as the server
  (`engine/server/serve.cpp`), ranks 1-3 are workers.
- Front end: Rust OpenAI-compatible API (`ds41f-4xgx10-switchless/frontend/`), binary `dsfront`.
- Vision: a separate torch encoder container (`ds41f-4xgx10-switchless/tools/vision/`) that turns
  images into embedding rows; the engine injects those rows during prefill.
- Deployment: `tools/deploy-switchless/deploy-switchless.sh` (builds, configures, starts the
  service and the vision encoder).

## Scope of this task

**Vision prefix caching.** When a request carries images, the engine must be able to reuse the KV
state of a previous request that shares the same image spans, instead of re-prefilling the whole
prompt. Today, image requests are observed to be **always cold**:

```
serve: req 54 restart: no base named, and this engine does not hold the session; reused 0 (cold)
serve: req 54 images: 3 of 3 spans, 1872 rows, sent to every rank in 216.9 ms
serve: req 54 session 0006b11ef8200001: prompt 336230, reused 0 (cold), prefill 23542.4 ms (14282 tok/s)
```

The same session id (`0006b11ef8200001`) is cold again on the next turn (`req 56`), so the state is
not being found even though the front end keeps the session.

## Non-goals

- Changing text-only prefix reuse behaviour.
- Changing the vision encoder itself.
- Changing model numerics.
