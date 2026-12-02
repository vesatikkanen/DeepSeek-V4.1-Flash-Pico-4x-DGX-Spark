# Tech Context

## Languages and toolchains

- Engine: C++/CUDA (`nvcc`, CUDA 13.0, `sm_121a` for GB10), CMake. Build via `./build.sh`.
- Front end: Rust (`cargo`), binary `dsfront`.
- Vision encoder: Python + torch, run in a container (`VISION_IMAGE`, default
  `lmsysorg/sglang:dev-dsv41`).
- Deployment: bash (`tools/deploy-switchless/deploy-switchless.sh`).

## Build and test commands

- Full build: `./build.sh` (add `--with-vision` for the encoder image).
- Front-end tests: `cargo test` in `ds41f-4xgx10-switchless/frontend`.
- Engine tests: `ds41f-4xgx10-switchless/engine/server/tests` (see CMakeLists there).
- Vision encoder CPU tests: `python3 -m unittest discover -s tools/vision -p 'test_*.py' -v`.

## Runtime switches relevant to this task

| switch | where | meaning |
|---|---|---|
| `DSGB10_ORDINARY_IMAGE_PREFIX_CACHE=1` | engine env, every rank | enables the engine's image prefix cache |
| `--image-prefix-cache` | dsfront flag | sets `FLAG_IMAGE_CACHE` on image submits |
| `DSGB10_ORDINARY_IMAGE_DURABLE=1` | dsfront env | adds `FLAG_DURABLE_IMAGE_CACHE` (disk tier) |
| `DSGB10_ORDINARY_IMAGE_DEEPER_DISK=1` | engine env | allows the disk tier to beat a short RAM reuse |
| `DSGB10_ORDINARY_IMAGE_DURABLE_BYTES` | engine env | disk tier budget |
| `--max-image-rows`, `--max-image-rows-in-flight` | dsfront flags | row caps |

`tools/deploy-switchless/deploy-switchless.sh` sets the engine variable and the front-end flag
together when `VISION=1` and `FIXES=1` (the defaults).

## Constraints

- The engine's session store is sized by `--session-gib`; image sessions hold their rows in RAM
  (`image_rows`), capped by `image_prefix::kMaxRowBytes` (128 MiB) and `kMaxEntries` (4).
- Image sessions are owned by one live front-end connection (`image_owner`); a dead connection
  prunes them.
