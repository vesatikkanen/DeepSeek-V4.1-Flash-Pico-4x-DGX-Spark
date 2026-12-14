# Active Context

## Upstream port: bonellisystems Wave 12/13 — IN PROGRESS on `port/wave12`

Branch `port/wave12` is `bonelli/main` (Wave 12) with our 31 commits rebased on top, plus two
preparatory commits that had to land first.

**Done:**

1. `protocol: move the image-cache flags above upstream's Wave 12 bits` — `FLAG_IMAGE_CACHE`
   64→256, `FLAG_DURABLE_IMAGE_CACHE` 128→512, and the engine's `image_prefix::kFlagCache` /
   `kFlagDurable` with them. Upstream's `FLAG_LOOP`/`kFlagLoop` keep bit 64. Documented in
   `docs/protocol.md`.
2. `gumbel: one noise definition for the sampler, the drafter and the certified head` — the
   definition now lives in `engine/model/gumbel_rng.h` (no CUDA dependency, so the host test
   compiles it). `sample.cu`, `dspark.cu` and the certified head all use it. Adopted upstream's
   formula (`unit_f32` 23-bit, `gumbel_noise` via `log1p`); `sample_rng.h` is gone. Verified in
   Python float32 emulation: 2^23 bins open, exactly 1 legacy closed bin, adversarial hashes
   finite, full vocabulary finite.
3. The rebase itself: 33 commits replayed, 9 conflict sites resolved (CMakeLists, sample.cu,
   server.rs ×4, encoding.rs ×2, main.rs, protocol.rs, dspark.cu, start.sh ×2, serve.cpp).
4. `frontend: keep the loop branch and the merged test arms after the rebase` — restored the
   `loop_mode` branch in `finish_session`, carried `loop_mode`/`requested_model` through
   `Prepared::continued`, filled `plan_fresh`'s new `Session` fields, and made the fuzz test's
   match exhaustive.
5. `deploy-switchless.sh` moved to the Wave 12 profile: `CERT=2`, `WIDE_MOE_BM=auto`,
   `WIDE_FP4=0`/`WIDE_BF16RS=1`/`WIDE_WOA_FP8=1`, `WIDE_PIPE_MIN`/`WIDE_ATTN_PIPE_MIN=32`,
   `GCOUPLE_CF`/`CF_TAIL`, `DRAFT_FP4=79`, `COPY_ENTER=16`, `DRAFT_DYN=2`, `--spec-gate ratio`
   with the 8-value `--spec-row-ms`, `THINK_EXACT=3`/`THINK_OEA=2,24`/`THINK_EXACT_WIDE_MAXR=0`,
   `OEA=2,24,9`, `cfmlp_wave12.bin`, and the front-end's `--top-p 1.0 --thinking-reserve 8192
   --thinking-reserve-min 2048`. RELAX_P / MOE_PRUNE / MOE_PRUNE_WIDE are gone.

**Verification so far:** the frontend compiles to exactly the 17 pre-existing Unix-only errors
(`std::os::unix`, `UnixStream`, `Permissions::from_mode`, `Metadata::uid`/`mode`,
`FileType::is_socket`) — no new errors, and `--all-targets` adds only the same class in test code.
`deploy-switchless.sh` passes `bash -n`. The engine has **not** been compiled: this box has no
`nvcc` and no working MSVC toolset.

**Not done yet:** build the engine on the ring, run `cargo test` on Linux, run
`wave12_invariants_test` / `loop_parity_test` / `sample_rng_test`, and benchmark. Wave 13 is not
merged.

### Wave 13 — analysed, not ported (2026-12-06)

`bonelli/wave13` = `4bd46d4` = `bonelli/main` + 2 commits. It is the latest upstream state and
it is **not** in `port/wave12`.

- `5dca70f` — `configure-time-sync.sh` (GB10 EC clock fix: chrony + RTC blacklist) and a
  `STA_UNSYNC` check in `status.sh`. Host/ops only, no engine code.
- `4bd46d4` — the kernel wave: vectorised `act_quant` + `e4m3x4_hw` hardware e4m3 pack,
  MXFP4 V2b (2-stage BK=128 SMEM, 2 CTAs/SM), R4-2CTA mHC (`hc_boundary_r4_smem`,
  `DSGB10_PF_MHC_R4` default 1 for rows >= 345), V3 attn32 (4x collaborative FP8/NVFP4 Q
  quant, dg-split fused softmax), FP8 L2 swizzle in `gemm_fp8` (`group_rows` sweep),
  `skip_x_out` DRAM-write elision, and `tools/cubit_sass_opt.py`.

Merge surface: **zero** files in common with our branch, so a rebase onto `bonelli/wave13`
would be clean.

Caveats recorded before adopting it:

- It is a **different tuning point**, not a superset. `results/wave13_standard_bench.md` is a
  **single-GPU** run (1x GB10, 115.87 GiB, 96u goodput 1496.36 tok/s), so it is not comparable
  to the 4-node Wave 12 report. It needs its own ring benchmark.
- `tools/cubit_sass_opt.py` is **not wired into any build**. It needs `CUBIT_BIN`
  (default `~/w13/cubit/target/release/cubit`) and `CUBIT_SM121_TABLE`
  (`~/w13/cubit/tables/sm121a.json.gz`), is invoked manually, and falls back to stock ptxas on
  failure. `engine/CMakeLists.txt` still emits plain `-gencode arch=compute_121a,code=sm_121a`.
- `DSGB10_PF_MHC_R4` defaults to **1**, and the R4 path is taken before the `DSGB10_PF_MHC_R`
  branch, so for `rows >= 345` with `norm_w` it overrides our `PF_MHC_R=16`. It is skipped when
  `hc_boundary_tuning` has set `g_hc_rows` (only the bench does that).
- `configure-time-sync.sh` is a root host script, not part of the engine or the deploy script.

### How to test and roll back (pushed 2026-12-06)

`port/wave12` is pushed to `origin`. The deploy script's `--repo`/`--ref` path is the supported
way to run it, and it is safe because `origin/main` (`c870ce4`, Wave 11) is an ancestor of
`port/wave12`, so the script's "merge REPO_REF into the ref" step is a no-op.

- Default now: `./deploy-switchless.sh redeploy` deploys the fork's `port/wave12` (`REPO_URL`
  defaults to the fork, `REPO_REF` to `port/wave12`).
- Explicit: `./deploy-switchless.sh redeploy --repo https://github.com/vesatikkanen/DeepSeek-V4.1-Flash-Pico-4x-DGX-Spark.git --ref port/wave12`
- Previous: `./deploy-switchless.sh redeploy --repo https://github.com/vesatikkanen/DeepSeek-V4.1-Flash-Pico-4x-DGX-Spark.git --ref port/our-fixes`

Both are idempotent and both rebuild + restart. `need_engine_flags` refuses to start a binary
that predates a flag the script passes, so a stale build fails loudly instead of silently.

**Rollback caveat:** the two branches are not ancestors of each other, so switching back is a
checkout of the other branch, not a revert. The engine's session store and the front-end's
session table are on disk (`--session-gib`, `--table-sessions`); a downgrade after a Wave 12 run
should be treated as a cold start. If a downgrade misbehaves, `./deploy-switchless.sh stop`,
remove the service's session/keep files, then `start`.

**Fixed 2026-12-06:** `redeploy` rebuilt and restarted but never ran the gate phase, so a clone
whose `ds41deploy/` had no `cfmlp_wave12.bin` started rank 0 without its confidence MLP and died
at once (`spec: DSGB10_CF_MLP=...: 0 words, not 1384`, rc 134, restart loop). `redeploy` now
copies the gate files (`phase_gate`) before it stops the service. If a box is already in that
state, `./deploy-switchless.sh --phase gate` fixes it without a rebuild.

**Verified on the ring 2026-12-06:** `port/wave12` at `4899f6e` builds clean (engine + front-end),
`redeploy` copies `cfmlp_wave12.bin` to all four boxes, and the service comes up serving with
`0 restarts` and `/health` 200. Note the clone must be *on* `port/wave12` first: a stale
`deploy-port-*` checkout makes `git pull` fail (no upstream) and silently serves the old profile
and the old gate file (`cfmlp_wave3.bin`).

**Not reversible in place:** the flag-bit move (image cache 64/128 → 256/512) and the Gumbel
formula change are both wire/behaviour changes. A Wave 11 front-end talking to a Wave 12 engine
(or the reverse) will misread the image-cache bits, so always redeploy both sides together —
which `redeploy` does.

## Current focus

`bonellisystems/DeepSeek-V4.1-Flash-Pico-4x-DGX-Spark` has moved past our merge base
`c870ce4` (the Wave 11 release):

- `main` = `3448989` (Wave 12, 8 commits): Gumbel `+INF` fix, `CERT=2` Gumbel-max head,
  KV-cached thinking reserve, DSML parser hardening, R5-A@300 recurrent-depth looping,
  pico-dream, adaptive wide-MoE / draft tuning.
- `wave13` = `4bd46d4` (2 commits): cubit v5 SASS optimiser, MXFP4 V2b, R4-2CTA mHC,
  V3 attn32, FP8 L2 swizzle, vectorised `act_quant`.

Our `port/our-fixes` is 31 commits past the same base, so this is a merge of disjoint work,
not a rebase. Files both sides edited (conflicts expected): `engine/server/serve.cpp`,
`engine/server/cmd.{cpp,h}`, `engine/server/main.cpp`, `engine/model/{model.cu,model.h,impl.h,
sample.cu,spec.cu,prefill.cu,CMakeLists.txt}`, `engine/dspark/dspark.cu`,
`engine/kernels/dsk.h`, `frontend/src/{server.rs,session.rs,main.rs,encoding.rs,protocol.rs}`,
`start.sh`.

Planned phases (value/risk order; details in the session's analysis):

1. Cheap correctness/parity fixes: Gumbel `+INF` unification, `gemm_bf16x_head` M<=640,
   `--spec-row-ms` 6-or-8, `DSGB10_DRAFT_MAXB` bound, `moe_prefill_shout`, DSML parser
   hardening + `in_reasoning()`.
2. Serving features: thinking reserve, `-loop` alias + `FLAG_LOOP`/`kCmdLoop`/`LoopScope`/
   `plan_fresh`, R5-A@300 `loop.{h,cu}` + model hooks, `DSGB10_THINK_OEA`,
   `DSGB10_WIDE_WOA_FP8`/`WIDE_ATTN_PIPE_MIN`, `WIDE_MOE_BM=auto`/`DRAFT_WIDE_ND`,
   `CERT=2` Gumbel-max.
3. Deployment: `cfmlp_wave12.bin`, flag mapping in `deploy-switchless.sh`, `dreaming/`,
   `tools/wave12_gate.py`.
4. Wave 13 kernels, benchmark-gated: vectorised `act_quant`/`e4m3x4_hw`, MXFP4 V2b,
   R4-2CTA mHC, V3 attn32, FP8 L2 swizzle, `cubit_sass_opt.py`.

Open decisions: adopt upstream's 32-bit Gumbel formula (changes sampled tokens for a seed)
vs. keep our endpoint clamp; whether to ship the `-loop` alias (needs the R5-A@300 adapter);
whether `start.sh` stays the upstream reference or is mirrored into `deploy-switchless.sh`;
whether Wave 13 lands before Wave 12 is benchmarked on our ring.

### Rebase feasibility: measured, not guessed (2026-12-06)

A trial `git rebase --onto bonelli/main c870ce4` of all 31 commits was run in a throwaway
worktree and then discarded. Result: **the rebase is feasible but is not a clean replay.**

- 31 commits replayed; **9 stopped on conflicts**, 22 applied cleanly.
- Conflict sites, in order: `model/CMakeLists.txt` + `model/sample.cu` (Gumbel), `frontend/src/
  server.rs` (session trim vs. loop/thinking-reserve), `frontend/src/encoding.rs` (our lenient
  DSML matchers vs. upstream's `fail(&str)` signature), `frontend/src/main.rs` +
  `protocol.rs` (flag bits), `dspark.cu` (Gumbel), `start.sh` (frontend args), `serve.cpp`
  (no-slot wait vs. loop-mode gate), `server.rs` again (cancelled-session `finish_session`).
- **Hard blocker found: flag-bit collision.** We allocate `FLAG_IMAGE_CACHE = 64` and
  `FLAG_DURABLE_IMAGE_CACHE = 128` (`frontend/src/protocol.rs`, mirrored by
  `engine/server/image_prefix.h` `kFlagCache`/`kFlagDurable`). Upstream allocates
  `FLAG_LOOP = 64` and `kFlagLoop = 64`. A naive merge silently makes every image-cache
  request look like a loop request and vice versa. One side must move; the wire protocol is
  shared by engine and frontend, so both must move together.
- **Second blocker: Gumbel formula divergence.** Upstream's `unit_f32`/`gumbel_noise` (23-bit,
  `log1p`) and our `sample_unit` (24-bit, endpoint clamp) are different functions. `CERT=2`
  pruning is only sound if the cert kernels and the sampler use the *same* noise. Porting
  `CERT=2` without unifying the noise produces a bound that prunes the wrong rows.
- After resolution the tree compiles to the same 17 pre-existing Unix-only errors as the
  untouched branch (`std::os::unix`, `tokio::net::UnixStream`, `Permissions::from_mode`,
  `Metadata::uid`/`mode`, `FileType::is_socket`) — i.e. no new breakage, but also no
  Windows-side verification of the merged logic. Real validation needs the Linux ring.
- Feature-presence audit after the trial: upstream's `loop_mode`, `thinking_reserve`,
  `FLAG_LOOP`, `plan_fresh`, `metrics_body`, `in_reasoning`, `gumbel_noise`, `kCmdLoop`,
  `LoopScope`, `moe_prefill_shout`, `WIDE_MOE_BM`, `DRAFT_WIDE_ND`, `THINK_OEA`,
  `WIDE_WOA_FP8`, `WIDE_ATTN_PIPE_MIN` and our `sample_unit`, `durable_image`,
  `image_prefix`, `interleave_pct`, `trim_to`, `no_slot`, `table_sessions`, `reasoning_stall`,
  `loop_guard`, `JsonFenceFilter` all survive. Nothing was silently dropped.

Conclusion: the plan is sound, but it must be a **rebase with a protocol-bit decision made
first**, not a mechanical replay. Recommended order: (1) decide the flag-bit layout and the
Gumbel formula, (2) rebase, (3) resolve the 9 conflicts with those decisions in hand, (4) build
and test on the ring.

## Current focus

**Wave 12 is ported and pushed; Wave 13 is the open decision.** The vision prefix-caching task
below is still paused.

Wave 13 is a clean merge (zero shared files) but is a *different tuning point*, not a superset,
and its only benchmark is a single-GPU run. Recommended: benchmark `port/wave12` on the ring
first, then decide whether to open `port/wave13` on top of it. If it is adopted, the R4 mHC
default and the un-wired `cubit_sass_opt.py` are the two things to settle before deploying.

### Vision prefix caching is not happening: every image request is cold. (paused)

Observed (user-provided engine log):

```
serve: req 54 restart: no base named, and this engine does not hold the session; reused 0 (cold)
serve: req 54 images: 3 of 3 spans, 1872 rows, sent to every rank in 216.9 ms
serve: req 54 session 0006b11ef8200001: prompt 336230, reused 0 (cold), prefill 23542.4 ms (14282 tok/s)
...
serve: req 56 restart: no base named, and this engine does not hold the session; reused 0 (cold)
serve: req 56 session 0006b11ef8200001: prompt 337599, reused 0 (cold), prefill 23687.6 ms (14252 tok/s)
```

The same session id is cold on consecutive turns, while a text session in the same log reuses
correctly (`req 55 restart: a fork of 0006b11ef8200006: common prefix 125863 ids; reused 124928
(snapshot)`). So the image path loses the engine's session state between turns.

## Plan (multi-step; persisted before implementation)

Goal: make an image request reuse the engine state of the previous turn of the same session, and
keep the image session alive between turns, without weakening the collision-free image matching.

1. **[in progress] Reproduce the decision path in code and identify the exact gate that drops the
   session.** Files: `ds41f-4xgx10-switchless/engine/server/serve.cpp`
   (`image_cache_enabled`, `finish`, `go`, `prune_images`),
   `ds41f-4xgx10-switchless/frontend/src/session.rs` (`plan_images`),
   `ds41f-4xgx10-switchless/frontend/src/server.rs` (`start_images`, `finish_session`),
   `tools/deploy-switchless/deploy-switchless.sh` (flags/env actually passed).
   Verification: a written trace of which condition is false for the logged requests.

2. **[pending] Fix the gate(s) so an image session is kept and matched.** Expected candidates:
   the `base_session_id == 0` requirement in `image_cache_enabled`, the `S->image` /
   `image_cache_enabled` branch in `finish()` that releases the session, and the front-end's
   in-place vs fork decision in `plan_images`.
   Verification: unit tests in `frontend/src/session.rs` and, if present, engine tests.

3. **[pending] Verify the reuse actually happens end to end.** Check that the second turn of an image
   session logs `reused <n>` and a prefill proportional to the new tokens, and that a changed image
   still starts cold.
   Verification: log lines from a live run, or the closest available test harness.

4. **[pending] Update documentation.** `ds41f-4xgx10-switchless/docs/vision.md` ("Not done (v1): no
   prefix reuse for image turns") and `docs/engine.md` if the session-keeping rules change.

## Decisions

- Keep the collision-free `(start, rows, hash)` matching as the only reuse criterion; never reuse
  across a differing image.
- Do not change text-only behaviour.

## Next step

Step 1: read the exact gate conditions and the deploy flags, and record which one fails.

## Newer active task: DeepSeek-V4.1-Flash-1214 release support

The current work is on branch `feat/model-1214`; this section supersedes the older "Current focus"
heading above. The paused image-prefix-caching investigation remains separate and unchanged.

**Status:** implementation and local checks complete; runtime testing on the Linux/GPU ring remains.

1. Added 1214 prompt control-token spans and span-aware tokenization. Unmarked token spellings in user
   and tool text are encoded as ordinary text; assistant grounding markers and generated image
   placeholders retain their control-token IDs. 1017 continues using its original tokenization.
2. Added `MODEL_RELEASE=1017|1214` selection to the switchless deployment. Checkpoints, tokenizers,
   and rank weights have separate paths; 1017 abliterated weights remain supported and are rejected
   with 1214. Deploy and start select the matching model ID and chat encoding.
3. Updated the case generator to include reference spans for 1214 and added focused span tests.
4. The current Wave 12 confidence-gate calibration is reused for 1214 but has not been validated; the
   deployment warns about this before serving.

**Validation:** deployment script syntax, release/path selection, Python generator syntax, and
whitespace checks pass. `cargo check --tests` reports only the repository's existing Unix-only API
errors on Windows (17 library errors plus 3 test-only errors); no new Rust type errors were reported.
The tests still need to run on Linux, and the 1214 gate behavior needs ring validation.
