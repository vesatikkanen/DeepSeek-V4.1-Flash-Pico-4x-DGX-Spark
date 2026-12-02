# Product Context

## Why this matters

Agentic clients (Claude Code style, IDE assistants) send a conversation that grows every turn. With
images in the conversation, every turn currently re-prefills the entire prompt:

- 336K-token prompt, 23.5 s of prefill per turn, at 14.3K tok/s.
- The user-visible effect is a multi-second stall on every follow-up message, plus wasted GPU time
  that competes with other users' decode.

Text-only conversations already get exact prefix reuse (`reused 125367 (end)` in the logs). Image
conversations must get the same treatment: reuse the longest common prefix, including the image
spans, and only prefill the new suffix.

## How it should work (intended behaviour)

1. The front end matches the new request against its session table, including image span
   signatures `(start, rows, hash)` so that a different image at the same position never reuses
   state (`SessionTable::plan_images`).
2. The engine, given a session it holds (or a base session it holds), restarts from the deepest
   usable restart point at or below the common prefix and reuses the KV state.
3. Image rows for the reused spans are not re-sent; only the suffix's spans are transferred
   (`image_prefix::suffix`).
4. The session's state is kept between turns (the engine keeps the session, the front end keeps the
   table entry), so turn N+1 reuses turn N's state.

## User experience goals

- Image follow-up turns should show `reused <large>` and a prefill time proportional to the new
  tokens only.
- No correctness regression: a changed image must never reuse the old image's state.
