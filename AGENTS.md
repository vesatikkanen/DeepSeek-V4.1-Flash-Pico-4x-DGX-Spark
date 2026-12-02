# AGENTS.md

This repository keeps its project context and working state in the **Memory Bank**.

Before doing anything else, read:

- `memory-bank/projectbrief.md` — what this repository is and the scope of the current task
- `memory-bank/productContext.md` — why the work matters and the intended behaviour
- `memory-bank/activeContext.md` — **current focus, the persisted plan, and the latest checkpoint**
- `memory-bank/systemPatterns.md` — architecture and the mechanisms involved
- `memory-bank/techContext.md` — toolchains, build/test commands, runtime switches
- `memory-bank/progress.md` — what works, what is broken, and the decision history

Rules for every agent type (planning, implementation, review, research):

1. Read the Memory Bank before acting; it is the only link to previous sessions.
2. If `activeContext.md` holds a plan, continue from its recorded next step instead of re-planning.
3. After completing a step, update `activeContext.md` (status + checkpoint) before starting the next.
4. Record new patterns, decisions, and blockers in the Memory Bank as they are discovered.
5. Do not commit or push at intermediate checkpoints; commit once when the task is complete.
