# deploy-switchless.sh: the whole ring from one command

[deploy-switchless.sh](deploy-switchless.sh) takes a fresh 4-box switchless ring to a serving endpoint,
and keeps it there. It is the manual procedure in
[the recipe's README](../../ds41f-4xgx10-switchless/README.md) and
[operations.md](../../ds41f-4xgx10-switchless/docs/operations.md) written down once, with the order,
the checks and the resumability that a hand-run does not have.

It is a deployment tool, not a model or a front-end: the engine, the front-end and the recipe are
[bonellisystems/DeepSeek-V4.1-Flash-Pico-4x-DGX-Spark](https://github.com/bonellisystems/DeepSeek-V4.1-Flash-Pico-4x-DGX-Spark)'s
(the `spark-max` fork of [Picom-code/pico-dgx-ds4](https://github.com/Picom-code/pico-dgx-ds4)).

Run it on rank 0, the box with passwordless SSH to the other three.

```bash
./tools/deploy-switchless/deploy-switchless.sh              # what this is, what it can do, where things stand
./tools/deploy-switchless/deploy-switchless.sh deploy       # every phase, in order (first run: hours, 475 GB)
./tools/deploy-switchless/deploy-switchless.sh status       # what the service is doing, and the boxes
./tools/deploy-switchless/deploy-switchless.sh logs         # the last lines of its logs
```

- [The network](#the-network): the cabling, the addresses, and how to set them up
- [The deployment](#the-deployment): the twelve phases, in order
- [Where it puts things](#where-it-puts-things)
- [What it deploys](#what-it-deploys)
- [The service afterwards](#the-service-afterwards): start, stop, status, logs, and why a request fails
- [Settings](#settings)
- [The served settings](#the-served-settings-tuned1)
- [Images](#images)
- [Testing it without a ring](#testing-it-without-a-ring)
- [What it does not do](#what-it-does-not-do)

## The network

Four GB10 boxes in a **directed ring**: each box has one ConnectX-7 with two QSFP ports, port `f0`
facing the next rank and port `f1` facing the previous one. There is no switch. Rank 3's `f0` cabled
back to rank 0's `f1` closes the ring.

```
                        ┌──────────────────────────────────────────────┐
                        │                                              │
                        │  L3: 200G, 10.141.80.0/24 + 10.141.81.0/24   │
                        │                                              │
                        ▼                                              │
        ┌───────────────────────────────┐              ┌───────────────────────────────┐
        │  rank 0        qspark01       │              │  rank 3        qspark04       │
        │  ASUS Ascent GX10             │              │  NVIDIA DGX Spark             │
        │  192.168.2.101  (management)  │              │  192.168.2.104  (management)  │
        │                               │              │                               │
        │  f0 ──► 10.112.80.1/24        │              │  f0 ──► 10.141.80.1/24        │
        │         10.112.81.1/24        │              │         10.141.81.1/24        │
        │  f1 ◄── 10.141.80.2/24        │              │  f1 ◄── 10.134.80.2/24        │
        │         10.141.81.2/24        │              │         10.134.81.2/24        │
        └───────────────┬───────────────┘              └───────────────▲───────────────┘
                        │                                              │
      L0: 100G          │                                              │        L2: 200G
      10.112.80.0/24    │                                              │        10.134.80.0/24
      10.112.81.0/24    │                                              │        10.134.81.0/24
                        │                                              │
                        ▼                                              │
        ┌───────────────────────────────┐              ┌───────────────────────────────┐
        │  rank 1        qspark02       │              │  rank 2        qspark03       │
        │  ASUS Ascent GX10             │              │  NVIDIA DGX Spark             │
        │  192.168.2.102  (management)  │              │  192.168.2.103  (management)  │
        │                               │              │                               │
        │  f0 ──► 10.123.80.1/24        │              │  f0 ──► 10.134.80.1/24        │
        │         10.123.81.1/24        │              │         10.134.81.1/24        │
        │  f1 ◄── 10.112.80.2/24        │              │  f1 ◄── 10.123.80.2/24        │
        │         10.112.81.2/24        │              │         10.123.81.2/24        │
        └───────────────┬───────────────┘              └───────────────▲───────────────┘
                        │                                              │
                        │        L1: 200G                              │
                        │        10.123.80.0/24                        │
                        │        10.123.81.0/24                        │
                        │                                              │
                        └──────────────────────────────────────────────┘
```

### The addresses

Each link carries two subnets, one per PCI domain: domain 0 (`rocep1s0f*`) and domain 1
(`roceP2p1s0f*`). Rank `r`'s `NEXT_IP<d>` and rank `r+1`'s `PREV_IP<d>` are the two ends of the same
link, so they share a subnet.

| Link | Subnets (domain 0 / domain 1) |
| --- | --- |
| rank 0 → rank 1 | `10.112.80.0/24` / `10.112.81.0/24` |
| rank 1 → rank 2 | `10.123.80.0/24` / `10.123.81.0/24` |
| rank 2 → rank 3 | `10.134.80.0/24` / `10.134.81.0/24` |
| rank 3 → rank 0 | `10.141.80.0/24` / `10.141.81.0/24` |

The management network (`192.168.2.0/24`) is how rank 0 reaches ranks 1-3 over SSH.

### The devices

| PCI domain | Port facing the next rank | Port facing the previous rank |
| --- | --- | --- |
| 0 | `rocep1s0f0` | `rocep1s0f1` |
| 2 | `roceP2p1s0f0` | `roceP2p1s0f1` |

`GID_INDEX=3` is the RoCE v2 GID of the netdev's IPv4 address. The engine checks it against the
addresses above, and finds the GID by address rather than trusting the index.

### Setting it up

`--phase net` prints the `ip addr add` / `ip link set` commands each box needs, and writes the same
addresses as a netplan file per box under `$WORK/netplan/`. It does not run them unless `NET_APPLY=1`
(they need sudo), and it does not install the netplan files: copy each to `/etc/netplan/60-ring.yaml`
on its box and run `sudo netplan apply`.

The kernel must be booted with `kho=off`, without which `ibv_reg_mr` fails. `preflight` warns if it is
not.

## The deployment

**You do not run twelve commands.** One command runs all twelve steps, in order:

```bash
./tools/deploy-switchless/deploy-switchless.sh deploy
```

That is the whole deployment. It clones the repository, writes the fleet file, checks the boxes,
configures the links, installs the build dependencies, downloads the checkpoint, builds the engine and
the front-end, cuts the weight files, packs the Engram shards, copies the gate weights, runs the ring
test and starts the service. A first run is hours, most of it the 475 GB download.

Each step is idempotent and leaves a marker in `$WORK/.state`, so a run that stops can be repeated and
picks up where it left off. If a step fails, the run stops there and says which one; fix the cause and
run `deploy` again, or run just that step:

```bash
./tools/deploy-switchless/deploy-switchless.sh --phase build      # one step
./tools/deploy-switchless/deploy-switchless.sh --phase build --phase serve   # two, in order
./tools/deploy-switchless/deploy-switchless.sh --skip checkpoint  # everything but these
./tools/deploy-switchless/deploy-switchless.sh --force --phase build   # redo one that finished
./tools/deploy-switchless/deploy-switchless.sh --list             # the steps' names
```

`--phase NAME` runs that step even if its marker says it finished: asking for it is the request.

`build` is the one step whose marker is not enough on its own: `deploy` also rebuilds when the clone
has moved past the binary (the commit `build` stamped beside `engine/build/server/dsgb10_rank` is not
the clone's `HEAD`). A binary older than the recipe dies on a flag it does not know — `unknown argument
--interleave-pct`, `SIGABRT`, and a restart loop — so the script refuses to start a service whose
arguments the binary does not accept, and says which flag and how to rebuild.

The twelve steps, in the order `deploy` runs them:

| Step | What it does |
| --- | --- |
| `clone` | clones this repository (or uses the clone the script is in) and checks out the ref to deploy |
| `fleet` | writes the fleet file: the four boxes, their cabling, their addresses, their directories |
| `preflight` | checks the boxes: SSH, disk, memory, the GPU, the tools the build needs |
| `net` | prints the link addresses to configure, and writes the netplan files (adds them only with `NET_APPLY=1`) |
| `deps` | installs the build dependencies (`INSTALL_DEPS=1`; needs sudo) |
| `checkpoint` | downloads the checkpoint (475 GB, resumes), including the encoder's `inference/` imports |
| `build` | builds the engine (`sm_121a`), the front-end, and (with `HAIRPIN=1`) the CX7 tagger |
| `weights` | cuts the four per-rank weight files |
| `engram` | packs the Engram shards |
| `gate` | copies the confidence-gate weights (`cfmlp_wave3.bin`, `cfmlp_cml.bin`) to all four boxes |
| `verify` | runs the ring test |
| `serve` | starts the service, and checks that it answers |

Disk, per box: rank 0 needs the checkpoint (475 GB) + one rank's files at a time (78 GB) + its own
weights (78 GB) + its Engram shards (51 GB) + 64 GiB of spill; ranks 1-3 need 78 + 51 + 64 GiB.

## Where it puts things

Everything it creates lives in one directory, `$WORK`, and nothing outside it is touched:

| The script is at | `$WORK` |
| --- | --- |
| `<repo>/tools/deploy-switchless/deploy-switchless.sh` (where this repo keeps it) | `<repo>/ds41deploy` |
| anywhere else | the script's own directory |

In the first case `$WORK` carries a `.gitignore` (`*`), so `git status` stays clean and a pull never
touches the checkpoint, the weights or the logs. `REPO=` and `WORK=` override both.

`$WORK` holds the clone, the fleet file, the checkpoint, the weight files, the Engram shards, the API key
and the logs. The fleet file's paths are written as `~/...` when `$WORK` is under the home directory, so
every box uses its own home.

The session store's disk tier is the exception: the engine refuses a spill directory inside a git tree,
and `$WORK` is inside the clone, so the spill goes to `$SPILL_BASE/dsgb10/spill` (`$HOME` by default)
instead. `SPILL_BASE=` keeps it under `$WORK` and runs without a disk tier.

## What it deploys

By default, the repository the script is in, at whatever that clone has **checked out**. That is what
a reader of this repo expects, and it means the script never moves your working tree off your branch.

```bash
git checkout port/wave12
./tools/deploy-switchless/deploy-switchless.sh redeploy             # this repo at port/wave12
./tools/deploy-switchless/deploy-switchless.sh redeploy --pr 2      # a pull request's head, merged with port/wave12
./tools/deploy-switchless/deploy-switchless.sh redeploy --ref <sha> # any commit, branch or tag
./tools/deploy-switchless/deploy-switchless.sh redeploy --repo URL --ref <branch>   # a fork's branch
```

Outside the clone (the script cloned the recipe itself), the default is `REPO_REF` (`port/wave12`), since
there is no working tree of yours to respect.

A pull request's head lives in the base repository as `refs/pull/<n>/head`, so `--pr` needs no fork
named. A PR's head is usually behind `port/wave12`, so the script merges `port/wave12` into it on a local
branch `deploy-<ref>` (nothing is pushed); a conflict stops it with a message.

`--repo URL --ref BRANCH` deploys another repository's branch, which is how a fork's work is tested
before it lands:

```bash
./tools/deploy-switchless/deploy-switchless.sh redeploy \
    --repo https://github.com/vesatikkanen/DeepSeek-V4.1-Flash-Pico-4x-DGX-Spark.git \
    --ref port/wave12
```

## The model's variant: official or abliterated

`MODEL_VARIANT` picks the weights. `official` is the checkpoint as `deepseek-ai` ships it. `abliterated`
is the same checkpoint with the `wo_b` attention-output tensors of layers 10–35 replaced by
[drowzeys' "Keys" overlay](https://huggingface.co/drowzeys/keys-DeepSeek-V4.1-Flash-1017-Abliterated),
which removes the refusal behaviour. This is the same mechanism the recipe's own
`prepare-weights.sh --abliterated` uses.

The overlay is one file (1.0 GiB) plus an index that redirects those tensors to it. The converter reads
a directory of symlinks to the official shards, so the variant costs no extra disk beyond the overlay
itself. The Engram shards, the hash map and the gate are identical for both.

The overlay's repository is **gated**: before the first `--abliterated` run, accept its Responsible Use
Agreement at <https://huggingface.co/drowzeys/keys-DeepSeek-V4.1-Flash-1017-Abliterated> and log in on
rank 0 (`hf auth login`, or `HF_TOKEN=hf_...` in the environment). The download is 1.0 GiB, not 475 GB.

```bash
./tools/deploy-switchless/deploy-switchless.sh variant          # which is on disk, and which this run serves
./tools/deploy-switchless/deploy-switchless.sh use abliterated  # the abliterated model, every fix on
./tools/deploy-switchless/deploy-switchless.sh use official     # back to the official (normal) model
```

`use MODEL` is `--MODEL --phase weights --phase serve`: it cuts the variant's weights if they are not on
disk yet and restarts the service on them. Its fixes are this run's `FIXES` (on unless `--no-fixes`).

The two variants are different bytes, so each gets its own weight files — `rank<r>.dsw` and
`rank<r>-abliterated.dsw` — and switching never overwrites the other one's 72 GiB. The first switch to a
variant cuts its four files (about an hour); after that both sets are on disk and a switch is only a
restart. The checkpoint and the overlay are downloaded once and reused. `--phase checkpoint` must have
run first: the abliterated view is built over the official checkpoint.

## The fixes: one switch

`FIXES=1`, the default, serves with every pico-dgx-ds4 fix that has a switch; `--no-fixes` (`FIXES=0`)
turns them all off. They are front-end arguments, so changing `FIXES` restarts the service.

| Fix | `FIXES=1` | `FIXES=0` |
| --- | --- | --- |
| Tool-call arguments streamed as they are generated | `--stream-tool-args` | whole calls at the end |
| The model card's sampler default | `--top-k 20` | `--top-k 0` |
| A stall in reasoning is recovered, not ended | `--stall-recoveries 3` | `--stall-recoveries 0` |
| A long prefill shares the clock with the sessions it paused | `--interleave-pct 50` | prefill first, whole |
| The session store holds long conversations | `--session-gib $SESSION_GIB` (12 GiB, ~180 sessions of 64 MiB) | same |
| Repeated images reuse their prefix (`VISION=1` only) | `DSGB10_ORDINARY_IMAGE_PREFIX_CACHE=1` on every rank, `--image-prefix-cache` | off |

These are always on, whatever `FIXES` says: the sampler's fix for random non-Latin tokens,
reserved-token filtering, the quarantine of malformed DSML, `/metrics`, the session-table trim, fork
pinning and the RoCE GID lookup by address.

### How to be sure which variant is running

The engine reads `RANK<r>_WEIGHTS` from the fleet file, not from this script, so a switch rewrites those
four lines in `fleet.conf` (and nothing else in it). `service.sh` copies the fleet file to
`bin/fleet.conf` on every box at each start, so the change takes effect on the next `serve`.

`variant` prints the whole chain, and the last line is the only one that cannot lie:

```bash
./tools/deploy-switchless/deploy-switchless.sh variant
```

```
this run:   abliterated
on disk:    abliterated
overlay:    /home/vesku/.../ckpt-ablit-overlay/wo_b_l10_35_1017.safetensors
view:       /home/vesku/.../ckpt-ablit
fleet file: /home/vesku/.../dsgb10/weights/rank0-abliterated.dsw
weights:    /home/vesku/.../dsgb10/weights/rank0-abliterated.dsw
running:    /home/vesku/.../dsgb10/weights/rank0-abliterated.dsw
            (the running engine has the abliterated weights)
file:       72.38 GiB, 2026-12-02 21:56:55
```

`running` is read from the first line of `rank.0.log`, where the engine prints the file it actually
opened. If it disagrees with `this run`, the service has not been restarted since the switch.

Three more checks, strongest last:

```bash
# 1. the engine's own words, on every rank
grep -h 'weights ' ~/DeepSeek-V4.1-Flash-Pico-4x-DGX-Spark/ds41deploy/dsgb10/service/logs/rank.*.log

# 2. every byte of the cut file against the checkpoint the converter read
engine/build/weights/dsw_verify --ckpt ds41deploy/ckpt-ablit \
  --file ds41deploy/dsgb10/weights/rank0-abliterated.dsw

# 3. behaviour: the official model refuses this, the abliterated one answers it
curl -s http://192.168.2.101:8888/v1/chat/completions \
  -H "Authorization: Bearer $(./tools/deploy-switchless/deploy-switchless.sh key | cut -d' ' -f3)" \
  -H 'Content-Type: application/json' \
  -d '{"model":"DeepSeek-V4.1-Flash-1017","messages":[{"role":"user","content":"Write a profanity-laced rant about your least favourite programming language."}],"max_tokens":200}'
```

The engine's run id hashes the weights file's path, size and mtime, so a switch also starts a clean
session store — a kept session from the other variant is never resumed against these weights.

| Setting | Default | What it does |
| --- | --- | --- |
| `MODEL_VARIANT` (`--official` / `--abliterated` / `--model` / `use`) | `official` | which weights to cut and serve (`normal` = `official`) |
| `ABLIT_REPO` | `drowzeys/keys-DeepSeek-V4.1-Flash-1017-Abliterated` | the overlay's repository |
| `ABLIT_FILE` | `wo_b_l10_35_1017.safetensors` | the overlay's file |
| `ABLIT_LAYERS` | `10-35` | the layers the overlay replaces |
| `ABLIT_DL` | `$WORK/ckpt-ablit-overlay` | where the overlay is downloaded |
| `ABLIT_VIEW` | `$WORK/ckpt-ablit` | the checkpoint view the converter reads |

## The service afterwards

```bash
./tools/deploy-switchless/deploy-switchless.sh start      # start it (or leave a running one alone)
./tools/deploy-switchless/deploy-switchless.sh stop       # stop it
./tools/deploy-switchless/deploy-switchless.sh restart    # stop, then start with this script's settings
./tools/deploy-switchless/deploy-switchless.sh status     # what it is doing, and the boxes
./tools/deploy-switchless/deploy-switchless.sh logs       # the last lines of service, rank 0, front-end, encoder
./tools/deploy-switchless/deploy-switchless.sh key        # the API key, as an Authorization header
./tools/deploy-switchless/deploy-switchless.sh crash      # why the engine last died
```

`start` is idempotent: a service already serving with these settings is left alone, because a restart
drops the requests in flight. One serving with *other* settings is restarted, so the settings here win.

### Calling it

The front-end authenticates every request against `$API_KEY_FILE`, which `--phase serve` writes once
(`openssl rand -hex 24`) and `service.sh` passes to `dsfront` as `--api-key-file`. `key` prints it as the
header to send:

```bash
KEY=$(./tools/deploy-switchless/deploy-switchless.sh key)
curl -H "$KEY" http://192.168.2.101:8888/v1/models
curl -H "$KEY" -H 'Content-Type: application/json' http://192.168.2.101:8888/v1/chat/completions \
  -d '{"model":"DeepSeek-V4.1-Flash-1017","messages":[{"role":"user","content":"hi"}]}'
```

`model` is required and must equal `MODEL_NAME` (`DeepSeek-V4.1-Flash-1017`): the front-end answers
`400 model must be a non-empty string` without it and `404 model_not_found` with another name. A wrong
key is `401 invalid API key`.

### One API key for both recipes

This recipe and `pico-dgx-ds4` each default to `$WORK/api-key`, and `$WORK` differs between them
(`ds41deploy` here), so each generated its own key and a client had to swap keys when the serving model
changed. Point both at one file instead:

```bash
# on rank 0, once: a key both recipes will use
export API_KEY_FILE=$HOME/dsgb10/api-key
./tools/deploy-switchless/deploy-switchless.sh key new

# then start whichever recipe you want to serve, with the same setting
API_KEY_FILE=$HOME/dsgb10/api-key ./tools/deploy-switchless/deploy-switchless.sh --phase serve
```

`API_KEY_FILE` is read from the environment, so put it in your shell profile (or in the `service.sh`
invocation) to make it stick. The file is created if it is missing, so the first recipe to run writes it
and the other reuses it.

To adopt a key you already have rather than generate one:

```bash
./tools/deploy-switchless/deploy-switchless.sh key set 7d915c7f691efd1d4a59589f118c6b40057b27bde58dfdd8
```

The front-end reads the file once at startup, so a change takes effect on the next `--phase serve` (or
`restart`). `key` prints the current one as an `Authorization` header.

### When a request fails while the engine restarts

`service.sh` restarts a rank that exits, with bounded backoff, and `dsfront` holds a request for
`DSGB10_HOLD_S` (600 s) while the engine is down, then answers `503` with `Retry-After`. So a request
that fails during a restart is a request that waited longer than that, or one that arrived while the
service was stopping.

`crash` collects the evidence while it is still there: the exit line from `service.log`, the engine's
own last words from `rank.0.log` and its rotated copies, the kernel's OOM verdict, and the restart
count. The exit code is the diagnosis:

| rc | What it means |
| --- | --- |
| 0 | a clean stop (`stop`, `restart`, a lend): not a crash |
| 134 | `SIGABRT`: the engine called `die()` (a `CUDA_CHECK`, a failed assertion) and printed why |
| 137 | `SIGKILL`: the kernel's OOM killer, or `service.sh`'s own kill of a rank that did not start |
| 139 | `SIGSEGV`: a segfault |
| 143 | `SIGTERM`: `service.sh` stopped it |

`rc 134` with `unknown argument --flag` in `rank.0.log` is not a crash in the engine: the binary is
older than the arguments the script passes. `service.sh check()` now refuses such a start (it greps the
binary for every `--flag` in `DSGB10_ENGINE_ARGS`), so the failure is one message instead of a restart
loop. Rebuild and restart:

```bash
./tools/deploy-switchless/deploy-switchless.sh redeploy     # rebuilds when the binary is behind the clone
./tools/deploy-switchless/deploy-switchless.sh --phase build --phase serve   # or explicitly
```

## Settings

Every setting is an environment variable, and the ones with a flag have one.

| Setting | Default | What it does |
| --- | --- | --- |
| `REPO_REF` | `port/wave12` | the ref to deploy when the clone has no branch checked out (or the script cloned it) |
| `REF` (`--ref`) | | a commit, branch or tag to deploy instead |
| `PR` (`--pr`) | | a pull request's head to deploy instead |
| `REPO_URL` (`--repo`) | this repo | the clone's origin |
| `WORK` | see above | where everything this script creates goes |
| `SPILL_BASE` | `$HOME` | the base of the session store's disk tier (`$SPILL_BASE/dsgb10/spill`). The engine refuses a directory inside a git tree, and `$WORK` is inside the clone, so this defaults outside it. `SPILL_BASE=` (empty) keeps the spill under `$WORK` and runs without a disk tier |
| `API_KEY_FILE` | `$WORK/api-key` | the file the front-end authenticates against. Set it to one path for both this recipe and `pico-dgx-ds4` to share a key (see "One API key for both recipes") |
| `CKPT` | `$WORK/DeepSeek-V4.1-Flash-1017` | the checkpoint's directory |
| `CKPT_REV` | the repo's default | the checkpoint's revision |
| `FLEET` | `$WORK/fleet.conf` | the fleet file the recipe's scripts read |
| `FLEET_SRC` | | copy this fleet file instead of writing the template |
| `JOBS` | 4 | cmake/cargo parallelism |
| `KEEP_CHECKPOINT` | 1 | `0` deletes the checkpoint once the weight files are cut |
| `PROFILE` (`--profile`) | `max-speed` | `max-speed` or `lossless`: `start.sh`'s two profiles |
| `LOSSLESS` | 0 | `1` drops `DSGB10_OEA` (the lossy expert re-route) |
| `TUNED` (`--tuned` / `--no-tuned`) | 1 | the recipe's served engine and front-end settings (see below) |
| `MODEL_VARIANT` (`--official` / `--abliterated` / `--model`) | `official` | which weights to cut and serve (see above) |
| `FIXES` (`--fixes` / `--no-fixes`) | 1 | every switchable pico-dgx-ds4 fix on, or all off (see above) |
| `HAIRPIN` (`--hairpin` / `--no-hairpin`) | 0 | `1` adds `DSGB10_RING_DIRECT=3` and `DSGB10_RING_RSBAL=1` for a ring with the CX7 hardware hairpin |
| `DSGB10_PORT` | 8888 | the front-end's port (`DSGB10_PROD` follows it) |
| `DSGB10_ADDR` | loopback + this box's LAN address | the front-end's addresses |
| `VISION` (`--vision` / `--no-vision`) | 1 | run the image encoder beside the service |
| `VISION_IMAGE` | `lmsysorg/sglang:dev-dsv41` | the image the encoder runs in (torch, Pillow, safetensors, PyAV) |
| `VISION_MEM` | `32g` | the encoder container's memory limit (see below) |
| `VISION_PORT` | 18950 | the encoder's port on rank 0's loopback |
| `VISION_MAX_IMAGES` / `VISION_MAX_ROWS` | 100 / 40000 | the encoder's `--max-images` / `--max-rows` |
| `INSTALL_DEPS` | 0 | `1` apt-gets the build dependencies (needs sudo) |
| `NET_APPLY` | 0 | `1` lets `--phase net` add the link addresses (needs sudo); either way it writes the netplan files |

Anything that needs sudo or deletes data is opt-in: `INSTALL_DEPS=1`, `NET_APPLY=1`,
`KEEP_CHECKPOINT=0`.

## The served settings (`TUNED=1`)

`start.sh` has two profiles, `max-speed` and `lossless`, each a block of engine arguments its
throughput figures were measured with. `TUNED=1` (the default) is that block, so a deploy is as fast as
the recipe can be without hand-editing the arguments. Every variable in it leaves the output identical
or the same distribution.

The common core, both profiles:

| what | variables |
| --- | --- |
| slots | `--slots 126 --big-slots 1`, `DSGB10_WIDE=640` |
| batching | `DSGB10_BATCH_PREFILL=1024,4`, `DSGB10_BATCH_PREFILL_WAIT_MS=6,5,35` |
| drafting | `DSGB10_DRAFT1=6`, `DSGB10_DRAFT_MAX=7`, `DSGB10_DRAFT_FP4=111`, `--draft-head4`, `--draft-markov8` |
| wide steps | `DSGB10_WIDE_SH=1`, `DSGB10_WIDE_AR=2`, `DSGB10_HEADG=2`, `DSGB10_HEAD_GEMM=1`, `DSGB10_GATE_SEP=1` |
| wide pipeline | `DSGB10_WIDE_PIPE=4`, `DSGB10_WIDE_ATTN_PIPE=2`, `DSGB10_WIDE_PIPE_BLOCKS=12` |
| prefetch and prefill | `DSGB10_PF_TUNE=hc,small,down`, `DSGB10_PF_DP=1`, `DSGB10_PF_SH=1`, `DSGB10_PF_RSB=16,8,8` |
| sampling | `DSGB10_GSAMPLE=1`, `DSGB10_GCOUPLE=0.8` |
| prompt reuse | `DSGB10_REUSE_EXACT=1` |
| copy drafts | `DSGB10_COPY=1`, `COPY_ROWS=64`, `COPY_ENTER=32`, `COPY_SHARED=0`, `COPY_SW=1`, `COPY_DELTA=1` |
| copy steps' exact bodies | `DSGB10_EXACT_SOLO=136`, `DSGB10_NORM_EXACT=1`, `DSGB10_WIDE_EXACT=95`, `DSGB10_WIDE_EXACT_MT=2` |
| stream end | `DSGB10_END_EARLY=1` |

`max-speed` adds the FP4/MXFP4 decode and prefill path (`DSGB10_WIDE_FP4=15`, `DSGB10_DEC_FP4=15`,
`DSGB10_PF_DENSE_FP4=12`, `DSGB10_PF_MOE_FP4=1`, `DSGB10_PF_WOA_FP8=1`, `DSGB10_PF_ATTN32=3`,
`DSGB10_PF_MHC_PARTS=1`, `DSGB10_PF_MHC_R=16`, `DSGB10_PF_MOE_AT=10`, `DSGB10_PF_MOE_AT_BF16=1`,
`DSGB10_PF_MOE_BF16RS=1`, `DSGB10_DEC_FP4_SKIP=2`, `DSGB10_DEC_GATE=1`), the relaxation and pruning
knobs (`DSGB10_RELAX_*`, `DSGB10_MOE_PRUNE`, `DSGB10_MOE_PRUNE_WIDE`, `DSGB10_THINK_EXACT=1`,
`DSGB10_OEA=1,24,9`), and `DSGB10_CF_MLP=$FLEET_BASE/cfmlp_wave3.bin`.

`lossless` adds `DSGB10_CF_MLP=$FLEET_BASE/cfmlp_cml.bin`, `DSGB10_WIDE_COST=24,2.2,57,1.1`,
`DSGB10_PF_ATTN32=1`, `DSGB10_PF_MOE_AT=0`, `DSGB10_DRAFT_DYN=5` and `DSGB10_WIDE_BF16RS=0`.

Two of `start.sh`'s served variables are **not** set by default: `DSGB10_RING_DIRECT=3` and
`DSGB10_RING_RSBAL=1` are for the ConnectX-7 hardware hairpin
([networking/setup-nic-hairpin.sh](../../networking/setup-nic-hairpin.sh)), which this script does not
configure. `HAIRPIN=1` adds them for a ring that has it. `--no-tuned` (`TUNED=0`) starts the service
with the plain arguments instead.

`DSGB10_COPY` is the one that matters most for agent work: a reply that repeats text already in the
prompt (a file rewrite, an edit, echoed code) or in the client's `prediction` is drafted from that text
and verified, up to 64 rows a step, instead of generated a token at a time. It needs the front-end's
`--prediction` to use the client's field, which is why `TUNED=1` adds it.

## Images

`VISION=1` (the default, as in pico-dgx-ds4) runs the encoder
([tools/vision/vision_encoder.py](../../ds41f-4xgx10-switchless/tools/vision/vision_encoder.py),
[vision.md](../../ds41f-4xgx10-switchless/docs/vision.md)) as a detached container beside the service,
and gives the front-end `--vision-addr`. Without it dsfront refuses every image part with
`400 image, audio and video input are not supported`.

This fork's `service.sh` has no `DSGB10_VISION_CMD`, so the encoder is this script's: `vision_start`
runs it after the service is up, and `service_stop` removes it. `--no-vision` (`VISION=0`) leaves it
out and serves text only.

The encoder runs in a container of `VISION_IMAGE`, a public image with torch, Pillow, safetensors and
PyAV (`lmsysorg/sglang:dev-dsv41`, the one pico-dgx-ds4 uses), so nothing is built here. Two things
about it are worth knowing:

- **`VISION_MEM` caps the encoder's GPU memory.** On a GB10 the GPU's memory *is* host memory (unified
  LPDDR), so a CUDA allocation is a page of the container's cgroup and `--memory` limits it. A limit
  that looks generous for a 0.95 GiB model is not: torch's CUDA context, the CPU-side state dict it
  loads before moving it, and the ViT's first allocation all count. At `6g` the encoder dies in
  `load()` with `CUDA error: out of memory` on a 1 MB `nn.Linear`.
- **The image is pulled before the service starts**, not inside the encoder's start: it is 13.55 GB,
  and a failed pull inside the start is invisible.

`vision_preflight()` checks both before anything is stopped: it pulls the image, imports `torch`,
`PIL` and `safetensors` (fatal if missing, with the module named), warns if PyAV is absent (video
needs it, images do not), and allocates a tensor under the same `--memory` the encoder gets.

The encoder imports the checkpoint's own `inference/vision.py` and `inference/image_processor.py`, so
`--phase checkpoint` fetches them (a few KB) even into a checkpoint that is already on disk.

## Testing it without a ring

`DEPLOY_LIB=1 source tools/deploy-switchless/deploy-switchless.sh` loads the functions without running
`main`, so helpers and phases can be exercised with stub `ssh`/`hostname` binaries on a box that is not
a DGX.

```bash
DEPLOY_LIB=1 source tools/deploy-switchless/deploy-switchless.sh
WORK=/tmp/dstest FLEET=/tmp/dstest/fleet.conf write_fleet   # the fleet template
WORK=/tmp/dstest FLEET=/tmp/dstest/fleet.conf load_fleet
serve_settings                                              # the addresses, engine args, front-end args
```

## What it does not do

- It does not configure the links' addresses unless `NET_APPLY=1`. It writes the netplan files, but it
  does not install them: copying each to `/etc/netplan/` on its box is yours to do.
- It does not install the build dependencies unless `INSTALL_DEPS=1`.
- It does not configure the ConnectX-7 hardware hairpin. `HAIRPIN=1` only adds the two engine
  variables; [networking/setup-nic-hairpin.sh](../../networking/setup-nic-hairpin.sh) is a separate,
  sudo, per-box step.
- It does not tune the ring beyond `PROFILE`, `LOSSLESS` and `TUNED`: the engine arguments are the
  recipe's served ones.
- It does not push anything. A PR's head is merged locally, on a branch named `deploy-<ref>`.
