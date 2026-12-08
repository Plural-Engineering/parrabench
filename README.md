# Parrabench

Parrabench measures coding-agent swarm throughput across machines, VM sizes, and container runtimes by replaying the same recorded work offline. The first results compare two Colima VM sizes on one Mac. The score measures completed work per hour with fixed model replies and agent decisions.

## Apple M3 Max results

| Run data | Runtime | vCPUs / RAM | Workload | Passing copies | Slowest copy | Swarms/hour | Swarms/hour/vCPU | First failure |
|---|---|---|---|---:|---:|---:|---:|---|
| [Baseline](results/baseline/run.json) | Colima 0.10.3 / Docker 29.5.2 | 4 / 4 GiB | Configured Claude Code + Haiku 5.5 (24 max turns) | 4 | 48.380 s | 298 | 74.4 | 5, guest out of memory |
| [Expanded](results/expanded/run.json) | Colima 0.10.3 / Docker 29.5.2 | 10 / 36 GiB | Configured Claude Code + Haiku 5.5 (24 max turns) | 10 | 58.668 s | 614 | 61.4 | 11, over 2× single-copy time |

Each row is one sweep with one timed batch per concurrency and no repeats. The 10-copy batch passed at 1.98× the single-copy time against a 2× limit. A rerun could move the boundary by a copy in either direction.

## Test parameters

| Parameter | Value |
|---|---|
| Date | Both sweeps ran December 2, 2026 (Pacific time) |
| Host | MacBook Pro (Mac15,9), Apple M3 Max, 16 cores, 48 GiB, macOS 26.6 (25G5028f) |
| Runtime | Colima 0.10.3, Docker 29.5.2, Apple Virtualization, VirtioFS |
| Guest | Ubuntu 24.04.4 LTS ARM64, Linux `6.8.0-117-generic` |
| VM allocations | Baseline 4 vCPUs / 4 GiB (3.81 GiB visible), expanded 10 vCPUs / 36 GiB (35.16 GiB visible) |
| Configured workload | Parrabench workload v2. Claude Code 2.1.332, Haiku 5.5 (`claude-haiku-5-5`), 24 max turns, background tasks off, 120 s Bash cap, 420 s worker deadline |
| Recording | `5da509613bb421d58c8cd3c1d78beb8cd2fbfe40d08950ee3dd3945d2bd036d3` ([manifest](results/recording.json)) |
| Image | `sha256:97b6f8cdff07d4d9ae44d6b9eef460890aec01b9baa1c55fd779097413c6da99` |
| Sweep | Double concurrency until failure, then bisect to adjacent passing and failing sizes. One sweep per VM, plus a separate strict single-copy check. |
| Pass rule | Every copy completes and matches the recording, with no timeouts or OOM kills for scored runs. The slowest copy takes at most 2× the configuration’s single-copy sweep time (28.427 s baseline, 29.614 s expanded). |
| Other host load | Production services shared the Mac in a separate VM. The one-minute host load before batches was 5.5–9.8 for the baseline and 5.0–16.5 for the expanded VM. |

## How the data was produced

- We recorded one live run on the Mac using the operator’s Claude subscription. Four agents worked at a time across two waves on the public Click repository, and a proxy saved all 90 model replies. We configured Claude Code after an earlier recording stalled. [Click source](https://github.com/pallets/click)
- Both VMs replayed the same replies offline and ran the tools, builds, tests, and Git operations locally. Each VM first passed strict replay with one copy. Every scored copy matched the recorded call counts, landed trees, tests, and worker exits. The linked JSON contains the batch measurements and replay checks.
- The recording contains saved request bodies and model replies. Its credential scan found no credentials. The recordings remain private while we verify the vendor’s terms for automated use and recording distribution.

## Why this score

- Fixed replies remove live model latency and rate limits. Strict replay checks establish that the timed copies completed the same work.
- At the largest passing batch size, `N × 3,600 / slowest-copy seconds` gives swarms per hour. The slowest copy determines when the batch finishes. A sweep that stops before finding the boundary reports a lower bound.
- Throughput per vCPU divides by the allocated vCPUs. The comparison tool requires a completed `c7g.xlarge` reference for the same recording and image to report a relative score. These runs report absolute throughput while that reference is pending. A different workload may rank configurations differently. [Scoring code](src/compare.py)

## Run one replay

From a clean checkout, use Docker and Python 3.10 or newer. Build a local image for a new recording.

```sh
docker build -f docker/Dockerfile -t parrabench:local .
export BENCHMARK_IMAGE="$(docker image inspect --format '{{.Id}}' parrabench:local)"
```

Replay must use the same image that made the recording. Set `BENCHMARK_IMAGE` to the image ID used to record an existing bundle. Use the measured image ID above for the published runs, since a rebuild can produce a different image ID. With a trusted bundle, run one copy and write its result to a new directory.

```sh
./src/replay.sh --copies 1 ./recording-bundle ./replay-result
```

Inspect `replay-result/result.json` for the strict match, completion, timeout, and OOM fields. Replay requires no model credential.

## Run tests

```sh
PYTHONPATH=src python3 -B -m unittest discover -s tests
```

## Record

Use a fresh bundle directory containing the workload's `base.tar` and `upstream-tests/`. Supply your own `CLAUDE_CODE_OAUTH_TOKEN` through the environment. The supervisor passes it to the recorder through the child process environment.

```sh
python3 -B src/record_claude_supervised.py ./recording-bundle ./recording-supervisor "$BENCHMARK_IMAGE"
```

Record only workloads you trust. The worker runs as root and can read `BENCHMARK_RELAY_KEY`, so agent code can consume the recorder's subscription quota without its calls being recorded. The forwarded-call count check catches accidental bypass only.

## Claude configuration

The runner records which workload version it used. Version 2 disables background tasks and caps Bash at 120 seconds through Claude Code settings. A managed hook can shorten a Bash call further as the worker approaches its 420-second deadline. The hook also runs during replay, so a slower host can hit a different timeout and fail the strict match. Treat that as a timing limit for this workload.

## Fleet dataset provenance

The [fleet source audit](docs/FLEET_PROVENANCE.md) records licence decisions for
pinned inputs. Regenerate it with Python, Git, curl, and uv.

```sh
uv run --no-project --with pyarrow==26.0.1 python -B src/fleet_dataset.py \
  --cache /path/to/local-cache --output /path/to/local-audit
```

The cache holds upstream source material for local builds. The output includes
a human-readable report, JSON evidence, and Handoff Debt record decisions with
identifiers and hashes. The audit hash identifies the licence report. The
validated workload will have its own hash.

## Fleet replay development

The fleet runner dispatches a trusted JSON plan without a model endpoint.
It supports warm steady arrivals and a cold startup burst. A timed result
records operations, task arrivals and completions, resource samples, and an
oracle so another process can recompute the gates.

The following commands use a generated fixture. It exercises the runner
without implying a SWE-smith workload score.

```sh
docker build -f docker/fleet-tool.Dockerfile -t parrabench:fleet-tool-dev .
docker pull postgres:17-alpine
python3 src/fleet_verify.py fixture ./fleet-fixture
uv run --no-project --with 'psycopg[binary,pool]' python src/fleet_runner.py \
  ./fleet-fixture/plan.json ./fleet-smoke.json \
  --tool-image parrabench:fleet-tool-dev --postgres-image postgres:17-alpine \
  --fleet 1 --seed 7 --scenario steady --warmup 0 --duration 6 --rate 0.000001
python3 src/fleet_verify.py recompute ./fleet-smoke.json
python3 src/fleet_verify.py controls
```

The controls and the generated fixture exercise isolation, scope,
compare-and-set, and freshness through the same replay runner. A peer fallback and one scope witness per
employee group supply isolation coverage even at fleet size one. Their negative
access probes inform the isolation gate independently of latency percentiles.
The Docker adapter shares immutable image layers across matching snapshots,
and each sandbox has its own writable layer and persistent tool process.
A separate read-only collector samples resident and charged memory, CPU,
and I/O counters from the sandbox and database cgroups. I/O counters
describe traffic. They do not measure physical storage footprint.

### Validate a source-backed workload

Build an image with Git, Python, pytest, and the pinned dependencies for the
repositories under test. Pass the same image to the validator and the fleet
runner. The validator uses the pinned repositories listed in the provenance
report. For each candidate it applies the bug patch, checks the exact labelled
test outcomes, reverses the patch, and checks that the labelled tests pass.
It also checks a sandbox reused across two different tasks when a repository
has at least two eligible candidates. The validation ledger records each
candidate verdict and a candidate set hash that is independent of those verdicts.

```sh
uv run --no-project --with pyarrow==26.0.1 --with 'psycopg[binary,pool]' \
  python src/fleet_workload.py \
  --cache /path/to/local-cache --output /path/to/local-workload \
  --tool-image your-pinned-tool-image --postgres-image postgres:17-alpine
```

For a smaller development workload, add `--repo pallets/click` or
`--limit-per-repo 3`. Replay plans can contain upstream snippets and test
labels. Keep local plans and bundle caches with their applicable notices.

`src/fleet_sweep.py` tests steady, startup, and hotspot at each size, doubles until the
first failure, and bisects to adjacent sizes. By default it requires three
passing repetitions at a size and uses 20-minute measurement windows. The
sweep calibrates each Poisson scenario at F=1, measuring every template once
after a discarded warmup task. It reports the cycle time mean, median, and
range alongside the evidence bundle used to set the offered rate. A sweep that
reaches its configured ceiling reports a lower bound. The evidence bundles
contain the raw measurements needed to recompute each result.

Startup, steady, and hotspot use two, three, and twenty dedicated consumers per
finding, respectively. The hotspot scenario uses Zipf skew 1.4 by default on
shared files, prior context, and finding keys. Use the sweep's `--hotspot` to
override that skew. The runner polls for each published finding and reports
acknowledgement-to-observation latency and the count unobserved by the deadline.
Each run records its resident probe sandbox count alongside fleet size.

See [fleet scoring](docs/FLEET_SCORING.md) for the operation latency and task
admission clocks used in the result.
