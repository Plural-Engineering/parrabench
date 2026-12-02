# Parrabench

Parrabench measures how many coding-agent swarms one machine can run at once. It takes one recorded swarm and replays it in N independent copies that start together. Each copy runs the agent CLI, its tools, tests, and Git integration locally. The replay serves the recorded model responses inside the container, so it runs offline and measures the machine without depending on a live model endpoint.

## What passes

Every copy must finish and reproduce the recorded model calls, worker exits, landed Git trees, and test results. A missing or extra call, an incomplete copy, or an out-of-memory kill fails the batch. The slowest copy must also finish within twice that machine’s clean single-copy time. A replay can faithfully reproduce a recorded timeout and still be ineligible for hardware scoring.

## Score

At the largest passing N, throughput is `N × 3,600 / slowest-copy seconds`, in swarms per hour. The relative score divides that throughput by the completed reference run on a `c7g.xlarge`, which defines **1.00×** for the same recording and replay image. There is no fixed concurrency ceiling. If the budget stops a sweep before it finds the limit, the largest measured passing batch gives an **at least** score. A relative score requires a completed reference.

## Run one replay

From a clean checkout, use Docker and Python 3.10 or newer. Build the image before recording.

```sh
docker build -f docker/Dockerfile -t parrabench:local .
export BENCHMARK_IMAGE="$(docker image inspect --format '{{.Id}}' parrabench:local)"
```

Replay must use the same image that made the recording. For an existing bundle, set `BENCHMARK_IMAGE` to the image ID used to record it. With a trusted bundle, run one copy and write its result to a new directory.

```sh
./src/replay.sh --copies 1 ./recording-bundle ./replay-result
```

Inspect `replay-result/result.json` for the strict match, completion, timeout, and OOM fields. Replay requires no model credential. Recordings are distributed separately.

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

## Practice example

In one Mac VM practice sweep, the Docker guest had about 3.8 GiB of RAM. At two copies, both replays matched. At four copies, the guest killed one copy's worker during its first attempt for running out of memory. That copy served 80 of the recording's 100 model calls, and the four-copy batch failed despite reaching evaluation. The recording included a 420-second worker timeout, so these are fidelity-only observations.

The diagnostic timing special case in [compare.py](src/compare.py) applies only to the unpublished first Claude recording.

## Status

Hardware scores are pending. AWS throughput and prices are unverified. The benchmark results so far cover a Claude swarm only. Codex benchmarking is still pending. Recordings are unpublished while we check the vendors’ terms for distributing them.
