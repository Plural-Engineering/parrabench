# Parrabench

Parrabench measures how many coding-agent swarms one machine can run at once. It takes one recorded swarm and replays it in N independent copies that start together. Each copy runs the agent CLI, its tools, tests, and Git integration locally. The replay serves the recorded model responses inside the container, so it runs offline and measures the machine without depending on a live model endpoint.

## What passes

Every copy must finish and reproduce the recorded model calls, worker exits, landed Git trees, and test results. A missing or extra call, an incomplete copy, or an out-of-memory kill fails the batch. The slowest copy must also finish within twice that machine’s clean single-copy time. A replay can faithfully reproduce a recorded timeout and still be ineligible for hardware scoring.

## Score

At the largest passing N, throughput is `N × 3,600 / slowest-copy seconds`, in swarms per hour. The relative score divides that throughput by the completed reference run on a `c7g.xlarge`, which defines **1.00×** for the same recording and replay image. There is no fixed concurrency ceiling. If the budget stops a sweep before it finds the limit, the largest measured passing batch gives an **at least** score. A relative score requires a completed reference.

## Run one replay

From a clean checkout of the matching benchmark code, with Docker running, have the matching replay image available locally and set `BENCHMARK_IMAGE` to identify it. Use a trusted recording bundle. Run one copy and write its result to a new directory.

```sh
./replay.sh --copies 1 ./recording-bundle ./replay-result
```

Inspect `replay-result/result.json` for the strict match, completion, timeout, and OOM fields. Replay requires no model credential. This repository currently contains the README, and access to the runner and recordings is separate.

## Practice example

In one Mac VM practice sweep, the Docker guest had about 3.8 GiB of RAM. At two copies, both replays matched. At four copies, the guest killed one copy's worker during its first attempt for running out of memory. That copy served 80 of the recording's 100 model calls, and the four-copy batch failed despite reaching evaluation. The recording included a 420-second worker timeout, so these are fidelity-only observations.

## Status

Hardware scores are pending. AWS throughput and prices are unverified. The benchmark results so far cover a Claude swarm only. Codex benchmarking is still pending. Recordings are unpublished while we check the vendors’ terms for distributing them.
