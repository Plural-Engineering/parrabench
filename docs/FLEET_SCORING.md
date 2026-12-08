# Fleet scoring

## §1 Operation latency

Read, search, and memory reads use elapsed time from scheduled operation to
reply, including internal platform queueing. The first operation is eligible
when its task is admitted. Subsequent operations are eligible when the previous
step finishes, or when the explicit dependency for a cross-actor step finishes.
Recorded think time and explicit timing constraints determine the scheduled
time from that eligibility point. The read p99 gate is 50 ms.

## §5 Sustained load

Arrivals are open-loop. A task takes a free sandbox when one exists and waits
when all fleet sandboxes are occupied. Task admission wait runs from the
scheduled arrival to sandbox assignment. The card reports this p99 separately
from operation latency. Tasks still waiting at cutoff contribute their observed
wait through cutoff, and the result records their count.

The sustained gate uses task admission wait p99, backlog slope, and the ratio
of completions to arrivals. Use the full measurement window for a gate result.

## Finding visibility

Consumers poll the published key every 10 ms, subject to operation completion,
until they observe the acknowledged version or a later verified version.
Successful visibility lag runs from acknowledgement to the first matching
reply. A consumer still without a matching reply at the deadline fails the
freshness gate and contributes to the unobserved count. The operation latency
distribution measures the first consumer read. The visibility distribution
includes the time spent polling, and reports the unobserved count alongside
its p99.

Finding publishers read the current version and use the platform's
compare-and-set operation. The same publisher retries conflicts with a new
version read. The measured publication includes those attempts, which the
evidence records in order. Retries wait a seeded, independently sampled
5–15 ms between attempts. A publication that receives 64 consecutive
conflicts counts against sustained load. Its dependent reads have no
acknowledgement to measure, and its task contributes no validated throughput
or replay-fidelity sample. Run results record how many employees and active
teams were used, and the effective maximum agents per employee.
