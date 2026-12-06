# Results

Measurements of this system on one machine at a time, with the setup, the commands and the
raw numbers for each run. Most load runs were done on two machines, and both are shown.
Compare them as shapes and ratios, not as values.

| File | What it measures |
|---|---|
| [dual-write.md](dual-write.md) | The earlier design, where the writer deletes the cache key after commit, broken on purpose |
| [binlog-invalidation.md](binlog-invalidation.md) | Invalidation lag, and crashes of the invalidator, Debezium and Redis |
| [fill-leases.md](fill-leases.md) | The read-repopulate race, with and without fill leases |
| [load-capacity.md](load-capacity.md) | Where reads and writes break, the disk flush limit, a data set bigger than one TTL |
| [load-measurement.md](load-measurement.md) | How the load generator's design changes the numbers it reports |
| [load-failures.md](load-failures.md) | Too few idle connections, and Redis pausing under load |
| [kubernetes.md](kubernetes.md) | Partition limits, autoscaling, rolling restarts and rebalances on kind |

## Main numbers

| Result | Where |
|---|---|
| A read right after a write sees the old value for 39ms at p50 and 98ms at p99 (Debezium polling the binlog every 50ms); every one of 200 events was under 100ms | [binlog-invalidation.md](binlog-invalidation.md#1-invalidation-lag-when-everything-is-healthy), [load-capacity.md](load-capacity.md#4-recheck-with-a-50ms-debezium-poll) |
| 4,000 writes with the invalidator killed 5 times: 4,000 DELs, none lost, none twice | [binlog-invalidation.md](binlog-invalidation.md#2-kill-the-invalidator-after-a-del-before-the-commit) |
| A kill inside a batch: 9 DELs ran twice, and the cache still ended correct | [binlog-invalidation.md](binlog-invalidation.md#2-kill-the-invalidator-after-a-del-before-the-commit) |
| Scaling the invalidator from 1 to 3 and back: 5,000 events, 0 duplicate DELs | [binlog-invalidation.md](binlog-invalidation.md#5-scale-the-invalidator-from-1-to-3-and-back) |
| With the reader slowed on purpose, a stale copy stuck in Redis for 10 minutes in 8 of 20 runs without fill leases, 0 of 20 with them | [fill-leases.md](fill-leases.md#2-the-race-live) |
| Writes are limited by the disk flush on each commit: turning the flush off cut update p50 from 8.6ms to 1.8ms at 6,000 req/s, and writes held up to 12,000 req/s instead of breaking between 8,000 and 10,000 | [load-capacity.md](load-capacity.md#2-flush-control) |
| About 89% cache hit ratio and a read HIT p99 of 1.5-1.6ms from 4,000 to 8,000 req/s, with 0 errors | [load-capacity.md](load-capacity.md#4-recheck-with-a-50ms-debezium-poll) |
| An open-loop load generator reports a p99 of 818ms for a 1.2s freeze where a closed-loop one reports 0.7ms | [load-measurement.md](load-measurement.md#2-closed-loop-vs-open-loop) |
| The invalidator scales in whole partitions: 6 members keep up with 600 updates a second, a 7th does nothing | [kubernetes.md](kubernetes.md#1-the-partition-limit) |
| A 5s `preStop` sleep took a rolling restart at 800 req/s from 1,166 failed requests to 0 | [kubernetes.md](kubernetes.md#4-rolling-restart) |
