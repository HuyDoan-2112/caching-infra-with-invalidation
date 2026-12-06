# Capacity

How much load the Compose stack takes on one machine before reads or writes break, what
breaks first, and why.

## Setup

Every run here uses `cmd/loadgen`, built with `go build -o loadgen ./cmd/loadgen`, on the same
machine as the stack, talking to the published ports (writer `:8080`, reader `:8081`). The
generator sends on a fixed timetable and times each request from when it was due
([load-measurement.md](load-measurement.md) shows why).

| | Laptop | Desktop |
|---|---|---|
| CPU | Intel Core i5-1240P, 16 threads | AMD Ryzen 7 7800X3D, 8 cores / 16 threads |
| RAM | 14 GiB | 15 GB visible to WSL2 |
| Docker | Docker Engine 29.8.1 | Docker Desktop, WSL integration |
| Date | 2026-11-23 | 2026-11-24 |
| Commit | `a97c044` | `296e16a` |

The two commits differ only in the load generator and the README, so differences between the
machines come from the machines. Compare their numbers as shapes and ratios, not as values.
Reads were faster on the desktop at every rate. Docker Desktop also forwards ports
differently (see [load-failures.md](load-failures.md#1-gos-default-of-2-idle-connections)).

Each capacity run: seed 10,000 items, 10s warmup, 30s measured, mix 80/10/10
(reads/updates/creates), uniform over the items.

## 1. The capacity curve

Laptop:

| rate | sent | dropped | errors | HIT p99 | MISS p99 | update p99 | create p99 | hit ratio | reader MySQL / Redis pool waits | generator CPU |
|---|---|---|---|---|---|---|---|---|---|---|
| 500 | 20,000 | 0 | 0 | 2.1ms | 3.7ms | 7.6ms | 8.1ms | 57.7% | 0 / 0 | 0.3 cores |
| 1,000 | 40,000 | 0 | 0 | 1.8ms | 3.2ms | 7.9ms | 7.5ms | 76.4% | 0 / 0 | 0.4 cores |
| 2,000 | 80,000 | 0 | 0 | 2.3ms | 4.8ms | 12.0ms | 11.7ms | 86.1% | 0 / 0 | 0.8 cores |
| 4,000 | 160,000 | 0 | 0 | 10.7ms | 19.8ms | 65.0ms | 62.1ms | 88.5% | 0 / 0 | 1.5 cores |
| 6,000 | 240,000 | 0 | 1,315 | 13.8ms | 23.6ms | 4.68s | 4.67s | 89.1% | 4,506 / 4,870 | 2.0 cores |
| 8,000 | 277,896 | 42,104 | 35,194 | 1.62s | 2.41s | 5.00s | 5.00s | 96.7% | 12,056 / 149,064 | 2.6 cores |

All errors are updates and creates hitting the 5s timeout (6,000: 653 + 662; 8,000:
17,662 + 17,532). No read failed at any rate.

Sampled halfway through each measured part (CPU in % of one core; MySQL connections as MySQL
sees them, `busy` = running a statement at that instant):

| rate | all CPUs busy | mysql | reader | writer | kafka | connect | redis | writer MySQL busy/open | Redis pool pending |
|---|---|---|---|---|---|---|---|---|---|
| 500 | 12% | 28% | 28% | 18% | 3% | 12% | 12% | 0/16 | 0 |
| 1,000 | 17% | 36% | 33% | 22% | 3% | 26% | 9% | 1/16 | 0 |
| 2,000 | 23% | 59% | 59% | 38% | 4% | 21% | 16% | 2/16 | 0 |
| 4,000 | 78% | 183% | 150% | 117% | 69% | 52% | 38% | 9/16 | 0 |
| 6,000 | 83% | 204% | 241% | 139% | 200% | 27% | 51% | 11/16 | 1 |
| 8,000 | 100% | 7% | 228% | 2% | 3% | 1% | 70% | 0/15 | 2,440 |

Desktop (it stopped after 6,000, at more than 1% errors):

| rate | sent | dropped | errors | HIT p99 | MISS p99 | update p50 / p99 | create p99 | hit ratio | reader MySQL / Redis pool waits | generator CPU |
|---|---|---|---|---|---|---|---|---|---|---|
| 500 | 20,000 | 0 | 0 | 1.6ms | 2.4ms | 5.3ms / 103.8ms | 107.3ms | 57.7% | 0 / 0 | 0.2 cores |
| 1,000 | 40,000 | 0 | 0 | 1.6ms | 2.4ms | 5.5ms / 27.7ms | 24.9ms | 76.4% | 0 / 0 | 0.3 cores |
| 2,000 | 80,000 | 0 | 0 | 1.6ms | 2.4ms | 6.7ms / 12.9ms | 12.7ms | 86.0% | 0 / 0 | 0.4 cores |
| 4,000 | 160,000 | 0 | 0 | 1.6ms | 2.4ms | 9.0ms / 37.1ms | 38.1ms | 88.8% | 0 / 0 | 0.6 cores |
| 6,000 | 240,000 | 0 | 10,714 | 1.7ms | 2.8ms | 1.95s / 4.92s | 4.92s | 92.5% | 285 / 322 | 0.7 cores |

| rate | all CPUs busy | mysql | reader | writer | kafka | writer MySQL busy/open |
|---|---|---|---|---|---|---|
| 500 | 14% | 15% | 25% | 11% | 3% | 1/16 |
| 1,000 | 17% | 28% | 36% | 26% | 144% | 0/8 |
| 2,000 | 26% | 50% | 62% | 47% | 108% | 0/16 |
| 4,000 | 36% | 87% | 103% | 86% | 83% | 6/16 |
| 6,000 | 40% | 69% | 133% | 74% | 2% | 16/16 |

What it shows:

- Writes break first. On both machines writes are fine at 4,000 req/s (800 writes a second)
  and collapse at 6,000 (1,200 a second), so the write path tops out at about 1,000 commits a
  second. On the laptop, reads stay fast through 6,000 req/s and break only at 8,000, when
  every CPU is busy. On the desktop the read limit was not reached.
- The write limit isn't CPU. At 6,000 req/s the desktop was only 40% busy and MySQL used 0.7
  cores, yet all 16 of the writer's MySQL connections were running a statement. Each commit
  waits for a disk flush (`sync_binlog=1`, `innodb_flush_log_at_trx_commit=1`), so the line
  builds in front of the disk. Little's law on the laptop's writer: 1,200 writes a second
  times about 1s each means about 1,200 requests inside the writer at once, against 16 MySQL
  connections. Section 2 confirms the flush is the limit.
- At 8,000 req/s on the laptop everything gives up together. All 16 CPUs are busy and the
  reader's Redis pool has 2,440 commands waiting for one of its 160 connections. Redis itself
  uses only 0.7 cores, so the pool isn't too small: every connection is held longer because
  the CPUs that should finish each command are taken. MySQL and the writer drop to almost 0%
  CPU in the sample, because writes were stuck in queues timing out.
- The hit ratio settles at about 89% from 4,000 req/s on. That number comes from the mix, not
  from load. Each update causes at most one miss, so with 8 reads per update the hit ratio is
  at least 87.5%, and updates that get no read before the next update cost no miss. At low
  rates the short runs read each of the 10,000 items only a few times, so first reads
  dominate (57.7% at 500). The 96.7% and 92.5% at the top rates are side effects of failing
  writes: an update that times out invalidates nothing.
- The generator is not the limit: 2.6 cores at 8,000 req/s out of 16.

Two things were not explained. On the desktop, update p99 is 104ms at 500 req/s but 13ms at
2,000; more load giving a better tail fits group commit (several transactions share one
flush), but that's a guess. Kafka's 144% and 108% CPU at 1,000-2,000 req/s with almost no
traffic was not looked into.

## 2. Flush control

Is the write limit really commits waiting for disk flushes? Same script on the desktop, run
back to back on the same stack, first with flushes on (the defaults:
`innodb_flush_log_at_trx_commit=1`, `sync_binlog=1`, so every commit waits for the redo log
and the binlog to reach the disk), then with flushes off (`=2` and `=0`: a commit hands the
logs to the OS and returns, and the OS writes them about once a second). Set with
`SET GLOBAL`, put back to 1 / 1 afterwards and checked.

| rate | flushes on: update p50 / p99 | errors | flushes off: update p50 / p99 | errors |
|---|---|---|---|---|
| 4,000 | 8.1ms / 16.9ms | 0 | 1.8ms / 3.1ms | 0 |
| 6,000 | 8.6ms / 19.2ms | 0 | 1.8ms / 3.5ms | 0 |
| 8,000 | 10.0ms / 559ms | 0 | 1.8ms / 11.9ms | 0 |
| 10,000 | 1.22s / 4.76s | 4,677 | 1.7ms / 10.5ms | 0 |
| 12,000 | (stopped at 10,000) | | 1.7ms / 20.2ms | 0 |

Counted by MySQL over each half (`Com_commit`, `Innodb_os_log_fsyncs`):

| | commits | log fsyncs | fsyncs per commit |
|---|---|---|---|
| on, 4,000 + 6,000 | 100,090 | 81,308 | 0.81 |
| on, 8,000 + 10,000 | 158,880 | 80,034 | 0.50 |
| off, 4,000 to 12,000 | 369,956 | 3,078 | 0.008 |

Sampled halfway (writer's MySQL connections busy / all CPUs busy): on at 6,000: 16/16, 45%;
on at 10,000: 12/16, 58%. Off at 6,000 to 12,000: 0 to 2 of 16, 49-68%.

What it shows:

- The flush is the write limit. With flushes on, writes break between 8,000 and 10,000 req/s
  (1,600-2,000 writes a second). With them off, nothing broke up to 12,000 req/s (2,400 writes
  a second), and the update p99 stayed at 10-20ms. Only the flush setting changed.
- The flush is most of a write's time even far below the limit: update p50 8-10ms with
  flushes on, 1.7-1.8ms off, at every rate. About 6-8ms of each commit is waiting for the
  disk. That is also what keeps the writer's 16 connections busy. Little's law: 1,200 writes
  a second times 8.6ms is about 10 connections busy on average with flushes on, and 1,200
  times 1.8ms is about 2 with them off. Measured: 16 and 0.
- Group commit is visible. With flushes on, there are 0.81 fsyncs per commit at 4,000-6,000
  req/s but 0.50 at 8,000-10,000: the busier MySQL gets, the more commits share one flush.
  That softens the limit but can't remove it.
- Reads held up to 12,000 req/s (HIT p99 2.3ms with flushes off). The reader's pools began to
  wait at 10,000 (2,394 MySQL and 793 Redis waits).

The price of turning flushes off: a commit that returned 200 can be lost if the machine (not
just MySQL) crashes in the next second, and the binlog can miss transactions InnoDB kept. Here
a lost binlog event is a cache entry that is never invalidated. So the stack keeps the
defaults, and this run only measures what they cost.

This flushes-on run is faster than the one in section 1, on the same machine. The same
6,000 req/s with flushes on collapsed at 00:31 (10,714 timeouts) and was fine at 11:53 (0
errors, p99 19ms). The machine was idle for hours in between, and the same commit path got
about twice as fast (update p99 37ms at 4,000 req/s then, 16.9ms now). Why the disk under
Docker Desktop got faster was not investigated. Only runs done back to back can be compared,
which is why both halves of this control ran within 10 minutes.

## 3. A data set bigger than one TTL

1,000,000 items per run on the desktop, uniform, 2,000 req/s, mix 80/10/10, 30s timeout. The
short run measures 30s after a 10s warmup; the long run measures 10 minutes after a 10-minute
warmup. Seeding took 17m54s and 18m44s (about 900 creates a second). 0 errors and 0 drops in
both runs.

| | short: warmup 10s | short: measured 30s | long: warmup 10m | long: measured 10m |
|---|---|---|---|---|
| hit ratio | 0.7% | 4.0% | 34.4% | 46.0% |
| read HIT p50 / p99 | 0.76ms / 1.47ms | 0.84ms / 1.69ms | 0.76ms / 1.72ms | 0.75ms / 1.82ms |
| read MISS p50 / p99 | 1.55ms / 3.01ms | 1.53ms / 2.94ms | 1.48ms / 3.11ms | 1.46ms / 3.25ms |
| update p50 / p90 / p99 | 21ms / 38ms / 77ms | 20ms / 52ms / 326ms | 21ms / 126ms / 858ms | 21ms / 126ms / 953ms |
| create p50 / p99 | 21ms / 75ms | 21ms / 324ms | 21ms / 841ms | 21ms / 914ms |

Redis during the long run, sampled every 30s (the run started at about 01:38):

| time | 01:38 | 01:41 | 01:44 | 01:47 | 01:50:34 | 01:52:45 | 01:55 | 01:59 |
|---|---|---|---|---|---|---|---|---|
| keys | 1,838 | 250,654 | 403,441 | 539,647 | 620,968 | 504,730 | 534,596 | ~533,000 |
| memory | 2.4M | 66M | 106M | 145M | 165M | 138M | 145M | 145M |

0 evictions (`maxmemory` 256MB). After the run, Redis reported `expired_stale_perc: 25.47`:
about a quarter of the keys it sampled had expired but not been removed yet, and `DBSIZE`
still counts them.

What it shows:

- In the short run almost every read is the first read of that item: 4.0% hits.
- In the long run the hit ratio is 46%, and a simple model explains it. A hit doesn't renew
  the key: the reader's hit is a plain `GET` (`internal/item/cache.go`), and only a fill sets
  the TTL. So a key lives 600s from its fill, however often it's read in between. Per item,
  reads arrive at λ = 1,600 / 1,000,000 = 0.0016 a second and updates at μ = 0.0002 a second.
  One cycle is a miss (the fill), then the key lives until the TTL or the first update, on
  average (1 − e^(−600μ)) / μ = 565s, then nothing is cached until the next read, on average
  1/λ = 625s later. Hits per cycle = 565 × 0.0016 = 0.90, so the hit ratio is
  0.90 / 1.90 = 47.5%. Measured: 46.0%. A TTL renewed on every hit (`GETEX`) would give more.
- The same model predicts the key count. Items cached at any moment = 565 / (565 + 625) =
  47.5%, about 475,000 live keys, and about 840 fills a second (measured: 518,336 misses in
  600s = 864 a second). `DBSIZE` settled near 533,000, above the model, which fits the
  expired-but-not-yet-removed keys. Memory: 145MB for about 533,000 keys is about 286 bytes
  per key, stale keys included.
- Keys filled together expire together. In the first minutes nearly every read filled a key,
  so those keys all expired about 10 minutes later: the count peaked at 621,000 around 01:50
  and fell to 505,000 two minutes later, before settling. A cache warmed by a burst sees the
  burst again one TTL later.
- Misses barely cost more with a bigger table: MISS p99 3.25ms against 2.4ms with 10,000
  items at the same rate. A primary-key lookup doesn't care much about table size.
- Writes are much slower at the same rate: update p99 953ms against 12.9ms with 10,000 items,
  with the same 400 writes a second. InnoDB counters sampled every 30s:

  | | seeding (inserts at the end of the table) | long run (random updates + creates) |
  |---|---|---|
  | writes a second | about 930 | about 400 |
  | pages flushed a second | about 515 (0.55 per write) | about 970 (2.4 per write) |
  | data written | about 9MB/s | about 16MB/s |
  | log fsyncs a second | about 245 | about 250 |
  | dirty pages | under 850 | under 1,300 (about 20MB) |

  It isn't reads (only 138 pages were read from disk during the whole long run) and it isn't
  a backlog of dirty pages (they stay low). Updates land on random pages of a big table, so
  each one dirties pages nobody else touches, and InnoDB writes about 2.4 pages per write
  instead of 0.55. Commits share the disk with those page writes. That the commit flushes wait
  behind the page writes is inferred, not measured: there was no per-fsync timing.
- The invalidator kept up: consumer lag was 0 on all 6 partitions during seeding.

A first attempt on the laptop failed while seeding, at item 788,155 and at item 126,140, each
time one create hitting the 5s timeout at about 1,200 creates a second. The writer's readiness
check, a plain MySQL ping, timed out at the same moments, so MySQL itself stopped answering
for more than 5s. InnoDB showed no log waits, no free-page waits and no dirty pages afterwards.
The cause was not found.

## 4. Recheck with a 50ms Debezium poll

Desktop, 2026-11-24 evening. The stack came back with `make up`; the items table still held
3.0M rows from section 3, flushes on. `poll.interval.ms` was set to 50 through the Connect
REST API (the connector config now has 50ms).

Invalidation lag, measured as in [binlog-invalidation.md](binlog-invalidation.md#1-invalidation-lag-when-everything-is-healthy)
(200 PUTs on item 211, one every 200ms):

| `poll.interval.ms` | events | mean | p50 | p90 | p99 | events at or under 100ms |
|---|---|---|---|---|---|---|
| 500 | 200 | 262ms | 265ms | 461ms | 750ms | 37 |
| 50 | 200 | 37ms | 37ms | 79ms | 98ms | 200 |

With a 50ms poll no event took longer than the 100ms bucket, so "within about 100ms of every
write" is a bucket count, not only an interpolated percentile.

Capacity with the 50ms poll:

| rate | sent | dropped | errors | HIT p99 | MISS p99 | update p99 | create p99 | hit ratio | reader MySQL / Redis pool waits |
|---|---|---|---|---|---|---|---|---|---|
| 4,000 | 160,000 | 0 | 0 | 1.6ms | 2.4ms | 18.5ms | 17.9ms | 88.7% | 62 / 306 |
| 6,000 | 240,000 | 0 | 0 | 1.5ms | 2.4ms | 20.0ms | 19.2ms | 88.9% | 0 / 0 |
| 8,000 | 320,000 | 0 | 0 | 1.6ms | 2.8ms | 112.8ms | 118.9ms | 89.0% | 1,512 / 944 |

- 6,000 req/s with 0 errors held for the second session in a row, after failing in the first
  two (1,315 and 10,714 errors). Why the early runs failed is still not known.
- At 8,000 the update p99 jumps 5x while reads don't move: the write limit from section 1.
- The 50ms poll cost nothing visible. The hit ratio and read latency match the 500ms runs.
