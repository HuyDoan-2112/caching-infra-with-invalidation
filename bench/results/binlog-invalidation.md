# Binlog invalidation

The writer only writes MySQL. Debezium reads the binlog and publishes each row change to
Kafka, and the invalidator deletes the item's Redis key. These runs measure how long that
takes and what happens when each piece crashes.

## Setup

| | |
|---|---|
| Machine | Laptop: Intel Core i5-1240P, 16 threads, 14 GiB RAM, Docker Engine 29.8.1 |
| Stack | local Compose stack, branch `invalidator-binlog-cdc`, one invalidator unless a section says otherwise |
| Date | 2026-11-16 |

Writes go through the writer (`PUT /api/v1/items/{id}`). Lag comes from the invalidator's
`invalidator_lag_seconds` histogram, read before and after each run. The percentiles are
interpolated inside histogram buckets, so treat them as estimates. Duplicate DELs are Redis's
DEL call count (`INFO commandstats`) minus the number of new events on the topic. Nothing else
sends DEL during these runs.

Settings checked before the runs:

| Setting | Source | Value |
|---|---|---|
| Debezium `poll.interval.ms` default | Debezium 3.6 MySQL connector docs | 500ms |
| Kafka Connect `offset.flush.interval.ms` | `/kafka/config/connect-distributed.properties` in the Connect image | 60000 |
| franz-go default group balancer | `pkg/kgo/config.go:716`, v1.22.3 | `CooperativeStickyBalancer` |

## 1. Invalidation lag when everything is healthy

200 PUTs on item 211, one every 200ms, at each poll interval. The second run set
`poll.interval.ms` to 50 through the Connect REST API.

| `poll.interval.ms` | events | mean | p50 | p90 | p99 |
|---|---|---|---|---|---|
| 500 (default) | 200 | 269ms | 272ms | 473ms | 889ms |
| 50 | 200 | 38ms | 39ms | 82ms | 98ms |

At the default, the lag spreads between 0 and 500ms, with a short tail past it. A 10x shorter
poll interval made the lag about 7x shorter. Debezium's poll interval sets most of the lag,
and the Go side adds a few milliseconds. A client that writes and then reads within that
window sees the old value. That is the cost of taking the delete out of the writer.

The connector config in `deploy/connect/catalog-items.json` now sets 50ms. A later recheck on
another machine gave the same numbers ([load-capacity.md](load-capacity.md#4-recheck-with-a-50ms-debezium-poll)).

## 2. Kill the invalidator after a DEL, before the commit

Random kills. 4000 PUTs on item 211 at about 150 a second, with `docker kill invalidator`
followed by `docker start` every 4 seconds, 5 times. Result: 4000 events, 4000 DELs, 0
duplicates. A batch of DELs takes a few milliseconds, so a random kill almost always lands
between batches, after the commit.

Kill inside a batch. A loop ran `CLIENT PAUSE 150 WRITE` in Redis back to back, which made
every DEL wait about 150ms. Then 50 PUTs, a 4-second wait, and `docker kill`.

| | |
|---|---|
| DELs done before the kill | 41 of 50 |
| Events still uncommitted at that moment | 18 |
| Events / DELs after the restart caught up | 50 / 59 |
| Duplicate DELs | 9 |
| MySQL / Redis at the end | `slow-50` / no key |

The 9 duplicates are the DELs that succeeded after the last commit. Kafka redelivered from the
committed offset, so those items got a second DEL. A DEL can run twice with the same result,
so the cache ended correct. This is at-least-once delivery.

## 3. Kill Debezium in the middle of a stream

25 PUTs (`before-1` to `before-25`, 5 a second), then `docker kill connect`, then 10 PUTs
while it was down (`down-1` to `down-10`), then `docker start connect`.

| | |
|---|---|
| Time from the kill until the connector task was RUNNING again | 29s |
| Successful writes | 35 |
| New events on the topic | 60 |
| `down-*` names on the topic | each of the 10 exactly once |
| `before-*` names on the topic | each of the 25 twice |
| Snapshot (`r`) events | 0 |

Nothing was lost, and Debezium resumed from its saved binlog position without a new snapshot.
Every event written in the 60 seconds before the kill was published a second time, because
Connect saves its position once a minute and had last saved it before them. The invalidator
sent a duplicate DEL for each one, which does no harm. The 10 writes made during the outage
had a lag of about 30 seconds. The duplicates show a lag of up to about 60 seconds, because
lag counts from the original commit.

## 4. Redis down for 30 seconds while writes continue

Item 211 was cached (`HIT cached-before`), then 1.5 seconds passed so the AOF could flush.
Then `docker stop redis`, 10 PUTs 3 seconds apart, and `docker start redis`. Once Redis
answered PING, the reader was polled every 100ms.

| | |
|---|---|
| Reads during the outage | `MISS`, new value from MySQL |
| Failed DELs during the outage | 20 |
| Consumer lag at the end of the outage | 10 events |
| Reader after Redis answered PING | `HIT cached-before` at 0.02s, 0.15s and 0.27s, then `MISS outage-10` at 0.78s |
| Consumer lag after recovery | 0 |

The AOF brought the stale copy back, and the reader served it for under a second. Then the
invalidator's retry got through and it worked through the 10 queued events. The 20 failures
match the retry backoff: 0.1, 0.2, 0.4, 0.8 and 1.6 seconds, then 2 seconds at a time, over
about 32 seconds.

With the writer deleting the key ([dual-write.md](dual-write.md#3-redis-stopped-during-a-put)),
the same outage left the stale copy in Redis for its full TTL.

## 5. Scale the invalidator from 1 to 3, and back

PUTs over 6 items, 4 at a time. While they ran, `docker compose up -d --scale invalidator=3`
with an override that removes the host port (`ports: !reset []`). Later, under new load,
`--scale invalidator=1`.

| | 1 to 3 | 3 to 1 |
|---|---|---|
| Events / DELs | 3000 / 3000 | 2000 / 2000 |
| Duplicate DELs | 0 | 0 |
| Partitions per member afterwards | 2, 2, 2 | 6 |
| Replicas that exited with an error | 0 | none left running to check |

The rebalance in both directions caused no duplicate work. A member commits its batch before
it lets the group take its partitions away. This run did not measure how long processing
paused during the rebalance ([kubernetes.md](kubernetes.md#5-rebalances) does).

## 6. The read-repopulate race under load

`hey -c 32` read item 211 in a loop while a writer loop sent 300 PUTs to it, one every 40ms
plus the request time. Reads kept going for 3 seconds after the last write, then stopped.
Then the run compared MySQL with Redis. It ran 5 times.

| run | write time | reads | MySQL | Redis | TTL |
|---|---|---|---|---|---|
| 1 | 23s | 422,703 | `q1-300` | `q1-300` | 596 |
| 2 | 25s | 365,918 | `q2-300` | `q2-300` | 596 |
| 3 | 26s | 328,900 | `q3-300` | `q3-300` | 596 |
| 4 | 26s | 339,717 | `q4-300` | `q4-300` | 596 |
| 5 | 25s | 322,398 | `q5-300` | `q5-300` | 595 |

Across 1500 writes and about 1.8 million reads, no stale copy stayed in Redis. The forced test
in [dual-write.md](dual-write.md#1-the-read-repopulate-race) still proves the race can happen.
Under this load it did not. The runs did not count the short stale reads right after each
write. [fill-leases.md](fill-leases.md#2-the-race-live) makes the race happen on purpose by
slowing the reader down.

A first version of this run ended reads and writes at the same moment. Redis then held no key,
which says nothing about the race. Reads have to continue after the last DEL for a stale SET
to have a chance to stick.

## 7. Replay the whole topic

This was not run on the real group, because resetting its offsets would empty the cache for
every item that ever changed. A throwaway group (`scratch-metrics`) read all 345 events from
the start of the topic instead.

| | |
|---|---|
| Lag samples (`c`, `u` and `d` events) | 332 |
| Lag sum | about 928,000 seconds |
| Snapshot (`r`) events, not measured for lag | 13 |
| Tombstones skipped / deletes | 143 / 143 |

Replayed events report their age, from minutes to about two days, not how fast the pipeline
is. Tombstones equal deletes, as expected.
