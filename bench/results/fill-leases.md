# Fill leases

A reader that misses first takes a short lease on the item (`SET v1:lease:{id} <token> NX PX 2000`),
then reads MySQL, then fills the cache with a Lua script that stores the row only if its
token is still in place. The invalidator deletes the lease together with the item key
(`DEL v1:item:{id} v1:lease:{id}`). So a reader that read the row before a change can no
longer store it after the change's delete. Other readers that miss while a lease is held
read MySQL and do not fill.

## Setup

| | |
|---|---|
| Machine | Laptop: Intel Core i5-1240P, 16 threads, 14 GiB RAM |
| Stack | local Compose stack, branch `close-read-race` |
| Date | 2026-11-19 |

For comparisons, a second reader built from the commit before leases (plain SET, no lease)
ran as container `reader-main` on port 8091, on the same Compose network, against the same
MySQL, Redis and invalidator. The tables call it "no lease". Writes go through the writer
(`PUT /api/v1/items/{id}`).

## 1. The forced race

`TestReadRepopulateRaceRefusesStaleFill` (`internal/item/http_integration_test.go`): the slow
reader reads "old" and pauses, a PUT writes "new", the test waits until the invalidator has
committed past the change, then releases the reader.

| Code | Result |
|---|---|
| Before any fix | fails: `Redis holds {"name":"old",...}, want no key` |
| Reader takes a lease, invalidator still deletes only the item key | fails the same way |
| Both halves | passes, 5 runs out of 5 |
| Both halves, the script's token check replaced by `if false then` | fails again with the stale row |

With the fix, the slow reader's own response was `MISS` `"old"`, which is fine because its
request overlapped the write. Afterwards there was no item key and no lease key, then the next
reads gave `MISS` `"new"` and `HIT` `"new"`.

Found along the way: a fill that fails with a Redis error never releases its lease, so the next
miss within the lease TTL is busy and does not try to fill. `TestGetCache` / "failed fill still
serves the item" pins this down (`acquired 1, busy 1`, one fill sent).

## 2. The race live

To make the race happen without test hooks, every packet the reader sends was delayed with
`tc netem` in the reader container's network namespace:

```bash
docker run --rm --net container:<reader> --cap-add NET_ADMIN netem-tc tc qdisc add dev eth0 root netem delay 150ms
# ... run ...
docker run --rm --net container:<reader> --cap-add NET_ADMIN netem-tc tc qdisc del dev eth0 root
```

`netem-tc` is `alpine:3.20` plus `iproute2-tc`. Each run: create an item, wait 2s, apply the
delay, `hey -z 22s -c 4` on the item, after 1s send 20 PUTs (`v1` to `v20`) 200ms apart, keep
reading until `hey` ends (about 15s after the last PUT), remove the delay, wait 3s, then
compare MySQL's name with Redis's.

The first attempt used a 500ms delay and was invalid. Redis stayed empty after all 10 runs.
The reader's go-redis client has 200ms read and write timeouts
(`internal/platform/redisdb`), so every Redis command timed out (521 `redis get failed ...
i/o timeout` lines in the reader's log). The reader fell back to MySQL without caching, as
designed. The delay must stay under 200ms.

The second attempt used a 150ms delay and Debezium `poll.interval.ms=50`. With the default
500ms poll, the invalidation lag (p50 272ms) is longer than any delay under 200ms, so a stale
SET would almost always land before the DEL. A 50ms poll (p50 39ms, p99 98ms) puts the DEL
before a SET delayed by 150ms.

| Reader | Runs | Stuck stale at the end | Fresh |
|---|---|---|---|
| no lease | 20 | 8 (Redis `v19`, MySQL `v20`, 580s of TTL left, so stuck for about 10 minutes) | 12 |
| lease | 20 | 0 | 20 |

No Redis errors in either. If leases changed nothing, the chance that all 8 stuck runs land on
the no-lease reader is about 0.2% (8 successes out of 40 split 20/20, one-sided).

Lease counters on the lease reader over its first 10 runs (200 writes): `acquired` +138,
`busy` +130, `fill_rejected` +116. With a write every 200ms and a fill taking about 450ms
under the delay (lease, prepare, execute, script, 150ms each), most fills were overtaken by
the next write's DEL.

## 3. `fill_rejected` under normal load

No delay, default poll (500ms). `hey -z 30s -c 32` on one item, 300 PUTs about 66ms apart
(40ms sleep plus the request), reads continuing about 10s after the last.

| Counter | Change |
|---|---|
| `fill_rejected` | +159 |
| `acquired` | +244 |
| `busy` | +2084 |
| `requests{miss}` | +2328 (= `acquired` + `busy`, one MySQL read each) |
| `requests{hit}` | +777,317 |
| `hey` throughput | 25,987 req/s |

At the end MySQL and Redis both held `q300`, with 589s of TTL left. Every rejection here
refused a row read after the previous DEL of a batch, so these are wasted reads, not stopped
races. The counter cannot prove the fix. Section 2 does.

## 4. A hot key deleted

`hey -z 20s -c 50` on one cached item, and `DEL v1:item:{id}` 3 times, 5s apart. Same item,
no-lease reader first, then the lease reader.

| Reader | `miss` (= MySQL reads) | `acquired` | `busy` | req/s |
|---|---|---|---|---|
| no lease | 185 | - | - | 21,659 |
| lease | 154 | 6 | 148 | 19,162 |

That is about 62 MySQL reads per DEL without leases and about 51 with them. Leases do not stop
a burst of readers from all reading MySQL at once, because busy readers still read MySQL.

`acquired` was 2 per DEL, not 1. The reader's GET and its `SET NX` are two separate commands.
A reader can GET while the item is missing, and reach its `SET NX` after the holder's script
has filled the item and deleted the lease. It then takes a second lease, reads MySQL and fills
again. That fill is as safe as the first, because its lease came before its SELECT, so this
costs an extra write, never a stale one.

## 5. What a lease costs

Misses: 400 per reader per round, each preceded by `redis-cli DEL` of the item and lease keys,
timed with `curl -w '%{time_total}'` from the host.

| Round | no lease p50 / p90 / p99 | lease p50 / p90 / p99 |
|---|---|---|
| 1 | 1.49 / 2.11 / 2.62 ms | 1.61 / 2.30 / 2.90 ms |
| 2 | 1.55 / 2.21 / 2.78 ms | 1.70 / 2.49 / 3.65 ms |

The lease adds about 0.12-0.15ms at p50 (8-10%), one Redis round trip.

Hits: `hey -z 8s -c 1`, alternating readers, 3 rounds: 3,723-4,603 req/s and p50 0.2ms on
both, with no consistent winner.

## 6. A lease holder that never comes back

`TestStalledLeaseHolder` (lease TTL 300ms): a reader takes the lease, reads MySQL and pauses.
Another reader gets `MISS` without caching (`busy` 1). After the lease expires, the other
reader fills, then gets a `HIT`. The stalled reader is released, and its fill is refused
(`fill_rejected` 1). The key keeps the other reader's 30s TTL rather than the stalled
reader's 60s. It passed 5 of 5 runs. With the token check replaced by `if false then`, it
fails on both the counter and the TTL (`item TTL = 59.999s, want at most 30s`).

`CACHE_LEASE_TTL=1ms`, reader restarted with it, item uncached, `hey -z 10s -c 10`:

| Counter | Change |
|---|---|
| `acquired` | +2 |
| `fill_rejected` | +1 |
| `busy` | +8 |
| `requests{miss}` / `{hit}` | +10 / +148,741 |

One fill out of two beat the 1ms lease, and from then on every read was a hit. A local fill
(SELECT plus script) takes under 1ms, so a lease that short sometimes loses a race against
its own expiry, but not always.

## 7. Does a deleted key come back after a Redis kill?

`appendonly yes`, `appendfsync everysec`. 10 times: `SET aof:probe:i old EX 600`, 3 PINGs,
`DEL aof:probe:i`, `docker kill -s KILL` on the Redis container right away, start it, wait for
PONG, `EXISTS`.

| | Came back |
|---|---|
| Deleted, then killed within milliseconds | 0 of 10 |
| Control: SET, then killed within milliseconds (no DEL) | 3 of 3 survived |

The control shows the AOF does replay writes made milliseconds before a kill, so the DEL was
not lost by luck. A process kill loses no acknowledged write: Redis hands each write to the OS
before replying, and the OS writes it out even though the process died. Only a machine crash
within about a second could lose the DEL. Not tested.

## 8. Do leases cost MySQL reads under load?

Two later runs with the load generator, one on the laptop and one on the desktop (machines in
[load-capacity.md](load-capacity.md#setup)): 2,000 req/s, `-dist=zipf` for reads and
updates, 10s warmup and 30s measured, one reader loaded at a time. "No lease" is commit
`a6eb0e3` as a separate container. "Slow fills" adds a delay to every MySQL packet sent to
the reader under test only. Counters cover the whole run, warmup included. The tables show
the desktop run. The laptop run agrees unless a line says otherwise.

| | normal: no lease | normal: lease | +5ms: no lease | +5ms: lease |
|---|---|---|---|---|
| read MISS p50 / p99 | 1.2ms / 2.3ms | 1.4ms / 2.9ms | 11.3ms / 12.2ms | 11.4ms / 12.4ms |
| read HIT p99 | 1.6ms | 1.6ms | 1.6ms | 1.6ms |
| hit ratio (measured) | 86.2% | 86.1% | 85.5% | 84.4% |
| reader misses = MySQL reads | 10,452 | 10,411 | 10,869 | 11,432 |
| updates | 7,985 | 8,046 | 8,167 | 8,027 |
| MySQL reads per update | 1.31 | 1.29 | 1.33 | 1.42 |
| lease busy / fill_rejected | - | 42 / 114 | - | 947 / 468 |
| reader MySQL pool waits | 0 | 0 | 114 | 14 |

What it shows:

- Leases don't reduce MySQL reads. With normal fills there is no difference. With slow fills
  the lease reader does about 7% more (laptop: 6%). Busy readers read MySQL without filling,
  and a refused fill leaves the key empty, so the next read misses again.
- What leases buy is the refused fills: 114 in a normal run, 468 with slow fills. Each one is
  a fill that read the row before an update committed and tried to store it after. Without
  leases every one of those is stored. With zipf updates, the hot items get their next update
  quickly. The unlucky ones are cold items updated once, which keep the stale value for the
  full 10-minute TTL.
- With 5ms per MySQL packet a fill takes about 12ms, and the hottest item gets about 240 reads
  a second, so about 3 readers find its key empty during one fill. Busy rose from 42 to 947.

With 20ms per packet, both readers were overloaded, so this measures overload, not the
normal case. A query takes more than one round trip, so 20ms per packet makes each one cost
40ms or more, more than 16 connections can serve at these miss rates.

| +20ms | no lease | lease |
|---|---|---|
| sent / dropped | 80,000 / 0 | 80,000 / 0 |
| read MISS p50 | 1.23s | 3.33s |
| read errors (timeouts) | 1,423 | 39,593 |
| update p99 | 50.8ms | 59.6ms |
| hit ratio (measured) | 76.5% | 24.8% |
| reader cache hit / miss / error | 44,732 / 15,628 / 3,451 | 5,875 / 11,261 / 29,892 |
| lease acquired / busy / fill_rejected | - | 9,861 / 19,590 / 1,891 |
| reader MySQL pool waits | 18,993 | 29,424 |

The lease reader collapsed (the laptop run gave 43,078 read errors). The counters say why:

- Refused fills are not the main cause. Only 1,891 of 9,861 fills were refused (19%). Some of
  those aren't updates at all: with a MISS p50 of 3.3s, many fills took longer than the 2s
  lease TTL, so the lease expired, another reader took a new one, and the first fill's token
  no longer matched.
- Busy readers are. 19,590 reads found someone else's lease, twice as many as took one. A busy
  reader still reads MySQL (`internal/item/cache.go`, `takeLease`), so each one joins the line
  for the 16-connection pool, and what it reads is thrown away instead of cached. While the one
  holder waits seconds in that line, the key stays empty, every read of it in that time becomes
  another MySQL query, and that makes the line, and so the holder's wait, longer still.
- The no-lease reader survives the same delay because every miss stores what it read. The
  first one to come back fills the key and the reads after it are hits again (76.5%).
- The reader's 29,892 `error` outcomes are MySQL reads that failed inside the reader, most
  likely because the request context was canceled when the generator gave up at 5s while the
  read waited for a connection. Not checked.
