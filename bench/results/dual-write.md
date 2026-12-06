# Writer deletes the cache key after commit

Before binlog invalidation existed, the writer deleted the item's Redis key itself after each
committed PUT or DELETE ([ADR 0004](../../docs/adr/0004-writer-deletes-cache-key-after-commit.md)).
These runs break that design on purpose. They are the reason the delete moved out of the
writer ([binlog-invalidation.md](binlog-invalidation.md)).

## Setup

| | |
|---|---|
| Machine | Laptop: Intel Core i5-1240P, 16 threads, 14 GiB RAM, Docker Engine 29.8.1 |
| Where things run | `curl` on the host; reader, writer, MySQL and Redis in containers (`make up`) |
| go-redis | v9.23.0, client timeouts from `redisdb.Open`: dial 250ms, read/write 200ms, no retries |
| Redis | 8.4, `appendonly yes`, `appendfsync everysec` |
| Date | 2026-11-13 |
| Commit | `ae59e8c` |

```bash
alias dc='docker compose --env-file .env -f deploy/docker-compose.yml'
alias rc='dc exec -T redis redis-cli'
alias my='dc exec -T mysql mysql -uroot -proot catalog'
```

## 1. The read-repopulate race

A reader misses, reads the old row from MySQL, and then stalls. Meanwhile the writer commits a
new row and deletes the key. The reader wakes up and stores the old row, which now stays in
Redis for a full TTL.

An integration test forces this order. A wrapper around the reader's Redis client holds the
reader between its MySQL read and its SET while the writer commits and deletes (commit
`ae59e8c`, `internal/item/http_integration_test.go`).

| Run | Result |
|---|---|
| `-race -count=20` | 20 of 20 pass: MySQL holds `new`, Redis holds `old`, the reader answers `HIT old` |
| TTL of the stale key | within 5s of the test's full 1m TTL, because `SET EX` restarted the clock |
| Reader SET disabled | the test fails (`TTL = -2ns`, `X-Cache = MISS`), so it can tell the two cases apart |

This shows the race can happen. How often it happens under real load is measured in
[binlog-invalidation.md](binlog-invalidation.md#6-the-read-repopulate-race-under-load) and
[fill-leases.md](fill-leases.md).

## 2. Crash between COMMIT and DEL

The real gap between the commit and the delete is a few microseconds, so the run widened it.
Redis was paused, one timed-out DEL emptied the writer's Redis pool, and the next PUT's DEL
got stuck opening a new connection. `docker kill writer` ran 80ms into that PUT.

```
id=219 cached: 1  TTL: 600
client: status=000 exit=52        <- curl "empty reply from server": no status at all
MySQL: new                        <- committed before the crash
Redis exists: 1  value: old  TTL: 598
reader: X-Cache: HIT name=old
```

The client got no answer, MySQL had the new row, and Redis kept the old one. After Redis was
recreated on the same volume, the stale key was still there (`TTL 572`). Only a client retry
of the same PUT fixed it: `200`, key gone, next read `MISS name=new`.

## 3. Redis stopped during a PUT

`dc stop redis`, three PUTs, a read, `dc start redis`, another read.

| Step | Result |
|---|---|
| PUT with Redis up | 1.5-5.2ms |
| PUT with Redis stopped | `200` in 7.5, 8.7 and 11.2ms |
| Writer log | `redis del failed ... dial tcp: lookup redis on 127.0.0.11:53: server misbehaving` (Docker's DNS has no `redis` while it is stopped) |
| Reader while Redis is down | `MISS name=new3`, correct, straight from MySQL, nothing cached |
| After `dc start redis` | the key is back from the AOF: `name=old`, `TTL 597` |
| Reader after the restart | `HIT name=old` while MySQL has `new3` |

The outage itself served correct data. The stale reads start when Redis comes back, because
the AOF restores a key whose DEL never reached Redis.

## 4. Redis paused during a PUT

`dc pause redis` freezes the Redis process, but its kernel still accepts TCP connections and
buffers the bytes sent to them.

| Step | Result |
|---|---|
| PUT with Redis paused | `200` in 204.9, 204.9 and 206.8ms (the 200ms read timeout) |
| Reader GET while paused | `MISS`, 203ms |
| Writer log | `redis del failed ... i/o timeout` |

What Redis holds after `dc unpause` depends on the writer's connection pool:

| Writer pool before the PUT | Do the DEL bytes reach Redis? | Key after unpause | Runs |
|---|---|---|---|
| Warm (a DEL had just succeeded) | yes, into the paused server's socket buffer | gone: Redis ran the "failed" DEL once unpaused | 3 of 3 |
| Cold (pool emptied by earlier timeouts) | no: a new connection first sends its `HELLO`, which times out | stale `old` | 2 of 2 |

The writer logged `redis del failed` in both cases. A timeout means the outcome is unknown,
not that the command did not run.
