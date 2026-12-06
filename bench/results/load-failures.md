# Failures under load

What happens to the stack under steady load when one thing goes wrong. Machines and commits
are in [load-capacity.md](load-capacity.md#setup).

## 1. Go's default of 2 idle connections

Go's `http.Transport` keeps 2 idle connections per host by default. Every request beyond what
2 connections can carry opens a new connection and closes it afterwards. 4,000 req/s, mix
80/10/10, 10s warmup and 30s measured, `-idle-conns=10000` and `-idle-conns=2` alternating,
twice each, 65s apart.

Laptop:

| idle | run | dropped | errors | HIT p50 | HIT p99 | MISS p99 | update p99 | create p99 | TIME_WAIT halfway (writer / reader) |
|---|---|---|---|---|---|---|---|---|---|
| 10,000 | 1 | 0 | 0 | 1.03ms | 4.9ms | 9.3ms | 19.9ms | 19.2ms | 0 / 0 |
| 2 | 1 | 42,440 | 33,219 | 1.10s | 5.59s | 5.97s | 7.25s | 7.38s | 18,543 / 20,210 |
| 10,000 | 2 | 0 | 0 | 0.98ms | 4.4ms | 8.5ms | 21.4ms | 19.6ms | 0 / 0 |
| 2 | 2 | 39,640 | 30,403 | 508ms | 5.55s | 5.66s | 8.79s | 8.79s | 18,221 / 20,034 |

With 2 idle connections, most errors were reads (29,285 and 25,882) and the rest writes. The
two runs of each setting agree, so this isn't noise.

The laptop ran out of ports. The load generator counts errors without their messages, so a
separate probe sent 4,000 GETs a second of one cached item, counting new and reused
connections and grouping errors:

| probe | requests OK | new connections | errors |
|---|---|---|---|
| idle 10,000, 10s | 40,000 | 33 | none |
| idle 2, 10s | 40,000 | 4,896 (1 in 8 requests dials) | none |
| idle 2, 40s | 118,621 | 20,640 (516 a second) | 41,341 `Client.Timeout exceeded`, 38 `cannot assign requested address`; slowest dial 21.5s |

Sockets to `:8081` during the 40s probe, every 5s:

| t | 5s | 10s | 15s | 20s | 25s | 30s | 35s | 40s |
|---|---|---|---|---|---|---|---|---|
| TIME_WAIT | 6,864 | 12,681 | 17,927 | 22,196 | 25,752 | 24,651 | 25,654 | 28,240 |
| ESTABLISHED | 4 | 4 | 4 | 4 | 6,991 | 9,666 | 5,907 | 3,055 |

Each connection shows up twice here (client to Docker's port forwarder, forwarder to the
container), and both sides take a port from the same range of 28,232 ports (32768-60999),
each held for 60s after closing. At 516 new connections a second, the closed ones fill that
range after about 25s. From then on a new connection can take seconds to get a port (21.5s at
worst), thousands of requests pile up waiting (ESTABLISHED jumps from 4 to 9,666), and they
time out. A perfectly steady load did this: with only 2 idle connections kept, 1 request in 8
had to dial.

The full mix makes it worse: writes take 7-20ms instead of 1ms, so more requests are in flight
at once, more connections are opened and closed, and the writer gets its own pile of
TIME_WAIT sockets (18,500).

Desktop:

| idle | run | dropped | errors | HIT p50 | HIT p99 | MISS p99 | update p99 | create p99 | TIME_WAIT halfway (writer / reader) |
|---|---|---|---|---|---|---|---|---|---|
| 10,000 | 1 | 0 | 0 | 635µs | 1.6ms | 2.3ms | 14.7ms | 14.6ms | 0 / 0 |
| 2 | 1 | 0 | 6,916 | 662µs | 4.30s | 4.26s | 15.8ms | 16.0ms | 7,292 / 9,456 |
| 10,000 | 2 | 0 | 0 | 633µs | 1.6ms | 2.3ms | 17.6ms | 17.3ms | 0 / 0 |
| 2 | 2 | 0 | 7,457 | 659µs | 4.17s | 4.10s | 16.1ms | 15.9ms | 7,423 / 9,539 |

Still clearly worse with 2 idle connections, but much milder: no drops, about 7,000 errors
instead of 30,000, all of them reads, the median and the writes untouched.

| probe | requests OK | new connections | errors |
|---|---|---|---|
| idle 10,000, 10s | 40,000 | 248 | none |
| idle 2, 40s | 160,000 | 8,136 (203 a second, 1 in 20 requests dials) | none; slowest dial 52ms |

| t | 5s | 10s | 15s | 20s | 25s | 30s | 35s | 40s |
|---|---|---|---|---|---|---|---|---|
| TIME_WAIT | 2,131 | 4,157 | 6,182 | 7,551 | 9,001 | 9,572 | 9,631 | 9,596 |
| ESTABLISHED | 2 | 2 | 2 | 2 | 2 | 316 | 1,314 | 2,060 |

Running out of ports doesn't explain the desktop run. Each connection shows up once here, so
it holds one port, and it dials 203 times a second, not 516. TIME_WAIT levels off around
9,600, a third of the port range, and the slowest dial was 52ms. Yet ESTABLISHED still jumps
from 2 to 2,060 after about 30s: something backs up at about the same moment as on the laptop,
without running out of ports. The cause was not found. It isn't the reader itself, since the
10,000-idle runs at the same rate are clean. Docker Desktop's port forwarder backing up under
connection churn is a candidate that was not checked.

## 2. Redis paused for 2s

Mix 80/10/10, 10s warmup and 30s measured, `CLIENT PAUSE 2000 ALL` 15s into the measured
part. Counters are the change over the whole run, warmup included.

Laptop:

| | 2,000 req/s | 4,000 req/s |
|---|---|---|
| read HIT p50 / p99 / max | 1.0ms / 891ms / 1.16s | 2.5ms / 1.12s / 1.71s |
| read MISS p99 / max | 1.07s / 1.39s | 2.21s / 2.72s |
| update p99 / max | 25.6ms / 42ms | 2.46s / 4.46s |
| create p99 / max | 26.0ms / 40ms | 2.35s / 4.94s |
| errors seen by the generator | 0 | 0 |
| Redis `get` errors on the reader | 1,445 | 2,448 |
| Redis pool waits (total wait) | 4,016 (1,800s) | 8,837 (4,439s) |
| Redis pool timeouts | 0 | 1,169 |
| reader MySQL pool waits (total wait) | 320 (2.6s) | 3,324 (679s) |
| lease busy | 19 | 224 |
| invalidator delete failures (retried) | 4 | 4 |

Desktop (4,000 req/s ran twice, see below):

| | 2,000 req/s | 4,000 req/s (first) | 4,000 req/s (second) |
|---|---|---|---|
| read HIT p50 / p99 / max | 0.69ms / 846ms / 1.11s | 0.64ms / 316ms / 605ms | 0.65ms / 989ms / 1.41s |
| read MISS p99 / max | 1.01s / 1.14s | 506ms / 631ms | 1.40s / 1.50s |
| update p99 / max | 12.9ms / 50ms | 26.5ms / 97ms | 18.7ms / 65ms |
| create p99 / max | 12.6ms / 36ms | 24.9ms / 88ms | 17.9ms / 61ms |
| errors seen by the generator | 0 | 0 | 0 |
| Redis `get` errors on the reader | 1,447 | 480 | 2,501 |
| Redis pool waits (total wait) | 3,343 (1,559s) | 2,606 (3,092s) | 6,267 (3,559s) |
| Redis pool timeouts | 0 | 0 | 1,037 |
| reader MySQL pool waits (total wait) | 173 (0.2s) | 197 (0.6s) | 393 (2.2s) |
| lease busy | 16 | 29 | 72 |
| invalidator delete failures (retried) | 4 | 2 | 4 |

What it shows:

- Every read was still answered. No request failed at either rate: reads that couldn't use
  Redis fell back to MySQL. The price is latency. About 4% of the run sat behind the pause,
  enough to drag the whole-run read p99 to 0.85-1.1s.
- The Redis pool, not Redis, sets the pace. A paused command holds its connection until the
  200ms read timeout, so 160 connections get through at most 160 / 0.2s = 800 commands a
  second. At 2,000 req/s about 1,600 reads a second arrive. 800 a second over 2s is about
  1,600 timeouts; measured 1,445 and 1,447 `get` errors. The other reads waited in the pool's
  line.
- Pool timeouts appear only at 4,000 req/s. The line grows by arrivals minus 800 a second. At
  2,000 req/s that's 800 a second, so after 2s the longest wait is about 1s, under the 1.2s
  pool timeout: 0 timeouts. At 4,000 it grows by about 2,400 a second and waits pass 1.2s
  within the pause: 1,169 and 1,037 timeouts. This arithmetic gives the same result on both
  machines because it depends only on the pool size and the timeouts.
- On the laptop at 4,000 req/s the failure spread to the writes. Every Redis timeout sends a
  read to MySQL, and up to 160 arrive at the same moment each time a batch of commands times
  out together. That loaded MySQL enough that the writer's commits slowed down (update p99
  2.46s), though the writer never touches Redis. Redis stalls, reads move to MySQL, MySQL
  slows down, writes slow down. On the desktop, where reads cost less, MySQL absorbed the
  burst and the writes stayed fast (update p99 18.7ms).
- The invalidator lost nothing. Its handler retries a DEL until Redis accepts it
  (`internal/invalidator/handler.go`), so a failure delays an invalidation and never drops
  one.

The first desktop run at 4,000 req/s is an outlier that was not explained. It reacted less
than the 2,000 run, with no read slower than 605ms although Redis was paused for 2s. Its
counters don't add up either: 3,092s of pool waiting over 2,606 waits is 1.19s each, longer
than any request the generator saw. go-redis counts a wait only when it gets a connection, so
those waits must belong to commands that weren't on a timed request's path, or the pause
didn't land as intended. The second run at 4,000 matches the laptop.
