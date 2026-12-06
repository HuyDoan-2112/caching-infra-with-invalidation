# Measuring latency

How the load generator's own design changes the numbers it reports. Machines and commits are
in [load-capacity.md](load-capacity.md#setup). Each table shows the laptop run first, then the
desktop run.

## 1. The generator's own lateness

`loadgen -rate=200 -warmup=3s -duration=10s -items=500`, mix 80/10/10, uniform.

| | laptop: warmup (3s) | laptop: measured (10s) | desktop: warmup (3s) | desktop: measured (10s) |
|---|---|---|---|---|
| read HIT p50 / p99 | 1.503ms / 2.363ms | 1.663ms / 3.003ms | 1.099ms / 1.646ms | 1.085ms / 1.612ms |
| read MISS p50 / p99 | 2.597ms / 4.411ms | 2.959ms / 5.231ms | 1.811ms / 82.2ms | 1.769ms / 2.445ms |
| update p50 / p99 | 5.167ms / 7.495ms | 6.311ms / 9.375ms | 5.587ms / 52.1ms | 7.295ms / 66.1ms |
| create p50 / p99 | 5.567ms / 7.591ms | 6.123ms / 9.055ms | 5.843ms / 76.0ms | 7.123ms / 69.6ms |
| hit ratio | 32.6% | 80.6% | 30.5% | 80.2% |

2,600 scheduled, 2,600 sent, 0 dropped and 0 errors on both machines.

On the laptop, a HIT took 1.66ms at p50 where about 0.3-0.5ms was expected. Two measurements:

| measurement | result |
|---|---|
| `curl`, 50 HIT reads of one item over one reused connection, no generator | min 0.34ms, median 0.47ms, max 3.24ms |
| The generator's scheduler alone at 200 req/s, with a send that only records `time.Since(due)` (temporary test) | p50 0.638ms, p90 1.034ms, p99 1.255ms, max 1.463ms |

So about 0.6ms of every latency at low rates is the scheduler waking up late from its 5ms
sleep. Latency counts from the due time on purpose, so this lateness is reported, not hidden.
It is bigger than a whole Redis HIT, so compare HIT numbers only between runs at the same
rate. On the desktop the HIT p50 was 1.09ms: about 0.5ms of service time plus the same
lateness.

On the desktop, about 1 write in 10 took 40-50ms more than the rest (update p90 49.3ms, against
under 9ms on the laptop). At 200 req/s there are only 40 writes a second, so this isn't
queueing. A slow commit flush is the likely cause; it was not measured.

## 2. Closed loop vs open loop

A closed-loop tester (`hey -c 1`) sends the next request only after the previous one answers.
An open-loop tester (`loadgen`) sends each request when it is due, whether or not earlier ones
were answered. This run freezes the reader for about 1.2s and compares what each one reports.

100 req/s, reads only, one cached item. 17s after the start:
`docker compose pause reader; sleep 1; docker compose unpause reader`. The freeze, from the
start of the pause command to the end of the unpause command, lasted 1.2-1.25s in all four runs.

```
loadgen -rate=100 -warmup=2s -duration=30s -mix=100/0/0 -items=1
hey -z 32s -q 100 -c 1 http://localhost:8081/api/v1/items/<id>
```

| | machine | requests recorded | p50 | p90 | p99 | max | connections after the freeze |
|---|---|---|---|---|---|---|---|
| `loadgen` | laptop | 3,000 measured (+200 warmup), 0 dropped | 1.788ms | 2.759ms | 840.7ms | 1.120s | ~112 |
| `hey -c 1` | laptop | 3,091 in 32s (96.6/s) | 1.1ms | 1.8ms | 2.3ms | 1.107s | 1 |
| `loadgen` | desktop | 3,000 measured (+200 warmup), 0 dropped | 1.118ms | 1.526ms | 818.2ms | 1.079s | ~108 |
| `hey -c 1` | desktop | 3,091 in 32s (96.6/s) | 0.5ms | 0.6ms | 0.7ms | 1.107s | 1 |

What it shows:

- Same freeze, same max, opposite p99. Both testers saw one wait of about 1.1s. `loadgen` kept
  sending on schedule, so about 110 requests were due during the freeze and all of them
  waited: p99 = 818-841ms. `hey` sat on one request for the whole freeze and never sent the
  ~110 that were due meanwhile (3,200 expected in 32s, 3,091 sent). That leaves one slow
  sample out of 3,091, so its p99 stays under 3ms.
- The p99 matches a simple model. About 110 slow requests, with waits 10ms apart starting at
  1.12s. The p99 of 3,000 leaves 30 above it, and the 30th slowest is about
  1.12s − 30 × 10ms = 0.82s. Measured: 841ms on the laptop, 818ms on the desktop.
- The p50 differs by the scheduler's lateness. `hey` times from when it actually sends,
  `loadgen` from when the request was due: 1.79ms − 1.1ms = 0.7ms, the same lateness as in
  section 1.
- During the freeze `loadgen` had about 110 requests waiting, each on its own connection
  (HTTP/1.1 sends one request per connection at a time), and kept them all afterwards.
  `hey -c 1` only ever had one.

On the laptop, `ss` showed each connection twice (client to Docker's port forwarder, and the
forwarder to the container). On the desktop, with Docker Desktop, it showed each once.

## 3. Averaging percentiles

The `-window=10s` flag records each 10s window into its own histogram, and after the run
merges them into the one the normal report reads. That gives both the average of the window
p99s and the true p99 of all requests.

a) The setup of section 2 (100 req/s, reads only, one cached item, reader frozen about 1s in
the 10s-20s window). Laptop:

| window | read HIT p99 |
|---|---|
| 0s-10s | 3.1ms |
| 10s-20s | 1.031s |
| 20s-30s | 3.1ms |
| average of the three p99s | 345.6ms |
| p99 of all 3,000 requests (merged) | 838.7ms |

b) A realistic mix (2,000 req/s, 80/10/10, 60s, Redis paused for 2s in the 20s-30s window).
Laptop:

| window | read HIT p99 | read MISS p99 | update p99 | create p99 |
|---|---|---|---|---|
| 0s-10s | 2.0ms | 4.0ms | 9.8ms | 10.2ms |
| 10s-20s | 3.5ms | 7.8ms | 15.1ms | 14.8ms |
| 20s-30s | 1.044s | 1.059s | 11.4ms | 11.3ms |
| 30s-40s | 1.8ms | 3.2ms | 9.4ms | 9.0ms |
| 40s-50s | 1.8ms | 3.4ms | 9.1ms | 9.2ms |
| 50s-60s | 1.9ms | 3.2ms | 9.2ms | 9.4ms |
| average of the p99s | 175.8ms | 180.1ms | 10.7ms | 10.6ms |
| p99 of all (merged) | 569.3ms | 1.014s | 11.1ms | 11.3ms |

Both machines side by side:

| | laptop: average / merged | desktop: average / merged | understated by |
|---|---|---|---|
| a) read HIT | 345.6ms / 838.7ms | 353.7ms / 790.0ms | 2.2-2.4x |
| b) read HIT | 175.8ms / 569.3ms | 169.6ms / 542.2ms | 3.2x |
| b) read MISS | 180.1ms / 1.014s | 169.8ms / 992.8ms | 5.6-5.8x |
| b) update | 10.7ms / 11.1ms | 12.6ms / 12.7ms | 1.0x |
| b) create | 10.6ms / 11.3ms | 15.2ms / 13.6ms | 0.9-1.1x |

What it shows:

- The average of the window p99s understates the real p99 by 2x to 6x whenever one window is
  bad. Averaging gives every window the same weight, so one bad window out of 3 (or 6) is
  divided by 3 (or 6), no matter how many requests were slow in it. The merged histogram
  counts every slow request.
- When all windows are alike, the two agree. Updates and creates were barely touched by the
  Redis pause, because the writer doesn't use Redis, and their average is close to the merged
  p99. The average is wrong exactly when something happened.
- The average can also come out above the true p99. On the desktop, one window had a few slow
  creates (29.4ms). Averaging gives that window a sixth of the weight, while in the merged
  histogram those few requests are far fewer than 1% of all creates.
- Merging is exact. The merged p99 equals the p99 of the normal report in every run, which
  records the same requests without windows.
