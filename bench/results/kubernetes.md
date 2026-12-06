# Kubernetes

The same system on a local kind cluster ([deploy/k8s/README.md](../../deploy/k8s/README.md)):
how far the invalidator scales, how the autoscalers react, and what restarts and rebalances
cost.

## Setup

| | |
|---|---|
| Machine | Desktop: AMD Ryzen 7 7800X3D, 16 threads, 15 GB visible to WSL2 |
| Cluster | kind, 1 control-plane node and 2 workers |
| Date | 2026-11-27 and 2026-11-28 |
| Commit | `main` with the Kubernetes manifests, invalidator group members and pod shutdown delay |

Unless a section says otherwise: 2 writers and 3 readers behind CPU autoscalers, 3 invalidator
pods with `KAFKA_CONCURRENCY=3` each, 6 partitions, a 30s Kafka session timeout and a 5s
`preStop` sleep. The load generator runs on the host and goes through ingress-nginx.

How things are measured:

- Lag: a small franz-go admin client inside the Kafka pod compares each partition's
  committed offset with its end offset every 250ms. The invalidator commits once per batch,
  and with slow DELs a batch takes many seconds, so committed offsets move in jumps.
- DEL rate: each invalidator pod's `invalidator_deletes_total`, sampled every ~2s. Backlog
  growth is events published per second minus DELs per second.
- Duplicates: DEL commands Redis executed (`INFO commandstats`, which survives pod deaths)
  minus events published.
- Slow Redis: `tc netem` inside the Redis container's network namespace delays every packet
  Redis sends, so every reply.
- Stalls: the longest stretch in which a partition had work waiting but its committed offset
  didn't move.
- Requests during restarts: ingress-nginx's access log lists every pod it tried for a
  request, so retries can be counted.

## 1. The partition limit

Updates only, 600 a second, uniform over 10,000 items. netem adds 7ms on Redis, so a DEL
takes about 7.2ms. Staleness is the bucket bound of the invalidator's lag histogram.

| Members (pods x per pod) | DELs/s | Per member | Backlog growth | Worst partition (committed lag) | p99 staleness |
|---|---|---|---|---|---|
| 1 (1x1) | 139 | 139 | +464/s | +90/s | <= 60s |
| 2 (2x1) | 279 | 140, 139 | +325/s | +64/s | <= 60s |
| 3 (3x1) | 418 | 140, 139, 139 | +185/s | +42/s | <= 30s |
| 4 (4x1) | 479 | 139, 139, 102, 98 | +124/s | +40/s | <= 30s |
| 6 (6x1) | 605 | 97-105 each | -1/s | 0 | <= 0.5s |
| 7 (7x1) | 573 | 94-97 each, one at 0 | 0 | 0 | <= 0.25s |
| 3 (1x3) | 416 | 416 in one pod | +187/s | +41/s | <= 30s |

- One member does 1 / 7.2ms = 139 DELs a second, whatever it owns.
- 3 and 4 members sustain the same rate on the worst partition. With 4, the two members that
  own one partition keep up and the two that own two fall behind exactly as with 3. Work moves
  in whole partitions.
- 6 members keep up. A 7th member joins, owns nothing and does 0 DELs.
- 1 pod with 3 members and 3 pods with 1 member each give the same numbers (416 and 418 a
  second).
- Members are balanced, pods are not. With 3 pods of 3 members, one pod owned 3 partitions
  and another 1.
- The worst partition's committed lag grows about 40 a second where the DEL arithmetic gives
  30.5 (200 events a second against 139 a second per member, over 2 partitions). Batches grow
  with the backlog, so the committed offset falls further behind the DELs over time.

## 2. Backlog, drain, and a rebalance during a backlog

After 60s with 1 member the backlog was about 27,800 events (464 a second for 60s), and the
committed lag 36,332, because it also counts the batch in progress. With the delay removed,
every layout's backlog drained in 2-7s.

Then a second pod joined while the one member held a backlog:

| Delay | Every partition stalled | Second pod owned partitions after | Duplicates |
|---|---|---|---|
| 7ms | 40.9s | 91s | 2 |
| 12ms | 68.9s | 87s | 2 |

The 41s stall at 7ms is one fetch's worth of records (about 5,700 × 7.2ms). The second pod
waited about twice that because the cooperative rebalance has two rounds and each waits for a
batch. The first round can't start until the member finishes its batch. Then the member gives
up its partitions and polls a new batch, and the second round waits for that one too. At 12ms
the batch (69s) ran past the 60s rebalance timeout, yet the member was not removed from the
group (2 duplicates, the same as at 7ms). Why not is still open: franz-go may count the timeout
from its own join, not from the batch start.

## 3. The autoscalers

A ramp through the ingress with the default mix, 3 minutes a step.

| Rate | Reader CPU | Reader pods | Writer CPU | Writer pods | Read HIT p99 | Update p99 | Throttled |
|---|---|---|---|---|---|---|---|
| 500 | 0.16 | 3 | 0.12 | 2 | 1.8ms | 153ms | 0% |
| 1,000 | 0.31 | 3 | 0.23 | 2 to 3 (at 109s) | 1.9ms | 98ms | 0% |
| 2,000 | 0.62 | 3 to 5 (at 81s) | 0.45 | 3 to 4 (at 81s) | 2.0ms | 127ms | 0% |
| 4,000 | 1.21 | 5 to 8 (at 79s) | 0.84 | 4 to 6 (at 59s) | 6.4ms | 319ms | 0% |

- CPU per request matched the Compose runs: 0.38ms per read, about 1ms per write.
- Both autoscalers scale on CPU relative to a small request (200m for the reader, 150m for the
  writer), so they scale long before the pods are busy. At 4,000 req/s the 8 readers used 1.21
  cores against 8 cores of limits.
- Writes got slower as writers were added: update p99 98ms at 1,000 req/s, 319ms at 4,000 with
  6 writers. All writers wait on the same MySQL commit flush
  ([load-capacity.md](load-capacity.md#2-flush-control)).
- The first scale-up came 59-109s into a step, and the reader reached 8 of 10 pods by the end
  of the 4,000 step.
- No throttling, even though `GOMAXPROCS` is 2 in a 1-CPU pod: no pod got near its limit.

A second run sent 4,000 req/s from a load generator pod straight to the reader and writer
Services, without the ingress. The reader autoscaler went from 3 to 8 pods. Reads per pod:

| Pod | Reads | Share |
|---|---|---|
| 3 original pods | 328,335 / 118,825 / 107,553 | 55.5% / 20.1% / 18.2% |
| 5 pods the autoscaler added | 315-16,731 each | 6.2% together |

kube-proxy picks a pod per connection, and the generator opened its connections in the first
seconds, so the added pods got almost nothing and even the original three were uneven.

## 4. Rolling restart

800 req/s through the ingress, default mix, `kubectl rollout restart` of the reader, then the
writer. Autoscalers removed for the run (3 readers, 2 writers).

| | without preStop | with preStop (5s) |
|---|---|---|
| Failed (client gave up at 5s; nginx logs 499) | reads 738, creates 161, updates 171 | 0 |
| Load generator errors (measured window) | read 833, update 171, create 162 | 0 |
| Retried by nginx on another pod | reads 668, POST 118, PUT 119 | 0 |
| Requests over 1s | 1,311 | 5 |
| Slowest | 6.9s | 1.2s |

What nginx did without preStop, from its access log:

- `[504, -]` and `[504, 200]`: it waited its full 5s `proxy-connect-timeout` for a pod that had
  already stopped (packets to its IP were dropped, not refused), then retried. The load
  generator's timeout is also 5s, so most of these became client errors (499).
- `[502, 200]`: connection refused, retried at once, no visible cost.
- POSTs were retried too (`[502, 201]` 32 times). nginx retries a POST only when none of it
  was sent, and a refused connection sends nothing.

With the 5s sleep, nginx has dropped the pod from its list before the pod gets SIGTERM, so no
request reaches a stopped pod.

## 5. Rebalances

1 member per pod, 3 pods, 300 updates a second, no netem, lag sampled every 0.3s.

| Event | cooperative-sticky | range | Duplicates |
|---|---|---|---|
| scale 3 to 6 | pauses <= 0.5s | none seen (< 0.3s) | 0 |
| clean delete | <= 0.5s | <= 1.3s | 0 |
| SIGKILL | all 6 partitions: committed offsets stalled 28-32s | the same, 30-32s | 0 |

The results were the same with and without the invalidator's preStop.

Why one kill stalls everyone (a second run with DELs per pod every ~1.6s and the invalidator
logs):

- The killed pod's container restarts in place and its new member joins, which starts a
  rebalance. The group coordinator waits for every member it knows to rejoin, including the
  dead one, until the 30s session timeout removes it. That wait covers the whole group under
  either balancer.
- The killed member's partitions get 0 DELs for 31s.
- The other members keep their partitions, but their commits get no answer. Each commit gives
  up after 5s (`offset commit failed ... context deadline exceeded`, 10 times), and only then
  does the member poll again. So they delete in one batch every 5s (bursts of about 300) for
  those 30s, instead of continuously.
- Static group membership (KIP-345) is the known fix: a restarted member with the same
  `group.instance.id` gets its partitions back without a rebalance.

## 6. A hot partition

One item, updates only, no netem:

| Rate | Update p50 | p99 | Errors |
|---|---|---|---|
| 50-150/s | 5.3ms | 9-11ms | 0 |
| 200/s | 5.3ms | 57ms | 0 |
| 300/s | 1.46s | 4.8s | 915 |

One row takes between 200 and 300 updates a second here: the row lock is held through each
commit's flush, about 4-5ms.

One hot partition: netem 20ms (a member does about 46 DELs a second), 120 updates a second
spread over 10,000 items plus 100 a second on one item. The hot partition gets about 85-108
events a second, the others about 18.

| Members | Hot partition growth | Other partitions | Hot member's DELs |
|---|---|---|---|
| 1 | +92/s (all +155/s) | +15/s each | 47/s |
| 2 | +56/s | its member's two: +12/s; the other member's: ~+3/s | 46/s |
| 3 | +66/s | keep up, except the hot member's second partition +12/s | 47/s |
| 6 | +61/s | keep up | 46/s |
| 7 | +63/s | keep up; 7th member 0 DELs | 46/s |

The hot partition never keeps up. From 6 members on, its member owns only that partition and
still does 46 a second against about 105 arriving. A member doesn't split its time evenly
between its partitions: a fetch returns whatever data is there, so the hot partition gets most
of each batch.

## Open questions

- Why the member in section 2 wasn't removed when its batch outlasted the 60s rebalance
  timeout.
- ingress-nginx's own CPU at 4,000 req/s wasn't recorded.
