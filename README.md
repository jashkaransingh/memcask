# MemCask

![CI](https://github.com/jashkaransingh/memcask/actions/workflows/ci.yml/badge.svg)

A multithreaded in-memory key-value store in C++17: a non-blocking,
edge-triggered event loop over a fixed thread pool, speaking a RESP2 subset,
on top of a lock-striped sharded map with per-shard LRU eviction and
asynchronous op-log replication.

MemCask is a systems-programming project built around the concurrency and I/O
problems that sit underneath a real cache server: how to multiplex thousands of
connections on a handful of threads, how to keep a shared hash map from
collapsing into a single contended mutex, how to bound memory without tanking
hit rate, and what you give up when replication goes asynchronous.

On a 6-vCPU Linux VM that is also running the load generator, it sustains
572,096 ops/sec at 256 concurrent connections and 464,272 ops/sec at 10,000,
with no errors and no dropped connections. Lock striping is worth 3.97x once
the workload is dense enough to contend for the lock. All of that is measured
rather than asserted: see [Measured performance](#measured-performance).

---

## Current status

| Component | Status |
| --- | --- |
| Edge-triggered event loop (epoll on Linux, kqueue on macOS/BSD) | Working |
| Fixed thread pool, one event loop per thread | Working |
| RESP2 wire protocol: `GET` `SET` `DEL` `EXISTS` `PING` `DBSIZE` `INFO` `REPLINFO` `SYNC` `QUIT` | Working |
| Per-connection read/write buffering and write backpressure | Working |
| Lock-striped sharded map with per-shard mutex | Working |
| Per-shard LRU eviction with a byte budget | Working |
| Async op-log replication with full resync and live tail | Working |
| Load-test harness and measured results | Working |

Every number in this README comes from a committed transcript under
[`results/`](results/), produced by a script in [`scripts/`](scripts/).

---

## Build and run

Requires a C++17 compiler. Linux and macOS are both supported.

```bash
make -j            # builds build/bin/memcask
./build/bin/memcask
```

CMake 3.16+ builds the same sources, including the load generator and the
tests as CTest cases:

```bash
cmake -S . -B build-cmake && cmake --build build-cmake -j && ctest --test-dir build-cmake
```

Options:

```
--port N      TCP port to listen on (default 7379, 0 lets the kernel pick)
--threads N   event loop threads (default: hardware concurrency)
--backlog N   listen backlog (default 1024)
--shards N    storage stripes, rounded up to a power of two
              (default: 4 per hardware thread)
--memory SIZE total store budget, split evenly across shards; accepts
              k/m/g suffixes, 0 disables eviction (default 256m)
--repl-log N  op-log ring capacity per shard, in entries; 0 refuses SYNC
              entirely (default 8192)
--replicaof N follow the primary listening on 127.0.0.1:N
```

Running a replica is two processes:

```bash
./build/bin/memcask --port 7379                      # primary
./build/bin/memcask --port 7380 --replicaof 7379     # replica
```

The replica issues `SYNC`, receives a full snapshot, then applies the live
tail. `REPLINFO` on the primary reports connected replicas and how much has
been shipped; `INFO` on either side reports `role:primary` or `role:replica`.

`INFO` reports the live state of all of this. This is a real reply, captured
by [`scripts/info-sample.sh`](scripts/info-sample.sh) into
[`results/info-sample.txt`](results/info-sample.txt) after 6,000 `SET`s of a
64 byte value followed by 4,000 `GET`s against a 1 MiB budget:

```
poller:kqueue
threads:4
shards:32
keys:5915
bytes_used:998638
bytes_budget:1048576
evictions:85
keyspace_hits:3915
keyspace_misses:85
```

The server speaks a subset of RESP2, so `redis-cli` works against it, and so
does plain netcat using inline commands:

```
$ nc 127.0.0.1 7379
SET greeting hello
+OK
GET greeting
$5
hello
DBSIZE
:1
```

---

## Architecture

Four layers, each addressing a distinct bottleneck. Layer 1 is built; layers
2 through 4 are design notes in the headers linked below.

```
                    clients
                       │
             ┌─────────▼──────────┐
             │  epoll event loop  │   N threads, non-blocking sockets
             └─────────┬──────────┘
                       │  hash(key) % shard_count
        ┌──────────┬───┴──────┬──────────┐
        ▼          ▼          ▼          ▼
    ┌───────┐  ┌───────┐  ┌───────┐  ┌───────┐
    │shard 0│  │shard 1│  │shard 2│  │shard N│   independent mutex,
    │ map   │  │ map   │  │ map   │  │ map   │   map, and LRU list
    │ + LRU │  │ + LRU │  │ + LRU │  │ + LRU │
    └───┬───┘  └───┬───┘  └───┬───┘  └───┬───┘
        └──────────┴────┬─────┴──────────┘
                        ▼
                 ┌─────────────┐
                 │   op-log    │  ──async──▶  replicas
                 └─────────────┘
```

### 1. Event loop and thread pool

A thread-per-connection model stops scaling once connections outnumber cores,
because stack memory and context switching start to dominate. Instead a fixed
pool of threads each run their own readiness loop over non-blocking sockets, so
thousands of mostly-idle connections cost almost nothing.

Two real backends sit behind one `Poller` interface
([`include/poller.h`](include/poller.h)): `epoll` with `EPOLLET` on Linux, and
`kqueue` with `EV_CLEAR` on macOS and the BSDs. Both are edge-triggered, which
sets the rules everything above them follows:

* Every read drains the socket until `EAGAIN`. A single `recv()` per readiness
  event would leave bytes stranded until the next edge, which may never come.
* Writes are buffered per connection. A large reply is rarely accepted whole,
  so the tail is kept and retried when the socket reports writable.
* Commands are executed as bytes arrive rather than after the drain completes,
  so a client that pipelines aggressively cannot inflate the read buffer
  without bound.
* Once a connection's pending replies pass a high-water mark, reads for that
  connection are paused until the client drains below a low-water mark. On
  resume the loop reads directly instead of waiting for an edge that already
  fired.

A dedicated acceptor thread accepts (also to `EAGAIN`) and hands each new
descriptor to a loop round-robin, waking that loop through an `eventfd` on
Linux or a self-pipe elsewhere. Connections never migrate between loops after
handoff, so all per-connection state stays single-threaded and needs no locking
at all. Connection teardown is deferred to the end of an event batch, since one
batch can carry two events for the same descriptor and freeing mid-batch would
leave a dangling pointer behind.

### 2. Lock-striped sharding

One mutex over one hash map serializes every operation in the process, and
adding threads makes it worse rather than better as the lock's cache line
bounces between cores. The keyspace is instead split into N shards
([`include/shard.h`](include/shard.h)), each with its own table and its own
mutex. Two threads touching keys in different shards never contend, so
contention is roughly a 1/N event for a well-distributed hash.

* Shard count is a power of two fixed at startup, so selection is a shift
  rather than a division. The default is four stripes per hardware thread.
* Each `Shard` is `alignas(64)`. Without that the stripes share cache lines
  and reintroduce exactly the coherence traffic sharding exists to remove.
* The shard index comes from the **high** bits of the hash while the inner
  table indexes on the **low** bits. Taking both from the same bits would
  leave every key in a shard sharing a bucket prefix, concentrating them in a
  fraction of that shard's buckets.
* [`include/hash.h`](include/hash.h) is a wyhash-style hash whose mixing step
  folds a 64x64 to 128-bit multiply. `std::hash` for strings is
  implementation-defined and weak on some standard libraries, which matters
  here because a hash that clumps turns an ordinary key pattern into a hot
  shard and undoes the striping.
* [`include/hash_table.h`](include/hash_table.h) is a chained table rather
  than `std::unordered_map`, for two reasons: lookups take a `string_view` and
  never allocate, where `unordered_map` before C++20 forces a `std::string`
  temporary on the read path; and entries are stable heap nodes, which is what
  will let the LRU list thread itself through them without a second lookup.
* Values are copied out under the shard lock. Returning a pointer would be a
  use-after-free the moment another thread overwrote or evicted the entry.

### 3. Per-shard LRU eviction

An in-memory store with no eviction policy is a memory leak with a network
interface. Memory has to be bounded, and LRU is the sane default for cache
workloads: recency predicts reuse reasonably well and the bookkeeping is O(1).

The design point that matters is that eviction is **per-shard**
([`include/lru_cache.h`](include/lru_cache.h)). A single global LRU list would
defeat the sharding entirely: every GET is an access, every access reorders the
list, so every read would take a global write lock. That is strictly worse than
the one-big-mutex design the sharding exists to escape. Instead each shard owns
its own list and its own slice of the budget, and the list is only ever touched
by a thread already holding that shard's mutex. Eviction adds no
synchronization at all; it rides along on a lock that was being taken anyway.

The trade is that eviction decisions are locally optimal rather than globally
optimal: a key that is globally coldest may survive because its shard happens
to be under budget, while a slightly warmer key elsewhere is evicted.

* Recency links live **inside** the table entry. The map lookup already
  produced the node the list has to splice, so a touch or an eviction never
  needs a second lookup.
* The budget is in bytes, not entries, because a store holding 10 KB values
  behaves nothing like one holding 10 B values. Each entry is charged its key
  and value bytes plus a fixed structural cost, deliberately a slightly
  pessimistic one, since the failure mode of underestimating is an unbounded
  process.
* A value too large to fit in an empty shard is refused rather than stored:
  accepting it would mean evicting the whole shard and then evicting the entry
  itself. `SET` answers with an error and the cache is left untouched.
* Reads take the shard's exclusive lock, because a read is a writer to the
  recency list. That is also why `std::shared_mutex` is less attractive here
  than it looks, and why CLOCK or sampled-LRU, which let reads stay genuinely
  read-only, are worth measuring later.

### 4. Asynchronous op-log replication

Every mutation is appended to its shard's op-log as it is applied
([`include/oplog.h`](include/oplog.h)). A replica streams entries in order and
applies them. Because every operation is a blind overwrite or a delete,
replaying the same prefix twice is harmless, which is what makes
reconnect-and-resume simple, and steady-state bandwidth is proportional to the
write rate rather than to the dataset size.
([`include/replication.h`](include/replication.h) carries the full design.)

**Per-shard logs, not one global log.** Shards take no lock in common, so
there is no natural order across them. Serializing every mutation through one
log behind a shared atomic counter would buy a total order at the price of the
exact hot spot the sharding exists to remove. Each shard therefore logs
independently, appending under the lock it already holds. That is enough:
a key belongs to one shard for its whole life, so per-shard ordering is
per-key ordering, and a key-value store has no invariant spanning two keys.

**The event loop never touches replication.** When a connection issues `SYNC`,
its descriptor is removed from that loop's poller and handed to a dedicated
session thread. No amount of replica slowness can stall the loop serving
ordinary clients. Nothing signals the session thread when a write lands
either; it polls the logs on a small time window, so the write path pays no
wakeup cost at all and replication lag is bounded below by that window.

**Full resync, then tail.** A replica starts from nothing, so it first needs a
snapshot. Each shard is copied under its own lock together with the sequence
its tail should resume from, both read in the same critical section so no
mutation can slip between them. Writers to one shard stall only while that
shard is copied, and there is no cross-shard instant to be consistent about.

**Evictions replicate as deletes.** A replica that never hears about an
eviction goes on serving a key the primary has already forgotten, and the two
diverge with neither side noticing.

**Bounded log, and what happens at the boundary.** The log is a fixed ring.
A replica that falls so far behind that its cursor has been overwritten is
dropped with an error rather than being allowed to grow the primary's memory
without limit; it reconnects and resyncs from scratch. Recording is also
reference counted and off by default, so a primary with no followers pays
nothing for replication.

The cost of all this is the deliberate one. The primary returns success
without waiting for any replica, so replicas lag, reads from a replica are
eventually consistent, and a primary that dies with un-shipped entries loses
those writes. Synchronous replication would instead put a network round trip
on the critical path of every write, which would dominate the latency the
epoll and sharding work exists to achieve. For a cache that is a reasonable
bargain; for a system of record it would not be. Failover is out of scope:
automatic promotion needs consensus to avoid split-brain.

---

## Repository layout

```
include/poller.h        edge-triggered readiness: epoll and kqueue backends
include/net.h           sockets, non-blocking helpers, cross-thread wakeup
include/buffer.h        read/write buffer with independent cursors
include/protocol.h      RESP2 request parsing and reply encoding
include/commands.h      command dispatch, independent of any socket
include/server.h        event loops, connection state, acceptor, thread pool
include/hash.h          64-bit string hash with measured avalanche
include/hash_table.h    chained table, string_view lookups, stable nodes
include/lru_cache.h     per-shard LRU with a byte budget
include/shard.h         lock-striped map tying the three together
include/oplog.h         per-shard bounded operation log
include/replication.h   replica sessions, replica client, manager
bench/loadgen.cpp       event-driven closed-loop load generator
scripts/                test, benchmark and demo drivers
results/                committed output of every script above
```

---

## Tests

```bash
make check              # build and run everything
scripts/test.sh         # same, and write a transcript to results/
```

`tests/test_protocol.cpp` covers framing: RESP arrays, inline commands, binary
safe values containing CRLF and NUL, pipelined requests in one segment, and
every malformed header the parser has to reject without allocating. It also
asserts that *every* proper prefix of a valid request reports "incomplete" and
consumes nothing, which is what a request split across TCP segments looks like.

`tests/test_shard.cpp` covers the storage layer. Hash quality is measured, not
assumed: 200,000 keys over 64 shards produce a chi-square of 65.9 against 63
degrees of freedom, and single-bit input flips change a mean of 32.00 of 64
output bits with every individual output bit flipping between 49.7% and 50.3%
of the time. Correctness is checked by 200,000 random operations run
differentially against `std::unordered_map`, by forcing 32 entries into one
bucket to exercise chain unlinking at the head, middle and tail, and by growth
through repeated rehashes. Concurrency is checked three ways: eight threads on
disjoint keyspaces, eight threads hammering 64 shared keys with self-describing
values so that any spliced write would be detectable, and eight threads mixing
insert, erase and get on the same keys where a value must be either absent or
exactly the one its key determines.

`tests/test_lru.cpp` covers eviction. Ordering is checked directly against the
MRU-to-LRU key list after reads, overwrites and erases. Byte accounting is
checked against the exact charge for each entry. Across 200,000 random
operations against a 64 KiB budget, the budget is verified after every single
operation rather than only at the end: 0 operations exceeded it. The eviction
counter is checked to equal inserts minus residents exactly. Two workloads pin
down the policy's shape: a working set that fits is served at a 0.9500 hit rate
over 4,000 lookups with 0 evictions, which is exactly the one cold pass out of
twenty, while a cyclic scan over twice the cache size produces a 0.0000 hit
rate, the classic case where LRU evicts precisely the entry needed next. That
eviction is per-shard is tested by overwhelming one shard and confirming
another shard's entries, byte count and eviction count are all untouched.
Finally, eight threads run against a budget small enough to force constant
eviction, after which the doubly-linked list is walked forwards and backwards
and reconciled against the map on every shard.

`tests/test_replication.cpp` covers the op-log and the streaming. The ring is
tested directly: sequence numbers stay monotonic across a stop and restart of
recording, a reader asking for an overwritten sequence is told it has fallen
behind rather than silently handed the wrong entries, and a snapshot's resume
point is checked to be exactly one past what the snapshot already contains. At
the shard level, recording is verified to be off until a replica attaches and
to survive a second replica detaching, deleting an absent key is verified to
record nothing, and evictions are verified to be logged as deletes by
replaying a shard's log into an empty map and comparing.

End to end, a primary and an in-process replica are connected over a real
socket and compared key by key: 2,000 keys written before the replica connects
arrive via the snapshot and 2,000 written afterwards arrive via the tail;
deletes and overwrites propagate; a primary under memory pressure keeps 192 of
3,000 keys after 2,808 evictions and the replica converges on exactly those
192, which only happens if evictions replicate. Six threads running 4,000
mixed operations each converge on identical state. A replica deliberately
starved with a two-entry log is dropped for falling behind, reconnects, and
still converges. Finally, with the server pinned to a single event loop
thread, a 20,000-key snapshot streams while an ordinary client runs 200
commands, all 200 of which are served.

`tests/test_server.cpp` drives a real server over real sockets: commands split
one byte at a time, 500 pipelined commands in a single write, a 4 MB value
round-tripped through the partial-write path, 16 MB of replies queued against a
4 MB high-water mark to exercise backpressure, protocol errors closing the
connection, 64 concurrent clients on disjoint keyspaces checking for cross-talk,
and 300 rounds of connection churn. It also drives eviction end to end over a
socket: 4,000 keys written against a budget sized for far fewer leave 164
resident and 3,836 evicted, with the most recently written key still present
and the first one gone.

Committed transcripts under [`results/`](results/):

| Run | Transcript |
| --- | --- |
| Linux 6.8.0 aarch64, g++ 12.2.0, epoll | [`results/tests-linux-epoll.txt`](results/tests-linux-epoll.txt) |
| Linux, epoll, ThreadSanitizer | [`results/tests-linux-epoll-san-thread.txt`](results/tests-linux-epoll-san-thread.txt) |
| Linux, epoll, Address + UndefinedBehavior sanitizers | [`results/tests-linux-epoll-san-address+undefined.txt`](results/tests-linux-epoll-san-address+undefined.txt) |
| macOS 25.6.0 arm64, Apple clang 17.0.0, kqueue | [`results/tests-darwin-kqueue.txt`](results/tests-darwin-kqueue.txt) |

Two further transcripts come from running the real binary as two processes, a
primary and a `--replicaof` replica, via
[`scripts/replication-demo.sh`](scripts/replication-demo.sh):
[`results/replication-demo-linux.txt`](results/replication-demo-linux.txt) and
[`results/replication-demo-darwin.txt`](results/replication-demo-darwin.txt).

Sanitizer runs are Linux-only. Under Apple clang 17 on macOS 26.6 the
ThreadSanitizer runtime crashes during initialization and the
AddressSanitizer runtime deadlocks inside `AsanInitInternal` while
`libSystem` is still starting up, both before `main()` is reached. The same
sources run clean under both sanitizers on Linux.

Sanitizer builds are selected with `make SAN=thread` or
`make SAN=address,undefined`.

---

## Portability

`epoll` is Linux-only and `kqueue` is BSD-only, so `Poller` compiles exactly
one of the two. Everything above that interface is shared.

Development here happens on macOS, where the kqueue backend runs natively.
[`scripts/linux.sh`](scripts/linux.sh) mirrors the checkout into a Linux
container and runs a command there, which is how the epoll backend is built and
tested from a macOS working copy:

```bash
scripts/linux.sh 'make -j6 check'
```


---

## Measured performance

Every figure here comes from [`scripts/bench.sh`](scripts/bench.sh), which
starts a server, runs the load generator against it, and writes both a
readable report and a CSV of every run into [`results/`](results/):

| Platform | Report | CSV |
| --- | --- | --- |
| Linux, epoll | [`results/bench-linux-epoll.txt`](results/bench-linux-epoll.txt) | [`results/bench-linux-epoll.csv`](results/bench-linux-epoll.csv) |
| macOS, kqueue | [`results/bench-darwin-kqueue.txt`](results/bench-darwin-kqueue.txt) | [`results/bench-darwin-kqueue.csv`](results/bench-darwin-kqueue.csv) |

**What was measured, and on what.** Linux runs in a Debian bookworm container
on a Colima VM with 6 virtual CPUs; macOS runs natively on an Apple M1 Pro
with 8 logical cores. Both are the same physical laptop. The load generator
runs on that same machine, over loopback, and competes with the server for the
same cores, so half the cores go to each. These are single-box numbers, not
network benchmarks, and they are a floor rather than a ceiling: a real
deployment would not be sharing a CPU with its own clients.

Each run discards 3 seconds of warmup and then measures for 10 seconds. The
load is closed-loop: every connection keeps a fixed number of requests
outstanding and issues the next only when a reply arrives, so throughput is
what the server sustained at that concurrency and the latencies are service
times under that concurrency. Values are 64 bytes over a 100,000-key keyspace,
10% writes unless stated. Every run below completed with zero errors and zero
dropped connections.

### Throughput against connection count

Server: 3 threads, 12 shards on Linux; 4 threads, 16 shards on macOS. One
request outstanding per connection, so each operation costs a full round trip.

| Connections | Linux, epoll | p50 | p99 | macOS, kqueue | p50 | p99 |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 21,593 ops/s | 45 us | 71 us | 47,310 ops/s | 21 us | 37 us |
| 8 | 118,712 | 66 us | 131 us | 115,964 | 65 us | 130 us |
| 32 | 530,637 | 55 us | 132 us | 149,680 | 210 us | 315 us |
| 64 | 557,858 | 109 us | 194 us | 153,851 | 410 us | 581 us |
| 256 | **572,096** | 443 us | 612 us | 155,968 | 1.6 ms | 2.0 ms |
| 1,024 | 556,677 | 1.8 ms | 2.5 ms | **157,022** | 6.5 ms | 10.6 ms |
| 4,096 | 493,560 | 8.2 ms | 10.8 ms | 147,801 | 27.4 ms | 42.2 ms |
| 8,192 | 470,986 | 17.4 ms | 20.2 ms | 85,406 | 41.2 ms | 649.9 ms |
| 10,000 | 464,272 | 21.4 ms | 27.5 ms | 74,493 | 47.3 ms | 939.5 ms |

Linux peaks at 572,096 ops/sec around 256 connections and still sustains
464,272 ops/sec at 10,000 concurrent connections, a 19% decline across a
39-fold increase in concurrency. Throughput flattens once the CPUs are
saturated and latency then grows roughly linearly with concurrency, which is
what a closed-loop system at its throughput ceiling looks like.

macOS is a different story and worth stating plainly: throughput pins at
roughly 155,000 ops/sec and does not move for any number of connections,
server threads, or shards. That ceiling is not the store. The pipelining
results below reach 3.0 million ops/sec on the same machine, so what is capped
at ~155,000 is round trips per second on macOS loopback, not operations.

### The thread pool

256 connections, everything else fixed.

| Server threads | Linux, epoll | macOS, kqueue |
| ---: | ---: | ---: |
| 1 | 251,198 ops/s | 119,900 ops/s |
| 2 | 370,668 | 170,839 |
| 4 | 541,426 | 154,113 |
| 8 | 526,589 | 148,070 |

On Linux, going from one event loop to four is a 2.16x gain on a 6-vCPU box
that is also running the load generator; the eighth thread is past the point
where more loops help, since there are no spare cores left to run them.

### Does the lock striping actually do anything?

At one request per connection, barely:

| Shards | Linux ops/s | macOS ops/s |
| ---: | ---: | ---: |
| 1 | 473,141 | 154,316 |
| 32 | 576,096 | 155,094 |
| 128 | 578,378 | 153,914 |

That is 22% on Linux and nothing at all on macOS, which looks like a poor
return for the whole design. It is not, and the reason is visible in the
numbers above: at one outstanding request the cost of an operation is
dominated by the syscalls and wakeups around it, and the shard mutex is held
for a vanishing fraction of that. The lock is not the bottleneck because
nothing is contending hard enough to make it one.

Pipelining removes the per-operation syscall overhead and lets the store
itself become the bottleneck. Re-running the same sweep with 64 connections,
32 requests outstanding each, and 100% writes so every operation takes the
shard lock exclusively and appends under it:

| Shards | Linux ops/s | vs. 1 shard | macOS ops/s | vs. 1 shard |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 1,348,384 | 1.00x | 1,254,492 | 1.00x |
| 2 | 1,864,071 | 1.38x | 1,628,634 | 1.30x |
| 4 | 2,524,848 | 1.87x | 1,881,783 | 1.50x |
| 8 | 3,217,969 | 2.39x | 2,416,700 | 1.93x |
| 16 | 3,881,518 | 2.88x | 2,756,538 | 2.20x |
| 32 | 4,465,025 | 3.31x | 2,918,045 | 2.33x |
| 64 | 5,135,221 | 3.81x | 2,933,156 | 2.34x |
| 128 | **5,356,449** | **3.97x** | **2,940,037** | **2.34x** |

Nearly a 4x gain on Linux from striping alone, with p50 latency falling from
1,494 us to 380 us over the same range. That is the design paying off, and it
only becomes visible once the workload is dense enough to contend for the
lock. Returns flatten past 32 shards on macOS and past 64 on Linux, which is
about what four stripes per hardware thread predicts.

### Pipelining

64 connections, varying the number of requests outstanding per connection.

| Depth | Linux ops/s | Linux p50 | macOS ops/s | macOS p50 |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 567,736 | 108 us | 153,173 | 413 us |
| 4 | 1,649,729 | 156 us | 610,411 | 411 us |
| 16 | 3,040,115 | 328 us | 2,127,336 | 450 us |
| 64 | 3,765,446 | 1,066 us | 3,008,024 | 1,336 us |

6.6x on Linux and 19.6x on macOS, bought entirely by amortizing syscalls.
The macOS multiple is larger precisely because its per-round-trip cost was so
much higher to begin with.

### What replication costs the primary

256 connections, with and without one attached follower. Replication only
records writes, so a read-heavy mix says nothing about it; both mixes are
shown.

| Workload | No replica | One replica | Change |
| --- | ---: | ---: | ---: |
| Linux, 10% writes | 569,449 ops/s | 572,452 ops/s | +0.5% |
| Linux, 100% writes | 555,941 ops/s | 505,010 ops/s | **-9.2%** |
| macOS, 10% writes | 155,136 ops/s | 156,023 ops/s | +0.6% |
| macOS, 100% writes | 147,708 ops/s | 150,287 ops/s | +1.7% |

At 10% writes the cost is inside the run-to-run noise, which is what the
reference-counted design predicts: nothing is recorded until a replica
attaches, and only mutations are recorded once one has. At 100% writes on
Linux the primary gives up 9.2% of its throughput to build the op-log entries
and to the session thread reading them. The macOS numbers move by less than
2% in the other direction, which is noise against a ceiling set by syscall
rate rather than by the store.

### Running the harness

```bash
scripts/bench.sh                    # every sweep
scripts/bench.sh connections        # just one
DURATION=30 scripts/bench.sh all    # longer measurement windows

./build/bin/loadgen --port 7379 --connections 256 --threads 4 --depth 1 \
  --duration 10 --warmup 3
```

The load generator is itself event-driven, using the same edge-triggered
`Poller` as the server. A thread-per-connection client would stop being able
to saturate the server long before the server stopped scaling, and would then
be measuring itself.

---

## Roadmap

- [x] TCP skeleton: socket lifecycle.
- [x] Wire protocol: RESP2 subset with a parser that resumes across segment
      boundaries.
- [x] Event loop: edge-triggered epoll and kqueue backends, non-blocking
      sockets, per-connection buffering, backpressure, thread pool with
      round-robin handoff.
- [x] Lock-striped sharding: power-of-two shard count, cache-line-aligned
      stripes, a hash with real avalanche.
- [x] Per-shard LRU eviction: byte-based budgets, intrusive list nodes, O(1)
      touch and evict.
- [x] Async replication: op-log, replica sessions, batching, acks, and a
      full-resync path for followers that fall too far behind.
- [x] Benchmarking: sustained throughput against connection count, thread
      count, shard count, pipeline depth and replication, measured on the
      machine at hand.

Stretch: TTL/expiry, `SO_REUSEPORT` sharded accept as an alternative to the
acceptor thread, `shared_mutex` and CLOCK variants measured against plain LRU,
an AOF or snapshot persistence path.

The clearest remaining wins are visible in the measurements above. At one
request per connection the server spends most of its time in syscalls, so
`recvmmsg`-style batching or io_uring is where the next large gain is, not in
the data structures. And the benchmark is currently limited by sharing a
laptop with its own load generator; running the two on separate machines is
the honest next step for any larger claim.

---

## License

MIT, see [LICENSE](LICENSE).
