# MemCask

A multithreaded in-memory key-value store in C++17 — an epoll-driven TCP server
with lock-striped sharding, per-shard LRU eviction, and asynchronous
replication.

MemCask is a systems-programming project built to work through the concurrency
and I/O problems that sit underneath a real cache server: how to multiplex
thousands of connections on a handful of threads, how to keep a shared hash map
from collapsing into a single contended mutex, how to bound memory without
tanking hit rate, and what you give up when replication goes asynchronous.

---

## Current status

**Early scaffold.** Be clear on what this repo is right now:

| Component | Status |
| --- | --- |
| TCP echo server (bind / listen / accept / echo) | ✅ **Working** |
| epoll event loop | ⬜ Planned — design notes only |
| Lock-striped sharded map | ⬜ Stub — see `include/shard.h` |
| Per-shard LRU eviction | ⬜ Stub — see `include/lru_cache.h` |
| Async op-log replication | ⬜ Stub — see `include/replication.h` |
| Wire protocol / GET / SET | ⬜ Not started |
| Benchmarks | ⬜ Not started |

The only code that compiles into a running binary is `src/main.cpp`: a
single-threaded, blocking TCP echo server that handles one connection at a
time. It is the "hello world" of the eventual server — it establishes the
socket lifecycle everything else will be built on, and nothing more.

The three headers under `include/` contain **no implementation**. They are
design documents in comment form, explaining what each subsystem will do and
which trade-offs the implementation will have to make. They are worth reading
if you want to know where this is going; they are not worth `#include`-ing yet.

---

## Build and run

Requires a C++17 compiler and CMake 3.16+.

```bash
cmake -S . -B build
cmake --build build
./build/memcask          # listens on 127.0.0.1:7379
```

Or compile it directly, without CMake:

```bash
c++ -std=c++17 -Wall -Wextra -Iinclude -o memcask src/main.cpp
./memcask
```

Then, from another terminal:

```bash
nc 127.0.0.1 7379
hello
hello                    # echoed back
```

Pass a port as the first argument to override the default: `./memcask 9000`.

---

## Architecture (intended)

The target design is four layers, each addressing a distinct bottleneck.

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

**1. epoll event loop.** A thread-per-connection model stops scaling once
connections outnumber cores — the memory cost of the stacks and the context
switching dominate. Instead, a small pool of threads each runs an epoll loop
over non-blocking sockets, so thousands of mostly-idle connections cost
almost nothing. Edge-triggered mode is the intent, which means every read must
drain until `EAGAIN`, and partial writes have to be buffered per-connection.

**2. Lock-striped sharding.** One mutex over one hash map serializes every
operation in the process, and adding threads makes it worse rather than better
as the lock's cache line bounces between cores. The keyspace is instead split
into N shards, each with its own map and mutex, selected by `hash(key) % N`.
Threads working on different shards never contend. Details and open questions:
[`include/shard.h`](include/shard.h).

**3. Per-shard LRU eviction.** Memory has to be bounded, and LRU is the sane
default for cache workloads. Critically, each shard keeps its *own* LRU list
and its own slice of the memory budget — a single global LRU list would put a
global write lock on the read path and undo all of the sharding above. Details:
[`include/lru_cache.h`](include/lru_cache.h).

**4. Asynchronous op-log replication.** Mutations are appended to an ordered
op-log; replicas stream from their last acknowledged sequence number and apply
entries in order. The primary does not wait for acknowledgements, which keeps a
network round-trip off the write path at the cost of replica lag and a window
of write loss if the primary dies. Details:
[`include/replication.h`](include/replication.h).

---

## Roadmap

- [x] **TCP skeleton** — blocking accept/echo loop, socket lifecycle.
- [ ] **Wire protocol** — length-prefixed or RESP-style framing for
      `GET` / `SET` / `DEL`, with a parser that tolerates messages split
      across reads.
- [ ] **epoll event loop** — non-blocking sockets, edge-triggered readiness,
      per-connection read/write buffers, multiple loop threads accepting with
      `SO_REUSEPORT`.
- [ ] **Lock-striped sharding** — power-of-two shard count, cache-line-aligned
      stripes, a hash with real avalanche.
- [ ] **Per-shard LRU eviction** — byte-based budgets, intrusive list nodes,
      O(1) touch and evict.
- [ ] **Async replication** — op-log, replica sessions, batching, acks, and a
      full-resync path for followers that fall too far behind.
- [ ] **Benchmarking** — throughput and p99 latency against connection count
      and thread count; measure whether the sharding actually delivers, and
      find where it stops.

Stretch: TTL/expiry, pipelining, `shared_mutex` and CLOCK variants measured
against plain LRU, an AOF or snapshot persistence path.

---

## A note on portability

`epoll` is Linux-specific. The current echo server uses only portable POSIX
sockets and builds and runs fine on macOS and Linux alike, but the event loop
work will target Linux — with kqueue as a possible parallel backend for
development on macOS, since the two APIs differ enough that a shared
abstraction is its own small design problem.

---

## License

MIT — see [LICENSE](LICENSE).
