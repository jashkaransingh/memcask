#pragma once

// =============================================================================
// STUB -- DESIGN NOTES ONLY. Nothing here is implemented yet.
// =============================================================================
//
// Lock-striped sharding
// ---------------------
//
// The problem
//
//   The obvious way to make a hash map thread-safe is to put one mutex in
//   front of it. That works, and it is also the end of your scalability: every
//   GET and every SET in the process serializes on a single lock. Adding
//   worker threads past the first one buys almost nothing, because they spend
//   their time queued on that mutex rather than doing work. Worse, the cache
//   line holding the lock ping-pongs between cores on every acquire, so
//   throughput can actually *degrade* as thread count climbs.
//
// The approach
//
//   Split the keyspace into N independent shards, each with its own hash map
//   and its own mutex:
//
//       shard_index = hash(key) % N
//
//   Two threads touching keys that land in different shards never contend --
//   they take different locks and proceed in parallel. Contention only occurs
//   when two threads hit the same shard at the same time, which for a
//   well-distributed hash is roughly a 1/N event. This is the classic
//   "lock striping" trade: we spend a little memory and a little indirection
//   to convert one hot global lock into N cool local ones.
//
// Design decisions to make when this is implemented
//
//   * Shard count. Rule of thumb is a small multiple of the hardware thread
//     count (e.g. 4x) -- enough stripes that collisions are rare, few enough
//     that per-shard overhead and memory stay bounded. Fixed at startup, and a
//     power of two so the modulo becomes a mask.
//
//   * Hash function. Needs good avalanche so that adversarial or merely
//     unlucky key patterns don't pile into one shard. Something like xxHash or
//     wyhash rather than std::hash, whose behaviour is implementation-defined
//     and weak on some standard libraries.
//
//   * False sharing. Each shard's mutex and map header must sit on its own
//     cache line (alignas(64)), otherwise the stripes share cache lines and we
//     reintroduce the exact coherence traffic sharding was meant to eliminate.
//
//   * Lock type. Start with std::mutex. A shared_mutex is worth measuring for
//     read-heavy workloads, but reader-writer locks carry more overhead per
//     acquire, so it should be a benchmark decision, not an assumption.
//
//   * Eviction is per-shard. Each shard owns its own LRU list, so eviction
//     runs under the shard lock already held and never needs a global view.
//     See lru_cache.h.
//
// Sketch of the eventual interface
//
//   class ShardedMap {
//    public:
//     explicit ShardedMap(size_t shard_count);
//     bool Get(std::string_view key, std::string* out);
//     void Set(std::string_view key, std::string_view value);
//     bool Erase(std::string_view key);
//    private:
//     struct alignas(64) Shard { ... };
//     std::vector<Shard> shards_;
//   };

namespace memcask {

// Intentionally empty. See the design notes above.

}  // namespace memcask
