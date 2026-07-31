#pragma once

// =============================================================================
// STUB -- DESIGN NOTES ONLY. Nothing here is implemented yet.
// =============================================================================
//
// Per-shard LRU eviction
// ----------------------
//
// The problem
//
//   An in-memory store with no eviction policy is a memory leak with a network
//   interface. Once the working set exceeds the configured budget, something
//   has to go, and the choice of *what* goes determines the hit rate.
//
// Why LRU, and why per-shard
//
//   LRU (least recently used) is the sane default for cache workloads: recency
//   is a decent predictor of reuse, and the bookkeeping is O(1) per operation.
//
//   The important design point is that eviction is *per-shard*, not global. A
//   single global LRU list would defeat the entire purpose of the sharding in
//   shard.h -- every GET is an access, every access reorders the list, and so
//   every read would take a global write lock. That is strictly worse than the
//   one-big-mutex design we sharded to escape.
//
//   Instead each shard owns its own LRU list and its own memory budget of
//   roughly (total_budget / shard_count). The list is only ever touched by a
//   thread that already holds that shard's lock, so eviction adds no new
//   synchronization at all. It rides along on a lock we were taking anyway.
//
//   The trade: eviction decisions are locally optimal, not globally optimal. A
//   key that is globally the coldest may survive because its shard happens to
//   be under budget, while a slightly warmer key elsewhere gets evicted. With
//   a decent hash and a reasonable number of keys per shard, this approximation
//   costs very little hit rate -- and it is the standard trade (memcached and
//   friends do the same thing).
//
// Mechanics
//
//   The usual intrusive structure: a doubly-linked list ordered most-recently-
//   used to least, plus the hash map entry pointing directly at its own list
//   node.
//
//     GET hit  -> unlink node, push to front            O(1)
//     SET new  -> insert at front, evict from tail       O(1)
//                 while over budget
//     SET hit  -> update value, move node to front       O(1)
//
//   Storing the list node inside the map's value avoids a second lookup to
//   find the node to splice.
//
// Design decisions to make when this is implemented
//
//   * Budget accounting. Bytes, not entry count -- a store holding 10 KB
//     values behaves nothing like one holding 10 B values. Charge each entry
//     key size + value size + a fixed per-entry overhead estimate.
//
//   * Pointer stability. Evicting while another thread holds a reference to a
//     value is a use-after-free. Either copy values out under the lock, or
//     hand back shared_ptr and let the last reader free it.
//
//   * The reordering write on read. Even a pure GET mutates the LRU list,
//     which is why a shared_mutex on a shard is less of a win than it looks.
//     Worth measuring against CLOCK or a sampled-LRU approximation, both of
//     which let reads stay genuinely read-only.
//
//   * TTL interaction. If per-key expiry is added later, expired entries
//     should be reclaimed lazily on access and opportunistically from the LRU
//     tail, rather than with a background sweeper thread that would need to
//     take every shard lock in turn.
//
// Sketch of the eventual interface
//
//   class LruCache {  // one instance per shard, guarded by that shard's lock
//    public:
//     explicit LruCache(size_t byte_budget);
//     bool Get(std::string_view key, std::string* out);   // touches recency
//     void Put(std::string_view key, std::string_view value);
//     size_t BytesUsed() const;
//    private:
//     void EvictUntilUnderBudget();
//   };

namespace memcask {

// Intentionally empty. See the design notes above.

}  // namespace memcask
