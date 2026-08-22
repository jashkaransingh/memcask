#pragma once

// Lock-striped sharded hash map.
//
// The problem
//
//   The obvious way to make a hash map thread-safe is to put one mutex in
//   front of it. That works, and it is also the end of your scalability:
//   every GET and every SET in the process serializes on a single lock.
//   Adding worker threads past the first one buys almost nothing, because
//   they spend their time queued on that mutex rather than doing work. Worse,
//   the cache line holding the lock ping-pongs between cores on every
//   acquire, so throughput can degrade as thread count climbs.
//
// The approach
//
//   Split the keyspace into N independent shards, each with its own table and
//   its own mutex, selected by the hash of the key. Two threads touching keys
//   in different shards never contend; contention is roughly a 1/N event for
//   a well-distributed hash.
//
// Implementation notes
//
//   * Shard count is a power of two, fixed at startup, so selection is a
//     shift rather than a division. The default is four times the hardware
//     thread count: enough stripes that collisions are rare, few enough that
//     per-shard overhead stays bounded.
//
//   * The shard index comes from the *high* bits of the hash while the inner
//     table indexes on the low bits. Deriving both from the same bits would
//     mean every key in a shard shares a bucket prefix, concentrating them in
//     a fraction of that shard's buckets.
//
//   * Each Shard is alignas(64) so that a shard's mutex and table header sit
//     on their own cache line. Without that the stripes share cache lines and
//     reintroduce exactly the coherence traffic sharding exists to remove.
//
//   * Values are copied out under the shard lock. Returning a pointer would
//     be a use-after-free the moment another thread overwrote or evicted the
//     entry.
//
//   * Lock type is std::mutex. A shared_mutex is worth measuring for
//     read-heavy workloads, but reader-writer locks cost more per acquire and
//     LRU eviction makes even GET a writer, so it is a benchmark decision
//     rather than an assumption.

#include <cstddef>
#include <cstdint>
#include <mutex>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

#include "hash.h"
#include "hash_table.h"

namespace memcask {

class ShardedMap {
 public:
  // `shard_count` is rounded up to a power of two. Zero selects the default,
  // four stripes per hardware thread.
  explicit ShardedMap(size_t shard_count = 0) {
    if (shard_count == 0) {
      unsigned hw = std::thread::hardware_concurrency();
      shard_count = (hw > 0 ? hw : 4) * 4;
    }
    size_t n = 1;
    shard_bits_ = 0;
    while (n < shard_count) {
      n <<= 1;
      ++shard_bits_;
    }
    shards_ = std::vector<Shard>(n);
  }

  ShardedMap(const ShardedMap&) = delete;
  ShardedMap& operator=(const ShardedMap&) = delete;

  bool Get(std::string_view key, std::string* out) {
    uint64_t h = HashKey(key);
    Shard& s = shards_[IndexFromHash(h)];
    std::lock_guard<std::mutex> lock(s.mu);
    HashTable::Entry* e = s.table.Find(key, h);
    if (e == nullptr) return false;
    out->assign(e->value);
    return true;
  }

  void Set(std::string_view key, std::string_view value) {
    uint64_t h = HashKey(key);
    Shard& s = shards_[IndexFromHash(h)];
    std::lock_guard<std::mutex> lock(s.mu);
    bool inserted = false;
    HashTable::Entry* e = s.table.FindOrInsert(key, h, &inserted);
    e->value.assign(value.data(), value.size());
  }

  bool Erase(std::string_view key) {
    uint64_t h = HashKey(key);
    Shard& s = shards_[IndexFromHash(h)];
    std::lock_guard<std::mutex> lock(s.mu);
    return s.table.Erase(key, h);
  }

  // Sums the shards one lock at a time, so the result is a running total
  // rather than a snapshot of a single instant. That is the right trade for a
  // statistic: a global lock here would serialize every operation.
  size_t Size() const {
    size_t total = 0;
    for (const Shard& s : shards_) {
      std::lock_guard<std::mutex> lock(s.mu);
      total += s.table.size();
    }
    return total;
  }

  void Clear() {
    for (Shard& s : shards_) {
      std::lock_guard<std::mutex> lock(s.mu);
      s.table.Clear();
    }
  }

  size_t ShardCount() const { return shards_.size(); }

  // Which shard a key lands in. Exposed so tests can check the distribution
  // of a keyspace directly rather than inferring it.
  size_t ShardIndex(std::string_view key) const {
    return IndexFromHash(HashKey(key));
  }

  size_t ShardSize(size_t i) const {
    const Shard& s = shards_[i];
    std::lock_guard<std::mutex> lock(s.mu);
    return s.table.size();
  }

  size_t ShardLongestChain(size_t i) const {
    const Shard& s = shards_[i];
    std::lock_guard<std::mutex> lock(s.mu);
    return s.table.LongestChain();
  }

 private:
  struct alignas(64) Shard {
    mutable std::mutex mu;
    HashTable table;
  };

  size_t IndexFromHash(uint64_t h) const {
    // Shifting by 64 is undefined, so a single-shard map short-circuits.
    if (shard_bits_ == 0) return 0;
    return static_cast<size_t>(h >> (64 - shard_bits_));
  }

  std::vector<Shard> shards_;
  unsigned shard_bits_ = 0;
};

}  // namespace memcask
