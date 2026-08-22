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
//   * Eviction is per-shard. Each shard owns an LruCache holding its slice of
//     the memory budget, so eviction runs under the shard lock already held
//     and never needs a global view. See lru_cache.h.
//
//   * Each shard also owns an operation log, appended under the same lock, so
//     replication inherits per-key ordering for free and adds no new
//     synchronization to the write path. See oplog.h.
//
//   * Lock type is std::mutex. A shared_mutex is worth measuring for
//     read-heavy workloads, but reader-writer locks cost more per acquire and
//     LRU eviction makes even GET a writer, so it is a benchmark decision
//     rather than an assumption.

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <mutex>
#include <utility>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

#include "hash.h"
#include "hash_table.h"
#include "lru_cache.h"
#include "oplog.h"

namespace memcask {

class ShardedMap {
 public:
  // Smallest budget a shard is given, regardless of how the total divides.
  // A shard below this could not hold enough entries to behave like a cache
  // at all, and the resulting store would reject almost every write.
  static constexpr size_t kMinShardBudget = 8 * kEntryOverhead;

  // `shard_count` is rounded up to a power of two; zero selects the default
  // of four stripes per hardware thread. `total_bytes` is split evenly across
  // the shards; zero means unbounded, with no eviction at all.
  explicit ShardedMap(size_t shard_count = 0, size_t total_bytes = 0) {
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

    if (total_bytes == 0) {
      shard_budget_ = kUnboundedBudget;
    } else {
      shard_budget_ = total_bytes / n;
      if (shard_budget_ < kMinShardBudget) shard_budget_ = kMinShardBudget;
      for (Shard& s : shards_) s.cache.SetBudget(shard_budget_);
    }
  }

  ShardedMap(const ShardedMap&) = delete;
  ShardedMap& operator=(const ShardedMap&) = delete;

  // Reading marks the entry most recently used, so a GET is a writer to the
  // shard's recency list. That is why the shard takes an exclusive lock even
  // on the read path.
  bool Get(std::string_view key, std::string* out) {
    uint64_t h = HashKey(key);
    Shard& s = shards_[IndexFromHash(h)];
    std::lock_guard<std::mutex> lock(s.mu);
    return s.cache.Get(key, h, out);
  }

  // Returns false, changing nothing, when the entry could not fit in an empty
  // shard. Storing it would mean evicting the whole shard and then evicting
  // the entry itself.
  bool Set(std::string_view key, std::string_view value) {
    uint64_t h = HashKey(key);
    size_t index = IndexFromHash(h);
    Shard& s = shards_[index];
    std::lock_guard<std::mutex> lock(s.mu);
    if (!s.log.recording()) return s.cache.Put(key, h, value);

    // Reused per thread so the eviction path does not hit the allocator on
    // every write. Only ever touched while a shard lock is held.
    static thread_local std::vector<std::string> evicted;
    evicted.clear();
    if (!s.cache.Put(key, h, value, &evicted)) return false;
    // Order matters: the insert happened before the evictions it caused, and
    // the log replays in the order it records.
    s.log.Append(index, OpType::kSet, key, value);
    for (const std::string& gone : evicted) {
      s.log.Append(index, OpType::kDel, gone, std::string_view());
    }
    return true;
  }

  bool Erase(std::string_view key) {
    uint64_t h = HashKey(key);
    size_t index = IndexFromHash(h);
    Shard& s = shards_[index];
    std::lock_guard<std::mutex> lock(s.mu);
    if (!s.cache.Erase(key, h)) return false;
    if (s.log.recording()) {
      s.log.Append(index, OpType::kDel, key, std::string_view());
    }
    return true;
  }

  // Sums the shards one lock at a time, so the result is a running total
  // rather than a snapshot of a single instant. That is the right trade for a
  // statistic: a global lock here would serialize every operation.
  size_t Size() const {
    size_t total = 0;
    for (const Shard& s : shards_) {
      std::lock_guard<std::mutex> lock(s.mu);
      total += s.cache.Size();
    }
    return total;
  }

  size_t BytesUsed() const {
    size_t total = 0;
    for (const Shard& s : shards_) {
      std::lock_guard<std::mutex> lock(s.mu);
      total += s.cache.BytesUsed();
    }
    return total;
  }

  uint64_t Evictions() const {
    uint64_t total = 0;
    for (const Shard& s : shards_) {
      std::lock_guard<std::mutex> lock(s.mu);
      total += s.cache.Evictions();
    }
    return total;
  }

  uint64_t Hits() const {
    uint64_t total = 0;
    for (const Shard& s : shards_) {
      std::lock_guard<std::mutex> lock(s.mu);
      total += s.cache.Hits();
    }
    return total;
  }

  uint64_t Misses() const {
    uint64_t total = 0;
    for (const Shard& s : shards_) {
      std::lock_guard<std::mutex> lock(s.mu);
      total += s.cache.Misses();
    }
    return total;
  }

  // Per-shard budget, and the effective total it adds up to. The effective
  // total can exceed the requested total when the request divides into
  // per-shard budgets below kMinShardBudget.
  size_t ShardBudget() const { return shard_budget_; }
  size_t EffectiveBudget() const {
    if (shard_budget_ == kUnboundedBudget) return kUnboundedBudget;
    return shard_budget_ * shards_.size();
  }

  void Clear() {
    for (Shard& s : shards_) {
      std::lock_guard<std::mutex> lock(s.mu);
      s.cache.Clear();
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
    return s.cache.Size();
  }

  size_t ShardBytesUsed(size_t i) const {
    const Shard& s = shards_[i];
    std::lock_guard<std::mutex> lock(s.mu);
    return s.cache.BytesUsed();
  }

  size_t ShardLongestChain(size_t i) const {
    const Shard& s = shards_[i];
    std::lock_guard<std::mutex> lock(s.mu);
    return s.cache.LongestChain();
  }

  // ------------------------------------------------------------ replication

  // Turns on operation logging. Reference counted, so a second replica
  // attaching does not disturb the first. The capacity is per shard.
  void AttachReplica(size_t log_capacity) {
    if (attached_replicas_.fetch_add(1) == 0) {
      for (Shard& s : shards_) {
        std::lock_guard<std::mutex> lock(s.mu);
        s.log.StartRecording(log_capacity);
      }
    }
  }

  // Turns logging back off once the last replica is gone, so a primary with
  // no followers pays nothing for replication.
  void DetachReplica() {
    if (attached_replicas_.fetch_sub(1) == 1) {
      for (Shard& s : shards_) {
        std::lock_guard<std::mutex> lock(s.mu);
        s.log.StopRecording();
      }
    }
  }

  int AttachedReplicas() const { return attached_replicas_.load(); }

  // Copies one shard's contents together with the sequence its tail should
  // resume from, both read under the same lock so no mutation can slip
  // between them. Snapshotting shard by shard means writers to one shard
  // stall only while that shard is copied, and there is no cross-shard
  // instant to be consistent about anyway.
  void SnapshotShard(size_t index, uint64_t* resume_seq,
                     std::vector<std::pair<std::string, std::string>>* out) const {
    const Shard& s = shards_[index];
    std::lock_guard<std::mutex> lock(s.mu);
    *resume_seq = s.log.LastSeq() + 1;
    s.cache.CopyAll(out);
  }

  ReplicationLog::ReadStatus ReadLog(size_t index, uint64_t from,
                                     size_t max_entries,
                                     std::vector<LogEntry>* out) const {
    const Shard& s = shards_[index];
    std::lock_guard<std::mutex> lock(s.mu);
    return s.log.ReadFrom(from, max_entries, out);
  }

  uint64_t ShardLastSeq(size_t index) const {
    const Shard& s = shards_[index];
    std::lock_guard<std::mutex> lock(s.mu);
    return s.log.LastSeq();
  }

  uint64_t ShardLogDropped(size_t index) const {
    const Shard& s = shards_[index];
    std::lock_guard<std::mutex> lock(s.mu);
    return s.log.Dropped();
  }

  // Copies every key and value out, one shard lock at a time. Like Size(),
  // this is a running view rather than an instant, which is the right trade
  // for a diagnostic.
  void CopyAll(std::vector<std::pair<std::string, std::string>>* out) const {
    for (const Shard& s : shards_) {
      std::lock_guard<std::mutex> lock(s.mu);
      s.cache.CopyAll(out);
    }
  }

  // Runs the LRU list consistency check on every shard. Tests use this after
  // concurrent workloads to confirm no splice was lost.
  bool CheckInvariants() const {
    for (const Shard& s : shards_) {
      std::lock_guard<std::mutex> lock(s.mu);
      if (!s.cache.CheckInvariants()) return false;
    }
    return true;
  }

 private:
  struct alignas(64) Shard {
    mutable std::mutex mu;
    LruCache cache;
    ReplicationLog log;
  };

  size_t IndexFromHash(uint64_t h) const {
    // Shifting by 64 is undefined, so a single-shard map short-circuits.
    if (shard_bits_ == 0) return 0;
    return static_cast<size_t>(h >> (64 - shard_bits_));
  }

  std::vector<Shard> shards_;
  unsigned shard_bits_ = 0;
  size_t shard_budget_ = kUnboundedBudget;
  std::atomic<int> attached_replicas_{0};
};

}  // namespace memcask
