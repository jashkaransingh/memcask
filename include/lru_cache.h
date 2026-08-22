#pragma once

// Per-shard LRU eviction.
//
// The problem
//
//   An in-memory store with no eviction policy is a memory leak with a
//   network interface. Once the working set exceeds the configured budget,
//   something has to go, and the choice of what goes determines the hit rate.
//
// Why LRU, and why per-shard
//
//   LRU is the sane default for cache workloads: recency is a decent
//   predictor of reuse, and the bookkeeping is O(1) per operation.
//
//   The important design point is that eviction is per-shard, not global. A
//   single global LRU list would defeat the sharding in shard.h entirely:
//   every GET is an access, every access reorders the list, so every read
//   would take a global write lock. That is strictly worse than the
//   one-big-mutex design the sharding exists to escape.
//
//   Instead each shard owns its own list and its own slice of the budget. The
//   list is only ever touched by a thread that already holds that shard's
//   mutex, so eviction adds no synchronization at all; it rides along on a
//   lock that was being taken anyway.
//
//   The trade: eviction decisions are locally optimal, not globally optimal.
//   A key that is globally coldest may survive because its shard happens to
//   be under budget, while a slightly warmer key elsewhere is evicted. With a
//   well-spread hash and a reasonable number of keys per shard that costs
//   very little hit rate, and it is the standard trade.
//
// Mechanics
//
//     GET hit  -> unlink node, push to front             O(1)
//     SET new  -> insert at front, evict from tail       O(1) amortized
//                 while over budget
//     SET hit  -> update value, move node to front       O(1)
//
// Accounting
//
//   The budget is in bytes rather than entries: a store holding 10 KB values
//   behaves nothing like one holding 10 B values. Each entry is charged its
//   key and value bytes plus a fixed structural overhead. That overhead is an
//   estimate, and deliberately a slightly pessimistic one, since the failure
//   mode of underestimating is an unbounded process.

#include <cstddef>
#include <cstdint>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "hash_table.h"

namespace memcask {

// Structural cost of one entry beyond its key and value bytes: the node
// itself, plus roughly one and a third bucket-array slots at the table's 0.75
// load factor, rounded up to two. sizeof(Entry) already contains both
// std::string headers, so short strings that live in the small-string buffer
// are counted twice; over-counting is the safe direction for a memory bound.
constexpr size_t kEntryOverhead = sizeof(HashTable::Entry) + 2 * sizeof(void*);

// A byte budget of zero means unbounded, which is represented internally by
// the largest possible budget.
constexpr size_t kUnboundedBudget = static_cast<size_t>(-1);

// One instance per shard. Not thread-safe: every method assumes the caller
// holds the shard mutex.
class LruCache {
 public:
  explicit LruCache(size_t byte_budget = kUnboundedBudget)
      : budget_(byte_budget) {}

  ~LruCache() { Clear(); }
  LruCache(const LruCache&) = delete;
  LruCache& operator=(const LruCache&) = delete;

  void SetBudget(size_t byte_budget,
                 std::vector<std::string>* evicted = nullptr) {
    budget_ = byte_budget;
    EvictUntilUnderBudget(evicted);
  }

  // Reads a value and marks it most recently used.
  bool Get(std::string_view key, uint64_t hash, std::string* out) {
    HashTable::Entry* e = table_.Find(key, hash);
    if (e == nullptr) {
      ++misses_;
      return false;
    }
    ++hits_;
    MoveToFront(e);
    out->assign(e->value);
    return true;
  }

  // Reads without disturbing recency. Used by tests that need to inspect the
  // cache without changing what the next eviction would pick.
  bool Peek(std::string_view key, uint64_t hash, std::string* out) const {
    HashTable::Entry* e = table_.Find(key, hash);
    if (e == nullptr) return false;
    out->assign(e->value);
    return true;
  }

  // Inserts or overwrites. Returns false, leaving the cache untouched, if the
  // entry could not fit even in an empty shard: storing it would mean
  // evicting everything and then evicting the entry itself.
  //
  // Keys dropped to make room are appended to `evicted` when it is non-null.
  // Replication needs them: a replica that never hears about an eviction
  // keeps serving a key the primary has already forgotten.
  bool Put(std::string_view key, uint64_t hash, std::string_view value,
           std::vector<std::string>* evicted = nullptr) {
    size_t charge = kEntryOverhead + key.size() + value.size();
    if (charge > budget_) return false;

    bool inserted = false;
    HashTable::Entry* e = table_.FindOrInsert(key, hash, &inserted);
    if (inserted) {
      bytes_ += kEntryOverhead + e->key.size();
      PushFront(e);
    } else {
      bytes_ -= e->value.size();
      MoveToFront(e);
    }
    e->value.assign(value.data(), value.size());
    bytes_ += value.size();

    // The entry just moved to the head, and its own charge fits the budget,
    // so the eviction sweep below can never reach it.
    EvictUntilUnderBudget(evicted);
    return true;
  }

  bool Erase(std::string_view key, uint64_t hash) {
    HashTable::Entry* e = table_.Find(key, hash);
    if (e == nullptr) return false;
    Drop(e);
    return true;
  }

  void Clear() {
    head_ = nullptr;
    tail_ = nullptr;
    bytes_ = 0;
    table_.Clear();
  }

  size_t Size() const { return table_.size(); }
  size_t BytesUsed() const { return bytes_; }
  size_t Budget() const { return budget_; }
  uint64_t Evictions() const { return evictions_; }
  uint64_t Hits() const { return hits_; }
  uint64_t Misses() const { return misses_; }
  size_t LongestChain() const { return table_.LongestChain(); }

  // Copies every entry out, most recently used first. Used to snapshot a
  // shard for a replica that is starting from nothing.
  void CopyAll(std::vector<std::pair<std::string, std::string>>* out) const {
    out->reserve(out->size() + table_.size());
    for (const HashTable::Entry* e = head_; e; e = e->lru_next) {
      out->emplace_back(e->key, e->value);
    }
  }

  // Keys from most to least recently used. For tests; O(n).
  std::vector<std::string> KeysMruToLru() const {
    std::vector<std::string> keys;
    for (const HashTable::Entry* e = head_; e; e = e->lru_next) {
      keys.push_back(e->key);
    }
    return keys;
  }

  // Walks the list forwards and backwards and checks it against the table.
  // Tests call this after mutation-heavy runs; a splice bug shows up as a
  // broken link or a count that disagrees with the map.
  bool CheckInvariants() const {
    size_t forward = 0;
    const HashTable::Entry* prev = nullptr;
    for (const HashTable::Entry* e = head_; e; e = e->lru_next) {
      if (e->lru_prev != prev) return false;
      prev = e;
      if (++forward > table_.size()) return false;
    }
    if (prev != tail_) return false;
    if (forward != table_.size()) return false;

    size_t backward = 0;
    const HashTable::Entry* next = nullptr;
    for (const HashTable::Entry* e = tail_; e; e = e->lru_prev) {
      if (e->lru_next != next) return false;
      next = e;
      ++backward;
    }
    if (next != head_) return false;
    if (backward != table_.size()) return false;

    size_t expected_bytes = 0;
    for (const HashTable::Entry* e = head_; e; e = e->lru_next) {
      expected_bytes += kEntryOverhead + e->key.size() + e->value.size();
    }
    if (expected_bytes != bytes_) return false;
    return bytes_ <= budget_ || table_.size() == 0;
  }

 private:
  void Unlink(HashTable::Entry* e) {
    if (e->lru_prev) e->lru_prev->lru_next = e->lru_next;
    else head_ = e->lru_next;
    if (e->lru_next) e->lru_next->lru_prev = e->lru_prev;
    else tail_ = e->lru_prev;
    e->lru_prev = nullptr;
    e->lru_next = nullptr;
  }

  void PushFront(HashTable::Entry* e) {
    e->lru_prev = nullptr;
    e->lru_next = head_;
    if (head_) head_->lru_prev = e;
    head_ = e;
    if (tail_ == nullptr) tail_ = e;
  }

  void MoveToFront(HashTable::Entry* e) {
    if (head_ == e) return;
    Unlink(e);
    PushFront(e);
  }

  // Removes an entry from both the list and the table, and uncharges it.
  void Drop(HashTable::Entry* e) {
    bytes_ -= kEntryOverhead + e->key.size() + e->value.size();
    Unlink(e);
    table_.EraseEntry(e);
  }

  void EvictUntilUnderBudget(std::vector<std::string>* evicted) {
    while (bytes_ > budget_ && tail_ != nullptr) {
      if (evicted != nullptr) evicted->push_back(tail_->key);
      Drop(tail_);
      ++evictions_;
    }
  }

  HashTable table_;
  HashTable::Entry* head_ = nullptr;  // most recently used
  HashTable::Entry* tail_ = nullptr;  // least recently used, evicted first
  size_t bytes_ = 0;
  size_t budget_ = kUnboundedBudget;
  uint64_t evictions_ = 0;
  uint64_t hits_ = 0;
  uint64_t misses_ = 0;
};

}  // namespace memcask
