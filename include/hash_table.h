#pragma once

// Chained hash table with lookup by string_view.
//
// This exists instead of std::unordered_map for two reasons. Lookups take a
// string_view and never allocate, where unordered_map before C++20 forces a
// std::string temporary on the read path. And entries are stable, separately
// allocated nodes, which is what lets the LRU list in lru_cache.h thread
// itself through them without a second lookup.
//
// Not thread-safe by design: each instance lives inside one shard and is only
// ever touched by a thread holding that shard's mutex.

#include <cstddef>
#include <cstdint>
#include <cstring>
#include <string>
#include <string_view>
#include <vector>

namespace memcask {

class HashTable {
 public:
  struct Entry {
    Entry* hash_next = nullptr;
    // Recency links, owned by the LruCache that wraps this table. Keeping
    // them in the entry is what makes a touch or an eviction O(1): the map
    // lookup already produced the node the list has to splice.
    Entry* lru_prev = nullptr;
    Entry* lru_next = nullptr;
    uint64_t hash = 0;
    std::string key;
    std::string value;
  };

  explicit HashTable(size_t initial_buckets = 16) {
    size_t n = 1;
    while (n < initial_buckets) n <<= 1;
    buckets_.assign(n, nullptr);
  }

  ~HashTable() { Clear(); }
  HashTable(const HashTable&) = delete;
  HashTable& operator=(const HashTable&) = delete;

  size_t size() const { return size_; }
  size_t bucket_count() const { return buckets_.size(); }

  Entry* Find(std::string_view key, uint64_t hash) const {
    for (Entry* e = buckets_[hash & mask()]; e; e = e->hash_next) {
      if (e->hash == hash && e->key.size() == key.size() &&
          std::memcmp(e->key.data(), key.data(), key.size()) == 0) {
        return e;
      }
    }
    return nullptr;
  }

  // Returns the existing entry, or a newly inserted one with an empty value.
  // `*inserted` reports which happened.
  Entry* FindOrInsert(std::string_view key, uint64_t hash, bool* inserted) {
    if (Entry* e = Find(key, hash)) {
      *inserted = false;
      return e;
    }
    if (size_ + 1 > buckets_.size() * 3 / 4) Rehash(buckets_.size() * 2);
    size_t b = hash & mask();
    Entry* e = new Entry();
    e->hash = hash;
    e->key.assign(key.data(), key.size());
    e->hash_next = buckets_[b];
    buckets_[b] = e;
    ++size_;
    *inserted = true;
    return e;
  }

  bool Erase(std::string_view key, uint64_t hash) {
    size_t b = hash & mask();
    Entry** slot = &buckets_[b];
    while (*slot) {
      Entry* e = *slot;
      if (e->hash == hash && e->key.size() == key.size() &&
          std::memcmp(e->key.data(), key.data(), key.size()) == 0) {
        *slot = e->hash_next;
        delete e;
        --size_;
        return true;
      }
      slot = &e->hash_next;
    }
    return false;
  }

  // Unlinks and frees an entry the caller already holds. Eviction knows the
  // victim from the LRU list and would otherwise have to look it up again.
  void EraseEntry(Entry* target) {
    Entry** slot = &buckets_[target->hash & mask()];
    while (*slot) {
      if (*slot == target) {
        *slot = target->hash_next;
        delete target;
        --size_;
        return;
      }
      slot = &(*slot)->hash_next;
    }
  }

  void Clear() {
    for (Entry*& head : buckets_) {
      while (head) {
        Entry* next = head->hash_next;
        delete head;
        head = next;
      }
    }
    size_ = 0;
  }

  // Length of the longest bucket chain. Used by the tests to confirm the hash
  // spreads keys rather than piling them into one chain.
  size_t LongestChain() const {
    size_t worst = 0;
    for (Entry* e : buckets_) {
      size_t n = 0;
      for (; e; e = e->hash_next) ++n;
      if (n > worst) worst = n;
    }
    return worst;
  }

 private:
  size_t mask() const { return buckets_.size() - 1; }

  void Rehash(size_t new_count) {
    std::vector<Entry*> next(new_count, nullptr);
    size_t new_mask = new_count - 1;
    for (Entry* e : buckets_) {
      while (e) {
        Entry* following = e->hash_next;
        size_t b = e->hash & new_mask;
        e->hash_next = next[b];
        next[b] = e;
        e = following;
      }
    }
    buckets_.swap(next);
  }

  std::vector<Entry*> buckets_;
  size_t size_ = 0;
};

}  // namespace memcask
