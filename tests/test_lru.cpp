// Per-shard LRU eviction: recency ordering, byte accounting, what gets
// evicted and what survives, and that eviction really is per-shard.

#include "lru_cache.h"

#include <atomic>
#include <cstdio>
#include <random>
#include <string>
#include <thread>
#include <unordered_set>
#include <vector>

#include "hash.h"
#include "shard.h"
#include "test_util.h"

using namespace memcask;

namespace {

// Charge for an entry whose key and value are the given sizes.
size_t Charge(size_t key_len, size_t value_len) {
  return kEntryOverhead + key_len + value_len;
}

bool Put(LruCache* c, const std::string& k, const std::string& v) {
  return c->Put(k, HashKey(k), v);
}
bool Get(LruCache* c, const std::string& k, std::string* out) {
  return c->Get(k, HashKey(k), out);
}
bool Has(const LruCache& c, const std::string& k) {
  std::string scratch;
  return c.Peek(k, HashKey(k), &scratch);
}

std::string Join(const std::vector<std::string>& v) {
  std::string s;
  for (size_t i = 0; i < v.size(); ++i) {
    if (i) s += ",";
    s += v[i];
  }
  return s;
}

void TestRecencyOrdering() {
  LruCache c;
  Put(&c, "a", "1");
  Put(&c, "b", "2");
  Put(&c, "c", "3");
  CHECK_EQ(Join(c.KeysMruToLru()), std::string("c,b,a"));

  // A read promotes to most recently used.
  std::string out;
  CHECK(Get(&c, "a", &out));
  CHECK_EQ(Join(c.KeysMruToLru()), std::string("a,c,b"));

  // Overwriting an existing key promotes it too.
  Put(&c, "b", "22");
  CHECK_EQ(Join(c.KeysMruToLru()), std::string("b,a,c"));

  // Re-reading the head leaves the order alone.
  CHECK(Get(&c, "b", &out));
  CHECK_EQ(Join(c.KeysMruToLru()), std::string("b,a,c"));

  // Peek deliberately does not reorder.
  CHECK(Has(c, "c"));
  CHECK_EQ(Join(c.KeysMruToLru()), std::string("b,a,c"));

  CHECK(c.Erase("a", HashKey("a")));
  CHECK_EQ(Join(c.KeysMruToLru()), std::string("b,c"));
  CHECK(c.CheckInvariants());
}

void TestByteAccounting() {
  LruCache c;
  CHECK_EQ(c.BytesUsed(), size_t{0});
  Put(&c, "key", "value");
  CHECK_EQ(c.BytesUsed(), Charge(3, 5));
  // Overwriting replaces the value's contribution rather than adding to it.
  Put(&c, "key", "longer-value");
  CHECK_EQ(c.BytesUsed(), Charge(3, 12));
  Put(&c, "key", "v");
  CHECK_EQ(c.BytesUsed(), Charge(3, 1));
  Put(&c, "k2", "vv");
  CHECK_EQ(c.BytesUsed(), Charge(3, 1) + Charge(2, 2));
  CHECK(c.Erase("key", HashKey("key")));
  CHECK_EQ(c.BytesUsed(), Charge(2, 2));
  CHECK(c.CheckInvariants());
  c.Clear();
  CHECK_EQ(c.BytesUsed(), size_t{0});
  CHECK_EQ(c.Size(), size_t{0});
}

// The least recently used entry is the one that goes, not the oldest inserted.
void TestEvictsLeastRecentlyUsed() {
  // Budget sized for exactly three one-byte-key, one-byte-value entries.
  LruCache c(3 * Charge(1, 1));
  Put(&c, "a", "1");
  Put(&c, "b", "2");
  Put(&c, "c", "3");
  CHECK_EQ(c.Size(), size_t{3});
  CHECK_EQ(c.Evictions(), uint64_t{0});

  // Touch "a" so that "b" becomes the coldest entry.
  std::string out;
  CHECK(Get(&c, "a", &out));

  Put(&c, "d", "4");
  CHECK_EQ(c.Size(), size_t{3});
  CHECK_EQ(c.Evictions(), uint64_t{1});
  CHECK(!Has(c, "b"));
  CHECK(Has(c, "a"));
  CHECK(Has(c, "c"));
  CHECK(Has(c, "d"));
  CHECK_EQ(Join(c.KeysMruToLru()), std::string("d,a,c"));
  CHECK(c.BytesUsed() <= c.Budget());
  CHECK(c.CheckInvariants());
}

// One large value can displace several small ones, because the budget is in
// bytes rather than entries.
void TestLargeValueEvictsSeveral() {
  LruCache c(4 * Charge(1, 10));
  Put(&c, "a", std::string(10, 'a'));
  Put(&c, "b", std::string(10, 'b'));
  Put(&c, "c", std::string(10, 'c'));
  Put(&c, "d", std::string(10, 'd'));
  CHECK_EQ(c.Size(), size_t{4});

  Put(&c, "big", std::string(3 * Charge(1, 10), 'x'));
  CHECK(c.BytesUsed() <= c.Budget());
  CHECK(Has(c, "big"));
  // The coldest entries went first, newest survivors last.
  CHECK(!Has(c, "a"));
  CHECK(!Has(c, "b"));
  CHECK(c.Evictions() >= 2);
  CHECK(c.CheckInvariants());
}

// An entry that cannot fit in an empty shard is refused outright: accepting
// it would mean evicting everything and then evicting the entry itself.
void TestOversizedValueRejected() {
  LruCache c(4 * Charge(1, 10));
  Put(&c, "keep", "value");
  size_t bytes_before = c.BytesUsed();
  size_t size_before = c.Size();

  bool ok = Put(&c, "huge", std::string(c.Budget(), 'x'));
  CHECK(!ok);
  CHECK_EQ(c.BytesUsed(), bytes_before);
  CHECK_EQ(c.Size(), size_before);
  CHECK(Has(c, "keep"));
  CHECK(!Has(c, "huge"));
  CHECK_EQ(c.Evictions(), uint64_t{0});
  CHECK(c.CheckInvariants());

  // The largest value that does fit is accepted.
  size_t largest = c.Budget() - kEntryOverhead - 3;
  CHECK(Put(&c, "fit", std::string(largest, 'y')));
  CHECK(Has(c, "fit"));
  CHECK(c.BytesUsed() <= c.Budget());
}

// The budget must hold across a long random workload, checked after every
// single operation rather than only at the end.
void TestBudgetHoldsUnderRandomWorkload() {
  const size_t kBudget = 64 * 1024;
  LruCache c(kBudget);
  std::mt19937 rng(4242);
  size_t over_budget = 0;
  size_t peak = 0;

  for (int i = 0; i < 200000; ++i) {
    std::string key = "k" + std::to_string(rng() % 4000);
    switch (rng() % 4) {
      case 0:
      case 1:
        Put(&c, key, std::string(1 + rng() % 300, 'v'));
        break;
      case 2:
        c.Erase(key, HashKey(key));
        break;
      default: {
        std::string out;
        Get(&c, key, &out);
      }
    }
    if (c.BytesUsed() > kBudget) ++over_budget;
    peak = std::max(peak, c.BytesUsed());
  }
  std::fprintf(stderr,
               "    200000 random ops, budget %zu: peak bytes %zu, %zu ops "
               "over budget, %llu evictions\n",
               kBudget, peak, over_budget,
               static_cast<unsigned long long>(c.Evictions()));
  CHECK_EQ(over_budget, size_t{0});
  CHECK(peak <= kBudget);
  CHECK(c.Evictions() > 0);
  CHECK(c.CheckInvariants());
}

// Inserts that are not erased and not still resident must have been evicted;
// the counter has to agree with that arithmetic exactly.
void TestEvictionCountIsExact() {
  LruCache c(50 * Charge(6, 20));
  const int kInserts = 5000;
  for (int i = 0; i < kInserts; ++i) {
    Put(&c, "key" + std::to_string(i % 1000000) + "xx", std::string(20, 'v'));
  }
  CHECK_EQ(c.Evictions(), static_cast<uint64_t>(kInserts) - c.Size());
  CHECK(c.CheckInvariants());
}

// The classic LRU shapes: a working set that fits is served entirely from
// cache, and a cyclic scan larger than the cache defeats it completely.
void TestHitRateShape() {
  const int kWorkingSet = 200;
  LruCache fits(kWorkingSet * Charge(8, 32) + kWorkingSet);
  for (int pass = 0; pass < 20; ++pass) {
    for (int i = 0; i < kWorkingSet; ++i) {
      std::string key = "wset" + std::to_string(1000 + i);
      std::string out;
      if (!Get(&fits, key, &out)) Put(&fits, key, std::string(32, 'v'));
    }
  }
  double hit_rate = static_cast<double>(fits.Hits()) /
                    static_cast<double>(fits.Hits() + fits.Misses());
  std::fprintf(stderr,
               "    working set fits in cache: hit rate %.4f over %llu "
               "lookups, %llu evictions\n",
               hit_rate,
               static_cast<unsigned long long>(fits.Hits() + fits.Misses()),
               static_cast<unsigned long long>(fits.Evictions()));
  // Only the first pass can miss.
  CHECK_EQ(fits.Evictions(), uint64_t{0});
  CHECK_EQ(fits.Misses(), static_cast<uint64_t>(kWorkingSet));
  CHECK(hit_rate > 0.94);

  // Half the working set, scanned cyclically: LRU evicts precisely the entry
  // that will be needed next, so nothing ever hits.
  LruCache thrash((kWorkingSet / 2) * Charge(8, 32));
  for (int pass = 0; pass < 20; ++pass) {
    for (int i = 0; i < kWorkingSet; ++i) {
      std::string key = "scan" + std::to_string(1000 + i);
      std::string out;
      if (!Get(&thrash, key, &out)) Put(&thrash, key, std::string(32, 'v'));
    }
  }
  double scan_rate = static_cast<double>(thrash.Hits()) /
                     static_cast<double>(thrash.Hits() + thrash.Misses());
  std::fprintf(stderr,
               "    cyclic scan twice the cache size: hit rate %.4f, %llu "
               "evictions\n",
               scan_rate,
               static_cast<unsigned long long>(thrash.Evictions()));
  CHECK_EQ(thrash.Hits(), uint64_t{0});
  CHECK(thrash.CheckInvariants());
}

// Eviction pressure in one shard must not touch any other shard. This is the
// property that distinguishes per-shard LRU from a single global list.
void TestEvictionIsPerShard() {
  const size_t kShards = 8;
  const size_t kPerShard = 64 * Charge(20, 64);
  ShardedMap m(kShards, kPerShard * kShards);
  CHECK_EQ(m.ShardCount(), kShards);
  CHECK_EQ(m.ShardBudget(), kPerShard);

  // Collect keys belonging to shard 0 and to shard 1.
  std::vector<std::string> shard0, shard1;
  for (int i = 0; shard0.size() < 400 || shard1.size() < 8; ++i) {
    std::string key = "evict:" + std::to_string(i);
    size_t idx = m.ShardIndex(key);
    if (idx == 0 && shard0.size() < 400) shard0.push_back(key);
    if (idx == 1 && shard1.size() < 8) shard1.push_back(key);
  }

  std::string value(64, 'v');
  for (const auto& k : shard1) CHECK(m.Set(k, value));
  size_t shard1_bytes = m.ShardBytesUsed(1);

  // Overwhelm shard 0 only.
  for (const auto& k : shard0) CHECK(m.Set(k, value));

  CHECK(m.Evictions() > 0);
  CHECK(m.ShardBytesUsed(0) <= kPerShard);

  // Shard 1 is untouched: same entries, same bytes, no evictions there.
  CHECK_EQ(m.ShardSize(1), shard1.size());
  CHECK_EQ(m.ShardBytesUsed(1), shard1_bytes);
  std::string out;
  int missing = 0;
  for (const auto& k : shard1) {
    if (!m.Get(k, &out) || out != value) ++missing;
  }
  CHECK_EQ(missing, 0);
  CHECK(m.CheckInvariants());

  // Every shard stays within its own budget, so the total is bounded too.
  for (size_t i = 0; i < m.ShardCount(); ++i) {
    CHECK(m.ShardBytesUsed(i) <= kPerShard);
  }
  CHECK(m.BytesUsed() <= m.EffectiveBudget());
}

// A budget that divides into per-shard slices below the floor is raised to
// the floor, and the effective total says so rather than pretending.
void TestTinyBudgetIsFloored() {
  ShardedMap m(64, 100);
  CHECK_EQ(m.ShardBudget(), ShardedMap::kMinShardBudget);
  CHECK_EQ(m.EffectiveBudget(), ShardedMap::kMinShardBudget * 64);
  CHECK(m.Set("k", "v"));
  std::string out;
  CHECK(m.Get("k", &out));

  ShardedMap unbounded(8, 0);
  CHECK_EQ(unbounded.EffectiveBudget(), kUnboundedBudget);
  CHECK(unbounded.Set("big", std::string(10 * 1024 * 1024, 'x')));
  CHECK_EQ(unbounded.Evictions(), uint64_t{0});
}

// Concurrent traffic against a budget small enough to force constant
// eviction. The list is spliced on every read and every write, so this is
// where a locking mistake would show up as a corrupted list or lost bytes.
void TestConcurrentEvictionStaysConsistent() {
  const size_t kShards = 16;
  const size_t kPerShard = 32 * Charge(16, 128);
  ShardedMap m(kShards, kPerShard * kShards);

  const int kThreads = 8;
  const int kOps = 40000;
  std::atomic<int> bad_value{0};
  std::atomic<int> hits{0};

  std::vector<std::thread> threads;
  for (int t = 0; t < kThreads; ++t) {
    threads.emplace_back([&, t] {
      std::mt19937 rng(static_cast<unsigned>(t) * 977 + 5);
      std::string out;
      for (int i = 0; i < kOps; ++i) {
        int k = static_cast<int>(rng() % 4000);
        std::string key = "conc:" + std::to_string(k);
        std::string want(128, static_cast<char>('a' + (k % 26)));
        switch (rng() % 4) {
          case 0:
            m.Erase(key);
            break;
          case 1:
          case 2:
            m.Set(key, want);
            break;
          default:
            if (m.Get(key, &out)) {
              ++hits;
              // Whichever writer won, the value is fully determined by the
              // key: anything else means the entry was corrupted.
              if (out != want) ++bad_value;
            }
        }
      }
    });
  }
  for (auto& th : threads) th.join();

  std::fprintf(stderr,
               "    %d threads over %zu shards under eviction: %d hits, %d bad "
               "values, %llu evictions, %zu/%zu bytes\n",
               kThreads, kShards, hits.load(), bad_value.load(),
               static_cast<unsigned long long>(m.Evictions()), m.BytesUsed(),
               m.EffectiveBudget());
  CHECK_EQ(bad_value.load(), 0);
  CHECK(hits.load() > 0);
  CHECK(m.Evictions() > 0);
  CHECK(m.CheckInvariants());
  CHECK(m.BytesUsed() <= m.EffectiveBudget());
  for (size_t i = 0; i < m.ShardCount(); ++i) {
    CHECK(m.ShardBytesUsed(i) <= kPerShard);
  }
}

}  // namespace

int main() {
  std::fprintf(stderr, "lru tests\n");
  test::RunTest("recency ordering", TestRecencyOrdering);
  test::RunTest("byte accounting", TestByteAccounting);
  test::RunTest("evicts least recently used", TestEvictsLeastRecentlyUsed);
  test::RunTest("large value evicts several", TestLargeValueEvictsSeveral);
  test::RunTest("oversized value rejected", TestOversizedValueRejected);
  test::RunTest("budget holds under random workload",
                TestBudgetHoldsUnderRandomWorkload);
  test::RunTest("eviction count is exact", TestEvictionCountIsExact);
  test::RunTest("hit rate shape", TestHitRateShape);
  test::RunTest("eviction is per-shard", TestEvictionIsPerShard);
  test::RunTest("tiny budget is floored", TestTinyBudgetIsFloored);
  test::RunTest("concurrent eviction stays consistent",
                TestConcurrentEvictionStaysConsistent);
  return test::TestMain("lru");
}
