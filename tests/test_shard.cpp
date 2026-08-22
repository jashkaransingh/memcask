// Lock-striped sharded map: hash quality, table mechanics, and the property
// that matters most, that concurrent access never corrupts a value.

#include "shard.h"

#include <algorithm>
#include <atomic>
#include <cmath>
#include <cstdio>
#include <random>
#include <string>
#include <thread>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include "hash.h"
#include "hash_table.h"
#include "test_util.h"

using namespace memcask;

namespace {

// Self-describing value: "<len>:<len copies of one character>". Any torn or
// interleaved write shows up as a length or character mismatch, so a reader
// can tell a valid value from a corrupt one without knowing which writer won.
std::string MakeValue(uint32_t seed) {
  size_t len = 8 + (seed % 233);
  char c = static_cast<char>('a' + (seed % 26));
  return std::to_string(len) + ":" + std::string(len, c);
}

bool ValueIsIntact(const std::string& v) {
  size_t colon = v.find(':');
  if (colon == std::string::npos || colon == 0) return false;
  for (size_t i = 0; i < colon; ++i) {
    if (v[i] < '0' || v[i] > '9') return false;
  }
  size_t declared = std::stoul(v.substr(0, colon));
  std::string body = v.substr(colon + 1);
  if (body.size() != declared) return false;
  if (body.empty()) return false;
  for (char c : body) {
    if (c != body[0]) return false;
  }
  return true;
}

void TestBasicSemantics() {
  ShardedMap m(16);
  std::string out;
  CHECK(!m.Get("nope", &out));
  m.Set("a", "1");
  CHECK(m.Get("a", &out));
  CHECK_EQ(out, std::string("1"));
  m.Set("a", "22");
  CHECK(m.Get("a", &out));
  CHECK_EQ(out, std::string("22"));
  CHECK_EQ(m.Size(), size_t{1});
  CHECK(m.Erase("a"));
  CHECK(!m.Erase("a"));
  CHECK(!m.Get("a", &out));
  CHECK_EQ(m.Size(), size_t{0});

  // Empty keys and values are ordinary data, not sentinels.
  m.Set("", "");
  CHECK(m.Get("", &out));
  CHECK_EQ(out, std::string(""));
  CHECK_EQ(m.Size(), size_t{1});

  // Values are binary safe.
  std::string binary("x\0y\r\n", 5);
  m.Set(binary, binary);
  CHECK(m.Get(binary, &out));
  CHECK_EQ(out, binary);
}

void TestShardCountIsPowerOfTwo() {
  for (size_t requested : {size_t{1}, size_t{2}, size_t{3}, size_t{5},
                           size_t{17}, size_t{64}, size_t{100}}) {
    ShardedMap m(requested);
    size_t n = m.ShardCount();
    CHECK(n >= requested);
    CHECK((n & (n - 1)) == 0);
  }
  // A single shard is the degenerate one-big-mutex case and must still work.
  ShardedMap one(1);
  CHECK_EQ(one.ShardCount(), size_t{1});
  one.Set("k", "v");
  std::string out;
  CHECK(one.Get("k", &out));
  CHECK_EQ(out, std::string("v"));
}

// Random operations against std::unordered_map, comparing after every step.
void TestDifferentialAgainstStdMap() {
  ShardedMap mine(8);
  std::unordered_map<std::string, std::string> reference;
  std::mt19937 rng(12345);
  const int kOps = 200000;
  int mismatches = 0;

  for (int i = 0; i < kOps; ++i) {
    std::string key = "k" + std::to_string(rng() % 2000);
    int op = static_cast<int>(rng() % 10);
    if (op < 5) {
      std::string value = MakeValue(rng());
      mine.Set(key, value);
      reference[key] = value;
    } else if (op < 7) {
      bool a = mine.Erase(key);
      bool b = reference.erase(key) > 0;
      if (a != b) ++mismatches;
    } else {
      std::string got;
      bool found = mine.Get(key, &got);
      auto it = reference.find(key);
      if (found != (it != reference.end())) ++mismatches;
      if (found && it != reference.end() && got != it->second) ++mismatches;
    }
  }
  CHECK_EQ(mismatches, 0);
  CHECK_EQ(mine.Size(), reference.size());

  // Every surviving key must read back correctly.
  int wrong = 0;
  for (const auto& kv : reference) {
    std::string got;
    if (!mine.Get(kv.first, &got) || got != kv.second) ++wrong;
  }
  CHECK_EQ(wrong, 0);
}

// Keys must spread across shards. A hash that concentrates them would leave
// the striping in place but the contention unchanged.
void TestKeyDistributionAcrossShards() {
  const size_t kShards = 64;
  const int kKeys = 200000;
  ShardedMap m(kShards);
  std::vector<size_t> counts(kShards, 0);
  for (int i = 0; i < kKeys; ++i) {
    counts[m.ShardIndex("user:session:" + std::to_string(i))]++;
  }

  double expected = static_cast<double>(kKeys) / kShards;
  double chi2 = 0.0;
  size_t lo = counts[0], hi = counts[0];
  for (size_t c : counts) {
    double d = static_cast<double>(c) - expected;
    chi2 += d * d / expected;
    lo = std::min(lo, c);
    hi = std::max(hi, c);
  }
  std::fprintf(stderr,
               "    %d sequential keys over %zu shards: min=%zu max=%zu "
               "expected=%.0f chi2=%.1f (df=%zu)\n",
               kKeys, kShards, lo, hi, expected, chi2, kShards - 1);
  // With df=63 a fair hash lands near 63; 150 is far beyond any plausible
  // fluctuation but well short of what a clumping hash would produce.
  CHECK(chi2 < 150.0);
  CHECK(static_cast<double>(lo) > expected * 0.85);
  CHECK(static_cast<double>(hi) < expected * 1.15);
}

// Adversarially similar keys, differing in one character, must still spread.
void TestNearIdenticalKeysSpread() {
  const size_t kShards = 32;
  ShardedMap m(kShards);
  std::vector<size_t> counts(kShards, 0);
  const int kKeys = 40000;
  for (int i = 0; i < kKeys; ++i) {
    std::string key(40, 'a');
    key[i % 40] = static_cast<char>('a' + (i / 40) % 26);
    key += std::to_string(i);
    counts[m.ShardIndex(key)]++;
  }
  size_t lo = *std::min_element(counts.begin(), counts.end());
  size_t hi = *std::max_element(counts.begin(), counts.end());
  double expected = static_cast<double>(kKeys) / kShards;
  std::fprintf(stderr, "    near-identical keys: min=%zu max=%zu expected=%.0f\n",
               lo, hi, expected);
  CHECK(static_cast<double>(lo) > expected * 0.8);
  CHECK(static_cast<double>(hi) < expected * 1.2);
}

// Avalanche: flipping one input bit should change about half the output bits,
// and no output bit should be stuck.
void TestHashAvalanche() {
  std::mt19937 rng(99);
  const int kSamples = 2000;
  long total_flips = 0;
  long trials = 0;
  std::vector<long> per_output_bit(64, 0);

  for (int s = 0; s < kSamples; ++s) {
    std::string key(1 + rng() % 24, 'x');
    for (char& c : key) c = static_cast<char>(rng() & 0xff);
    uint64_t h0 = HashKey(key);
    for (size_t byte = 0; byte < key.size(); ++byte) {
      for (int bit = 0; bit < 8; ++bit) {
        std::string flipped = key;
        flipped[byte] = static_cast<char>(flipped[byte] ^ (1 << bit));
        uint64_t diff = h0 ^ HashKey(flipped);
        int flips = 0;
        for (int b = 0; b < 64; ++b) {
          if (diff & (1ull << b)) {
            ++flips;
            per_output_bit[b]++;
          }
        }
        total_flips += flips;
        ++trials;
      }
    }
  }
  double mean = static_cast<double>(total_flips) / static_cast<double>(trials);
  double worst_low = 1.0, worst_high = 0.0;
  for (long c : per_output_bit) {
    double rate = static_cast<double>(c) / static_cast<double>(trials);
    worst_low = std::min(worst_low, rate);
    worst_high = std::max(worst_high, rate);
  }
  std::fprintf(stderr,
               "    avalanche over %ld single-bit flips: mean=%.2f/64 bits, "
               "per-bit flip rate %.3f..%.3f\n",
               trials, mean, worst_low, worst_high);
  CHECK(mean > 30.0 && mean < 34.0);
  CHECK(worst_low > 0.45);
  CHECK(worst_high < 0.55);
}

// The shard index comes from the high bits and the bucket index from the low
// bits. If both came from the same bits, keys inside a shard would cluster in
// a fraction of that shard's buckets and chains would grow long.
void TestBucketsAreNotCorrelatedWithShards() {
  const size_t kShards = 32;
  ShardedMap m(kShards);
  const int kKeys = 100000;
  for (int i = 0; i < kKeys; ++i) m.Set("key:" + std::to_string(i), "v");

  size_t worst = 0;
  for (size_t i = 0; i < kShards; ++i) {
    worst = std::max(worst, m.ShardLongestChain(i));
  }
  std::fprintf(stderr, "    %d keys over %zu shards: longest bucket chain=%zu\n",
               kKeys, kShards, worst);
  // Load factor is capped at 0.75, so chain lengths follow a Poisson
  // distribution with lambda = 0.75 over roughly 32 * 4096 buckets. That
  // predicts about 1.6 buckets of length 7 and 0.001 of length 10, so a
  // longest chain past 10 means the hash is clumping, not that the run was
  // unlucky.
  CHECK(worst <= 10);
}

void TestHashTableGrowsAndKeepsEverything() {
  HashTable t(16);
  const int kKeys = 50000;
  for (int i = 0; i < kKeys; ++i) {
    std::string k = "grow:" + std::to_string(i);
    bool inserted = false;
    HashTable::Entry* e = t.FindOrInsert(k, HashKey(k), &inserted);
    CHECK(inserted);
    e->value = std::to_string(i);
  }
  CHECK_EQ(t.size(), static_cast<size_t>(kKeys));
  CHECK(t.bucket_count() >= static_cast<size_t>(kKeys));

  int missing = 0;
  for (int i = 0; i < kKeys; ++i) {
    std::string k = "grow:" + std::to_string(i);
    HashTable::Entry* e = t.Find(k, HashKey(k));
    if (e == nullptr || e->value != std::to_string(i)) ++missing;
  }
  CHECK_EQ(missing, 0);

  // Erasing every other key must leave the rest reachable through the chains
  // the removals rewrote.
  for (int i = 0; i < kKeys; i += 2) {
    std::string k = "grow:" + std::to_string(i);
    CHECK(t.Erase(k, HashKey(k)));
  }
  CHECK_EQ(t.size(), static_cast<size_t>(kKeys / 2));
  int broken = 0;
  for (int i = 1; i < kKeys; i += 2) {
    std::string k = "grow:" + std::to_string(i);
    if (t.Find(k, HashKey(k)) == nullptr) ++broken;
  }
  for (int i = 0; i < kKeys; i += 2) {
    std::string k = "grow:" + std::to_string(i);
    if (t.Find(k, HashKey(k)) != nullptr) ++broken;
  }
  CHECK_EQ(broken, 0);
}

// Entries deliberately forced into one bucket, to exercise chain walking and
// unlink-from-the-middle directly rather than hoping the hash produces one.
void TestCollisionChains() {
  HashTable t(16);
  const uint64_t kSameHash = 0x1234567800000000ull;
  std::vector<std::string> keys;
  for (int i = 0; i < 32; ++i) keys.push_back("collide" + std::to_string(i));
  for (const auto& k : keys) {
    bool inserted = false;
    t.FindOrInsert(k, kSameHash, &inserted)->value = k;
    CHECK(inserted);
  }
  CHECK_EQ(t.size(), keys.size());
  CHECK_EQ(t.LongestChain(), keys.size());

  // Remove from the middle, the head, and the tail of the chain.
  CHECK(t.Erase(keys[17], kSameHash));
  CHECK(t.Erase(keys[0], kSameHash));
  CHECK(t.Erase(keys[31], kSameHash));
  CHECK(!t.Erase(keys[17], kSameHash));
  CHECK_EQ(t.size(), keys.size() - 3);

  int wrong = 0;
  for (size_t i = 0; i < keys.size(); ++i) {
    bool should_exist = (i != 0 && i != 17 && i != 31);
    HashTable::Entry* e = t.Find(keys[i], kSameHash);
    if ((e != nullptr) != should_exist) ++wrong;
    if (e && e->value != keys[i]) ++wrong;
  }
  CHECK_EQ(wrong, 0);

  // EraseEntry unlinks an entry the caller already holds, which is the path
  // eviction takes.
  HashTable::Entry* victim = t.Find(keys[5], kSameHash);
  CHECK(victim != nullptr);
  t.EraseEntry(victim);
  CHECK(t.Find(keys[5], kSameHash) == nullptr);
  CHECK_EQ(t.size(), keys.size() - 4);
}

// Each thread owns a disjoint slice of the keyspace. Any value that reads
// back wrong means writes from one thread reached another thread's keys.
void TestConcurrentDisjointKeys() {
  ShardedMap m(32);
  const int kThreads = 8;
  const int kOps = 20000;
  std::atomic<int> errors{0};

  std::vector<std::thread> threads;
  for (int t = 0; t < kThreads; ++t) {
    threads.emplace_back([&, t] {
      std::string out;
      for (int i = 0; i < kOps; ++i) {
        std::string key = "t" + std::to_string(t) + ":" + std::to_string(i);
        std::string value = MakeValue(static_cast<uint32_t>(t * 1000003 + i));
        m.Set(key, value);
        if (!m.Get(key, &out) || out != value) ++errors;
      }
    });
  }
  for (auto& th : threads) th.join();
  CHECK_EQ(errors.load(), 0);
  CHECK_EQ(m.Size(), static_cast<size_t>(kThreads) * kOps);

  int wrong = 0;
  std::string out;
  for (int t = 0; t < kThreads; ++t) {
    for (int i = 0; i < kOps; ++i) {
      std::string key = "t" + std::to_string(t) + ":" + std::to_string(i);
      std::string want = MakeValue(static_cast<uint32_t>(t * 1000003 + i));
      if (!m.Get(key, &out) || out != want) ++wrong;
    }
  }
  CHECK_EQ(wrong, 0);
}

// Every thread writes the same small set of keys with different values. The
// winner is racy and unknowable, but every read must return one complete,
// self-consistent value: never a splice of two writers.
void TestConcurrentSameKeysNeverCorrupt() {
  ShardedMap m(8);
  const int kThreads = 8;
  const int kKeys = 64;
  const int kOps = 40000;
  std::atomic<int> corrupt{0};
  std::atomic<int> reads{0};

  std::vector<std::thread> threads;
  for (int t = 0; t < kThreads; ++t) {
    threads.emplace_back([&, t] {
      std::mt19937 rng(static_cast<unsigned>(t) + 7);
      std::string out;
      for (int i = 0; i < kOps; ++i) {
        std::string key = "hot:" + std::to_string(rng() % kKeys);
        if ((rng() & 1) != 0) {
          m.Set(key, MakeValue(rng()));
        } else if (m.Get(key, &out)) {
          ++reads;
          if (!ValueIsIntact(out)) ++corrupt;
        }
      }
    });
  }
  for (auto& th : threads) th.join();
  std::fprintf(stderr, "    %d concurrent reads on contended keys, %d corrupt\n",
               reads.load(), corrupt.load());
  CHECK_EQ(corrupt.load(), 0);
  CHECK(reads.load() > 0);
  CHECK(m.Size() <= static_cast<size_t>(kKeys));
}

// Insert, erase and read the same keys concurrently. A key is either absent
// or holds exactly the value its key determines: nothing else is legal, and
// a table that mangled a chain during a concurrent rehash would show up here.
void TestConcurrentInsertEraseGet() {
  ShardedMap m(16);
  const int kThreads = 8;
  const int kKeys = 5000;
  const int kOps = 60000;
  std::atomic<int> bad_value{0};
  std::atomic<int> corrupt{0};

  auto value_for = [](int k) { return MakeValue(static_cast<uint32_t>(k) * 2654435761u); };

  std::vector<std::thread> threads;
  for (int t = 0; t < kThreads; ++t) {
    threads.emplace_back([&, t] {
      std::mt19937 rng(static_cast<unsigned>(t) * 31 + 1);
      std::string out;
      for (int i = 0; i < kOps; ++i) {
        int k = static_cast<int>(rng() % kKeys);
        std::string key = "mix:" + std::to_string(k);
        switch (rng() % 3) {
          case 0:
            m.Set(key, value_for(k));
            break;
          case 1:
            m.Erase(key);
            break;
          default:
            if (m.Get(key, &out)) {
              if (!ValueIsIntact(out)) ++corrupt;
              if (out != value_for(k)) ++bad_value;
            }
        }
      }
    });
  }
  for (auto& th : threads) th.join();
  CHECK_EQ(corrupt.load(), 0);
  CHECK_EQ(bad_value.load(), 0);

  // Sizes must still add up once the dust settles.
  size_t sum = 0;
  for (size_t i = 0; i < m.ShardCount(); ++i) sum += m.ShardSize(i);
  CHECK_EQ(sum, m.Size());
}

// All keys forced into a single shard, so every thread contends on one mutex.
// This is the worst case for striping and the best case for finding a race in
// the table itself.
void TestSingleShardUnderContention() {
  ShardedMap m(1);
  const int kThreads = 8;
  const int kOps = 30000;
  std::atomic<int> errors{0};
  std::vector<std::thread> threads;
  for (int t = 0; t < kThreads; ++t) {
    threads.emplace_back([&, t] {
      std::string out;
      for (int i = 0; i < kOps; ++i) {
        std::string key = "one:" + std::to_string(t) + ":" + std::to_string(i);
        std::string value = MakeValue(static_cast<uint32_t>(t * 7919 + i));
        m.Set(key, value);
        if (!m.Get(key, &out) || out != value) ++errors;
      }
    });
  }
  for (auto& th : threads) th.join();
  CHECK_EQ(errors.load(), 0);
  CHECK_EQ(m.Size(), static_cast<size_t>(kThreads) * kOps);
  CHECK_EQ(m.ShardSize(0), m.Size());
}

}  // namespace

int main() {
  std::fprintf(stderr, "shard tests\n");
  test::RunTest("basic semantics", TestBasicSemantics);
  test::RunTest("shard count is a power of two", TestShardCountIsPowerOfTwo);
  test::RunTest("differential against std::unordered_map",
                TestDifferentialAgainstStdMap);
  test::RunTest("key distribution across shards",
                TestKeyDistributionAcrossShards);
  test::RunTest("near-identical keys spread", TestNearIdenticalKeysSpread);
  test::RunTest("hash avalanche", TestHashAvalanche);
  test::RunTest("buckets uncorrelated with shards",
                TestBucketsAreNotCorrelatedWithShards);
  test::RunTest("hash table grows and keeps everything",
                TestHashTableGrowsAndKeepsEverything);
  test::RunTest("collision chains", TestCollisionChains);
  test::RunTest("concurrent disjoint keys", TestConcurrentDisjointKeys);
  test::RunTest("concurrent same keys never corrupt",
                TestConcurrentSameKeysNeverCorrupt);
  test::RunTest("concurrent insert/erase/get", TestConcurrentInsertEraseGet);
  test::RunTest("single shard under contention",
                TestSingleShardUnderContention);
  return test::TestMain("shard");
}
