// Replication: the op-log ring itself, what a shard records, and whether a
// replica actually reconstructs the primary's state over a real socket.

#include "replication.h"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <csignal>
#include <cstdio>
#include <map>
#include <memory>
#include <random>
#include <string>
#include <thread>
#include <vector>

#include "oplog.h"
#include "server.h"
#include "shard.h"
#include "test_util.h"

using namespace memcask;
using memcask::test::Client;

namespace {

std::map<std::string, std::string> DumpMap(const ShardedMap& m) {
  std::vector<std::pair<std::string, std::string>> entries;
  m.CopyAll(&entries);
  std::map<std::string, std::string> out;
  for (auto& kv : entries) out.emplace(std::move(kv.first), std::move(kv.second));
  return out;
}

// Reports the first difference, so a failure says what diverged rather than
// only that something did.
bool SameContents(const std::map<std::string, std::string>& a,
                  const std::map<std::string, std::string>& b,
                  std::string* detail) {
  if (a.size() != b.size()) {
    *detail = "sizes differ: " + std::to_string(a.size()) + " vs " +
              std::to_string(b.size());
    // Fall through and look for a concrete key too.
  }
  for (const auto& kv : a) {
    auto it = b.find(kv.first);
    if (it == b.end()) {
      *detail += " missing on replica: " + kv.first;
      return false;
    }
    if (it->second != kv.second) {
      *detail += " value differs for " + kv.first;
      return false;
    }
  }
  for (const auto& kv : b) {
    if (a.find(kv.first) == a.end()) {
      *detail += " extra on replica: " + kv.first;
      return false;
    }
  }
  return detail->empty();
}

// ------------------------------------------------------------ ReplicationLog

void TestLogAppendAndRead() {
  ReplicationLog log;
  CHECK(!log.recording());
  CHECK_EQ(log.Append(0, OpType::kSet, "k", "v"), uint64_t{0});
  CHECK_EQ(log.Size(), size_t{0});

  log.StartRecording(8);
  CHECK(log.recording());
  CHECK_EQ(log.Append(3, OpType::kSet, "a", "1"), uint64_t{1});
  CHECK_EQ(log.Append(3, OpType::kSet, "b", "2"), uint64_t{2});
  CHECK_EQ(log.Append(3, OpType::kDel, "a", ""), uint64_t{3});
  CHECK_EQ(log.LastSeq(), uint64_t{3});
  CHECK_EQ(log.FirstSeq(), uint64_t{1});

  std::vector<LogEntry> out;
  CHECK(log.ReadFrom(1, 100, &out) == ReplicationLog::ReadStatus::kOk);
  CHECK_EQ(out.size(), size_t{3});
  CHECK_EQ(out[0].key, std::string("a"));
  CHECK_EQ(out[0].seq, uint64_t{1});
  CHECK_EQ(out[2].key, std::string("a"));
  CHECK(out[2].op == OpType::kDel);
  CHECK_EQ(out[1].shard, size_t{3});

  // Resuming mid-log yields only what follows.
  out.clear();
  CHECK(log.ReadFrom(3, 100, &out) == ReplicationLog::ReadStatus::kOk);
  CHECK_EQ(out.size(), size_t{1});
  CHECK_EQ(out[0].seq, uint64_t{3});

  // One past the end is the normal caught-up case, not an error.
  out.clear();
  CHECK(log.ReadFrom(4, 100, &out) == ReplicationLog::ReadStatus::kOk);
  CHECK_EQ(out.size(), size_t{0});

  // Batches are capped.
  out.clear();
  CHECK(log.ReadFrom(1, 2, &out) == ReplicationLog::ReadStatus::kOk);
  CHECK_EQ(out.size(), size_t{2});
}

// The ring drops the oldest entries rather than growing, and says so when a
// reader asks for something already overwritten.
void TestLogRingWrapsAndReportsFallingBehind() {
  const size_t kCapacity = 16;
  ReplicationLog log;
  log.StartRecording(kCapacity);
  for (int i = 1; i <= 100; ++i) {
    log.Append(0, OpType::kSet, "k" + std::to_string(i), "v");
  }
  CHECK_EQ(log.LastSeq(), uint64_t{100});
  CHECK_EQ(log.Size(), kCapacity);
  CHECK_EQ(log.FirstSeq(), uint64_t{100 - kCapacity + 1});
  CHECK_EQ(log.Dropped(), uint64_t{100 - kCapacity});
  CHECK_EQ(log.Appended(), uint64_t{100});

  std::vector<LogEntry> out;
  CHECK(log.ReadFrom(1, 1000, &out) ==
        ReplicationLog::ReadStatus::kTooFarBehind);
  CHECK_EQ(out.size(), size_t{0});

  CHECK(log.ReadFrom(log.FirstSeq(), 1000, &out) ==
        ReplicationLog::ReadStatus::kOk);
  CHECK_EQ(out.size(), kCapacity);
  CHECK_EQ(out.front().seq, log.FirstSeq());
  CHECK_EQ(out.back().seq, uint64_t{100});
  CHECK_EQ(out.front().key, "k" + std::to_string(100 - kCapacity + 1));

  // Turning recording off and on keeps sequence numbers monotonic, so a
  // reconnecting replica can never see a sequence it already applied.
  log.StopRecording();
  log.StartRecording(kCapacity);
  CHECK_EQ(log.Append(0, OpType::kSet, "next", "v"), uint64_t{101});
  CHECK_EQ(log.FirstSeq(), uint64_t{101});
}

// -------------------------------------------------------- ShardedMap logging

void TestShardRecordsOnlyWhileAttached() {
  ShardedMap m(4);
  m.Set("before", "1");
  size_t shard = m.ShardIndex("before");
  CHECK_EQ(m.ShardLastSeq(shard), uint64_t{0});

  m.AttachReplica(1024);
  CHECK_EQ(m.AttachedReplicas(), 1);
  m.Set("after", "2");
  CHECK(m.ShardLastSeq(m.ShardIndex("after")) > 0);

  // Reference counted: a second replica must not disturb the first.
  m.AttachReplica(1024);
  CHECK_EQ(m.AttachedReplicas(), 2);
  m.DetachReplica();
  CHECK_EQ(m.AttachedReplicas(), 1);
  m.Set("still-logged", "3");
  std::vector<LogEntry> out;
  CHECK(m.ReadLog(m.ShardIndex("still-logged"), 1, 100, &out) ==
        ReplicationLog::ReadStatus::kOk);
  CHECK(!out.empty());

  m.DetachReplica();
  CHECK_EQ(m.AttachedReplicas(), 0);
  uint64_t last = m.ShardLastSeq(m.ShardIndex("quiet"));
  m.Set("quiet", "4");
  CHECK_EQ(m.ShardLastSeq(m.ShardIndex("quiet")), last);
}

void TestShardLogsSetsDeletesAndEvictions() {
  // A budget with room for only a couple of entries per shard.
  const size_t kPerShard = 2 * (kEntryOverhead + 8 + 8);
  ShardedMap m(2, kPerShard * 2);
  m.AttachReplica(1024);

  // Deleting a key that is not there records nothing: there is nothing for a
  // replica to do.
  CHECK(!m.Erase("ghost"));
  uint64_t total = 0;
  for (size_t i = 0; i < m.ShardCount(); ++i) total += m.ShardLastSeq(i);
  CHECK_EQ(total, uint64_t{0});

  // Fill one shard past its budget and confirm the evictions were recorded as
  // deletes; a replica that never hears about them keeps serving dead keys.
  std::vector<std::string> keys;
  for (int i = 0; keys.size() < 12; ++i) {
    std::string k = "ev" + std::to_string(i) + "aaaa";
    if (m.ShardIndex(k) == 0) keys.push_back(k);
  }
  for (const auto& k : keys) CHECK(m.Set(k, "12345678"));

  std::vector<LogEntry> out;
  CHECK(m.ReadLog(0, 1, 1000, &out) == ReplicationLog::ReadStatus::kOk);
  size_t sets = 0, dels = 0;
  for (const LogEntry& e : out) {
    if (e.op == OpType::kSet) ++sets;
    else ++dels;
  }
  CHECK_EQ(sets, keys.size());
  CHECK(dels > 0);
  CHECK_EQ(dels, static_cast<size_t>(m.Evictions()));

  // Replaying the log from empty must reproduce the shard exactly.
  ShardedMap replay(2);
  for (const LogEntry& e : out) {
    if (e.op == OpType::kSet) replay.Set(e.key, e.value);
    else replay.Erase(e.key);
  }
  std::string detail;
  CHECK(SameContents(DumpMap(m), DumpMap(replay), &detail));
  if (!detail.empty()) std::fprintf(stderr, "    %s\n", detail.c_str());
  m.DetachReplica();
}

void TestSnapshotMatchesLogBoundary() {
  ShardedMap m(4);
  m.AttachReplica(1024);
  for (int i = 0; i < 500; ++i) m.Set("snap" + std::to_string(i), "v");

  size_t counted = 0;
  for (size_t i = 0; i < m.ShardCount(); ++i) {
    uint64_t resume = 0;
    std::vector<std::pair<std::string, std::string>> entries;
    m.SnapshotShard(i, &resume, &entries);
    counted += entries.size();
    // The tail resumes exactly one past whatever the snapshot already
    // contains, so nothing is skipped and nothing is applied twice.
    CHECK_EQ(resume, m.ShardLastSeq(i) + 1);
    std::vector<LogEntry> after;
    CHECK(m.ReadLog(i, resume, 100, &after) ==
          ReplicationLog::ReadStatus::kOk);
    CHECK_EQ(after.size(), size_t{0});
  }
  CHECK_EQ(counted, m.Size());
  m.DetachReplica();
}

// ------------------------------------------------------------- end to end

// A primary server plus an in-process replica following it over a socket.
struct Pair {
  explicit Pair(ReplicationOptions ro = ReplicationOptions(),
                size_t primary_memory = 0, int threads = 2,
                size_t shards = 8)
      : repl_opts(ro),
        primary_store(shards, primary_memory),
        replica_store(shards, 0),
        manager(&primary_store, repl_opts) {
    opts.port = 0;
    opts.threads = threads;
    server = std::make_unique<Server>(opts, &primary_store, &manager);
    std::string err;
    started = server->Start(&err);
    if (!started) std::fprintf(stderr, "primary start failed: %s\n", err.c_str());
    server->StartAcceptor();
    follower = std::make_unique<ReplicaClient>(&replica_store, server->port(),
                                               repl_opts);
  }

  ~Pair() {
    if (follower) follower->Stop();
    manager.StopAll();
    server->Stop();
  }

  void StartFollowing() { follower->Start(); }

  // Waits until the replica has applied every sequence the primary has
  // recorded on every shard. Returns false on timeout.
  bool WaitForCatchUp(int timeout_ms = 15000) {
    auto deadline = std::chrono::steady_clock::now() +
                    std::chrono::milliseconds(timeout_ms);
    for (;;) {
      std::vector<uint64_t> primary_seqs;
      for (size_t i = 0; i < primary_store.ShardCount(); ++i) {
        primary_seqs.push_back(primary_store.ShardLastSeq(i));
      }
      ReplicaClient::Status st = follower->GetStatus();
      if (st.snapshot_done && st.applied_seqs.size() == primary_seqs.size()) {
        bool caught_up = true;
        for (size_t i = 0; i < primary_seqs.size(); ++i) {
          if (st.applied_seqs[i] < primary_seqs[i]) caught_up = false;
        }
        if (caught_up) return true;
      }
      if (std::chrono::steady_clock::now() > deadline) return false;
      std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
  }

  ReplicationOptions repl_opts;
  ServerOptions opts;
  ShardedMap primary_store;
  ShardedMap replica_store;
  ReplicationManager manager;
  std::unique_ptr<Server> server;
  std::unique_ptr<ReplicaClient> follower;
  bool started = false;
};

// The replica starts from nothing and must end up holding exactly what the
// primary holds: snapshot first, then the tail.
void TestReplicaReconstructsState() {
  Pair p;
  CHECK(p.started);

  // Written before the replica connects, so these can only arrive via the
  // snapshot.
  for (int i = 0; i < 2000; ++i) {
    p.primary_store.Set("pre:" + std::to_string(i),
                        "value-" + std::to_string(i));
  }
  p.StartFollowing();
  CHECK(p.WaitForCatchUp());

  // Written after the replica connected, so these can only arrive via the
  // tail.
  for (int i = 0; i < 2000; ++i) {
    p.primary_store.Set("post:" + std::to_string(i),
                        "tail-" + std::to_string(i));
  }
  CHECK(p.WaitForCatchUp());

  std::string detail;
  bool same = SameContents(DumpMap(p.primary_store), DumpMap(p.replica_store),
                           &detail);
  if (!same) std::fprintf(stderr, "    %s\n", detail.c_str());
  CHECK(same);
  CHECK_EQ(p.replica_store.Size(), size_t{4000});

  ReplicaClient::Status st = p.follower->GetStatus();
  std::fprintf(stderr,
               "    snapshot carried %llu keys, tail applied %llu entries\n",
               static_cast<unsigned long long>(st.snapshot_keys),
               static_cast<unsigned long long>(st.applied));
  CHECK_EQ(st.snapshot_keys, uint64_t{2000});
  CHECK(st.applied >= 2000);
}

// Deletes and overwrites have to propagate, or the replica silently keeps
// serving data the primary no longer has.
void TestDeletesAndOverwritesPropagate() {
  Pair p;
  p.StartFollowing();
  CHECK(p.WaitForCatchUp());

  for (int i = 0; i < 500; ++i) p.primary_store.Set("k" + std::to_string(i), "v1");
  CHECK(p.WaitForCatchUp());
  CHECK_EQ(p.replica_store.Size(), size_t{500});

  for (int i = 0; i < 250; ++i) p.primary_store.Erase("k" + std::to_string(i));
  for (int i = 250; i < 500; ++i) {
    p.primary_store.Set("k" + std::to_string(i), "v2");
  }
  CHECK(p.WaitForCatchUp());

  CHECK_EQ(p.replica_store.Size(), size_t{250});
  std::string out;
  CHECK(!p.replica_store.Get("k0", &out));
  CHECK(p.replica_store.Get("k400", &out));
  CHECK_EQ(out, std::string("v2"));

  std::string detail;
  bool same = SameContents(DumpMap(p.primary_store), DumpMap(p.replica_store),
                           &detail);
  if (!same) std::fprintf(stderr, "    %s\n", detail.c_str());
  CHECK(same);
}

// Eviction on the primary is a state change like any other. A replica that
// does not hear about it diverges without either side noticing.
void TestEvictionsPropagate() {
  const size_t kShards = 8;
  const size_t kPerShard = 24 * (kEntryOverhead + 16 + 64);
  Pair p(ReplicationOptions(), kPerShard * kShards, 2, kShards);
  p.StartFollowing();
  CHECK(p.WaitForCatchUp());

  std::string value(64, 'x');
  const int kKeys = 3000;
  for (int i = 0; i < kKeys; ++i) {
    p.primary_store.Set("evict:" + std::to_string(i), value);
  }
  CHECK(p.WaitForCatchUp());

  std::fprintf(stderr,
               "    primary kept %zu of %d keys after %llu evictions; replica "
               "holds %zu\n",
               p.primary_store.Size(), kKeys,
               static_cast<unsigned long long>(p.primary_store.Evictions()),
               p.replica_store.Size());
  CHECK(p.primary_store.Evictions() > 0);
  CHECK(p.primary_store.Size() < static_cast<size_t>(kKeys));

  // The replica has no budget of its own, so anything extra it holds came
  // from a missed eviction.
  std::string detail;
  bool same = SameContents(DumpMap(p.primary_store), DumpMap(p.replica_store),
                           &detail);
  if (!same) std::fprintf(stderr, "    %s\n", detail.c_str());
  CHECK(same);
}

// Writes from many threads at once, streaming while they run. Per-shard logs
// give no cross-shard order, but every key lives in one shard for its whole
// life, so per-key order is preserved and the final states must agree.
void TestConcurrentWritesConverge() {
  Pair p(ReplicationOptions(), 0, 4, 16);
  p.StartFollowing();
  CHECK(p.WaitForCatchUp());

  const int kThreads = 6;
  const int kOps = 4000;
  std::vector<std::thread> threads;
  for (int t = 0; t < kThreads; ++t) {
    threads.emplace_back([&, t] {
      std::mt19937 rng(static_cast<unsigned>(t) * 17 + 3);
      for (int i = 0; i < kOps; ++i) {
        // Each thread owns its own keys, so the final value of every key is
        // determined even though the interleaving is not.
        std::string key = "c" + std::to_string(t) + ":" + std::to_string(rng() % 500);
        if (rng() % 5 == 0) {
          p.primary_store.Erase(key);
        } else {
          p.primary_store.Set(key, "t" + std::to_string(t) + "-" +
                                       std::to_string(i));
        }
      }
    });
  }
  for (auto& th : threads) th.join();
  CHECK(p.WaitForCatchUp());

  std::string detail;
  bool same = SameContents(DumpMap(p.primary_store), DumpMap(p.replica_store),
                           &detail);
  if (!same) std::fprintf(stderr, "    %s\n", detail.c_str());
  CHECK(same);
  std::fprintf(stderr, "    %d threads x %d ops converged on %zu keys\n",
               kThreads, kOps, p.replica_store.Size());
}

// A replica that falls off the end of the bounded log is dropped rather than
// allowed to grow the primary's memory, and must recover by resyncing.
void TestFallingBehindTriggersResync() {
  ReplicationOptions ro;
  ro.log_capacity = 2;      // overflows almost immediately
  ro.batch_entries = 1;     // one entry per shard per round
  ro.batch_window_ms = 20;  // and a long pause between rounds
  Pair p(ro, 0, 2, 8);
  p.StartFollowing();

  // Wait for the first snapshot so the session is really streaming.
  auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
  while (!p.follower->GetStatus().snapshot_done &&
         std::chrono::steady_clock::now() < deadline) {
    std::this_thread::sleep_for(std::chrono::milliseconds(5));
  }

  for (int i = 0; i < 20000; ++i) {
    p.primary_store.Set("fast:" + std::to_string(i % 3000), "v");
  }

  // Give the drop-and-resync cycle time to happen, then stop writing so the
  // replica can converge.
  deadline = std::chrono::steady_clock::now() + std::chrono::seconds(20);
  bool saw_failure = false;
  while (std::chrono::steady_clock::now() < deadline) {
    if (p.manager.Snapshot().resync_failures > 0) {
      saw_failure = true;
      break;
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(10));
  }
  CHECK(saw_failure);
  CHECK(p.manager.Snapshot().resync_failures > 0);

  // Once writes stop, the resync path has to leave the replica correct.
  CHECK(p.WaitForCatchUp(30000));

  ReplicationStats rs = p.manager.Snapshot();
  ReplicaClient::Status st = p.follower->GetStatus();
  std::fprintf(stderr,
               "    log capacity %zu: %llu replicas dropped for falling "
               "behind, %llu reconnects, converged on %zu keys\n",
               ro.log_capacity,
               static_cast<unsigned long long>(rs.resync_failures),
               static_cast<unsigned long long>(st.connects),
               p.replica_store.Size());
  // Catching up after being dropped is only possible through a reconnect.
  CHECK(st.connects > 1);

  std::string detail;
  bool same = SameContents(DumpMap(p.primary_store), DumpMap(p.replica_store),
                           &detail);
  if (!same) std::fprintf(stderr, "    %s\n", detail.c_str());
  CHECK(same);
}

// SYNC hands the descriptor off to a replication thread. The loop it came
// from has to go on serving other clients while that stream runs.
void TestSyncDoesNotBlockTheEventLoop() {
  Pair p(ReplicationOptions(), 0, 1, 8);  // a single loop thread
  for (int i = 0; i < 20000; ++i) {
    p.primary_store.Set("bulk:" + std::to_string(i), std::string(200, 'v'));
  }

  Client ordinary;
  CHECK(ordinary.Connect(p.server->port()));
  CHECK_EQ(ordinary.Command({"PING"}), std::string("+PONG"));

  p.StartFollowing();

  // While the snapshot streams, the one and only event loop must stay
  // responsive to a normal client.
  int served = 0;
  for (int i = 0; i < 200; ++i) {
    if (ordinary.Command({"SET", "live:" + std::to_string(i), "v"}) == "+OK") {
      ++served;
    }
  }
  CHECK_EQ(served, 200);
  CHECK(p.WaitForCatchUp());

  std::string detail;
  bool same = SameContents(DumpMap(p.primary_store), DumpMap(p.replica_store),
                           &detail);
  if (!same) std::fprintf(stderr, "    %s\n", detail.c_str());
  CHECK(same);

  std::string info = ordinary.Command({"REPLINFO"});
  CHECK(info.find("replication:enabled") != std::string::npos);
  CHECK(info.find("connected_replicas:1") != std::string::npos);
  CHECK(info.find("recording:yes") != std::string::npos);
}

// With no replica attached the write path must not be paying for an op-log
// nobody reads.
void TestNoRecordingWithoutReplicas() {
  Pair p;
  CHECK_EQ(p.primary_store.AttachedReplicas(), 0);
  for (int i = 0; i < 100; ++i) p.primary_store.Set("q" + std::to_string(i), "v");
  uint64_t total = 0;
  for (size_t i = 0; i < p.primary_store.ShardCount(); ++i) {
    total += p.primary_store.ShardLastSeq(i);
  }
  CHECK_EQ(total, uint64_t{0});

  Client c;
  CHECK(c.Connect(p.server->port()));
  std::string info = c.Command({"REPLINFO"});
  CHECK(info.find("connected_replicas:0") != std::string::npos);
  CHECK(info.find("recording:no") != std::string::npos);

  // The replica attaches, streams, and detaching turns recording back off.
  p.StartFollowing();
  CHECK(p.WaitForCatchUp());
  CHECK_EQ(p.primary_store.AttachedReplicas(), 1);
  p.follower->Stop();

  auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
  while (p.primary_store.AttachedReplicas() != 0 &&
         std::chrono::steady_clock::now() < deadline) {
    std::this_thread::sleep_for(std::chrono::milliseconds(10));
  }
  CHECK_EQ(p.primary_store.AttachedReplicas(), 0);
}

// A server started with --repl-log 0 has no manager at all and must say so
// rather than half-accepting a replica.
void TestSyncRefusedWhenDisabled() {
  ServerOptions opts;
  opts.port = 0;
  opts.threads = 1;
  ShardedMap store(4);
  Server server(opts, &store, nullptr);
  std::string err;
  CHECK(server.Start(&err));
  server.StartAcceptor();

  Client c;
  CHECK(c.Connect(server.port()));
  std::string r = c.Command({"SYNC"});
  CHECK(r.rfind("-ERR replication is disabled", 0) == 0);
  CHECK_EQ(c.Command({"PING"}), std::string("+PONG"));
  CHECK(c.Command({"REPLINFO"}).find("replication:disabled") !=
        std::string::npos);
  server.Stop();
}

}  // namespace

int main() {
  std::signal(SIGPIPE, SIG_IGN);
  std::fprintf(stderr, "replication tests\n");
  test::RunTest("log append and read", TestLogAppendAndRead);
  test::RunTest("log ring wraps and reports falling behind",
                TestLogRingWrapsAndReportsFallingBehind);
  test::RunTest("shard records only while attached",
                TestShardRecordsOnlyWhileAttached);
  test::RunTest("shard logs sets, deletes and evictions",
                TestShardLogsSetsDeletesAndEvictions);
  test::RunTest("snapshot matches log boundary", TestSnapshotMatchesLogBoundary);
  test::RunTest("replica reconstructs state", TestReplicaReconstructsState);
  test::RunTest("deletes and overwrites propagate",
                TestDeletesAndOverwritesPropagate);
  test::RunTest("evictions propagate", TestEvictionsPropagate);
  test::RunTest("concurrent writes converge", TestConcurrentWritesConverge);
  test::RunTest("falling behind triggers resync",
                TestFallingBehindTriggersResync);
  test::RunTest("sync does not block the event loop",
                TestSyncDoesNotBlockTheEventLoop);
  test::RunTest("no recording without replicas", TestNoRecordingWithoutReplicas);
  test::RunTest("sync refused when disabled", TestSyncRefusedWhenDisabled);
  return test::TestMain("replication");
}
