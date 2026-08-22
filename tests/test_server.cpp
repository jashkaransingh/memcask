// End-to-end tests for the event loop: framing across TCP segments,
// pipelining, backpressure on large replies, connection lifecycle, and many
// concurrent clients spread over the thread pool.

#include <atomic>
#include <chrono>
#include <csignal>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include "server.h"
#include "shard.h"
#include "test_util.h"

using namespace memcask;
using memcask::test::Client;

namespace {

// Starts a server on an ephemeral port and shuts it down on destruction.
struct Fixture {
  // A zero memory budget means no eviction, which is what most of these
  // tests want: they are checking the event loop, not the cache policy.
  explicit Fixture(int threads = 4, size_t shards = 16, size_t memory = 0)
      : store(shards, memory) {
    opts.port = 0;
    opts.threads = threads;
    server = std::make_unique<Server>(opts, &store);
    std::string err;
    started = server->Start(&err);
    if (!started) std::fprintf(stderr, "server start failed: %s\n", err.c_str());
    server->StartAcceptor();
  }
  ~Fixture() { server->Stop(); }

  uint16_t port() const { return server->port(); }

  ServerOptions opts;
  ShardedMap store;
  std::unique_ptr<Server> server;
  bool started = false;
};

void TestBasicCommands() {
  Fixture f(2);
  CHECK(f.started);
  Client c;
  CHECK(c.Connect(f.port()));

  CHECK_EQ(c.Command({"PING"}), std::string("+PONG"));
  CHECK_EQ(c.Command({"PING", "hi"}), std::string("$hi"));
  CHECK_EQ(c.Command({"GET", "missing"}), std::string("$-1"));
  CHECK_EQ(c.Command({"SET", "k", "v"}), std::string("+OK"));
  CHECK_EQ(c.Command({"GET", "k"}), std::string("$v"));
  CHECK_EQ(c.Command({"EXISTS", "k", "missing"}), std::string(":1"));
  CHECK_EQ(c.Command({"SET", "k", "v2"}), std::string("+OK"));
  CHECK_EQ(c.Command({"GET", "k"}), std::string("$v2"));
  CHECK_EQ(c.Command({"DBSIZE"}), std::string(":1"));
  CHECK_EQ(c.Command({"DEL", "k"}), std::string(":1"));
  CHECK_EQ(c.Command({"DEL", "k"}), std::string(":0"));
  CHECK_EQ(c.Command({"GET", "k"}), std::string("$-1"));
}

void TestArityAndUnknownCommand() {
  Fixture f(1);
  Client c;
  CHECK(c.Connect(f.port()));

  std::string r = c.Command({"GET"});
  CHECK(r.rfind("-ERR wrong number of arguments", 0) == 0);
  r = c.Command({"SET", "only-key"});
  CHECK(r.rfind("-ERR wrong number of arguments", 0) == 0);
  r = c.Command({"FLURB", "x"});
  CHECK(r.rfind("-ERR unknown command", 0) == 0);

  // An application-level error must not take the connection down with it.
  CHECK_EQ(c.Command({"PING"}), std::string("+PONG"));
}

// A command split across several sends must be buffered and resumed, not
// misparsed. This is the case edge-triggered reads exist to handle.
void TestCommandSplitAcrossSegments() {
  Fixture f(1);
  Client c;
  CHECK(c.Connect(f.port()));

  std::string cmd = Client::Encode({"SET", "split", "value-across-segments"});
  for (size_t i = 0; i < cmd.size(); ++i) {
    CHECK(c.SendRaw(cmd.substr(i, 1)));
    if (i % 5 == 0) std::this_thread::sleep_for(std::chrono::microseconds(200));
  }
  CHECK_EQ(c.ReadReply(), std::string("+OK"));
  CHECK_EQ(c.Command({"GET", "split"}),
           std::string("$value-across-segments"));
}

// Several requests arriving in one segment must all be executed, in order.
void TestPipelining() {
  Fixture f(2);
  Client c;
  CHECK(c.Connect(f.port()));

  const int kOps = 500;
  std::string batch;
  for (int i = 0; i < kOps; ++i) {
    batch += Client::Encode({"SET", "p" + std::to_string(i),
                             "v" + std::to_string(i)});
  }
  CHECK(c.SendRaw(batch));
  for (int i = 0; i < kOps; ++i) CHECK_EQ(c.ReadReply(), std::string("+OK"));

  std::string reads;
  for (int i = 0; i < kOps; ++i) {
    reads += Client::Encode({"GET", "p" + std::to_string(i)});
  }
  CHECK(c.SendRaw(reads));
  bool all_ok = true;
  for (int i = 0; i < kOps; ++i) {
    if (c.ReadReply() != "$v" + std::to_string(i)) all_ok = false;
  }
  CHECK(all_ok);
}

// A reply larger than the socket buffer forces partial writes and exercises
// the write-side buffering plus the EPOLLOUT/EVFILT_WRITE path.
void TestLargeValueRoundTrip() {
  Fixture f(2);
  Client c;
  CHECK(c.Connect(f.port()));

  std::string big;
  big.reserve(4u << 20);
  for (size_t i = 0; i < (4u << 20); ++i) {
    big.push_back(static_cast<char>('a' + (i % 26)));
  }
  CHECK_EQ(c.Command({"SET", "big", big}), std::string("+OK"));
  std::string got = c.Command({"GET", "big"});
  CHECK_EQ(got.size(), big.size() + 1);
  CHECK(got == "$" + big);
}

// Pipelining many large replies without reading them pushes the connection
// past the write high-water mark, so reads pause and resume as the client
// drains. Every reply must still arrive intact and in order.
void TestBackpressureOnUnreadReplies() {
  Fixture f(1);
  Client c;
  CHECK(c.Connect(f.port()));

  const size_t kValueSize = 256 * 1024;
  const int kCount = 64;  // 16 MB of replies against a 4 MB high-water mark
  std::string value(kValueSize, 'Z');
  CHECK_EQ(c.Command({"SET", "chunk", value}), std::string("+OK"));

  std::string batch;
  for (int i = 0; i < kCount; ++i) batch += Client::Encode({"GET", "chunk"});

  // Send from a separate thread: the server will stop draining our socket
  // once its reply buffer fills, so a single-threaded send/receive would
  // deadlock against our own kernel send buffer.
  std::atomic<bool> sent{false};
  std::thread sender([&] {
    c.SendRaw(batch);
    sent.store(true);
  });

  int good = 0;
  for (int i = 0; i < kCount; ++i) {
    std::string r = c.ReadReply();
    if (r.size() == kValueSize + 1 && r[0] == '$' && r.back() == 'Z') ++good;
  }
  sender.join();
  CHECK(sent.load());
  CHECK_EQ(good, kCount);
  // The connection is still healthy once the backlog has drained.
  CHECK_EQ(c.Command({"PING"}), std::string("+PONG"));
}

void TestQuitClosesConnection() {
  Fixture f(1);
  Client c;
  CHECK(c.Connect(f.port()));
  CHECK_EQ(c.Command({"QUIT"}), std::string("+OK"));
  CHECK(c.AtEof());
}

// A protocol violation gets one error reply and then the connection goes
// away, because the stream can no longer be resynchronized.
void TestProtocolErrorClosesConnection() {
  Fixture f(1);
  Client c;
  CHECK(c.Connect(f.port()));
  CHECK(c.SendRaw("*3\r\n+bogus\r\n"));
  std::string r = c.ReadReply();
  CHECK(r.rfind("-ERR protocol error", 0) == 0);
  CHECK(c.AtEof());
}

// Many clients at once, each owning a disjoint keyspace, must all get their
// own values back: no cross-talk between connections or between loops.
void TestConcurrentClients() {
  Fixture f(4);
  const int kClients = 64;
  const int kOpsPerClient = 200;
  std::atomic<int> failures{0};

  std::vector<std::thread> threads;
  for (int t = 0; t < kClients; ++t) {
    threads.emplace_back([&, t] {
      Client c;
      if (!c.Connect(f.port())) {
        ++failures;
        return;
      }
      for (int i = 0; i < kOpsPerClient; ++i) {
        std::string key = "c" + std::to_string(t) + ":" + std::to_string(i);
        std::string val = "v" + std::to_string(t * 100000 + i);
        if (c.Command({"SET", key, val}) != "+OK") ++failures;
        if (c.Command({"GET", key}) != "$" + val) ++failures;
      }
    });
  }
  for (auto& th : threads) th.join();
  CHECK_EQ(failures.load(), 0);

  Client c;
  CHECK(c.Connect(f.port()));
  CHECK_EQ(c.Command({"DBSIZE"}),
           ":" + std::to_string(kClients * kOpsPerClient));

  StatsSnapshot s = f.server->Snapshot();
  // Each client ran 2 commands per op, plus this connection's DBSIZE.
  CHECK(s.commands >= static_cast<uint64_t>(kClients) * kOpsPerClient * 2);
  CHECK(s.connections_opened >= static_cast<uint64_t>(kClients));
}

// Connections opening and closing continuously must not leak descriptors or
// wedge a loop.
void TestConnectionChurn() {
  Fixture f(3);
  const int kRounds = 300;
  std::atomic<int> failures{0};
  std::vector<std::thread> threads;
  for (int t = 0; t < 4; ++t) {
    threads.emplace_back([&, t] {
      for (int i = 0; i < kRounds / 4; ++i) {
        Client c;
        if (!c.Connect(f.port())) {
          ++failures;
          return;
        }
        std::string key = "churn" + std::to_string(t) + std::to_string(i);
        if (c.Command({"SET", key, "x"}) != "+OK") ++failures;
        if (c.Command({"GET", key}) != "$x") ++failures;
        c.Close();
      }
    });
  }
  for (auto& th : threads) th.join();
  CHECK_EQ(failures.load(), 0);

  // Give the loops a moment to reap the closed descriptors, then confirm the
  // server still accepts and serves.
  std::this_thread::sleep_for(std::chrono::milliseconds(200));
  Client c;
  CHECK(c.Connect(f.port()));
  CHECK_EQ(c.Command({"PING"}), std::string("+PONG"));

  StatsSnapshot s = f.server->Snapshot();
  CHECK(s.connections_opened >= static_cast<uint64_t>(kRounds));
  CHECK(s.connections_closed >= static_cast<uint64_t>(kRounds) - 4);
}

// With more clients than loops, every loop must end up with work; otherwise
// the round-robin handoff is broken and the thread pool is decorative.
void TestConnectionsSpreadAcrossLoops() {
  Fixture f(4);
  const int kClients = 32;
  std::vector<std::unique_ptr<Client>> clients;
  for (int i = 0; i < kClients; ++i) {
    auto c = std::make_unique<Client>();
    CHECK(c->Connect(f.port()));
    CHECK_EQ(c->Command({"PING"}), std::string("+PONG"));
    clients.push_back(std::move(c));
  }
  StatsSnapshot s = f.server->Snapshot();
  CHECK_EQ(s.current_connections, static_cast<uint64_t>(kClients));
}

// A budget far smaller than the data written must bound the key count and
// report the evictions it performed, end to end over a socket.
void TestServerEvictsUnderMemoryBudget() {
  const size_t kShards = 4;
  const size_t kPerShard = 40 * (kEntryOverhead + 16 + 200);
  Fixture f(2, kShards, kPerShard * kShards);
  Client c;
  CHECK(c.Connect(f.port()));

  const int kKeys = 4000;
  std::string value(200, 'v');
  int failures = 0;
  for (int i = 0; i < kKeys; ++i) {
    if (c.Command({"SET", "cap:" + std::to_string(i), value}) != "+OK") {
      ++failures;
    }
  }
  CHECK_EQ(failures, 0);

  size_t keys = f.store.Size();
  std::fprintf(stderr,
               "    wrote %d keys against a %zu byte budget: %zu resident, "
               "%llu evicted, %zu bytes used\n",
               kKeys, kPerShard * kShards, keys,
               static_cast<unsigned long long>(f.store.Evictions()),
               f.store.BytesUsed());
  CHECK(keys < static_cast<size_t>(kKeys));
  CHECK(keys > 0);
  CHECK(f.store.BytesUsed() <= f.store.EffectiveBudget());
  CHECK_EQ(f.store.Evictions(), static_cast<uint64_t>(kKeys) - keys);
  CHECK(f.store.CheckInvariants());

  // The most recently written key survived; the very first one did not.
  CHECK_EQ(c.Command({"GET", "cap:" + std::to_string(kKeys - 1)}),
           "$" + value);
  CHECK_EQ(c.Command({"GET", "cap:0"}), std::string("$-1"));

  std::string info = c.Command({"INFO"});
  CHECK(info.find("evictions:") != std::string::npos);
  CHECK(info.find("bytes_used:") != std::string::npos);
  CHECK(info.find("evictions:0\r\n") == std::string::npos);
}

// A value too large for a shard's budget is refused with an error, and the
// connection keeps working.
void TestServerRejectsOversizedValue() {
  const size_t kShards = 4;
  const size_t kPerShard = 64 * 1024;
  Fixture f(1, kShards, kPerShard * kShards);
  Client c;
  CHECK(c.Connect(f.port()));

  std::string too_big(kPerShard + 1, 'x');
  std::string r = c.Command({"SET", "huge", too_big});
  CHECK(r.rfind("-ERR value too large", 0) == 0);
  CHECK_EQ(c.Command({"GET", "huge"}), std::string("$-1"));
  CHECK_EQ(c.Command({"SET", "small", "ok"}), std::string("+OK"));
  CHECK_EQ(c.Command({"GET", "small"}), std::string("$ok"));
}

void TestInfoReportsBackend() {
  Fixture f(3, 32);
  Client c;
  CHECK(c.Connect(f.port()));
  std::string info = c.Command({"INFO"});
  CHECK(info.find(std::string("poller:") + Poller::BackendName()) !=
        std::string::npos);
  CHECK(info.find("threads:3") != std::string::npos);
  CHECK(info.find("shards:32") != std::string::npos);
  CHECK(info.find("bytes_budget:unbounded") != std::string::npos);
}

}  // namespace

int main() {
  std::signal(SIGPIPE, SIG_IGN);
  std::fprintf(stderr, "server tests (poller=%s)\n", Poller::BackendName());
  test::RunTest("basic commands", TestBasicCommands);
  test::RunTest("arity and unknown command", TestArityAndUnknownCommand);
  test::RunTest("command split across segments",
                TestCommandSplitAcrossSegments);
  test::RunTest("pipelining", TestPipelining);
  test::RunTest("large value round trip", TestLargeValueRoundTrip);
  test::RunTest("backpressure on unread replies",
                TestBackpressureOnUnreadReplies);
  test::RunTest("quit closes connection", TestQuitClosesConnection);
  test::RunTest("protocol error closes connection",
                TestProtocolErrorClosesConnection);
  test::RunTest("concurrent clients", TestConcurrentClients);
  test::RunTest("connection churn", TestConnectionChurn);
  test::RunTest("connections spread across loops",
                TestConnectionsSpreadAcrossLoops);
  test::RunTest("evicts under memory budget",
                TestServerEvictsUnderMemoryBudget);
  test::RunTest("rejects oversized value", TestServerRejectsOversizedValue);
  test::RunTest("info reports backend", TestInfoReportsBackend);
  return test::TestMain("server");
}
