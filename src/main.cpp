// MemCask server entry point.

#include <csignal>
#include <cstdio>
#include <cstdlib>
#include <cctype>
#include <cstring>
#include <ctime>
#include <memory>
#include <string>
#include <thread>

#include "poller.h"
#include "replication.h"
#include "server.h"
#include "shard.h"

namespace {

volatile std::sig_atomic_t g_stop = 0;

void OnSignal(int) { g_stop = 1; }

void Usage(const char* argv0) {
  std::fprintf(stderr,
               "usage: %s [--port N] [--threads N] [--backlog N] [--shards N]\n"
               "       [--memory SIZE] [--repl-log N] [--replicaof N]\n"
               "\n"
               "  --port N      TCP port to listen on (default 7379, 0 = pick "
               "a free one)\n"
               "  --threads N   event loop threads (default: hardware "
               "concurrency)\n"
               "  --backlog N   listen backlog (default 1024)\n"
               "  --shards N    storage stripes, rounded up to a power of "
               "two\n"
               "                (default: 4 per hardware thread)\n"
               "  --memory SIZE total store budget, split evenly across "
               "shards;\n"
               "                accepts k/m/g suffixes, 0 disables eviction "
               "(default 256m)\n"
               "  --repl-log N  op-log ring capacity per shard, in entries;\n"
               "                0 refuses SYNC entirely (default 8192)\n"
               "  --replicaof N follow the primary listening on 127.0.0.1:N\n",
               argv0);
}

// Accepts a plain byte count or one with a k/m/g suffix.
bool ParseSize(const char* s, unsigned long long* out) {
  char* end = nullptr;
  unsigned long long v = std::strtoull(s, &end, 10);
  if (end == s) return false;
  unsigned long long scale = 1;
  if (*end != '\0') {
    char suffix = static_cast<char>(std::tolower(*end));
    if (end[1] != '\0') return false;
    if (suffix == 'k') scale = 1024ull;
    else if (suffix == 'm') scale = 1024ull * 1024;
    else if (suffix == 'g') scale = 1024ull * 1024 * 1024;
    else return false;
  }
  if (v > (~0ull) / scale) return false;
  *out = v * scale;
  return true;
}

bool ParseUInt(const char* s, long* out) {
  char* end = nullptr;
  long v = std::strtol(s, &end, 10);
  if (end == s || *end != '\0' || v < 0) return false;
  *out = v;
  return true;
}

}  // namespace

int main(int argc, char** argv) {
  // A peer that vanishes mid-write would otherwise kill the process; the
  // event loops check send() errors instead.
  std::signal(SIGPIPE, SIG_IGN);
  std::signal(SIGINT, OnSignal);
  std::signal(SIGTERM, OnSignal);

  memcask::ServerOptions opts;
  memcask::ReplicationOptions repl_opts;
  uint16_t primary_port = 0;
  unsigned hw = std::thread::hardware_concurrency();
  opts.threads = hw > 0 ? static_cast<int>(hw) : 4;

  for (int i = 1; i < argc; ++i) {
    std::string arg = argv[i];
    auto need_value = [&](long* dst) {
      if (i + 1 >= argc || !ParseUInt(argv[i + 1], dst)) {
        std::fprintf(stderr, "[memcask] %s needs a non-negative number\n",
                     arg.c_str());
        std::exit(1);
      }
      ++i;
    };
    long v = 0;
    if (arg == "--port") {
      need_value(&v);
      if (v > 65535) { std::fprintf(stderr, "[memcask] port out of range\n"); return 1; }
      opts.port = static_cast<uint16_t>(v);
    } else if (arg == "--threads") {
      need_value(&v);
      if (v < 1) { std::fprintf(stderr, "[memcask] --threads must be >= 1\n"); return 1; }
      opts.threads = static_cast<int>(v);
    } else if (arg == "--backlog") {
      need_value(&v);
      opts.backlog = static_cast<int>(v);
    } else if (arg == "--shards") {
      need_value(&v);
      opts.shards = static_cast<size_t>(v);
    } else if (arg == "--repl-log") {
      need_value(&v);
      repl_opts.log_capacity = static_cast<size_t>(v);
    } else if (arg == "--replicaof") {
      need_value(&v);
      if (v <= 0 || v > 65535) {
        std::fprintf(stderr, "[memcask] --replicaof needs a port\n");
        return 1;
      }
      primary_port = static_cast<uint16_t>(v);
    } else if (arg == "--memory") {
      unsigned long long bytes = 0;
      if (i + 1 >= argc || !ParseSize(argv[i + 1], &bytes)) {
        std::fprintf(stderr, "[memcask] --memory needs a size, e.g. 256m\n");
        return 1;
      }
      ++i;
      opts.memory_bytes = static_cast<size_t>(bytes);
    } else if (arg == "--help" || arg == "-h") {
      Usage(argv[0]);
      return 0;
    } else if (!arg.empty() && arg[0] != '-' && ParseUInt(arg.c_str(), &v) &&
               v <= 65535) {
      opts.port = static_cast<uint16_t>(v);  // legacy positional port
    } else {
      std::fprintf(stderr, "[memcask] unknown option: %s\n", arg.c_str());
      Usage(argv[0]);
      return 1;
    }
  }

  if (primary_port != 0) opts.role = "replica";

  memcask::ShardedMap store(opts.shards, opts.memory_bytes);
  memcask::ReplicationManager repl(&store, repl_opts);
  memcask::Server server(opts, &store,
                         repl_opts.log_capacity > 0 ? &repl : nullptr);

  // A replica follows one primary and serves reads of what it has applied.
  // Chaining is not special-cased: a replica may itself have followers.
  std::unique_ptr<memcask::ReplicaClient> follower;
  if (primary_port != 0) {
    follower = std::make_unique<memcask::ReplicaClient>(&store, primary_port,
                                                        repl_opts);
  }

  std::string budget_text =
      store.EffectiveBudget() == memcask::kUnboundedBudget
          ? std::string("unbounded")
          : std::to_string(store.EffectiveBudget()) + " bytes";

  std::string err;
  if (!server.Start(&err)) {
    std::fprintf(stderr, "[memcask] start failed: %s\n", err.c_str());
    return 1;
  }

  std::fprintf(stderr,
               "[memcask] listening on 127.0.0.1:%u  poller=%s  threads=%d  "
               "shards=%zu  budget=%s\n",
               static_cast<unsigned>(server.port()),
               memcask::Poller::BackendName(), opts.threads,
               store.ShardCount(), budget_text.c_str());
  std::fflush(stderr);

  if (follower) {
    std::fprintf(stderr, "[memcask] following primary on 127.0.0.1:%u\n",
                 static_cast<unsigned>(primary_port));
    follower->Start();
  }

  server.StartAcceptor();

  // The signal handler only flips a flag; all teardown happens here, off the
  // signal stack.
  timespec tick{0, 100 * 1000 * 1000};
  while (!g_stop) nanosleep(&tick, nullptr);

  std::fprintf(stderr, "\n[memcask] shutting down\n");
  if (follower) follower->Stop();
  repl.StopAll();
  server.Stop();

  memcask::StatsSnapshot s = server.Snapshot();
  std::fprintf(stderr,
               "[memcask] served %llu commands over %llu connections "
               "(%llu bytes in, %llu bytes out)\n",
               static_cast<unsigned long long>(s.commands),
               static_cast<unsigned long long>(s.connections_opened),
               static_cast<unsigned long long>(s.bytes_in),
               static_cast<unsigned long long>(s.bytes_out));
  return 0;
}
