#pragma once

// Multithreaded, non-blocking TCP server.
//
// A fixed pool of threads each own a Poller, a set of connections, and their
// read/write buffers; nothing is shared between loops except the store. A
// dedicated acceptor thread accepts and hands each new descriptor to a loop
// round-robin, waking that loop through its Notifier. Connections never move
// between loops after that, so all per-connection state stays single-threaded
// and lock-free.

#include <atomic>
#include <cstdint>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

#include "buffer.h"
#include "commands.h"
#include "net.h"
#include "poller.h"
#include "shard.h"

namespace memcask {

struct ServerOptions {
  uint16_t port = 7379;
  int threads = 4;
  int backlog = 1024;
  bool tcp_nodelay = true;
  // Storage stripes. Zero selects four per hardware thread.
  size_t shards = 0;
  // Total value-store budget in bytes, split evenly across the shards.
  // Zero disables eviction entirely.
  size_t memory_bytes = 256u * 1024 * 1024;
  // Reported by INFO; set to "replica" when following a primary.
  const char* role = "primary";
  // Stop reading from a connection once its pending reply bytes cross this
  // mark, so a client that pipelines without reading cannot grow the server's
  // memory without bound.
  size_t write_high_water = 4u * 1024 * 1024;
  size_t write_low_water = 1u * 1024 * 1024;
};

struct StatsSnapshot {
  uint64_t connections_opened = 0;
  uint64_t connections_closed = 0;
  uint64_t commands = 0;
  uint64_t bytes_in = 0;
  uint64_t bytes_out = 0;
  uint64_t current_connections = 0;
};

class EventLoop;

// One client connection, owned entirely by a single EventLoop.
struct Connection {
  int fd = -1;
  Buffer in;
  Buffer out;
  uint32_t interest = kPollNone;
  bool closed = false;        // scheduled for destruction at end of batch
  bool peer_closed = false;   // read side saw EOF
  bool close_after_write = false;
  bool read_paused = false;   // backpressure: reply buffer over high water
  bool in_read = false;       // reentrancy guard for OnReadable
  bool detached = false;      // fd handed to replication; do not close it
};

// Padded so that two loops' counters never share a cache line.
struct alignas(64) LoopStats {
  std::atomic<uint64_t> connections_opened{0};
  std::atomic<uint64_t> connections_closed{0};
  std::atomic<uint64_t> commands{0};
  std::atomic<uint64_t> bytes_in{0};
  std::atomic<uint64_t> bytes_out{0};
  char pad[64 - (5 * sizeof(std::atomic<uint64_t>)) % 64];
};

class EventLoop {
 public:
  EventLoop(int id, const ServerOptions& opts, const ServerContext& ctx);
  ~EventLoop();

  bool Init(std::string* err);
  void Run();   // blocks until Stop()
  void Stop();

  // Called from the acceptor thread. Takes ownership of `fd`.
  void Handoff(int fd);

  const LoopStats& stats() const { return stats_; }
  size_t connection_count() const { return conns_.size(); }
  int id() const { return id_; }

 private:
  void AdoptPending();
  void Register(int fd);
  void OnEvent(Connection* c, uint32_t flags);
  void OnReadable(Connection* c);
  bool ProcessInput(Connection* c);
  void TryFlush(Connection* c);
  void UpdateInterest(Connection* c);
  void DetachToReplication(Connection* c);
  void ScheduleClose(Connection* c);
  void ReapClosed();

  int id_;
  const ServerOptions& opts_;
  ServerContext ctx_;
  Poller poller_;
  Notifier notifier_;
  std::atomic<bool> running_{false};

  std::mutex pending_mu_;
  std::vector<int> pending_fds_;

  std::unordered_map<int, std::unique_ptr<Connection>> conns_;
  std::vector<Connection*> closing_;
  std::vector<PollEvent> events_;
  LoopStats stats_;
};

class Server {
 public:
  Server(const ServerOptions& opts, ShardedMap* store,
         ReplicationManager* repl = nullptr);
  ~Server();

  // Binds, creates the loops and starts their threads. The acceptor is not
  // started here; call Serve() (blocking) or StartAcceptor() (background).
  bool Start(std::string* err);

  void Serve();            // runs the accept loop in the calling thread
  void StartAcceptor();    // runs the accept loop on its own thread
  void Stop();             // idempotent; unblocks Serve()

  uint16_t port() const { return port_; }
  StatsSnapshot Snapshot() const;
  bool running() const { return running_.load(std::memory_order_acquire); }

 private:
  void AcceptLoop();

  ServerOptions opts_;
  ServerContext ctx_;
  int listen_fd_ = -1;
  uint16_t port_ = 0;
  std::atomic<bool> running_{false};
  Notifier accept_notifier_;
  std::vector<std::unique_ptr<EventLoop>> loops_;
  std::vector<std::thread> loop_threads_;
  std::thread acceptor_thread_;
  size_t next_loop_ = 0;
};

}  // namespace memcask
