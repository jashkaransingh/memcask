#pragma once

// Asynchronous op-log replication.
//
// The goal
//
//   Let one or more read replicas follow a primary, so reads can fan out and
//   so a primary failure does not take the whole dataset with it.
//
// Ship the operations, not the state
//
//   Every mutation is appended to its shard's op-log as it is applied (see
//   oplog.h). A replica streams entries in order and applies them. Because
//   every operation is a blind overwrite or a delete, replaying the same
//   prefix twice is harmless, which is what makes reconnect-and-resume
//   simple. Steady-state bandwidth is proportional to the write rate rather
//   than to the dataset size.
//
//   Evictions are replicated as deletes. A replica that never hears about an
//   eviction goes on serving a key the primary has already forgotten, and the
//   two diverge silently.
//
// Why asynchronous, and what it costs
//
//   The primary appends under the shard lock it already holds and returns
//   success immediately, without waiting for any replica. Everything else
//   happens on a per-replica thread that the event loop never touches: when a
//   connection issues SYNC, its descriptor is removed from that loop's poller
//   and handed to a session thread, so no amount of replica slowness can stall
//   the loop serving ordinary clients.
//
//   Synchronous replication would instead put a network round trip on the
//   critical path of every write, which would dominate the latency the epoll
//   and sharding work exists to achieve. Async keeps writes fast and accepts
//   the consequences: replicas lag, reads from a replica are eventually
//   consistent, and a primary that dies with un-shipped entries loses those
//   writes. For a cache that is a reasonable bargain. For a system of record
//   it would not be.
//
// Full resync, then tail
//
//   A replica starts from nothing, so it first needs a snapshot. Each shard is
//   copied under its own lock together with the sequence number its tail
//   should resume from, both read in the same critical section so no mutation
//   can slip between them. Writers to one shard stall only while that shard is
//   copied, and there is no cross-shard instant to be consistent about: a key
//   lives in exactly one shard, so a per-shard-consistent snapshot plus that
//   shard's tail reproduces every key exactly.
//
//   A replica that falls so far behind that the bounded log has overwritten
//   its cursor is dropped with an error rather than being allowed to grow the
//   primary's memory without limit. It reconnects and resyncs from scratch.
//
// Batching and heartbeats
//
//   One network write per operation would be brutal, so entries are coalesced
//   into batches bounded by an entry count and by a small time window. That
//   window is also what keeps the write path free of any wakeup cost: nothing
//   signals the session thread, it simply polls the logs on its own schedule.
//   Replication lag is therefore bounded below by that window. An idle stream
//   sends periodic heartbeats so a dead peer is noticed.
//
// Out of scope
//
//   Failover. Automatic promotion needs consensus to avoid split-brain, and
//   that is a much larger project than replication itself.
//
// Wire format
//
//   All frames are RESP arrays, so both ends reuse the ordinary parser.
//
//     replica -> primary   SYNC
//                          REPLACK <shard> <seq>
//
//     primary -> replica   REPLSTART <shard_count>
//                          SNAP <shard> <key> <value>
//                          SNAPEND <shard> <resume_seq>
//                          REPLEND
//                          REPLOP <shard> <seq> SET <key> <value>
//                          REPLOP <shard> <seq> DEL <key>
//                          REPLPING
//                          REPLERR <message>

#include <atomic>
#include <cstdint>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "buffer.h"
#include "oplog.h"
#include "protocol.h"
#include "shard.h"

namespace memcask {

struct ReplicationOptions {
  // Op-log ring capacity per shard, in entries.
  size_t log_capacity = 8192;
  // Upper bound on entries pulled from one shard per batch.
  size_t batch_entries = 512;
  // How long a session sleeps when every log is drained. This is the floor on
  // replication lag and the reason the write path needs no wakeup at all.
  int batch_window_ms = 2;
  // Idle time before a heartbeat frame is sent.
  int heartbeat_ms = 1000;
  // A send that cannot complete in this long means the peer is gone.
  int send_timeout_s = 30;
};

struct ReplicaStats {
  uint64_t entries_sent = 0;
  uint64_t bytes_sent = 0;
  uint64_t snapshot_keys = 0;
  uint64_t ack_frames = 0;
  bool snapshot_done = false;
};

struct ReplicationStats {
  size_t connected_replicas = 0;
  uint64_t sessions_started = 0;
  uint64_t sessions_ended = 0;
  uint64_t entries_sent = 0;
  uint64_t bytes_sent = 0;
  uint64_t resync_failures = 0;  // replicas dropped for falling off the log
};

class ReplicationManager;

// Primary side: one per attached replica, running on its own thread.
class ReplicaSession {
 public:
  ReplicaSession(int fd, std::string initial_input, ShardedMap* store,
                 const ReplicationOptions& opts, ReplicationManager* owner);
  ~ReplicaSession();

  void Run();
  void Stop() { running_.store(false, std::memory_order_release); }
  bool finished() const { return finished_.load(std::memory_order_acquire); }
  ReplicaStats stats() const;

 private:
  bool SendSnapshot(std::vector<uint64_t>* cursors);
  bool StreamTail(std::vector<uint64_t>* cursors);
  bool Flush();
  void DrainAcks();

  int fd_;
  std::string pending_input_;
  ShardedMap* store_;
  ReplicationOptions opts_;
  ReplicationManager* owner_;
  Buffer out_;
  Buffer acks_;
  std::atomic<bool> running_{true};
  std::atomic<bool> finished_{false};

  mutable std::mutex stats_mu_;
  ReplicaStats stats_;
};

// Primary side: owns the session threads. Adding a replica never blocks the
// caller, which is what lets an event loop hand off a descriptor directly.
class ReplicationManager {
 public:
  ReplicationManager(ShardedMap* store, const ReplicationOptions& opts);
  ~ReplicationManager();

  // Takes ownership of `fd`. `initial_input` is whatever the client had
  // already pipelined behind its SYNC.
  bool AddReplica(int fd, std::string initial_input);

  void StopAll();
  ReplicationStats Snapshot() const;

  void NoteSessionEnded(uint64_t entries, uint64_t bytes, bool resync_failure);

 private:
  void ReapFinished();

  ShardedMap* store_;
  ReplicationOptions opts_;

  mutable std::mutex mu_;
  std::vector<std::unique_ptr<ReplicaSession>> sessions_;
  std::vector<std::thread> threads_;
  uint64_t sessions_started_ = 0;
  uint64_t sessions_ended_ = 0;
  uint64_t entries_sent_ = 0;
  uint64_t bytes_sent_ = 0;
  uint64_t resync_failures_ = 0;
  bool stopped_ = false;
};

// Replica side: connects to a primary, applies the stream into a local store,
// and resyncs from scratch whenever the connection breaks.
class ReplicaClient {
 public:
  ReplicaClient(ShardedMap* store, uint16_t primary_port,
                const ReplicationOptions& opts);
  ~ReplicaClient();

  void Start();
  void Stop();

  struct Status {
    bool connected = false;
    bool snapshot_done = false;
    uint64_t applied = 0;
    uint64_t snapshot_keys = 0;
    uint64_t connects = 0;
    uint64_t disconnects = 0;
    std::vector<uint64_t> applied_seqs;  // per shard
  };
  Status GetStatus() const;

 private:
  void Loop();
  bool RunSession(int fd);
  bool ApplyFrame(const Request& req, int fd, bool* fatal);
  void SendAcks(int fd);

  ShardedMap* store_;
  uint16_t primary_port_;
  ReplicationOptions opts_;
  std::thread thread_;
  std::atomic<bool> running_{false};

  mutable std::mutex mu_;
  Status status_;
  bool acks_dirty_ = false;
};

}  // namespace memcask
