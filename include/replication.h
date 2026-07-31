#pragma once

// =============================================================================
// STUB -- DESIGN NOTES ONLY. Nothing here is implemented yet.
// =============================================================================
//
// Asynchronous op-log replication
// -------------------------------
//
// The goal
//
//   Let one or more read replicas follow a primary, so reads can fan out and
//   so a primary failure doesn't take the whole dataset with it.
//
// The approach: ship the operations, not the state
//
//   Every mutating command (SET, DEL, and later EXPIRE) is appended to an
//   ordered op-log as it is applied on the primary:
//
//     seq  op   key      value
//     ---  ---  -------  ---------
//     41   SET  user:7   {"n":...}
//     42   DEL  sess:9
//     43   SET  user:7   {"n":...}
//
//   Replicas hold a cursor into this log, stream entries from their last
//   acknowledged sequence number, and apply them in order. Because the log is
//   totally ordered and every operation is a blind overwrite or delete,
//   applying the same prefix twice is harmless -- replay is idempotent, which
//   is what makes reconnect-and-resume simple.
//
//   Shipping operations rather than snapshots keeps steady-state bandwidth
//   proportional to the write rate rather than to the dataset size.
//
// Why asynchronous
//
//   The primary appends to the log and returns success to the client
//   immediately, without waiting for any replica to acknowledge. Replication
//   proceeds on its own thread.
//
//   This is the deliberate trade at the center of the design. Synchronous
//   replication would put a network round-trip on the critical path of every
//   write, which would dominate the microsecond-scale latency the epoll +
//   sharding work exists to achieve. Async keeps writes fast, and accepts the
//   consequence: replicas lag, reads from a replica are eventually consistent,
//   and a primary that dies with un-shipped log entries loses those writes.
//   For a cache, that is a reasonable bargain -- for a system of record it
//   would not be.
//
// Design decisions to make when this is implemented
//
//   * Log ordering vs. sharding. Shards are independent and lock-free with
//     respect to each other, so there is no natural global order across them.
//     Either accept a per-shard log with per-shard sequence numbers (cheap,
//     no cross-shard ordering guarantees), or serialize through one log with
//     an atomic counter (globally ordered, but a shared hot spot that partly
//     undoes the sharding). Per-shard logs are the better starting point.
//
//   * Bounded buffering. The log cannot grow without limit when a replica
//     falls behind. Cap it, and when a replica falls off the end, drop it into
//     a full-resync path rather than letting the primary OOM.
//
//   * Full resync. A new or too-far-behind replica needs a consistent
//     snapshot plus the log offset it corresponds to. Taking that snapshot
//     without stalling writes is the genuinely hard part.
//
//   * Batching. One network write per operation would be brutal. Coalesce
//     entries into batches bounded by size and by a small time window,
//     trading a little replica lag for a lot of syscall amortization.
//
//   * Backpressure and heartbeats. Replicas acknowledge sequence numbers so
//     the primary can measure lag and reclaim log space; idle heartbeats keep
//     the connection warm and make failure detection timely.
//
//   * Failover is explicitly out of scope for now. Automatic promotion needs
//     consensus to avoid split-brain, and that is a much larger project than
//     replication itself.
//
// Sketch of the eventual interface
//
//   struct LogEntry { uint64_t seq; OpType op; std::string key, value; };
//
//   class ReplicationLog {          // primary side
//    public:
//     uint64_t Append(const LogEntry& entry);
//     size_t ReadFrom(uint64_t seq, std::vector<LogEntry>* out);
//   };
//
//   class ReplicaSession {          // one per follower
//    public:
//     void Run();                   // stream, batch, await acks, resync
//     uint64_t AckedSeq() const;
//   };

namespace memcask {

// Intentionally empty. See the design notes above.

}  // namespace memcask
