#pragma once

// Per-shard operation log.
//
// Shards are independent and take no lock in common, so there is no natural
// global order across them. Serializing every mutation through one log with a
// shared atomic counter would give a total order at the cost of the exact hot
// spot the sharding exists to remove. Each shard therefore keeps its own log
// with its own sequence numbers.
//
// That is enough for correctness here: a key belongs to exactly one shard for
// its whole life, so per-shard ordering is per-key ordering, and every
// operation is a blind overwrite or a delete. Replaying any prefix twice is
// harmless, which is what makes reconnect-and-resume simple. What is given up
// is cross-shard ordering, and a key-value store has no invariant that spans
// two keys, let alone two shards.
//
// The log is a bounded ring. It cannot grow without limit when a replica
// falls behind, so the oldest entries are dropped and a replica that falls off
// the end is told to resynchronize rather than being allowed to OOM the
// primary.
//
// Appends happen while the shard mutex is held, and reads take the same mutex,
// so the log needs no lock of its own.

#include <cstddef>
#include <cstdint>
#include <string>
#include <string_view>
#include <vector>

namespace memcask {

enum class OpType : uint8_t {
  kSet = 1,
  kDel = 2,
};

inline const char* OpTypeName(OpType op) {
  return op == OpType::kSet ? "SET" : "DEL";
}

struct LogEntry {
  uint64_t seq = 0;
  size_t shard = 0;
  OpType op = OpType::kSet;
  std::string key;
  std::string value;  // empty for kDel
};

class ReplicationLog {
 public:
  enum class ReadStatus {
    kOk,
    kTooFarBehind,  // requested sequence has already been overwritten
  };

  ReplicationLog() = default;

  // Recording is off until a replica attaches: appending on every write with
  // no follower to read it would be pure overhead.
  bool recording() const { return capacity_ > 0; }

  void StartRecording(size_t capacity) {
    if (capacity == 0) {
      StopRecording();
      return;
    }
    if (capacity_ == capacity) return;
    ring_.assign(capacity, LogEntry());
    capacity_ = capacity;
    count_ = 0;
    head_ = 0;
  }

  void StopRecording() {
    ring_.clear();
    ring_.shrink_to_fit();
    capacity_ = 0;
    count_ = 0;
    head_ = 0;
  }

  // Returns the sequence number assigned, or 0 when not recording.
  uint64_t Append(size_t shard, OpType op, std::string_view key,
                  std::string_view value) {
    if (capacity_ == 0) return 0;
    size_t slot;
    if (count_ == capacity_) {
      slot = head_;
      head_ = (head_ + 1) % capacity_;
      ++dropped_;
    } else {
      slot = (head_ + count_) % capacity_;
      ++count_;
    }
    LogEntry& e = ring_[slot];
    e.seq = ++last_seq_;
    e.shard = shard;
    e.op = op;
    e.key.assign(key.data(), key.size());
    e.value.assign(value.data(), value.size());
    ++appended_;
    return e.seq;
  }

  // Sequence of the newest entry; 0 when nothing has ever been appended.
  uint64_t LastSeq() const { return last_seq_; }

  // Oldest sequence still retained. When the log is empty this is one past
  // LastSeq(), which is exactly where a fresh reader should start.
  uint64_t FirstSeq() const { return last_seq_ - count_ + 1; }

  size_t Size() const { return count_; }
  size_t Capacity() const { return capacity_; }
  uint64_t Appended() const { return appended_; }
  uint64_t Dropped() const { return dropped_; }

  // Copies up to `max_entries` entries with sequence >= `from`, appending to
  // `out`. Reports kTooFarBehind when `from` has already been overwritten,
  // which is the signal for the reader to fall back to a full resync.
  ReadStatus ReadFrom(uint64_t from, size_t max_entries,
                      std::vector<LogEntry>* out) const {
    if (from == 0) from = 1;
    if (from > last_seq_) return ReadStatus::kOk;  // nothing new
    if (from < FirstSeq()) return ReadStatus::kTooFarBehind;

    uint64_t offset = from - FirstSeq();
    size_t available = count_ - static_cast<size_t>(offset);
    size_t take = available < max_entries ? available : max_entries;
    for (size_t i = 0; i < take; ++i) {
      size_t slot = (head_ + static_cast<size_t>(offset) + i) % capacity_;
      out->push_back(ring_[slot]);
    }
    return ReadStatus::kOk;
  }

 private:
  std::vector<LogEntry> ring_;
  size_t capacity_ = 0;
  size_t count_ = 0;
  size_t head_ = 0;  // index of the oldest retained entry
  uint64_t last_seq_ = 0;
  uint64_t appended_ = 0;
  uint64_t dropped_ = 0;
};

}  // namespace memcask
