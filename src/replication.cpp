#include "replication.h"

#include <sys/socket.h>
#include <sys/time.h>
#include <unistd.h>

#include <cerrno>
#include <chrono>
#include <cstdlib>
#include <cstring>

#include "commands.h"
#include "net.h"
#include "protocol.h"

#ifndef MSG_NOSIGNAL
#define MSG_NOSIGNAL 0  // macOS: SIGPIPE is ignored process-wide in main().
#endif

namespace memcask {
namespace {

using Clock = std::chrono::steady_clock;

int64_t MillisSince(Clock::time_point t) {
  return std::chrono::duration_cast<std::chrono::milliseconds>(Clock::now() - t)
      .count();
}

void SleepMillis(int ms) {
  if (ms <= 0) return;
  std::this_thread::sleep_for(std::chrono::milliseconds(ms));
}

// Writes the whole buffer or fails. The socket carries a send timeout, so a
// replica that stops reading eventually surfaces as an error rather than
// wedging the session thread forever.
bool SendAll(int fd, const char* data, size_t len) {
  size_t sent = 0;
  while (sent < len) {
    ssize_t n = ::send(fd, data + sent, len - sent, MSG_NOSIGNAL);
    if (n > 0) {
      sent += static_cast<size_t>(n);
      continue;
    }
    if (n < 0 && errno == EINTR) continue;
    return false;
  }
  return true;
}

void AppendFrame(Buffer* out, const std::vector<std::string_view>& args) {
  EncodeCommand(out, args);
}

std::string Uint(uint64_t v) { return std::to_string(v); }

}  // namespace

// -------------------------------------------------------------- ReplicaSession

ReplicaSession::ReplicaSession(int fd, std::string initial_input,
                               ShardedMap* store,
                               const ReplicationOptions& opts,
                               ReplicationManager* owner)
    : fd_(fd),
      pending_input_(std::move(initial_input)),
      store_(store),
      opts_(opts),
      owner_(owner),
      out_(64 * 1024) {}

ReplicaSession::~ReplicaSession() {
  if (fd_ >= 0) ::close(fd_);
}

ReplicaStats ReplicaSession::stats() const {
  std::lock_guard<std::mutex> lock(stats_mu_);
  return stats_;
}

bool ReplicaSession::Flush() {
  if (out_.Empty()) return true;
  size_t len = out_.ReadableBytes();
  bool ok = SendAll(fd_, out_.ReadPtr(), len);
  out_.Consume(len);
  if (ok) {
    std::lock_guard<std::mutex> lock(stats_mu_);
    stats_.bytes_sent += len;
  }
  out_.ShrinkIfIdle(64 * 1024);
  return ok;
}

// Acks are advisory here: they let the primary report how far behind a
// replica is. Nothing waits on them, which is the whole point of async.
void ReplicaSession::DrainAcks() {
  if (!pending_input_.empty()) {
    acks_.Append(pending_input_);
    pending_input_.clear();
  }
  for (;;) {
    acks_.Reserve(4096);
    ssize_t n = ::recv(fd_, acks_.WritePtr(), acks_.WritableBytes(),
                       MSG_DONTWAIT);
    if (n > 0) {
      acks_.Commit(static_cast<size_t>(n));
      continue;
    }
    if (n == 0) {
      running_.store(false, std::memory_order_release);  // peer hung up
      break;
    }
    if (errno == EINTR) continue;
    break;  // EAGAIN, or an error the next send will report
  }

  Request req;
  for (;;) {
    if (acks_.Empty()) break;
    size_t consumed = 0;
    std::string_view err;
    ParseStatus st = ParseRequest(acks_.Readable(), &req, &consumed, &err);
    if (st != ParseStatus::kOk) {
      if (st == ParseStatus::kError) acks_.Consume(acks_.ReadableBytes());
      break;
    }
    if (req.size() == 3 && EqualsIgnoreCase(req[0], "REPLACK")) {
      std::lock_guard<std::mutex> lock(stats_mu_);
      ++stats_.ack_frames;
    }
    acks_.Consume(consumed);
  }
}

bool ReplicaSession::SendSnapshot(std::vector<uint64_t>* cursors) {
  size_t shard_count = store_->ShardCount();
  std::string count_text = Uint(shard_count);
  AppendFrame(&out_, {"REPLSTART", count_text});
  if (!Flush()) return false;

  uint64_t keys = 0;
  std::vector<std::pair<std::string, std::string>> entries;
  for (size_t i = 0; i < shard_count; ++i) {
    entries.clear();
    uint64_t resume = 0;
    store_->SnapshotShard(i, &resume, &entries);
    (*cursors)[i] = resume;

    std::string shard_text = Uint(i);
    for (const auto& kv : entries) {
      AppendFrame(&out_, {"SNAP", shard_text, kv.first, kv.second});
      ++keys;
      // Flush as we go so one large shard does not build an unbounded frame
      // buffer before anything reaches the wire.
      if (out_.ReadableBytes() >= 256 * 1024 && !Flush()) return false;
    }
    std::string resume_text = Uint(resume);
    AppendFrame(&out_, {"SNAPEND", shard_text, resume_text});
    if (!Flush()) return false;
    if (!running_.load(std::memory_order_acquire)) return false;
  }

  AppendFrame(&out_, {"REPLEND"});
  if (!Flush()) return false;
  {
    std::lock_guard<std::mutex> lock(stats_mu_);
    stats_.snapshot_keys = keys;
    stats_.snapshot_done = true;
  }
  return true;
}

bool ReplicaSession::StreamTail(std::vector<uint64_t>* cursors) {
  const size_t shard_count = store_->ShardCount();
  std::vector<LogEntry> batch;
  Clock::time_point last_traffic = Clock::now();

  while (running_.load(std::memory_order_acquire)) {
    size_t sent_this_round = 0;
    for (size_t i = 0; i < shard_count; ++i) {
      batch.clear();
      ReplicationLog::ReadStatus st =
          store_->ReadLog(i, (*cursors)[i], opts_.batch_entries, &batch);
      if (st == ReplicationLog::ReadStatus::kTooFarBehind) {
        // The ring overwrote this replica's cursor. Dropping it is the only
        // alternative to letting the log grow without bound.
        AppendFrame(&out_, {"REPLERR", "replica fell behind the op-log, resync"});
        Flush();
        return false;
      }
      for (const LogEntry& e : batch) {
        std::string shard_text = Uint(e.shard);
        std::string seq_text = Uint(e.seq);
        if (e.op == OpType::kSet) {
          AppendFrame(&out_,
                      {"REPLOP", shard_text, seq_text, "SET", e.key, e.value});
        } else {
          AppendFrame(&out_, {"REPLOP", shard_text, seq_text, "DEL", e.key});
        }
        (*cursors)[i] = e.seq + 1;
      }
      sent_this_round += batch.size();
      if (out_.ReadableBytes() >= 256 * 1024 && !Flush()) return true;
    }

    if (sent_this_round > 0) {
      if (!Flush()) return true;
      std::lock_guard<std::mutex> lock(stats_mu_);
      stats_.entries_sent += sent_this_round;
      last_traffic = Clock::now();
    } else {
      if (MillisSince(last_traffic) >= opts_.heartbeat_ms) {
        AppendFrame(&out_, {"REPLPING"});
        if (!Flush()) return true;
        last_traffic = Clock::now();
      }
      DrainAcks();
      // Nothing signals this thread when a write lands; it polls on its own
      // schedule, which keeps the write path free of any wakeup cost.
      SleepMillis(opts_.batch_window_ms);
    }
    DrainAcks();
  }
  return true;
}

void ReplicaSession::Run() {
  // Recording has to be on before the snapshot is taken, or mutations landing
  // between the two would be in neither the snapshot nor the log.
  store_->AttachReplica(opts_.log_capacity);

  timeval tv{};
  tv.tv_sec = opts_.send_timeout_s;
  ::setsockopt(fd_, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof(tv));
  SetTcpNoDelay(fd_);

  std::vector<uint64_t> cursors(store_->ShardCount(), 1);
  bool clean = SendSnapshot(&cursors);
  bool resync_failure = false;
  if (clean) {
    resync_failure = !StreamTail(&cursors);
  }

  store_->DetachReplica();

  ReplicaStats final_stats = stats();
  if (owner_ != nullptr) {
    owner_->NoteSessionEnded(final_stats.entries_sent, final_stats.bytes_sent,
                             resync_failure);
  }
  if (fd_ >= 0) {
    ::close(fd_);
    fd_ = -1;
  }
  finished_.store(true, std::memory_order_release);
}

// ------------------------------------------------------------ ReplicationManager

ReplicationManager::ReplicationManager(ShardedMap* store,
                                       const ReplicationOptions& opts)
    : store_(store), opts_(opts) {}

ReplicationManager::~ReplicationManager() { StopAll(); }

void ReplicationManager::ReapFinished() {
  // Called with mu_ held. Joins the threads of sessions that have run out.
  for (size_t i = 0; i < sessions_.size();) {
    if (sessions_[i]->finished()) {
      if (threads_[i].joinable()) threads_[i].join();
      threads_.erase(threads_.begin() + static_cast<long>(i));
      sessions_.erase(sessions_.begin() + static_cast<long>(i));
    } else {
      ++i;
    }
  }
}

bool ReplicationManager::AddReplica(int fd, std::string initial_input) {
  std::lock_guard<std::mutex> lock(mu_);
  if (stopped_) return false;
  ReapFinished();

  auto session = std::make_unique<ReplicaSession>(fd, std::move(initial_input),
                                                  store_, opts_, this);
  ReplicaSession* raw = session.get();
  sessions_.push_back(std::move(session));
  threads_.emplace_back([raw] { raw->Run(); });
  ++sessions_started_;
  return true;
}

void ReplicationManager::NoteSessionEnded(uint64_t entries, uint64_t bytes,
                                          bool resync_failure) {
  std::lock_guard<std::mutex> lock(mu_);
  ++sessions_ended_;
  entries_sent_ += entries;
  bytes_sent_ += bytes;
  if (resync_failure) ++resync_failures_;
}

void ReplicationManager::StopAll() {
  std::vector<std::thread> threads;
  std::vector<std::unique_ptr<ReplicaSession>> sessions;
  {
    std::lock_guard<std::mutex> lock(mu_);
    if (stopped_) return;
    stopped_ = true;
    for (auto& s : sessions_) s->Stop();
    threads.swap(threads_);
    sessions.swap(sessions_);
  }
  for (auto& t : threads) {
    if (t.joinable()) t.join();
  }
}

ReplicationStats ReplicationManager::Snapshot() const {
  std::lock_guard<std::mutex> lock(mu_);
  ReplicationStats s;
  s.sessions_started = sessions_started_;
  s.sessions_ended = sessions_ended_;
  s.entries_sent = entries_sent_;
  s.bytes_sent = bytes_sent_;
  s.resync_failures = resync_failures_;
  for (const auto& session : sessions_) {
    if (!session->finished()) {
      ++s.connected_replicas;
      ReplicaStats rs = session->stats();
      s.entries_sent += rs.entries_sent;
      s.bytes_sent += rs.bytes_sent;
    }
  }
  return s;
}

// ---------------------------------------------------------------- ReplicaClient

ReplicaClient::ReplicaClient(ShardedMap* store, uint16_t primary_port,
                             const ReplicationOptions& opts)
    : store_(store), primary_port_(primary_port), opts_(opts) {
  status_.applied_seqs.assign(store_->ShardCount(), 0);
}

ReplicaClient::~ReplicaClient() { Stop(); }

void ReplicaClient::Start() {
  if (running_.exchange(true)) return;
  thread_ = std::thread([this] { Loop(); });
}

void ReplicaClient::Stop() {
  if (!running_.exchange(false)) return;
  if (thread_.joinable()) thread_.join();
}

ReplicaClient::Status ReplicaClient::GetStatus() const {
  std::lock_guard<std::mutex> lock(mu_);
  return status_;
}

void ReplicaClient::Loop() {
  while (running_.load(std::memory_order_acquire)) {
    std::string err;
    int fd = DialLocal(primary_port_, &err);
    if (fd < 0) {
      SleepMillis(50);
      continue;
    }
    {
      std::lock_guard<std::mutex> lock(mu_);
      status_.connected = true;
      ++status_.connects;
    }
    RunSession(fd);
    ::close(fd);
    {
      std::lock_guard<std::mutex> lock(mu_);
      status_.connected = false;
      status_.snapshot_done = false;
      ++status_.disconnects;
    }
    if (running_.load(std::memory_order_acquire)) SleepMillis(50);
  }
}

void ReplicaClient::SendAcks(int fd) {
  std::vector<uint64_t> seqs;
  {
    std::lock_guard<std::mutex> lock(mu_);
    if (!acks_dirty_) return;
    acks_dirty_ = false;
    seqs = status_.applied_seqs;
  }
  Buffer out;
  for (size_t i = 0; i < seqs.size(); ++i) {
    if (seqs[i] == 0) continue;
    std::string shard_text = std::to_string(i);
    std::string seq_text = std::to_string(seqs[i]);
    std::vector<std::string_view> args = {"REPLACK", shard_text, seq_text};
    EncodeCommand(&out, args);
  }
  if (!out.Empty()) SendAll(fd, out.ReadPtr(), out.ReadableBytes());
}

bool ReplicaClient::ApplyFrame(const Request& req, int fd, bool* fatal) {
  (void)fd;
  if (req.size() == 0) return true;
  std::string_view kind = req[0];

  if (EqualsIgnoreCase(kind, "REPLSTART")) {
    // A fresh snapshot replaces whatever this replica held: keys deleted on
    // the primary while we were disconnected must not survive here.
    store_->Clear();
    size_t shards = store_->ShardCount();
    if (req.size() == 2) {
      // Cursors are indexed by the primary's shard numbering, which need not
      // match this replica's own shard count.
      shards = static_cast<size_t>(
          std::strtoull(std::string(req[1]).c_str(), nullptr, 10));
      if (shards == 0 || shards > 65536) shards = store_->ShardCount();
    }
    std::lock_guard<std::mutex> lock(mu_);
    status_.snapshot_done = false;
    status_.snapshot_keys = 0;
    status_.applied_seqs.assign(shards, 0);
    return true;
  }
  if (EqualsIgnoreCase(kind, "SNAP") && req.size() == 4) {
    store_->Set(req[2], req[3]);
    std::lock_guard<std::mutex> lock(mu_);
    ++status_.snapshot_keys;
    return true;
  }
  if (EqualsIgnoreCase(kind, "SNAPEND") && req.size() == 3) {
    size_t shard = static_cast<size_t>(
        std::strtoull(std::string(req[1]).c_str(), nullptr, 10));
    uint64_t resume =
        std::strtoull(std::string(req[2]).c_str(), nullptr, 10);
    std::lock_guard<std::mutex> lock(mu_);
    if (shard < status_.applied_seqs.size()) {
      status_.applied_seqs[shard] = resume > 0 ? resume - 1 : 0;
    }
    return true;
  }
  if (EqualsIgnoreCase(kind, "REPLEND")) {
    std::lock_guard<std::mutex> lock(mu_);
    status_.snapshot_done = true;
    return true;
  }
  if (EqualsIgnoreCase(kind, "REPLOP") && req.size() >= 5) {
    size_t shard = static_cast<size_t>(
        std::strtoull(std::string(req[1]).c_str(), nullptr, 10));
    uint64_t seq = std::strtoull(std::string(req[2]).c_str(), nullptr, 10);
    std::string_view op = req[3];
    if (EqualsIgnoreCase(op, "SET") && req.size() == 6) {
      store_->Set(req[4], req[5]);
    } else if (EqualsIgnoreCase(op, "DEL")) {
      store_->Erase(req[4]);
    }
    std::lock_guard<std::mutex> lock(mu_);
    ++status_.applied;
    if (shard < status_.applied_seqs.size()) {
      status_.applied_seqs[shard] = seq;
    }
    acks_dirty_ = true;
    return true;
  }
  if (EqualsIgnoreCase(kind, "REPLPING")) return true;
  if (EqualsIgnoreCase(kind, "REPLERR")) {
    // The primary dropped us, usually for falling off the end of its log.
    // Reconnecting starts a fresh full resync.
    *fatal = true;
    return false;
  }
  return true;
}

bool ReplicaClient::RunSession(int fd) {
  Buffer in(64 * 1024);
  std::vector<std::string_view> sync = {"SYNC"};
  Buffer request;
  EncodeCommand(&request, sync);
  if (!SendAll(fd, request.ReadPtr(), request.ReadableBytes())) return false;

  timeval tv{};
  tv.tv_sec = 0;
  tv.tv_usec = 100 * 1000;  // wake up regularly to send acks and check Stop()
  ::setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));

  Request frame;
  while (running_.load(std::memory_order_acquire)) {
    in.Reserve(64 * 1024);
    ssize_t n = ::recv(fd, in.WritePtr(), in.WritableBytes(), 0);
    if (n == 0) return false;
    if (n < 0) {
      if (errno == EINTR) continue;
      if (errno == EAGAIN || errno == EWOULDBLOCK) {
        SendAcks(fd);
        continue;
      }
      return false;
    }
    in.Commit(static_cast<size_t>(n));

    for (;;) {
      if (in.Empty()) break;
      size_t consumed = 0;
      std::string_view err;
      ParseStatus st = ParseRequest(in.Readable(), &frame, &consumed, &err);
      if (st == ParseStatus::kIncomplete) break;
      if (st == ParseStatus::kError) return false;
      bool fatal = false;
      bool ok = ApplyFrame(frame, fd, &fatal);
      in.Consume(consumed);
      if (!ok) return false;
    }
    SendAcks(fd);
  }
  return true;
}

}  // namespace memcask
