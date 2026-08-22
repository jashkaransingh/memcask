#include "server.h"

#include <sys/socket.h>
#include <unistd.h>

#include <cerrno>
#include <cstdio>
#include <cstring>

#ifndef MSG_NOSIGNAL
#define MSG_NOSIGNAL 0  // macOS: SIGPIPE is ignored process-wide in main().
#endif

namespace memcask {
namespace {

constexpr size_t kReadChunk = 16 * 1024;
constexpr size_t kIdleBufferCap = 16 * 1024;
constexpr int kPollTimeoutMs = 200;

}  // namespace

// ---------------------------------------------------------------- EventLoop

EventLoop::EventLoop(int id, const ServerOptions& opts, const ServerContext& ctx)
    : id_(id), opts_(opts), ctx_(ctx) {}

EventLoop::~EventLoop() {
  for (auto& kv : conns_) {
    if (kv.second->fd >= 0) ::close(kv.second->fd);
  }
}

bool EventLoop::Init(std::string* err) {
  if (!poller_.ok()) {
    if (err) *err = poller_.error();
    return false;
  }
  if (!notifier_.ok()) {
    if (err) *err = "notifier: could not create wakeup fd";
    return false;
  }
  // Null user data marks the wakeup fd; connections always carry a pointer.
  if (!poller_.Add(notifier_.read_fd(), kPollRead, nullptr)) {
    if (err) *err = poller_.error();
    return false;
  }
  return true;
}

void EventLoop::Handoff(int fd) {
  {
    std::lock_guard<std::mutex> lock(pending_mu_);
    pending_fds_.push_back(fd);
  }
  notifier_.Signal();
}

void EventLoop::Stop() {
  running_.store(false, std::memory_order_release);
  notifier_.Signal();
}

void EventLoop::AdoptPending() {
  std::vector<int> batch;
  {
    std::lock_guard<std::mutex> lock(pending_mu_);
    batch.swap(pending_fds_);
  }
  for (int fd : batch) Register(fd);
}

void EventLoop::Register(int fd) {
  if (!SetNonBlocking(fd)) {
    ::close(fd);
    return;
  }
  if (opts_.tcp_nodelay) SetTcpNoDelay(fd);

  auto conn = std::make_unique<Connection>();
  conn->fd = fd;
  conn->interest = kPollRead;
  Connection* raw = conn.get();

  if (!poller_.Add(fd, kPollRead, raw)) {
    ::close(fd);
    return;
  }
  conns_[fd] = std::move(conn);
  stats_.connections_opened.fetch_add(1, std::memory_order_relaxed);

  // Edge-triggered registration reports only future transitions, and bytes
  // may already be sitting in the socket buffer from before the handoff.
  OnReadable(raw);
  if (!raw->closed) TryFlush(raw);
}

void EventLoop::UpdateInterest(Connection* c) {
  if (c->closed) return;
  uint32_t want = kPollNone;
  if (!c->read_paused && !c->peer_closed) want |= kPollRead;
  if (!c->out.Empty()) want |= kPollWrite;
  if (want == c->interest) return;
  c->interest = want;
  poller_.Update(c->fd, want, c);
}

void EventLoop::ScheduleClose(Connection* c) {
  if (c->closed) return;
  c->closed = true;
  closing_.push_back(c);
}

void EventLoop::ReapClosed() {
  for (Connection* c : closing_) {
    stats_.connections_closed.fetch_add(1, std::memory_order_relaxed);
    int fd = c->fd;
    // close() drops the descriptor from epoll/kqueue automatically. A
    // detached descriptor now belongs to a replication session, which will
    // close it when that session ends.
    if (fd >= 0 && !c->detached) ::close(fd);
    conns_.erase(fd);
  }
  closing_.clear();
}

// Hands the descriptor to the replication manager and drops it from this
// loop. From here on the socket is driven by a dedicated thread, so a slow or
// stalled replica cannot hold up any other connection on this loop.
void EventLoop::DetachToReplication(Connection* c) {
  // Anything already queued belongs to the client's earlier commands and must
  // reach it before the replication stream starts. If it will not drain right
  // now, refuse rather than interleave two protocols on one socket.
  TryFlush(c);
  if (c->closed) return;
  if (!c->out.Empty() || ctx_.repl == nullptr) {
    ReplyError(&c->out, "ERR cannot start replication on a busy connection");
    c->close_after_write = true;
    TryFlush(c);
    return;
  }

  poller_.Remove(c->fd);
  std::string leftover(c->in.Readable());
  c->in.Consume(c->in.ReadableBytes());
  if (ctx_.repl->AddReplica(c->fd, std::move(leftover))) {
    c->detached = true;
  }
  ScheduleClose(c);
}

void EventLoop::OnReadable(Connection* c) {
  // TryFlush() resumes a throttled connection by calling back into here; the
  // guard keeps that from recursing while a read is already in progress.
  if (c->in_read) return;
  c->in_read = true;

  bool alive = true;
  while (alive && !c->closed && !c->read_paused) {
    c->in.Reserve(kReadChunk);
    ssize_t n = ::recv(c->fd, c->in.WritePtr(), c->in.WritableBytes(), 0);
    if (n > 0) {
      c->in.Commit(static_cast<size_t>(n));
      stats_.bytes_in.fetch_add(static_cast<uint64_t>(n),
                                std::memory_order_relaxed);
      // Execute as we go rather than after the full drain, so a pipelining
      // client cannot make the read buffer grow without bound.
      alive = ProcessInput(c);
      continue;
    }
    if (n == 0) {
      c->peer_closed = true;
      break;
    }
    if (errno == EAGAIN || errno == EWOULDBLOCK) break;
    if (errno == EINTR) continue;
    ScheduleClose(c);
    alive = false;
  }

  if (alive && !c->closed) alive = ProcessInput(c);

  if (alive && !c->closed) {
    if (c->peer_closed && c->out.Empty()) {
      ScheduleClose(c);
    } else {
      c->in.ShrinkIfIdle(kIdleBufferCap);
    }
  }
  c->in_read = false;
}

// Returns false if the connection was closed and must not be touched again.
bool EventLoop::ProcessInput(Connection* c) {
  Request req;
  uint64_t executed = 0;
  for (;;) {
    if (c->in.Empty()) break;
    size_t consumed = 0;
    std::string_view perr;
    ParseStatus st = ParseRequest(c->in.Readable(), &req, &consumed, &perr);
    if (st == ParseStatus::kIncomplete) break;
    if (st == ParseStatus::kError) {
      ReplyError(&c->out, perr.empty() ? "ERR protocol error" : perr);
      c->in.Consume(c->in.ReadableBytes());
      c->close_after_write = true;
      break;
    }
    // The request's string_views alias the read buffer, so execution has to
    // happen before the bytes are consumed.
    CommandOutcome outcome = ExecuteCommand(req, ctx_, &c->out);
    c->in.Consume(consumed);
    ++executed;
    if (outcome == CommandOutcome::kClose) {
      c->close_after_write = true;
      break;
    }
    if (outcome == CommandOutcome::kDetachReplica) {
      stats_.commands.fetch_add(executed, std::memory_order_relaxed);
      DetachToReplication(c);
      return false;
    }
    if (c->out.ReadableBytes() >= opts_.write_high_water) {
      // Flush what we can; if the peer still is not draining, pause reads
      // until it does.
      TryFlush(c);
      if (c->closed) return false;
      if (c->out.ReadableBytes() >= opts_.write_high_water) {
        c->read_paused = true;
        break;
      }
    }
  }
  if (executed > 0) {
    stats_.commands.fetch_add(executed, std::memory_order_relaxed);
  }

  TryFlush(c);
  if (c->closed) return false;
  if (c->close_after_write && c->out.Empty()) {
    ScheduleClose(c);
    return false;
  }
  UpdateInterest(c);
  return true;
}

void EventLoop::TryFlush(Connection* c) {
  while (!c->out.Empty()) {
    ssize_t n = ::send(c->fd, c->out.ReadPtr(), c->out.ReadableBytes(),
                       MSG_NOSIGNAL);
    if (n > 0) {
      c->out.Consume(static_cast<size_t>(n));
      stats_.bytes_out.fetch_add(static_cast<uint64_t>(n),
                                 std::memory_order_relaxed);
      continue;
    }
    if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) break;
    if (n < 0 && errno == EINTR) continue;
    ScheduleClose(c);
    return;
  }

  if (c->read_paused && c->out.ReadableBytes() <= opts_.write_low_water) {
    c->read_paused = false;
    UpdateInterest(c);
    // The readable edge fired while reads were paused and will not fire again
    // on its own, so resume by reading directly. When a read is already on the
    // stack its own loop picks the work back up and this call returns at once.
    OnReadable(c);
    return;
  }

  if (c->out.Empty()) {
    c->out.ShrinkIfIdle(kIdleBufferCap);
    if (c->close_after_write) {
      ScheduleClose(c);
      return;
    }
  }
  UpdateInterest(c);
}

void EventLoop::OnEvent(Connection* c, uint32_t flags) {
  if (c->closed) return;
  if (flags & kPollError) {
    ScheduleClose(c);
    return;
  }
  if (flags & kPollRead) {
    OnReadable(c);
    if (c->closed) return;
  }
  if (flags & kPollWrite) {
    TryFlush(c);
    if (c->closed) return;
  }
  if ((flags & kPollHangup) && c->out.Empty()) {
    // Drain anything still buffered in the socket before giving up on it.
    OnReadable(c);
    if (c->closed) return;
    if (c->out.Empty()) ScheduleClose(c);
  }
}

void EventLoop::Run() {
  running_.store(true, std::memory_order_release);
  AdoptPending();

  while (running_.load(std::memory_order_acquire)) {
    events_.clear();
    int n = poller_.Wait(&events_, kPollTimeoutMs);
    if (n < 0) {
      std::fprintf(stderr, "[memcask] loop %d: %s\n", id_,
                   poller_.error().c_str());
      break;
    }
    bool notified = false;
    for (const PollEvent& ev : events_) {
      if (ev.data == nullptr) {
        notified = true;
        continue;
      }
      OnEvent(static_cast<Connection*>(ev.data), ev.flags);
    }
    // Destruction is deferred to here: a single batch can hold two events for
    // the same fd (kqueue reports read and write separately), and freeing the
    // Connection mid-batch would leave a dangling pointer in the array.
    ReapClosed();

    if (notified) {
      notifier_.Drain();
      AdoptPending();
      ReapClosed();
    }
  }

  // Tear down remaining connections so their fds are released.
  for (auto& kv : conns_) {
    if (kv.second->fd >= 0) ::close(kv.second->fd);
    kv.second->fd = -1;
  }
  conns_.clear();
  closing_.clear();
}

// ------------------------------------------------------------------- Server

Server::Server(const ServerOptions& opts, ShardedMap* store,
               ReplicationManager* repl)
    : opts_(opts) {
  if (opts_.threads < 1) opts_.threads = 1;
  ctx_.store = store;
  ctx_.repl = repl;
  ctx_.backend = Poller::BackendName();
  ctx_.role = opts_.role;
  ctx_.threads = opts_.threads;
}

Server::~Server() { Stop(); }

bool Server::Start(std::string* err) {
  listen_fd_ = CreateListener(opts_.port, opts_.backlog, /*reuse_port=*/false,
                              &port_, err);
  if (listen_fd_ < 0) return false;

  for (int i = 0; i < opts_.threads; ++i) {
    auto loop = std::make_unique<EventLoop>(i, opts_, ctx_);
    if (!loop->Init(err)) {
      ::close(listen_fd_);
      listen_fd_ = -1;
      loops_.clear();
      return false;
    }
    loops_.push_back(std::move(loop));
  }

  running_.store(true, std::memory_order_release);
  for (auto& loop : loops_) {
    EventLoop* raw = loop.get();
    loop_threads_.emplace_back([raw] { raw->Run(); });
  }
  return true;
}

void Server::AcceptLoop() {
  Poller poller;
  if (!poller.ok()) {
    std::fprintf(stderr, "[memcask] acceptor: %s\n", poller.error().c_str());
    return;
  }
  // Listener carries a non-null tag; the wakeup fd carries null.
  poller.Add(listen_fd_, kPollRead, &listen_fd_);
  poller.Add(accept_notifier_.read_fd(), kPollRead, nullptr);

  std::vector<PollEvent> events;
  while (running_.load(std::memory_order_acquire)) {
    events.clear();
    int n = poller.Wait(&events, kPollTimeoutMs);
    if (n < 0) break;
    for (const PollEvent& ev : events) {
      if (ev.data == nullptr) {
        accept_notifier_.Drain();
        continue;
      }
      // Edge-triggered: accept until the backlog is empty or we would block.
      for (;;) {
        int fd = ::accept(listen_fd_, nullptr, nullptr);
        if (fd >= 0) {
          loops_[next_loop_]->Handoff(fd);
          next_loop_ = (next_loop_ + 1) % loops_.size();
          continue;
        }
        if (errno == EINTR) continue;
        if (errno == EAGAIN || errno == EWOULDBLOCK) break;
        if (errno == EMFILE || errno == ENFILE || errno == ENOMEM) {
          // Out of descriptors: the backlog stays put and the next readiness
          // edge will retry rather than spinning here.
          std::fprintf(stderr, "[memcask] accept: %s\n", std::strerror(errno));
          break;
        }
        if (errno == ECONNABORTED) continue;
        break;
      }
    }
  }
}

void Server::Serve() { AcceptLoop(); }

void Server::StartAcceptor() {
  acceptor_thread_ = std::thread([this] { AcceptLoop(); });
}

void Server::Stop() {
  if (!running_.exchange(false, std::memory_order_acq_rel)) return;
  accept_notifier_.Signal();
  if (acceptor_thread_.joinable()) acceptor_thread_.join();
  for (auto& loop : loops_) loop->Stop();
  for (auto& t : loop_threads_) {
    if (t.joinable()) t.join();
  }
  loop_threads_.clear();
  if (listen_fd_ >= 0) {
    ::close(listen_fd_);
    listen_fd_ = -1;
  }
}

StatsSnapshot Server::Snapshot() const {
  StatsSnapshot s;
  for (const auto& loop : loops_) {
    const LoopStats& st = loop->stats();
    s.connections_opened += st.connections_opened.load(std::memory_order_relaxed);
    s.connections_closed += st.connections_closed.load(std::memory_order_relaxed);
    s.commands += st.commands.load(std::memory_order_relaxed);
    s.bytes_in += st.bytes_in.load(std::memory_order_relaxed);
    s.bytes_out += st.bytes_out.load(std::memory_order_relaxed);
  }
  s.current_connections = s.connections_opened - s.connections_closed;
  return s;
}

}  // namespace memcask
