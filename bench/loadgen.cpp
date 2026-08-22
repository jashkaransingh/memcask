// MemCask load generator.
//
// Measures sustained throughput and service latency at a given number of
// concurrent connections. The generator is itself event-driven, using the
// same edge-triggered Poller as the server, because a thread-per-connection
// client would stop being able to saturate the server long before the server
// stopped scaling, and would then be measuring itself.
//
// Closed loop: each connection keeps a fixed number of requests outstanding
// and issues the next one only when a reply arrives. Throughput is therefore
// what the server sustains at that concurrency, and the reported latencies are
// service times under that concurrency rather than latencies under an
// externally imposed arrival rate.

#include <netinet/in.h>
#include <netinet/tcp.h>
#include <sys/socket.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <csignal>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include "buffer.h"
#include "net.h"
#include "poller.h"

namespace {

using Clock = std::chrono::steady_clock;

uint64_t NowNanos() {
  return static_cast<uint64_t>(
      std::chrono::duration_cast<std::chrono::nanoseconds>(
          Clock::now().time_since_epoch())
          .count());
}

// Two-tier linear histogram: 1 us resolution to 10 ms, then 100 us to 1 s.
// Anything slower is counted in an overflow bucket, and the true maximum is
// tracked separately so a tail beyond the range is never silently clipped.
class Histogram {
 public:
  static constexpr uint64_t kFineBuckets = 10000;   // 1 us each, to 10 ms
  static constexpr uint64_t kCoarseBuckets = 9900;  // 100 us each, to 1 s

  Histogram() : fine_(kFineBuckets, 0), coarse_(kCoarseBuckets, 0) {}

  void Add(uint64_t nanos) {
    ++count_;
    total_ += nanos;
    if (nanos > max_) max_ = nanos;
    uint64_t micros = nanos / 1000;
    if (micros < kFineBuckets) {
      ++fine_[micros];
    } else if (micros < 1000000) {
      ++coarse_[(micros - kFineBuckets) / 100];
    } else {
      ++overflow_;
    }
  }

  void Reset() {
    std::fill(fine_.begin(), fine_.end(), 0);
    std::fill(coarse_.begin(), coarse_.end(), 0);
    overflow_ = 0;
    count_ = 0;
    total_ = 0;
    max_ = 0;
  }

  void Merge(const Histogram& other) {
    for (size_t i = 0; i < kFineBuckets; ++i) fine_[i] += other.fine_[i];
    for (size_t i = 0; i < kCoarseBuckets; ++i) coarse_[i] += other.coarse_[i];
    overflow_ += other.overflow_;
    count_ += other.count_;
    total_ += other.total_;
    if (other.max_ > max_) max_ = other.max_;
  }

  uint64_t count() const { return count_; }
  uint64_t max_nanos() const { return max_; }
  double mean_micros() const {
    if (count_ == 0) return 0.0;
    return static_cast<double>(total_) / static_cast<double>(count_) / 1000.0;
  }

  // Microseconds at the given quantile. Returns the upper edge of the bucket
  // the quantile falls in, so it never understates the tail.
  double Quantile(double q) const {
    if (count_ == 0) return 0.0;
    uint64_t target = static_cast<uint64_t>(q * static_cast<double>(count_));
    if (target >= count_) target = count_ - 1;
    uint64_t seen = 0;
    for (size_t i = 0; i < kFineBuckets; ++i) {
      seen += fine_[i];
      if (seen > target) return static_cast<double>(i) + 1.0;
    }
    for (size_t i = 0; i < kCoarseBuckets; ++i) {
      seen += coarse_[i];
      if (seen > target) {
        return static_cast<double>(kFineBuckets + (i + 1) * 100);
      }
    }
    return static_cast<double>(max_) / 1000.0;
  }

 private:
  std::vector<uint64_t> fine_;
  std::vector<uint64_t> coarse_;
  uint64_t overflow_ = 0;
  uint64_t count_ = 0;
  uint64_t total_ = 0;
  uint64_t max_ = 0;
};

struct Options {
  uint16_t port = 7379;
  int connections = 50;
  int threads = 4;
  int depth = 1;
  double duration_s = 10.0;
  double warmup_s = 3.0;
  int value_size = 64;
  int keyspace = 100000;
  int set_percent = 10;
  int connect_batch = 128;
  bool csv = false;
  std::string label;
};

// Scans one RESP reply. Returns false when more bytes are needed.
bool ScanReply(std::string_view in, size_t* consumed, bool* is_error) {
  if (in.empty()) return false;
  size_t crlf = in.find("\r\n");
  if (crlf == std::string_view::npos) return false;
  char type = in[0];
  if (type == '+' || type == ':') {
    *consumed = crlf + 2;
    return true;
  }
  if (type == '-') {
    *is_error = true;
    *consumed = crlf + 2;
    return true;
  }
  if (type == '$') {
    long long len = 0;
    bool negative = false;
    size_t i = 1;
    if (i < crlf && in[i] == '-') {
      negative = true;
      ++i;
    }
    for (; i < crlf; ++i) {
      if (in[i] < '0' || in[i] > '9') {
        *is_error = true;
        *consumed = crlf + 2;
        return true;
      }
      len = len * 10 + (in[i] - '0');
    }
    if (negative) {
      *consumed = crlf + 2;  // nil reply
      return true;
    }
    size_t need = crlf + 2 + static_cast<size_t>(len) + 2;
    if (in.size() < need) return false;
    *consumed = need;
    return true;
  }
  *is_error = true;
  *consumed = crlf + 2;
  return true;
}

struct Conn {
  int fd = -1;
  bool established = false;
  memcask::Buffer out{8192};
  memcask::Buffer in{8192};
  uint32_t interest = memcask::kPollNone;
  int inflight = 0;
  std::vector<uint64_t> sent_at;  // ring of send timestamps, size depth
  size_t send_head = 0;
  size_t recv_head = 0;
  uint64_t rng = 1;
};

inline uint32_t NextRandom(uint64_t* state) {
  // xorshift64*, ample for choosing keys and enough that the key stream is
  // not accidentally correlated with shard layout.
  uint64_t x = *state;
  x ^= x >> 12;
  x ^= x << 25;
  x ^= x >> 27;
  *state = x;
  return static_cast<uint32_t>((x * 0x2545F4914F6CDD1Dull) >> 32);
}

class Worker {
 public:
  Worker(int id, const Options& opts, const std::string& value)
      : id_(id), opts_(opts), value_(value) {}

  // Establishes `count` connections, pausing every `batch` to let them
  // complete. The listen backlog is small on some systems (macOS caps
  // somaxconn at 128 by default), so firing thousands of SYNs at once would
  // overflow the accept queue and show up as a benchmark failure that has
  // nothing to do with the server's steady-state behaviour.
  bool Connect(int count, int batch, std::string* err) {
    if (!poller_.ok()) {
      *err = poller_.error();
      return false;
    }
    if (batch < 1) batch = 1;
    conns_.reserve(static_cast<size_t>(count));
    for (int i = 0; i < count; ++i) {
      if (i > 0 && i % batch == 0 && !AwaitEstablished(30000, err)) {
        return false;
      }
      auto c = std::make_unique<Conn>();
      c->sent_at.assign(static_cast<size_t>(opts_.depth) + 1, 0);
      c->rng = 0x9E3779B97F4A7C15ull ^
               (static_cast<uint64_t>(id_) << 32) ^ static_cast<uint64_t>(i + 1);

      int fd = ::socket(AF_INET, SOCK_STREAM, 0);
      if (fd < 0) {
        *err = std::string("socket: ") + std::strerror(errno);
        return false;
      }
      memcask::SetNonBlocking(fd);
      memcask::SetTcpNoDelay(fd);

      sockaddr_in addr{};
      addr.sin_family = AF_INET;
      addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
      addr.sin_port = htons(opts_.port);
      int rc = ::connect(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr));
      if (rc < 0 && errno != EINPROGRESS) {
        *err = std::string("connect: ") + std::strerror(errno);
        ::close(fd);
        return false;
      }
      c->fd = fd;
      c->established = (rc == 0);
      // A non-blocking connect completes as a writable event.
      c->interest = c->established ? memcask::kPollRead : memcask::kPollWrite;
      Conn* raw = c.get();
      if (!poller_.Add(fd, c->interest, raw)) {
        *err = poller_.error();
        ::close(fd);
        return false;
      }
      conns_.push_back(std::move(c));
    }
    return AwaitEstablished(30000, err);
  }

  // Drives the poller until every connection has completed its handshake.
  bool AwaitEstablished(int timeout_ms, std::string* err) {
    auto deadline = Clock::now() + std::chrono::milliseconds(timeout_ms);
    std::vector<memcask::PollEvent> events;
    for (;;) {
      size_t pending = 0;
      for (auto& c : conns_) {
        if (!c->established) ++pending;
      }
      if (pending == 0) return true;
      if (Clock::now() > deadline) {
        *err = std::to_string(pending) + " connections did not establish";
        return false;
      }
      events.clear();
      if (poller_.Wait(&events, 50) < 0) {
        *err = poller_.error();
        return false;
      }
      for (const auto& ev : events) {
        Conn* c = static_cast<Conn*>(ev.data);
        if (c == nullptr || c->established) continue;
        int so_error = 0;
        socklen_t len = sizeof(so_error);
        ::getsockopt(c->fd, SOL_SOCKET, SO_ERROR, &so_error, &len);
        if (so_error != 0) {
          *err = std::string("connect: ") + std::strerror(so_error);
          return false;
        }
        c->established = true;
        c->interest = memcask::kPollRead;
        poller_.Update(c->fd, c->interest, c);
      }
    }
  }

  void Run(const std::atomic<bool>* go, uint64_t warmup_end_ns,
           uint64_t run_end_ns) {
    while (!go->load(std::memory_order_acquire)) {
      std::this_thread::yield();
    }
    // Prime every connection with its full pipeline depth.
    for (auto& c : conns_) {
      for (int i = 0; i < opts_.depth; ++i) Issue(c.get());
      Flush(c.get());
    }

    std::vector<memcask::PollEvent> events;
    bool warmed = false;
    for (;;) {
      uint64_t now = NowNanos();
      if (!warmed && now >= warmup_end_ns) {
        // Discard everything measured while the system was still settling.
        hist_.Reset();
        ops_ = 0;
        errors_ = 0;
        measure_start_ns_ = now;
        warmed = true;
      }
      if (now >= run_end_ns) {
        measure_end_ns_ = now;
        break;
      }

      events.clear();
      int n = poller_.Wait(&events, 20);
      if (n < 0) break;
      for (const auto& ev : events) {
        Conn* c = static_cast<Conn*>(ev.data);
        if (c == nullptr || c->fd < 0) continue;
        if (ev.flags & (memcask::kPollError)) {
          Drop(c);
          continue;
        }
        if (ev.flags & memcask::kPollWrite) Flush(c);
        if (c->fd >= 0 && (ev.flags & memcask::kPollRead)) OnReadable(c);
        if (c->fd >= 0 && (ev.flags & memcask::kPollHangup) && c->in.Empty()) {
          OnReadable(c);
        }
      }
    }
    if (!warmed) {
      measure_start_ns_ = warmup_end_ns;
      measure_end_ns_ = NowNanos();
    }
  }

  void Close() {
    for (auto& c : conns_) {
      if (c->fd >= 0) ::close(c->fd);
      c->fd = -1;
    }
  }

  const Histogram& hist() const { return hist_; }
  uint64_t ops() const { return ops_; }
  uint64_t errors() const { return errors_; }
  uint64_t dropped() const { return dropped_; }
  double measured_seconds() const {
    if (measure_end_ns_ <= measure_start_ns_) return 0.0;
    return static_cast<double>(measure_end_ns_ - measure_start_ns_) / 1e9;
  }

 private:
  void Issue(Conn* c) {
    uint32_t r = NextRandom(&c->rng);
    uint32_t key_index = r % static_cast<uint32_t>(opts_.keyspace);
    bool is_set =
        static_cast<int>(NextRandom(&c->rng) % 100) < opts_.set_percent;

    char key[48];
    int key_len = std::snprintf(key, sizeof(key), "bench:%u", key_index);

    char header[96];
    int header_len;
    if (is_set) {
      header_len = std::snprintf(header, sizeof(header),
                                 "*3\r\n$3\r\nSET\r\n$%d\r\n", key_len);
      c->out.Append(header, static_cast<size_t>(header_len));
      c->out.Append(key, static_cast<size_t>(key_len));
      header_len = std::snprintf(header, sizeof(header), "\r\n$%zu\r\n",
                                 value_.size());
      c->out.Append(header, static_cast<size_t>(header_len));
      c->out.Append(value_);
      c->out.Append("\r\n");
    } else {
      header_len = std::snprintf(header, sizeof(header),
                                 "*2\r\n$3\r\nGET\r\n$%d\r\n", key_len);
      c->out.Append(header, static_cast<size_t>(header_len));
      c->out.Append(key, static_cast<size_t>(key_len));
      c->out.Append("\r\n");
    }

    c->sent_at[c->send_head] = NowNanos();
    c->send_head = (c->send_head + 1) % c->sent_at.size();
    ++c->inflight;
  }

  void Flush(Conn* c) {
    while (!c->out.Empty()) {
      ssize_t n = ::send(c->fd, c->out.ReadPtr(), c->out.ReadableBytes(), 0);
      if (n > 0) {
        c->out.Consume(static_cast<size_t>(n));
        continue;
      }
      if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) break;
      if (n < 0 && errno == EINTR) continue;
      Drop(c);
      return;
    }
    UpdateInterest(c);
  }

  void UpdateInterest(Conn* c) {
    uint32_t want = memcask::kPollRead;
    if (!c->out.Empty()) want |= memcask::kPollWrite;
    if (want == c->interest) return;
    c->interest = want;
    poller_.Update(c->fd, want, c);
  }

  void OnReadable(Conn* c) {
    for (;;) {
      c->in.Reserve(16 * 1024);
      ssize_t n = ::recv(c->fd, c->in.WritePtr(), c->in.WritableBytes(), 0);
      if (n > 0) {
        c->in.Commit(static_cast<size_t>(n));
        if (!ConsumeReplies(c)) return;
        continue;
      }
      if (n == 0) {
        Drop(c);
        return;
      }
      if (errno == EAGAIN || errno == EWOULDBLOCK) break;
      if (errno == EINTR) continue;
      Drop(c);
      return;
    }
    if (!ConsumeReplies(c)) return;
    c->in.ShrinkIfIdle(16 * 1024);
    Flush(c);
  }

  bool ConsumeReplies(Conn* c) {
    int completed = 0;
    for (;;) {
      if (c->in.Empty()) break;
      size_t consumed = 0;
      bool is_error = false;
      if (!ScanReply(c->in.Readable(), &consumed, &is_error)) break;
      c->in.Consume(consumed);

      uint64_t sent = c->sent_at[c->recv_head];
      c->recv_head = (c->recv_head + 1) % c->sent_at.size();
      uint64_t now = NowNanos();
      if (now > sent) hist_.Add(now - sent);
      --c->inflight;
      ++ops_;
      if (is_error) ++errors_;
      ++completed;
    }
    if (completed > 0) {
      for (int i = 0; i < completed; ++i) Issue(c);
      Flush(c);
      if (c->fd < 0) return false;
    }
    return true;
  }

  void Drop(Conn* c) {
    if (c->fd < 0) return;
    poller_.Remove(c->fd);
    ::close(c->fd);
    c->fd = -1;
    ++dropped_;
  }

  int id_;
  const Options& opts_;
  const std::string& value_;
  memcask::Poller poller_;
  std::vector<std::unique_ptr<Conn>> conns_;
  Histogram hist_;
  uint64_t ops_ = 0;
  uint64_t errors_ = 0;
  uint64_t dropped_ = 0;
  uint64_t measure_start_ns_ = 0;
  uint64_t measure_end_ns_ = 0;
};

void Usage(const char* argv0) {
  std::fprintf(stderr,
               "usage: %s [options]\n"
               "  --port N          server port (default 7379)\n"
               "  --connections N   concurrent connections (default 50)\n"
               "  --threads N       load generator threads (default 4)\n"
               "  --depth N         requests outstanding per connection "
               "(default 1)\n"
               "  --duration S      measured seconds (default 10)\n"
               "  --warmup S        discarded seconds before measuring "
               "(default 3)\n"
               "  --value-size N    SET payload bytes (default 64)\n"
               "  --keyspace N      distinct keys (default 100000)\n"
               "  --set-percent N   percentage of SETs (default 10)\n"
               "  --connect-batch N connections opened before waiting for "
               "them\n"
               "                    to establish (default 128)\n"
               "  --label TEXT      label echoed into the output\n"
               "  --csv             print one CSV row instead of a report\n",
               argv0);
}

}  // namespace

int main(int argc, char** argv) {
  std::signal(SIGPIPE, SIG_IGN);
  Options opts;

  for (int i = 1; i < argc; ++i) {
    std::string arg = argv[i];
    auto value = [&]() -> const char* {
      if (i + 1 >= argc) {
        std::fprintf(stderr, "loadgen: %s needs a value\n", arg.c_str());
        std::exit(2);
      }
      return argv[++i];
    };
    if (arg == "--port") opts.port = static_cast<uint16_t>(std::atoi(value()));
    else if (arg == "--connections") opts.connections = std::atoi(value());
    else if (arg == "--threads") opts.threads = std::atoi(value());
    else if (arg == "--depth") opts.depth = std::atoi(value());
    else if (arg == "--duration") opts.duration_s = std::atof(value());
    else if (arg == "--warmup") opts.warmup_s = std::atof(value());
    else if (arg == "--value-size") opts.value_size = std::atoi(value());
    else if (arg == "--keyspace") opts.keyspace = std::atoi(value());
    else if (arg == "--set-percent") opts.set_percent = std::atoi(value());
    else if (arg == "--connect-batch") opts.connect_batch = std::atoi(value());
    else if (arg == "--label") opts.label = value();
    else if (arg == "--csv") opts.csv = true;
    else if (arg == "--help" || arg == "-h") { Usage(argv[0]); return 0; }
    else { std::fprintf(stderr, "loadgen: unknown option %s\n", arg.c_str()); Usage(argv[0]); return 2; }
  }

  if (opts.connections < 1 || opts.threads < 1 || opts.depth < 1 ||
      opts.keyspace < 1 || opts.value_size < 0 || opts.set_percent < 0 ||
      opts.set_percent > 100) {
    std::fprintf(stderr, "loadgen: invalid options\n");
    return 2;
  }
  if (opts.threads > opts.connections) opts.threads = opts.connections;

  std::string value(static_cast<size_t>(opts.value_size), 'v');

  std::vector<std::unique_ptr<Worker>> workers;
  for (int t = 0; t < opts.threads; ++t) {
    workers.push_back(std::make_unique<Worker>(t, opts, value));
  }

  // Spread connections as evenly as possible over the worker threads.
  int base = opts.connections / opts.threads;
  int extra = opts.connections % opts.threads;
  for (int t = 0; t < opts.threads; ++t) {
    int count = base + (t < extra ? 1 : 0);
    std::string err;
    if (!workers[t]->Connect(count, opts.connect_batch, &err)) {
      std::fprintf(stderr, "loadgen: %s\n", err.c_str());
      return 1;
    }
  }

  std::atomic<bool> go{false};
  uint64_t start_ns = NowNanos();
  uint64_t warmup_end_ns =
      start_ns + static_cast<uint64_t>(opts.warmup_s * 1e9);
  uint64_t run_end_ns =
      warmup_end_ns + static_cast<uint64_t>(opts.duration_s * 1e9);

  std::vector<std::thread> threads;
  for (int t = 0; t < opts.threads; ++t) {
    Worker* w = workers[t].get();
    threads.emplace_back([w, &go, warmup_end_ns, run_end_ns] {
      w->Run(&go, warmup_end_ns, run_end_ns);
    });
  }
  go.store(true, std::memory_order_release);
  for (auto& th : threads) th.join();

  Histogram total;
  uint64_t ops = 0, errors = 0, dropped = 0;
  double measured = 0.0;
  for (auto& w : workers) {
    total.Merge(w->hist());
    ops += w->ops();
    errors += w->errors();
    dropped += w->dropped();
    measured = std::max(measured, w->measured_seconds());
    w->Close();
  }

  double throughput = measured > 0 ? static_cast<double>(ops) / measured : 0.0;

  if (opts.csv) {
    // label,connections,threads,depth,value_size,set_percent,seconds,ops,
    // ops_per_sec,p50_us,p99_us,p999_us,max_us,errors,dropped
    std::printf("%s,%d,%d,%d,%d,%d,%.3f,%llu,%.0f,%.1f,%.1f,%.1f,%.1f,%llu,%llu\n",
                opts.label.c_str(), opts.connections, opts.threads, opts.depth,
                opts.value_size, opts.set_percent, measured,
                static_cast<unsigned long long>(ops), throughput,
                total.Quantile(0.50), total.Quantile(0.99),
                total.Quantile(0.999),
                static_cast<double>(total.max_nanos()) / 1000.0,
                static_cast<unsigned long long>(errors),
                static_cast<unsigned long long>(dropped));
  } else {
    std::printf("connections=%d threads=%d depth=%d value=%dB set=%d%% "
                "keyspace=%d\n",
                opts.connections, opts.threads, opts.depth, opts.value_size,
                opts.set_percent, opts.keyspace);
    std::printf("measured %.3fs after %.1fs warmup\n", measured,
                opts.warmup_s);
    std::printf("  ops           %llu\n",
                static_cast<unsigned long long>(ops));
    std::printf("  throughput    %.0f ops/sec\n", throughput);
    std::printf("  latency mean  %.1f us\n", total.mean_micros());
    std::printf("  latency p50   %.1f us\n", total.Quantile(0.50));
    std::printf("  latency p99   %.1f us\n", total.Quantile(0.99));
    std::printf("  latency p99.9 %.1f us\n", total.Quantile(0.999));
    std::printf("  latency max   %.1f us\n",
                static_cast<double>(total.max_nanos()) / 1000.0);
    std::printf("  errors        %llu\n",
                static_cast<unsigned long long>(errors));
    std::printf("  dropped conns %llu\n",
                static_cast<unsigned long long>(dropped));
  }

  if (dropped > 0 || errors > 0) return 1;
  return 0;
}
