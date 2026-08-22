#pragma once

// Edge-triggered readiness notification.
//
// Two real backends sit behind one interface: epoll with EPOLLET on Linux,
// kqueue with EV_CLEAR on macOS and the BSDs. Both deliver a readiness event
// only on the transition from not-ready to ready, so every handler must drain
// its fd until EAGAIN or risk hanging until the next transition that may
// never come.

#include <cstddef>
#include <cstdint>
#include <string>
#include <vector>

namespace memcask {

enum PollFlags : uint32_t {
  kPollNone = 0,
  kPollRead = 1u << 0,
  kPollWrite = 1u << 1,
  kPollError = 1u << 2,   // error condition reported by the kernel
  kPollHangup = 1u << 3,  // peer closed, or EV_EOF
};

struct PollEvent {
  void* data = nullptr;
  uint32_t flags = kPollNone;
};

class Poller {
 public:
  Poller();
  ~Poller();
  Poller(const Poller&) = delete;
  Poller& operator=(const Poller&) = delete;

  bool ok() const { return fd_ >= 0; }
  const std::string& error() const { return error_; }

  // Registers `fd` with the given interest, tagging events with `data`.
  bool Add(int fd, uint32_t interest, void* data);
  // Changes the interest set for an already-registered fd.
  bool Update(int fd, uint32_t interest, void* data);
  // Deregisters `fd`. Closing an fd also removes it, so this is only needed
  // when the fd stays open.
  bool Remove(int fd);

  // Blocks for up to `timeout_ms` (-1 = forever) and appends ready events to
  // `out`. Returns the number of events, or -1 on error. EINTR yields 0.
  int Wait(std::vector<PollEvent>* out, int timeout_ms);

  // Name of the backend actually compiled in: "epoll" or "kqueue".
  static const char* BackendName();

 private:
  void RememberInterest(int fd, uint32_t interest);
  uint32_t InterestOf(int fd) const;

  int fd_ = -1;
  std::string error_;
  std::vector<uint32_t> interest_;  // indexed by fd; kqueue needs the delta
  std::vector<char> raw_;           // backend event array, reused across waits
  size_t capacity_ = 128;
};

}  // namespace memcask
