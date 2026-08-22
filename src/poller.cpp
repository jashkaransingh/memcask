#include "poller.h"

#include <unistd.h>

#include <cerrno>
#include <cstring>

#if defined(__linux__)
#include <sys/epoll.h>
#elif defined(__APPLE__) || defined(__FreeBSD__) || defined(__NetBSD__) || \
    defined(__OpenBSD__)
#include <sys/event.h>
#include <sys/time.h>
#include <sys/types.h>
#define MEMCASK_KQUEUE 1
#else
#error "no supported readiness backend for this platform"
#endif

namespace memcask {

const char* Poller::BackendName() {
#if defined(__linux__)
  return "epoll";
#else
  return "kqueue";
#endif
}

void Poller::RememberInterest(int fd, uint32_t interest) {
  if (fd < 0) return;
  if (static_cast<size_t>(fd) >= interest_.size()) {
    interest_.resize(static_cast<size_t>(fd) + 64, kPollNone);
  }
  interest_[static_cast<size_t>(fd)] = interest;
}

uint32_t Poller::InterestOf(int fd) const {
  if (fd < 0 || static_cast<size_t>(fd) >= interest_.size()) return kPollNone;
  return interest_[static_cast<size_t>(fd)];
}

#if defined(__linux__)

Poller::Poller() {
  fd_ = ::epoll_create1(EPOLL_CLOEXEC);
  if (fd_ < 0) error_ = std::string("epoll_create1: ") + std::strerror(errno);
  raw_.resize(capacity_ * sizeof(struct epoll_event));
}

Poller::~Poller() {
  if (fd_ >= 0) ::close(fd_);
}

static uint32_t ToEpollMask(uint32_t interest) {
  // EPOLLET makes every registration edge-triggered. EPOLLRDHUP surfaces a
  // half-close without needing a zero-length read to discover it.
  uint32_t m = EPOLLET | EPOLLRDHUP;
  if (interest & kPollRead) m |= EPOLLIN;
  if (interest & kPollWrite) m |= EPOLLOUT;
  return m;
}

bool Poller::Add(int fd, uint32_t interest, void* data) {
  struct epoll_event ev {};
  ev.events = ToEpollMask(interest);
  ev.data.ptr = data;
  if (::epoll_ctl(fd_, EPOLL_CTL_ADD, fd, &ev) < 0) {
    error_ = std::string("epoll_ctl(ADD): ") + std::strerror(errno);
    return false;
  }
  RememberInterest(fd, interest);
  return true;
}

bool Poller::Update(int fd, uint32_t interest, void* data) {
  if (InterestOf(fd) == interest) return true;
  struct epoll_event ev {};
  ev.events = ToEpollMask(interest);
  ev.data.ptr = data;
  if (::epoll_ctl(fd_, EPOLL_CTL_MOD, fd, &ev) < 0) {
    error_ = std::string("epoll_ctl(MOD): ") + std::strerror(errno);
    return false;
  }
  RememberInterest(fd, interest);
  return true;
}

bool Poller::Remove(int fd) {
  RememberInterest(fd, kPollNone);
  if (::epoll_ctl(fd_, EPOLL_CTL_DEL, fd, nullptr) < 0) {
    if (errno == ENOENT || errno == EBADF) return true;
    error_ = std::string("epoll_ctl(DEL): ") + std::strerror(errno);
    return false;
  }
  return true;
}

int Poller::Wait(std::vector<PollEvent>* out, int timeout_ms) {
  auto* evs = reinterpret_cast<struct epoll_event*>(raw_.data());
  int n = ::epoll_wait(fd_, evs, static_cast<int>(capacity_), timeout_ms);
  if (n < 0) {
    if (errno == EINTR) return 0;
    error_ = std::string("epoll_wait: ") + std::strerror(errno);
    return -1;
  }
  for (int i = 0; i < n; ++i) {
    uint32_t f = kPollNone;
    uint32_t e = evs[i].events;
    if (e & EPOLLIN) f |= kPollRead;
    if (e & EPOLLOUT) f |= kPollWrite;
    if (e & EPOLLERR) f |= kPollError;
    if (e & (EPOLLHUP | EPOLLRDHUP)) f |= kPollHangup;
    out->push_back(PollEvent{evs[i].data.ptr, f});
  }
  // A full batch means more may be waiting; grow so the next wait drains more
  // of the ready set per syscall.
  if (n == static_cast<int>(capacity_) && capacity_ < 4096) {
    capacity_ *= 2;
    raw_.resize(capacity_ * sizeof(struct epoll_event));
  }
  return n;
}

#else  // kqueue

Poller::Poller() {
  fd_ = ::kqueue();
  if (fd_ < 0) error_ = std::string("kqueue: ") + std::strerror(errno);
  raw_.resize(capacity_ * sizeof(struct kevent));
}

Poller::~Poller() {
  if (fd_ >= 0) ::close(fd_);
}

// kqueue registers each filter separately, so a change of interest becomes a
// set of EV_ADD and EV_DELETE operations derived from the previous interest.
bool Poller::Update(int fd, uint32_t interest, void* data) {
  uint32_t prev = InterestOf(fd);
  struct kevent changes[2];
  int n = 0;

  bool want_read = interest & kPollRead;
  bool had_read = prev & kPollRead;
  if (want_read != had_read) {
    EV_SET(&changes[n++], fd, EVFILT_READ,
           want_read ? (EV_ADD | EV_CLEAR) : EV_DELETE, 0, 0, data);
  } else if (want_read) {
    EV_SET(&changes[n++], fd, EVFILT_READ, EV_ADD | EV_CLEAR, 0, 0, data);
  }

  bool want_write = interest & kPollWrite;
  bool had_write = prev & kPollWrite;
  if (want_write != had_write) {
    EV_SET(&changes[n++], fd, EVFILT_WRITE,
           want_write ? (EV_ADD | EV_CLEAR) : EV_DELETE, 0, 0, data);
  } else if (want_write) {
    EV_SET(&changes[n++], fd, EVFILT_WRITE, EV_ADD | EV_CLEAR, 0, 0, data);
  }

  if (n > 0 && ::kevent(fd_, changes, n, nullptr, 0, nullptr) < 0) {
    // ENOENT from an EV_DELETE of a filter the kernel already dropped (for
    // instance after the peer vanished) is not an error worth propagating.
    if (errno != ENOENT) {
      error_ = std::string("kevent(change): ") + std::strerror(errno);
      return false;
    }
  }
  RememberInterest(fd, interest);
  return true;
}

bool Poller::Add(int fd, uint32_t interest, void* data) {
  RememberInterest(fd, kPollNone);
  return Update(fd, interest, data);
}

bool Poller::Remove(int fd) {
  return Update(fd, kPollNone, nullptr);
}

int Poller::Wait(std::vector<PollEvent>* out, int timeout_ms) {
  auto* evs = reinterpret_cast<struct kevent*>(raw_.data());
  struct timespec ts;
  struct timespec* tsp = nullptr;
  if (timeout_ms >= 0) {
    ts.tv_sec = timeout_ms / 1000;
    ts.tv_nsec = static_cast<long>(timeout_ms % 1000) * 1000000L;
    tsp = &ts;
  }
  int n = ::kevent(fd_, nullptr, 0, evs, static_cast<int>(capacity_), tsp);
  if (n < 0) {
    if (errno == EINTR) return 0;
    error_ = std::string("kevent(wait): ") + std::strerror(errno);
    return -1;
  }
  for (int i = 0; i < n; ++i) {
    uint32_t f = kPollNone;
    if (evs[i].filter == EVFILT_READ) f |= kPollRead;
    if (evs[i].filter == EVFILT_WRITE) f |= kPollWrite;
    if (evs[i].flags & EV_EOF) f |= kPollHangup;
    if (evs[i].flags & EV_ERROR) f |= kPollError;
    out->push_back(PollEvent{evs[i].udata, f});
  }
  if (n == static_cast<int>(capacity_) && capacity_ < 4096) {
    capacity_ *= 2;
    raw_.resize(capacity_ * sizeof(struct kevent));
  }
  return n;
}

#endif

}  // namespace memcask
