#include "net.h"

#include <arpa/inet.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <sys/socket.h>
#include <unistd.h>

#include <cerrno>
#include <cstring>

#if defined(__linux__)
#include <sys/eventfd.h>
#endif

namespace memcask {

bool SetNonBlocking(int fd) {
  int flags = ::fcntl(fd, F_GETFL, 0);
  if (flags < 0) return false;
  return ::fcntl(fd, F_SETFL, flags | O_NONBLOCK) == 0;
}

bool SetTcpNoDelay(int fd) {
  int one = 1;
  return ::setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one)) == 0;
}

int CreateListener(uint16_t port, int backlog, bool reuse_port,
                   uint16_t* actual_port, std::string* err) {
  auto fail = [&](const char* what) {
    if (err) *err = std::string(what) + ": " + std::strerror(errno);
    return -1;
  };

  int fd = ::socket(AF_INET, SOCK_STREAM, 0);
  if (fd < 0) return fail("socket");

  int one = 1;
  if (::setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one)) < 0) {
    int e = errno; ::close(fd); errno = e;
    return fail("setsockopt(SO_REUSEADDR)");
  }
#ifdef SO_REUSEPORT
  if (reuse_port && ::setsockopt(fd, SOL_SOCKET, SO_REUSEPORT, &one, sizeof(one)) < 0) {
    int e = errno; ::close(fd); errno = e;
    return fail("setsockopt(SO_REUSEPORT)");
  }
#else
  (void)reuse_port;
#endif

  if (!SetNonBlocking(fd)) {
    int e = errno; ::close(fd); errno = e;
    return fail("fcntl(O_NONBLOCK)");
  }

  sockaddr_in addr{};
  addr.sin_family = AF_INET;
  addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
  addr.sin_port = htons(port);

  if (::bind(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) < 0) {
    int e = errno; ::close(fd); errno = e;
    return fail("bind");
  }
  if (::listen(fd, backlog) < 0) {
    int e = errno; ::close(fd); errno = e;
    return fail("listen");
  }

  if (actual_port) {
    sockaddr_in bound{};
    socklen_t len = sizeof(bound);
    if (::getsockname(fd, reinterpret_cast<sockaddr*>(&bound), &len) < 0) {
      int e = errno; ::close(fd); errno = e;
      return fail("getsockname");
    }
    *actual_port = ntohs(bound.sin_port);
  }
  return fd;
}

int DialLocal(uint16_t port, std::string* err) {
  int fd = ::socket(AF_INET, SOCK_STREAM, 0);
  if (fd < 0) {
    if (err) *err = std::string("socket: ") + std::strerror(errno);
    return -1;
  }
  sockaddr_in addr{};
  addr.sin_family = AF_INET;
  addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
  addr.sin_port = htons(port);
  if (::connect(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) < 0) {
    if (err) *err = std::string("connect: ") + std::strerror(errno);
    ::close(fd);
    return -1;
  }
  SetTcpNoDelay(fd);
  return fd;
}

Notifier::Notifier() {
#if defined(__linux__)
  read_fd_ = ::eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
  write_fd_ = read_fd_;
#else
  int fds[2];
  if (::pipe(fds) == 0) {
    read_fd_ = fds[0];
    write_fd_ = fds[1];
    SetNonBlocking(read_fd_);
    SetNonBlocking(write_fd_);
  }
#endif
}

Notifier::~Notifier() {
  if (write_fd_ >= 0 && write_fd_ != read_fd_) ::close(write_fd_);
  if (read_fd_ >= 0) ::close(read_fd_);
}

void Notifier::Signal() {
  if (write_fd_ < 0) return;
  uint64_t one = 1;
#if defined(__linux__)
  ssize_t n = ::write(write_fd_, &one, sizeof(one));
#else
  char byte = 1;
  ssize_t n = ::write(write_fd_, &byte, 1);
#endif
  (void)n;  // A full pipe already means a wakeup is pending.
  (void)one;
}

void Notifier::Drain() {
  if (read_fd_ < 0) return;
  char scratch[256];
  for (;;) {
    ssize_t n = ::read(read_fd_, scratch, sizeof(scratch));
    if (n <= 0) break;
    if (static_cast<size_t>(n) < sizeof(scratch)) break;
  }
}

}  // namespace memcask
