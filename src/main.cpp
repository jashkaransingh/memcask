// MemCask -- TCP echo server.
//
// This is the one piece of MemCask that is real and working today. It is a
// deliberately trivial, single-threaded, blocking server: it accepts one
// connection at a time and echoes back whatever bytes it receives.
//
// It exists to prove out the socket lifecycle (socket/bind/listen/accept/
// read/write/close) that the eventual epoll-driven, multithreaded server will
// be built on top of. Everything interesting -- the event loop, sharded
// storage, eviction, replication -- is still ahead. See README.md.

#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include <cerrno>
#include <csignal>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <string>

namespace {

constexpr int kDefaultPort = 7379;
constexpr int kBacklog = 16;
constexpr size_t kBufferSize = 4096;

// Echo bytes back to the peer until it hangs up or errors out.
void HandleConnection(int client_fd) {
  char buffer[kBufferSize];

  for (;;) {
    ssize_t n = ::recv(client_fd, buffer, sizeof(buffer), 0);
    if (n == 0) {
      std::fprintf(stderr, "[memcask] peer closed connection\n");
      return;
    }
    if (n < 0) {
      if (errno == EINTR) continue;
      std::perror("[memcask] recv");
      return;
    }

    // recv() gave us n bytes; send() may accept fewer, so loop until drained.
    ssize_t written = 0;
    while (written < n) {
      ssize_t m = ::send(client_fd, buffer + written, n - written, 0);
      if (m < 0) {
        if (errno == EINTR) continue;
        std::perror("[memcask] send");
        return;
      }
      written += m;
    }
  }
}

}  // namespace

int main(int argc, char** argv) {
  // A peer that disappears mid-write would otherwise kill the process.
  std::signal(SIGPIPE, SIG_IGN);

  int port = kDefaultPort;
  if (argc > 1) {
    port = std::atoi(argv[1]);
    if (port <= 0 || port > 65535) {
      std::fprintf(stderr, "usage: %s [port]\n", argv[0]);
      return 1;
    }
  }

  int listen_fd = ::socket(AF_INET, SOCK_STREAM, 0);
  if (listen_fd < 0) {
    std::perror("[memcask] socket");
    return 1;
  }

  // Allow immediate rebind after restart instead of waiting out TIME_WAIT.
  int reuse = 1;
  if (::setsockopt(listen_fd, SOL_SOCKET, SO_REUSEADDR, &reuse,
                   sizeof(reuse)) < 0) {
    std::perror("[memcask] setsockopt");
    ::close(listen_fd);
    return 1;
  }

  sockaddr_in addr{};
  addr.sin_family = AF_INET;
  addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
  addr.sin_port = htons(static_cast<uint16_t>(port));

  if (::bind(listen_fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) < 0) {
    std::perror("[memcask] bind");
    ::close(listen_fd);
    return 1;
  }

  if (::listen(listen_fd, kBacklog) < 0) {
    std::perror("[memcask] listen");
    ::close(listen_fd);
    return 1;
  }

  std::fprintf(stderr, "[memcask] echo server listening on 127.0.0.1:%d\n",
               port);

  // Single-threaded and strictly serial: one client at a time. This is the
  // limitation the planned epoll event loop is meant to remove.
  for (;;) {
    sockaddr_in peer{};
    socklen_t peer_len = sizeof(peer);
    int client_fd =
        ::accept(listen_fd, reinterpret_cast<sockaddr*>(&peer), &peer_len);
    if (client_fd < 0) {
      if (errno == EINTR) continue;
      std::perror("[memcask] accept");
      break;
    }

    char ip[INET_ADDRSTRLEN] = {0};
    ::inet_ntop(AF_INET, &peer.sin_addr, ip, sizeof(ip));
    std::fprintf(stderr, "[memcask] accepted connection from %s:%d\n", ip,
                 ntohs(peer.sin_port));

    HandleConnection(client_fd);
    ::close(client_fd);
  }

  ::close(listen_fd);
  return 0;
}
