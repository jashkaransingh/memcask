#pragma once

// Socket and file-descriptor helpers shared by the event loops.

#include <cstdint>
#include <string>

namespace memcask {

// Puts `fd` into non-blocking mode. Required for edge-triggered readiness:
// a blocking fd would stall an entire event loop inside a single recv().
bool SetNonBlocking(int fd);

bool SetTcpNoDelay(int fd);

// Creates a bound, listening, non-blocking TCP socket on 127.0.0.1:port.
// Passing port 0 lets the kernel choose; the chosen port is written to
// `*actual_port` when that pointer is non-null, which is what the tests use to
// avoid racing over a fixed port number.
// Returns -1 on failure and writes a description into `err`.
int CreateListener(uint16_t port, int backlog, bool reuse_port,
                   uint16_t* actual_port, std::string* err);

// Connects to 127.0.0.1:port with a blocking socket. Used by the replica
// client and by the test/benchmark helpers.
int DialLocal(uint16_t port, std::string* err);

// Cross-thread wakeup for a Poller: eventfd on Linux, a self-pipe elsewhere.
// Signal() is safe to call from any thread; the poller then reports the read
// end as readable and the loop calls Drain().
class Notifier {
 public:
  Notifier();
  ~Notifier();
  Notifier(const Notifier&) = delete;
  Notifier& operator=(const Notifier&) = delete;

  bool ok() const { return read_fd_ >= 0; }
  int read_fd() const { return read_fd_; }

  void Signal();
  void Drain();

 private:
  int read_fd_ = -1;
  int write_fd_ = -1;
};

}  // namespace memcask
