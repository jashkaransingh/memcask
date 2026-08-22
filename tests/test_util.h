#pragma once

// Minimal assertion helpers and a blocking RESP client for the tests.

#include <sys/socket.h>
#include <unistd.h>

#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <string>
#include <thread>
#include <vector>

#include "net.h"

namespace memcask {
namespace test {

inline int& FailureCount() {
  static int n = 0;
  return n;
}

inline void ReportFailure(const char* file, int line, const std::string& msg) {
  std::fprintf(stderr, "FAIL %s:%d: %s\n", file, line, msg.c_str());
  ++FailureCount();
}

#define CHECK(cond)                                                        \
  do {                                                                     \
    if (!(cond)) {                                                         \
      ::memcask::test::ReportFailure(__FILE__, __LINE__, "CHECK(" #cond ")"); \
    }                                                                      \
  } while (0)

#define CHECK_EQ(a, b)                                                     \
  do {                                                                     \
    auto va_ = (a);                                                        \
    auto vb_ = (b);                                                        \
    if (!(va_ == vb_)) {                                                   \
      ::memcask::test::ReportFailure(                                      \
          __FILE__, __LINE__,                                              \
          std::string("CHECK_EQ(" #a ", " #b ") -> ") +                    \
              ::memcask::test::Show(va_) + " vs " +                        \
              ::memcask::test::Show(vb_));                                 \
    }                                                                      \
  } while (0)

inline std::string Show(const std::string& s) {
  std::string out = "\"";
  for (char c : s) {
    if (c == '\r') out += "\\r";
    else if (c == '\n') out += "\\n";
    else if (c >= 32 && c < 127) out += c;
    else {
      char buf[8];
      std::snprintf(buf, sizeof(buf), "\\x%02x", static_cast<unsigned char>(c));
      out += buf;
    }
  }
  out += "\"";
  if (out.size() > 130) out = out.substr(0, 128) + "...\"";
  return out;
}
inline std::string Show(const char* s) { return Show(std::string(s)); }
inline std::string Show(bool b) { return b ? "true" : "false"; }
template <typename T>
inline std::string Show(T v) { return std::to_string(v); }

// Runs `name`, prints a pass/fail line, and keeps going so one failure does
// not hide the rest of the suite.
inline void RunTest(const char* name, void (*fn)()) {
  int before = FailureCount();
  fn();
  bool ok = FailureCount() == before;
  std::fprintf(stderr, "  %-46s %s\n", name, ok ? "ok" : "FAILED");
}

inline int TestMain(const char* suite) {
  if (FailureCount() == 0) {
    std::fprintf(stderr, "%s: all checks passed\n", suite);
    return 0;
  }
  std::fprintf(stderr, "%s: %d check(s) failed\n", suite, FailureCount());
  return 1;
}

// Blocking client speaking RESP2. Replies are normalized to a printable form
// so tests can compare them as plain strings:
//   simple string  -> "+OK"
//   error          -> "-ERR ..."
//   integer        -> ":3"
//   bulk string    -> "$hello"
//   nil            -> "$-1"
//   array          -> "*2[$a,$b]"
class Client {
 public:
  Client() = default;
  ~Client() { Close(); }
  Client(const Client&) = delete;
  Client& operator=(const Client&) = delete;

  bool Connect(uint16_t port) {
    std::string err;
    fd_ = DialLocal(port, &err);
    if (fd_ < 0) std::fprintf(stderr, "connect failed: %s\n", err.c_str());
    return fd_ >= 0;
  }

  void Close() {
    if (fd_ >= 0) ::close(fd_);
    fd_ = -1;
  }

  int fd() const { return fd_; }

  bool SendRaw(const std::string& bytes) {
    size_t sent = 0;
    while (sent < bytes.size()) {
      ssize_t n = ::send(fd_, bytes.data() + sent, bytes.size() - sent, 0);
      if (n < 0) {
        if (errno == EINTR) continue;
        return false;
      }
      sent += static_cast<size_t>(n);
    }
    return true;
  }

  // Builds a RESP array from the given arguments and sends it.
  bool Send(const std::vector<std::string>& args) {
    return SendRaw(Encode(args));
  }

  static std::string Encode(const std::vector<std::string>& args) {
    std::string s = "*" + std::to_string(args.size()) + "\r\n";
    for (const auto& a : args) {
      s += "$" + std::to_string(a.size()) + "\r\n" + a + "\r\n";
    }
    return s;
  }

  std::string Command(const std::vector<std::string>& args) {
    if (!Send(args)) return "<send failed>";
    return ReadReply();
  }

  // Reads exactly one reply, pulling more bytes from the socket as needed.
  std::string ReadReply() {
    for (;;) {
      size_t consumed = 0;
      std::string decoded;
      if (Decode(buf_, &consumed, &decoded)) {
        buf_.erase(0, consumed);
        return decoded;
      }
      if (!Fill()) return "<eof>";
    }
  }

  // True once the peer has closed and no bytes remain.
  bool AtEof() {
    if (!buf_.empty()) return false;
    return !Fill();
  }

 private:
  bool Fill() {
    char tmp[8192];
    ssize_t n = ::recv(fd_, tmp, sizeof(tmp), 0);
    if (n <= 0) return false;
    buf_.append(tmp, static_cast<size_t>(n));
    return true;
  }

  static bool Decode(const std::string& in, size_t* consumed,
                     std::string* out) {
    if (in.empty()) return false;
    size_t crlf = in.find("\r\n");
    if (crlf == std::string::npos) return false;
    char type = in[0];
    std::string head = in.substr(1, crlf - 1);

    if (type == '+' || type == '-' || type == ':') {
      *out = std::string(1, type) + head;
      *consumed = crlf + 2;
      return true;
    }
    if (type == '$') {
      long len = std::strtol(head.c_str(), nullptr, 10);
      if (len < 0) {
        *out = "$-1";
        *consumed = crlf + 2;
        return true;
      }
      size_t need = crlf + 2 + static_cast<size_t>(len) + 2;
      if (in.size() < need) return false;
      *out = "$" + in.substr(crlf + 2, static_cast<size_t>(len));
      *consumed = need;
      return true;
    }
    if (type == '*') {
      long n = std::strtol(head.c_str(), nullptr, 10);
      size_t pos = crlf + 2;
      std::string body;
      for (long i = 0; i < n; ++i) {
        size_t used = 0;
        std::string elem;
        if (!Decode(in.substr(pos), &used, &elem)) return false;
        if (i) body += ",";
        body += elem;
        pos += used;
      }
      *out = "*" + std::to_string(n) + "[" + body + "]";
      *consumed = pos;
      return true;
    }
    *out = "<bad reply type>";
    *consumed = in.size();
    return true;
  }

  int fd_ = -1;
  std::string buf_;
};

}  // namespace test
}  // namespace memcask
