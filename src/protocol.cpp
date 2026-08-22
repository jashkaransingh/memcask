#include "protocol.h"

#include <cstdio>
#include <cstring>

namespace memcask {
namespace {

// Parses a non-negative decimal integer, rejecting empty input, overflow and
// any trailing garbage. Redis-style negative lengths are handled by callers.
bool ParseInt(std::string_view s, int64_t* out) {
  if (s.empty() || s.size() > 20) return false;
  size_t i = 0;
  bool neg = false;
  if (s[0] == '-') {
    neg = true;
    i = 1;
    if (s.size() == 1) return false;
  }
  int64_t v = 0;
  for (; i < s.size(); ++i) {
    if (s[i] < '0' || s[i] > '9') return false;
    int digit = s[i] - '0';
    if (v > (INT64_MAX - digit) / 10) return false;
    v = v * 10 + digit;
  }
  *out = neg ? -v : v;
  return true;
}

// Returns the offset just past the next CRLF, or npos if the line is not yet
// complete. Only CRLF terminates a RESP line.
size_t FindCrlf(std::string_view s, size_t from) {
  for (size_t i = from; i + 1 < s.size(); ++i) {
    if (s[i] == '\r' && s[i + 1] == '\n') return i;
  }
  return std::string_view::npos;
}

ParseStatus ParseInline(std::string_view in, Request* req, size_t* consumed,
                        std::string_view* err) {
  size_t nl = in.find('\n');
  if (nl == std::string_view::npos) {
    if (in.size() > kMaxInlineLen) {
      *err = "ERR inline request too long";
      return ParseStatus::kError;
    }
    return ParseStatus::kIncomplete;
  }
  size_t end = nl;
  if (end > 0 && in[end - 1] == '\r') --end;

  std::string_view line = in.substr(0, end);
  size_t i = 0;
  while (i < line.size()) {
    while (i < line.size() && (line[i] == ' ' || line[i] == '\t')) ++i;
    if (i >= line.size()) break;
    size_t start = i;
    while (i < line.size() && line[i] != ' ' && line[i] != '\t') ++i;
    if (req->args.size() >= kMaxArgs) {
      *err = "ERR too many arguments";
      return ParseStatus::kError;
    }
    req->args.push_back(line.substr(start, i - start));
  }
  *consumed = nl + 1;
  return ParseStatus::kOk;
}

}  // namespace

ParseStatus ParseRequest(std::string_view in, Request* req, size_t* consumed,
                         std::string_view* err) {
  req->clear();
  *consumed = 0;
  if (in.empty()) return ParseStatus::kIncomplete;

  if (in[0] != '*') return ParseInline(in, req, consumed, err);

  size_t crlf = FindCrlf(in, 0);
  if (crlf == std::string_view::npos) {
    if (in.size() > 64) {
      *err = "ERR protocol error: invalid multibulk length";
      return ParseStatus::kError;
    }
    return ParseStatus::kIncomplete;
  }

  int64_t argc = 0;
  if (!ParseInt(in.substr(1, crlf - 1), &argc)) {
    *err = "ERR protocol error: invalid multibulk length";
    return ParseStatus::kError;
  }
  size_t pos = crlf + 2;

  // "*0" and "*-1" are well-formed no-ops rather than errors: a client may
  // legitimately send an empty array, and the caller simply gets zero args.
  if (argc <= 0) {
    *consumed = pos;
    return ParseStatus::kOk;
  }
  if (static_cast<size_t>(argc) > kMaxArgs) {
    *err = "ERR protocol error: invalid multibulk length";
    return ParseStatus::kError;
  }

  req->args.reserve(static_cast<size_t>(argc));
  for (int64_t a = 0; a < argc; ++a) {
    if (pos >= in.size()) return ParseStatus::kIncomplete;
    if (in[pos] != '$') {
      *err = "ERR protocol error: expected '$'";
      return ParseStatus::kError;
    }
    size_t line_end = FindCrlf(in, pos);
    if (line_end == std::string_view::npos) {
      if (in.size() - pos > 64) {
        *err = "ERR protocol error: invalid bulk length";
        return ParseStatus::kError;
      }
      return ParseStatus::kIncomplete;
    }
    int64_t len = 0;
    if (!ParseInt(in.substr(pos + 1, line_end - pos - 1), &len) || len < 0 ||
        static_cast<size_t>(len) > kMaxBulkLen) {
      *err = "ERR protocol error: invalid bulk length";
      return ParseStatus::kError;
    }
    size_t body = line_end + 2;
    // Body plus its own trailing CRLF must both be present.
    if (in.size() < body + static_cast<size_t>(len) + 2) {
      return ParseStatus::kIncomplete;
    }
    if (in[body + len] != '\r' || in[body + len + 1] != '\n') {
      *err = "ERR protocol error: unterminated bulk string";
      return ParseStatus::kError;
    }
    req->args.push_back(in.substr(body, static_cast<size_t>(len)));
    pos = body + static_cast<size_t>(len) + 2;
  }

  *consumed = pos;
  return ParseStatus::kOk;
}

void ReplySimple(Buffer* out, std::string_view s) {
  out->AppendByte('+');
  out->Append(s);
  out->Append("\r\n");
}

void ReplyError(Buffer* out, std::string_view s) {
  out->AppendByte('-');
  out->Append(s);
  out->Append("\r\n");
}

void ReplyBulk(Buffer* out, std::string_view s) {
  char hdr[32];
  int n = std::snprintf(hdr, sizeof(hdr), "$%zu\r\n", s.size());
  out->Append(hdr, static_cast<size_t>(n));
  out->Append(s);
  out->Append("\r\n");
}

void ReplyNil(Buffer* out) { out->Append("$-1\r\n"); }

void ReplyInteger(Buffer* out, int64_t n) {
  char buf[32];
  int m = std::snprintf(buf, sizeof(buf), ":%lld\r\n",
                        static_cast<long long>(n));
  out->Append(buf, static_cast<size_t>(m));
}

void ReplyArrayHeader(Buffer* out, size_t n) {
  char buf[32];
  int m = std::snprintf(buf, sizeof(buf), "*%zu\r\n", n);
  out->Append(buf, static_cast<size_t>(m));
}

void EncodeCommand(Buffer* out, const std::vector<std::string_view>& args) {
  ReplyArrayHeader(out, args.size());
  for (const auto& a : args) ReplyBulk(out, a);
}

}  // namespace memcask
