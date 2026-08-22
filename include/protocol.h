#pragma once

// RESP2 request parsing and reply serialization.
//
// The wire format is the Redis protocol subset needed by this store, which
// gives binary-safe keys and values and a framing that a streaming parser can
// resume mid-message. Inline commands ("GET foo\r\n") are also accepted so a
// plain netcat session can drive the server by hand.

#include <cstddef>
#include <cstdint>
#include <string_view>
#include <vector>

#include "buffer.h"

namespace memcask {

// Guard rails against a malicious or broken peer allocating the server to
// death before a single byte of payload arrives.
constexpr size_t kMaxArgs = 1024;
constexpr size_t kMaxBulkLen = 64u * 1024 * 1024;
constexpr size_t kMaxInlineLen = 64 * 1024;

enum class ParseStatus {
  kOk,          // a full request was decoded
  kIncomplete,  // need more bytes; nothing consumed
  kError,       // protocol violation; connection should be closed
};

// Argument vector for one request. The views point into the connection's read
// buffer and stay valid only until that buffer is consumed or compacted.
struct Request {
  std::vector<std::string_view> args;
  void clear() { args.clear(); }
  size_t size() const { return args.size(); }
  std::string_view operator[](size_t i) const { return args[i]; }
};

// Attempts to decode one request from the front of `in`. On kOk, `*consumed`
// is set to the number of bytes the request occupied.
ParseStatus ParseRequest(std::string_view in, Request* req, size_t* consumed,
                         std::string_view* err);

void ReplySimple(Buffer* out, std::string_view s);
void ReplyError(Buffer* out, std::string_view s);
void ReplyBulk(Buffer* out, std::string_view s);
void ReplyNil(Buffer* out);
void ReplyInteger(Buffer* out, int64_t n);
void ReplyArrayHeader(Buffer* out, size_t n);

// Encodes an argument vector as a RESP array. Used by the replication stream
// and by the load generator to build pipelined request batches.
void EncodeCommand(Buffer* out, const std::vector<std::string_view>& args);

}  // namespace memcask
