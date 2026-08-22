#pragma once

// Command dispatch: turns a parsed Request into a reply appended to `out`.
//
// Kept separate from the event loop so that the same execution path can be
// driven by tests and by a replica applying entries off the op-log, without
// dragging a socket along.

#include <cstdint>
#include <string_view>

#include "buffer.h"
#include "protocol.h"
#include "shard.h"

namespace memcask {

// What the connection should do after the reply has been queued.
enum class CommandOutcome {
  kContinue,
  kClose,  // QUIT, or a protocol error the peer cannot recover from
};

struct ServerContext {
  ShardedMap* store = nullptr;
  const char* backend = "";   // poller backend name, reported by INFO
  int threads = 0;
};

CommandOutcome ExecuteCommand(const Request& req, const ServerContext& ctx,
                              Buffer* out);

// Case-insensitive comparison against an uppercase ASCII literal. Command
// names arrive in whatever case the client felt like using.
bool EqualsIgnoreCase(std::string_view a, std::string_view upper);

}  // namespace memcask
