#include "commands.h"

#include <cstdio>

namespace memcask {

bool EqualsIgnoreCase(std::string_view a, std::string_view upper) {
  if (a.size() != upper.size()) return false;
  for (size_t i = 0; i < a.size(); ++i) {
    char c = a[i];
    if (c >= 'a' && c <= 'z') c = static_cast<char>(c - 'a' + 'A');
    if (c != upper[i]) return false;
  }
  return true;
}

namespace {

void WrongArity(Buffer* out, std::string_view name) {
  char msg[128];
  int n = std::snprintf(msg, sizeof(msg),
                        "ERR wrong number of arguments for '%.*s' command",
                        static_cast<int>(name.size()), name.data());
  ReplyError(out, std::string_view(msg, static_cast<size_t>(n)));
}

}  // namespace

CommandOutcome ExecuteCommand(const Request& req, const ServerContext& ctx,
                              Buffer* out) {
  if (req.size() == 0) return CommandOutcome::kContinue;

  std::string_view cmd = req[0];

  if (EqualsIgnoreCase(cmd, "GET")) {
    if (req.size() != 2) {
      WrongArity(out, cmd);
      return CommandOutcome::kContinue;
    }
    std::string value;
    if (ctx.store->Get(req[1], &value)) {
      ReplyBulk(out, value);
    } else {
      ReplyNil(out);
    }
    return CommandOutcome::kContinue;
  }

  if (EqualsIgnoreCase(cmd, "SET")) {
    if (req.size() != 3) {
      WrongArity(out, cmd);
      return CommandOutcome::kContinue;
    }
    ctx.store->Set(req[1], req[2]);
    ReplySimple(out, "OK");
    return CommandOutcome::kContinue;
  }

  if (EqualsIgnoreCase(cmd, "DEL")) {
    if (req.size() < 2) {
      WrongArity(out, cmd);
      return CommandOutcome::kContinue;
    }
    int64_t removed = 0;
    for (size_t i = 1; i < req.size(); ++i) {
      if (ctx.store->Erase(req[i])) ++removed;
    }
    ReplyInteger(out, removed);
    return CommandOutcome::kContinue;
  }

  if (EqualsIgnoreCase(cmd, "EXISTS")) {
    if (req.size() < 2) {
      WrongArity(out, cmd);
      return CommandOutcome::kContinue;
    }
    int64_t found = 0;
    std::string scratch;
    for (size_t i = 1; i < req.size(); ++i) {
      if (ctx.store->Get(req[i], &scratch)) ++found;
    }
    ReplyInteger(out, found);
    return CommandOutcome::kContinue;
  }

  if (EqualsIgnoreCase(cmd, "PING")) {
    if (req.size() == 2) {
      ReplyBulk(out, req[1]);
    } else if (req.size() == 1) {
      ReplySimple(out, "PONG");
    } else {
      WrongArity(out, cmd);
    }
    return CommandOutcome::kContinue;
  }

  if (EqualsIgnoreCase(cmd, "DBSIZE")) {
    ReplyInteger(out, static_cast<int64_t>(ctx.store->Size()));
    return CommandOutcome::kContinue;
  }

  if (EqualsIgnoreCase(cmd, "INFO")) {
    char body[512];
    int n = std::snprintf(body, sizeof(body),
                          "poller:%s\r\nthreads:%d\r\nshards:%zu\r\n"
                          "keys:%zu\r\n",
                          ctx.backend, ctx.threads, ctx.store->ShardCount(),
                          ctx.store->Size());
    ReplyBulk(out, std::string_view(body, static_cast<size_t>(n)));
    return CommandOutcome::kContinue;
  }

  if (EqualsIgnoreCase(cmd, "QUIT")) {
    ReplySimple(out, "OK");
    return CommandOutcome::kClose;
  }

  char msg[160];
  int n = std::snprintf(msg, sizeof(msg), "ERR unknown command '%.*s'",
                        static_cast<int>(cmd.size() > 64 ? 64 : cmd.size()),
                        cmd.data());
  ReplyError(out, std::string_view(msg, static_cast<size_t>(n)));
  return CommandOutcome::kContinue;
}

}  // namespace memcask
