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
    if (!ctx.store->Set(req[1], req[2])) {
      // The entry could not fit even in an empty shard, so accepting it would
      // mean evicting the shard and then evicting the entry itself.
      ReplyError(out, "ERR value too large for the per-shard memory budget");
      return CommandOutcome::kContinue;
    }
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
    size_t budget = ctx.store->EffectiveBudget();
    char budget_text[32];
    if (budget == kUnboundedBudget) {
      std::snprintf(budget_text, sizeof(budget_text), "unbounded");
    } else {
      std::snprintf(budget_text, sizeof(budget_text), "%zu", budget);
    }
    char body[512];
    int n = std::snprintf(
        body, sizeof(body),
        "role:%s\r\npoller:%s\r\nthreads:%d\r\nshards:%zu\r\nkeys:%zu\r\n"
        "bytes_used:%zu\r\nbytes_budget:%s\r\nevictions:%llu\r\n"
        "keyspace_hits:%llu\r\nkeyspace_misses:%llu\r\n",
        ctx.role, ctx.backend, ctx.threads, ctx.store->ShardCount(),
        ctx.store->Size(),
        ctx.store->BytesUsed(), budget_text,
        static_cast<unsigned long long>(ctx.store->Evictions()),
        static_cast<unsigned long long>(ctx.store->Hits()),
        static_cast<unsigned long long>(ctx.store->Misses()));
    ReplyBulk(out, std::string_view(body, static_cast<size_t>(n)));
    return CommandOutcome::kContinue;
  }

  if (EqualsIgnoreCase(cmd, "SYNC")) {
    if (ctx.repl == nullptr) {
      ReplyError(out, "ERR replication is disabled on this server");
      return CommandOutcome::kContinue;
    }
    // No reply here: the replication session owns the socket from now on and
    // the first thing it writes is REPLSTART.
    return CommandOutcome::kDetachReplica;
  }

  if (EqualsIgnoreCase(cmd, "REPLINFO")) {
    char body[512];
    int n;
    if (ctx.repl == nullptr) {
      n = std::snprintf(body, sizeof(body), "replication:disabled\r\n");
    } else {
      ReplicationStats r = ctx.repl->Snapshot();
      n = std::snprintf(
          body, sizeof(body),
          "replication:enabled\r\nconnected_replicas:%zu\r\n"
          "sessions_started:%llu\r\nsessions_ended:%llu\r\n"
          "entries_sent:%llu\r\nbytes_sent:%llu\r\nresync_failures:%llu\r\n"
          "recording:%s\r\n",
          r.connected_replicas,
          static_cast<unsigned long long>(r.sessions_started),
          static_cast<unsigned long long>(r.sessions_ended),
          static_cast<unsigned long long>(r.entries_sent),
          static_cast<unsigned long long>(r.bytes_sent),
          static_cast<unsigned long long>(r.resync_failures),
          ctx.store->AttachedReplicas() > 0 ? "yes" : "no");
    }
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
