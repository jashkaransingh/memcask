// Wire protocol tests: framing, resumption across partial reads, and the
// error cases a hostile or buggy client can produce.

#include "protocol.h"

#include <string>
#include <vector>

#include "test_util.h"

using namespace memcask;
using memcask::test::Client;

namespace {

struct Parsed {
  ParseStatus status;
  std::vector<std::string> args;
  size_t consumed;
  std::string err;
};

Parsed Parse(const std::string& in) {
  Request req;
  size_t consumed = 0;
  std::string_view err;
  ParseStatus st = ParseRequest(in, &req, &consumed, &err);
  Parsed p;
  p.status = st;
  p.consumed = consumed;
  p.err = std::string(err);
  for (auto a : req.args) p.args.emplace_back(a);
  return p;
}

void TestRespArray() {
  Parsed p = Parse("*3\r\n$3\r\nSET\r\n$3\r\nfoo\r\n$3\r\nbar\r\n");
  CHECK(p.status == ParseStatus::kOk);
  CHECK_EQ(p.args.size(), size_t{3});
  CHECK_EQ(p.args[0], std::string("SET"));
  CHECK_EQ(p.args[1], std::string("foo"));
  CHECK_EQ(p.args[2], std::string("bar"));
  CHECK_EQ(p.consumed, size_t{31});
}

void TestInlineCommand() {
  Parsed p = Parse("GET  foo\r\n");
  CHECK(p.status == ParseStatus::kOk);
  CHECK_EQ(p.args.size(), size_t{2});
  CHECK_EQ(p.args[0], std::string("GET"));
  CHECK_EQ(p.args[1], std::string("foo"));
  CHECK_EQ(p.consumed, size_t{10});

  // Bare LF is accepted for inline commands so a terminal can drive it.
  Parsed q = Parse("PING\n");
  CHECK(q.status == ParseStatus::kOk);
  CHECK_EQ(q.args.size(), size_t{1});
  CHECK_EQ(q.args[0], std::string("PING"));
}

// Every proper prefix of a valid request must report kIncomplete and consume
// nothing, since that is exactly what a read split across TCP segments looks
// like.
void TestEveryPrefixIsIncomplete() {
  const std::string full = "*3\r\n$3\r\nSET\r\n$5\r\nhello\r\n$5\r\nworld\r\n";
  for (size_t n = 1; n < full.size(); ++n) {
    Parsed p = Parse(full.substr(0, n));
    if (p.status != ParseStatus::kIncomplete) {
      std::fprintf(stderr, "  prefix length %zu did not report kIncomplete\n", n);
    }
    CHECK(p.status == ParseStatus::kIncomplete);
    CHECK_EQ(p.consumed, size_t{0});
  }
  Parsed done = Parse(full);
  CHECK(done.status == ParseStatus::kOk);
  CHECK_EQ(done.consumed, full.size());
}

void TestPipelinedRequests() {
  std::string in =
      "*1\r\n$4\r\nPING\r\n"
      "*2\r\n$3\r\nGET\r\n$1\r\na\r\n"
      "PING\r\n";
  size_t off = 0;
  std::vector<std::vector<std::string>> got;
  for (;;) {
    Parsed p = Parse(in.substr(off));
    if (p.status != ParseStatus::kOk) break;
    got.push_back(p.args);
    off += p.consumed;
  }
  CHECK_EQ(got.size(), size_t{3});
  CHECK_EQ(off, in.size());
  CHECK_EQ(got[0][0], std::string("PING"));
  CHECK_EQ(got[1][1], std::string("a"));
  CHECK_EQ(got[2][0], std::string("PING"));
}

// Values are binary safe: a bulk string carrying CRLF must not be mistaken
// for a frame boundary.
void TestBinarySafeValue() {
  std::string value = "a\r\nb\0c";
  value.push_back('\n');
  std::string in = "*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$" +
                   std::to_string(value.size()) + "\r\n" + value + "\r\n";
  Parsed p = Parse(in);
  CHECK(p.status == ParseStatus::kOk);
  CHECK_EQ(p.args.size(), size_t{3});
  CHECK_EQ(p.args[2], value);
  CHECK_EQ(p.consumed, in.size());
}

void TestEmptyArrayIsANoOp() {
  Parsed p = Parse("*0\r\n");
  CHECK(p.status == ParseStatus::kOk);
  CHECK_EQ(p.args.size(), size_t{0});
  CHECK_EQ(p.consumed, size_t{4});

  Parsed q = Parse("*-1\r\n");
  CHECK(q.status == ParseStatus::kOk);
  CHECK_EQ(q.args.size(), size_t{0});
}

void TestMalformedInput() {
  CHECK(Parse("*x\r\n").status == ParseStatus::kError);
  CHECK(Parse("*2\r\n+OK\r\n").status == ParseStatus::kError);
  CHECK(Parse("*1\r\n$-5\r\n").status == ParseStatus::kError);
  CHECK(Parse("*1\r\n$abc\r\n").status == ParseStatus::kError);
  // Declared length that does not match the terminator that follows.
  CHECK(Parse("*1\r\n$2\r\nabc\r\n").status == ParseStatus::kError);
  // A multibulk count beyond the argument cap is rejected before allocating.
  CHECK(Parse("*99999999\r\n").status == ParseStatus::kError);
  // A bulk length beyond the payload cap is rejected before allocating.
  CHECK(Parse("*1\r\n$999999999\r\n").status == ParseStatus::kError);
  // A digit run long enough to be an overflow attempt is not accepted.
  CHECK(Parse("*1\r\n$99999999999999999999999\r\n").status ==
        ParseStatus::kError);
}

// A header that never terminates must be rejected rather than buffered
// forever waiting for a CRLF that is not coming.
void TestUnterminatedHeaderIsBounded() {
  CHECK(Parse("*" + std::string(200, '1')).status == ParseStatus::kError);
  CHECK(Parse("*1\r\n$" + std::string(200, '1')).status == ParseStatus::kError);
  std::string long_inline(kMaxInlineLen + 10, 'x');
  CHECK(Parse(long_inline).status == ParseStatus::kError);
}

void TestReplyEncoding() {
  Buffer b;
  ReplySimple(&b, "OK");
  CHECK_EQ(std::string(b.Readable()), std::string("+OK\r\n"));

  Buffer c;
  ReplyBulk(&c, "hello");
  CHECK_EQ(std::string(c.Readable()), std::string("$5\r\nhello\r\n"));

  Buffer d;
  ReplyNil(&d);
  CHECK_EQ(std::string(d.Readable()), std::string("$-1\r\n"));

  Buffer e;
  ReplyInteger(&e, -7);
  CHECK_EQ(std::string(e.Readable()), std::string(":-7\r\n"));

  Buffer f;
  ReplyError(&f, "ERR nope");
  CHECK_EQ(std::string(f.Readable()), std::string("-ERR nope\r\n"));

  Buffer g;
  std::vector<std::string_view> args = {"SET", "k", "v"};
  EncodeCommand(&g, args);
  CHECK_EQ(std::string(g.Readable()),
           std::string("*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$1\r\nv\r\n"));
}

// EncodeCommand output must be readable by ParseRequest for any payload,
// including empty strings and embedded NULs.
void TestEncodeParseRoundTrip() {
  std::string weird("a\0b\r\n", 5);
  std::vector<std::string> values = {"", "x", weird, std::string(70000, 'q')};
  for (const auto& v : values) {
    Buffer b;
    std::vector<std::string_view> args = {"SET", "key", v};
    EncodeCommand(&b, args);
    Parsed p = Parse(std::string(b.Readable()));
    CHECK(p.status == ParseStatus::kOk);
    CHECK_EQ(p.args.size(), size_t{3});
    CHECK_EQ(p.args[2], v);
  }
}

void TestBufferCompactsAndGrows() {
  Buffer b(16);
  std::string big(1000, 'z');
  b.Append(big);
  CHECK(b.Capacity() >= 1000);
  CHECK_EQ(b.ReadableBytes(), size_t{1000});
  b.Consume(400);
  CHECK_EQ(b.ReadableBytes(), size_t{600});
  CHECK_EQ(std::string(b.Readable()), std::string(600, 'z'));
  b.Consume(600);
  CHECK(b.Empty());
  b.ShrinkIfIdle(64);
  CHECK_EQ(b.Capacity(), size_t{64});
}

}  // namespace

int main() {
  std::fprintf(stderr, "protocol tests\n");
  test::RunTest("resp array", TestRespArray);
  test::RunTest("inline command", TestInlineCommand);
  test::RunTest("every prefix is incomplete", TestEveryPrefixIsIncomplete);
  test::RunTest("pipelined requests", TestPipelinedRequests);
  test::RunTest("binary safe value", TestBinarySafeValue);
  test::RunTest("empty array is a no-op", TestEmptyArrayIsANoOp);
  test::RunTest("malformed input", TestMalformedInput);
  test::RunTest("unterminated header is bounded",
                TestUnterminatedHeaderIsBounded);
  test::RunTest("reply encoding", TestReplyEncoding);
  test::RunTest("encode/parse round trip", TestEncodeParseRoundTrip);
  test::RunTest("buffer compacts and grows", TestBufferCompactsAndGrows);
  return test::TestMain("protocol");
}
