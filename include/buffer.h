#pragma once

// Growable byte buffer with independent read and write cursors.
//
// Edge-triggered I/O forces buffering on both directions: a read must drain
// the socket until EAGAIN even if that yields half a command, and a write may
// be accepted only in part, leaving a tail to retry on the next EPOLLOUT.

#include <cstddef>
#include <cstring>
#include <string_view>
#include <vector>

namespace memcask {

class Buffer {
 public:
  explicit Buffer(size_t initial = 4096) : data_(initial) {}

  const char* ReadPtr() const { return data_.data() + read_pos_; }
  size_t ReadableBytes() const { return write_pos_ - read_pos_; }
  bool Empty() const { return ReadableBytes() == 0; }

  std::string_view Readable() const {
    return std::string_view(ReadPtr(), ReadableBytes());
  }

  void Consume(size_t n) {
    read_pos_ += n;
    if (read_pos_ == write_pos_) {
      read_pos_ = 0;
      write_pos_ = 0;
    }
  }

  // Space the caller may write into directly, e.g. as a recv() destination.
  char* WritePtr() { return data_.data() + write_pos_; }
  size_t WritableBytes() const { return data_.size() - write_pos_; }
  void Commit(size_t n) { write_pos_ += n; }

  // Guarantee at least `n` writable bytes, compacting before growing so a
  // long-lived connection does not ratchet its buffer upward forever.
  void Reserve(size_t n) {
    if (WritableBytes() >= n) return;
    if (read_pos_ > 0) {
      size_t readable = ReadableBytes();
      if (readable > 0) std::memmove(data_.data(), data_.data() + read_pos_, readable);
      read_pos_ = 0;
      write_pos_ = readable;
      if (WritableBytes() >= n) return;
    }
    size_t needed = write_pos_ + n;
    size_t cap = data_.size() ? data_.size() : 4096;
    while (cap < needed) cap *= 2;
    data_.resize(cap);
  }

  void Append(const char* p, size_t n) {
    Reserve(n);
    std::memcpy(WritePtr(), p, n);
    Commit(n);
  }
  void Append(std::string_view s) { Append(s.data(), s.size()); }
  void AppendByte(char c) { Append(&c, 1); }

  size_t Capacity() const { return data_.size(); }

  // Release an oversized buffer once it has been fully drained, so that one
  // large request does not permanently inflate an idle connection.
  void ShrinkIfIdle(size_t threshold) {
    if (Empty() && data_.size() > threshold) {
      data_.assign(threshold, 0);
      data_.shrink_to_fit();
      read_pos_ = 0;
      write_pos_ = 0;
    }
  }

 private:
  std::vector<char> data_;
  size_t read_pos_ = 0;
  size_t write_pos_ = 0;
};

}  // namespace memcask
