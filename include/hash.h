#pragma once

// 64-bit string hash with strong avalanche.
//
// std::hash for strings is implementation-defined and weak on some standard
// libraries, which matters here: shard selection is a direct function of the
// hash, so poor mixing turns an ordinary key pattern into a hot shard and
// undoes the lock striping. This is a wyhash-style construction whose mixing
// step folds a 64x64 -> 128 multiply, giving every input bit a path to every
// output bit.

#include <cstdint>
#include <cstring>
#include <string_view>

namespace memcask {
namespace detail {

// Arbitrary odd constants with roughly balanced bit patterns.
constexpr uint64_t kSecret0 = 0xa0761d6478bd642full;
constexpr uint64_t kSecret1 = 0xe7037ed1a0b428dbull;
constexpr uint64_t kSecret2 = 0x8ebc6af09c88c6e3ull;
constexpr uint64_t kSecret3 = 0x589965cc75374cc3ull;

// Multiplies to 128 bits and folds the halves together. The fold is what
// makes this a good mixer: the high half depends on the whole product.
inline uint64_t Mix(uint64_t a, uint64_t b) {
#if defined(__SIZEOF_INT128__)
  __extension__ using u128 = unsigned __int128;
  u128 r = static_cast<u128>(a) * static_cast<u128>(b);
  return static_cast<uint64_t>(r) ^ static_cast<uint64_t>(r >> 64);
#else
  uint64_t a_lo = a & 0xffffffffull, a_hi = a >> 32;
  uint64_t b_lo = b & 0xffffffffull, b_hi = b >> 32;
  uint64_t ll = a_lo * b_lo, lh = a_lo * b_hi;
  uint64_t hl = a_hi * b_lo, hh = a_hi * b_hi;
  uint64_t cross = (ll >> 32) + (lh & 0xffffffffull) + hl;
  uint64_t hi = hh + (cross >> 32) + (lh >> 32);
  uint64_t lo = (cross << 32) | (ll & 0xffffffffull);
  return lo ^ hi;
#endif
}

inline uint64_t Read64(const uint8_t* p) {
  uint64_t v;
  std::memcpy(&v, p, sizeof(v));
  return v;
}

inline uint64_t Read32(const uint8_t* p) {
  uint32_t v;
  std::memcpy(&v, p, sizeof(v));
  return v;
}

}  // namespace detail

// Byte order is not normalized: the hash only has to be stable within one
// process, and shard assignment never crosses a machine boundary.
inline uint64_t HashKey(std::string_view key) {
  const uint8_t* p = reinterpret_cast<const uint8_t*>(key.data());
  size_t len = key.size();
  uint64_t h = detail::Mix(len ^ detail::kSecret0, detail::kSecret1);

  while (len >= 16) {
    h = detail::Mix(detail::Read64(p) ^ detail::kSecret1,
                    detail::Read64(p + 8) ^ h);
    p += 16;
    len -= 16;
  }
  if (len >= 8) {
    h = detail::Mix(detail::Read64(p) ^ detail::kSecret2, h);
    p += 8;
    len -= 8;
  }
  if (len >= 4) {
    h = detail::Mix(detail::Read32(p) ^ detail::kSecret3, h);
    p += 4;
    len -= 4;
  }
  if (len > 0) {
    uint64_t tail = 0;
    for (size_t i = 0; i < len; ++i) {
      tail = (tail << 8) | static_cast<uint64_t>(p[i]);
    }
    h = detail::Mix(tail ^ detail::kSecret0, h);
  }
  return detail::Mix(h ^ static_cast<uint64_t>(key.size()), detail::kSecret2);
}

}  // namespace memcask
