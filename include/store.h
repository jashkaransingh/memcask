#pragma once

// Placeholder key-value store: one mutex over one hash map.
//
// This is deliberately the naive design the rest of the project exists to
// replace. It is here so the event loop has something real to serve while the
// sharded map is built; every operation in the process serializes on `mu_`,
// which is exactly the bottleneck include/shard.h describes.

#include <mutex>
#include <string>
#include <string_view>
#include <unordered_map>

namespace memcask {

class Store {
 public:
  bool Get(std::string_view key, std::string* out) {
    std::lock_guard<std::mutex> lock(mu_);
    auto it = map_.find(std::string(key));
    if (it == map_.end()) return false;
    out->assign(it->second);
    return true;
  }

  void Set(std::string_view key, std::string_view value) {
    std::lock_guard<std::mutex> lock(mu_);
    map_[std::string(key)] = std::string(value);
  }

  bool Erase(std::string_view key) {
    std::lock_guard<std::mutex> lock(mu_);
    return map_.erase(std::string(key)) > 0;
  }

  size_t Size() const {
    std::lock_guard<std::mutex> lock(mu_);
    return map_.size();
  }

 private:
  mutable std::mutex mu_;
  std::unordered_map<std::string, std::string> map_;
};

}  // namespace memcask
