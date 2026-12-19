#pragma once

#include <chrono>
#include <cstddef>
#include <list>
#include <memory>
#include <string>
#include <vector>

#include "source/extensions/filters/http/common/pass_through_filter.h"

#include "absl/base/thread_annotations.h"
#include "absl/container/flat_hash_map.h"
#include "absl/synchronization/mutex.h"

namespace Envoy {
namespace Extensions {
namespace HttpFilters {
namespace MyCacheFilter {

enum class LookupRoles { None, Waiter, Fetcher };

struct Waiter {
  Event::Dispatcher* dispatcher;
  Http::StreamDecoderFilterCallbacks* callbacks;
  std::shared_ptr<bool> finished_;
  std::function<void()> promote;
};

struct CacheEntry {
  Http::ResponseHeaderMapPtr header_map;
  std::vector<std::string> chunks;
  size_t total_bytes{0};
  std::chrono::steady_clock::time_point expires_at;
  std::list<std::string>::iterator lru_it;
};

class SharedCache : public std::enable_shared_from_this<SharedCache>{
public:
  explicit SharedCache(size_t max_bytes = 64 * 1024 * 1024) : max_bytes_(max_bytes) {};

  std::shared_ptr<CacheEntry> get(absl::string_view key);
  void put(std::string key, Http::ResponseHeaderMapPtr headers, std::vector<std::string> chunks,
           size_t total_bytes, std::chrono::seconds ttl);
  LookupRoles fetchOrWait(absl::string_view key, Waiter waiter);    
  void notifyWaiters(std::vector<Waiter> waiters, std::shared_ptr<CacheEntry> entry);
  void inform_waiters(absl::string_view key, std::shared_ptr<CacheEntry> entry);
  void promoteNextWaiter(absl::string_view key);
private:
  const size_t max_bytes_;
  mutable absl::Mutex mu_;
  size_t current_bytes_ ABSL_GUARDED_BY(mu_){0};
  std::list<std::string> lru_list_ ABSL_GUARDED_BY(mu_);
  absl::flat_hash_map<absl::string_view, std::shared_ptr<CacheEntry>>
      hashe_map_ ABSL_GUARDED_BY(mu_);
  absl::flat_hash_map<std::string, std::vector<Waiter>> processing_map_ ABSL_GUARDED_BY(mu_);
};

class MyFilter : public Http::PassThroughFilter {
public:
  explicit MyFilter(std::shared_ptr<SharedCache> cache) : cache_(std::move(cache)) {
    finished_ = std::make_shared<bool>(true);
  }

  Http::FilterHeadersStatus decodeHeaders(Http::RequestHeaderMap& headers,
                                          bool end_stream) override;
  Http::FilterHeadersStatus encodeHeaders(Http::ResponseHeaderMap& headers,
                                          bool end_stream) override;
  Http::FilterDataStatus encodeData(Buffer::Instance& data, bool end_stream) override;
  void onDestroy() override;

private:
  std::shared_ptr<bool> finished_;
  LookupRoles role_ {LookupRoles::None};
  std::shared_ptr<SharedCache> cache_;
  std::string cache_key_;
  Http::ResponseHeaderMapPtr captured_headers_;
  std::vector<std::string> captured_chunks_;
  size_t captured_bytes_{0};
};

} // namespace MyCacheFilter
} // namespace HttpFilters
} // namespace Extensions
} // namespace Envoy