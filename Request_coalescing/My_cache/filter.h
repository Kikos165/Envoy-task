#pragma once

#include <chrono>
#include <cstddef>
#include <list>
#include <memory>
#include <string>
#include <vector>
#include <utility>

#include "source/extensions/filters/http/common/pass_through_filter.h"

#include "absl/base/thread_annotations.h"
#include "absl/container/flat_hash_map.h"
#include "absl/synchronization/mutex.h"

namespace Envoy {
namespace Extensions {
namespace HttpFilters {
namespace MyCacheFilter {

enum class LookupRoles { None, Hit, Waiter, Fetcher };

struct DistributedEntry;

using CachedHeaders = std::vector<std::pair<Http::LowerCaseString, std::string>>;

struct Waiter {
  Event::Dispatcher* dispatcher;
  Http::StreamDecoderFilterCallbacks* callbacks;
  std::shared_ptr<bool> finished_;
  std::function<void(std::shared_ptr<DistributedEntry>)> promote;
};

struct DistributedEntry {
  bool caching_aborted{false};
  std::vector<Waiter> waiters;
  std::shared_ptr<const CachedHeaders> headers;
  std::vector<std::shared_ptr<const std::string>> chunks;
  size_t total_bytes{0};
};

struct CacheEntry {
  std::shared_ptr<const CachedHeaders> headers;
  std::vector<std::shared_ptr<const std::string>> chunks;
  size_t total_bytes{0};
  std::chrono::steady_clock::time_point expires_at;
  std::list<std::string>::iterator lru_it;
};

struct LookupResult {
  LookupRoles role{LookupRoles::None};
  std::shared_ptr<CacheEntry> entry;
  std::shared_ptr<DistributedEntry> fetcher_entry_;
};

class SharedCache : public std::enable_shared_from_this<SharedCache> {
public:
  explicit SharedCache(size_t max_bytes = 64 * 1024 * 1024) : max_bytes_(max_bytes) {};

  LookupResult fetchOrWait(absl::string_view key, Waiter waiter);
  void promoteNextWaiter(absl::string_view key, std::shared_ptr<DistributedEntry> from_fetcher);
  void abortCoalescing(absl::string_view key);
  void failCoalescing(absl::string_view key, std::shared_ptr<DistributedEntry> from_fetcher);
  void publishHeaders(absl::string_view key, std::shared_ptr<DistributedEntry> from_fetcher,
                      std::shared_ptr<const CachedHeaders> shared_headers,
                      bool end_stream, std::chrono::seconds ttl);

  void publishChunk(absl::string_view key, const std::shared_ptr<DistributedEntry>& from_fetcher,
                    std::shared_ptr<const std::string> chunk, bool end_stream,
                    std::chrono::seconds ttl);
  std::shared_ptr<const CacheEntry> tryLookup(absl::string_view key);

private:
  const size_t max_bytes_;
  mutable absl::Mutex mu_;
  size_t current_bytes_ ABSL_GUARDED_BY(mu_){0};
  std::list<std::string> lru_list_ ABSL_GUARDED_BY(mu_);
  absl::flat_hash_map<absl::string_view, std::shared_ptr<CacheEntry>>
      hashe_map_ ABSL_GUARDED_BY(mu_);
  absl::flat_hash_map<std::string, std::shared_ptr<DistributedEntry>>
      processing_map_ ABSL_GUARDED_BY(mu_);
  void unlockedPut(absl::string_view key, DistributedEntry& from_fetcher, std::chrono::seconds ttl)
      ABSL_EXCLUSIVE_LOCKS_REQUIRED(mu_);
  void resetWaiter(Waiter& waiter) ABSL_EXCLUSIVE_LOCKS_REQUIRED(mu_);
};


class MyFilter : public Http::PassThroughFilter {
public:
  explicit MyFilter(std::shared_ptr<SharedCache> cache) : cache_(std::move(cache)) {}
  Http::FilterHeadersStatus decodeHeaders(Http::RequestHeaderMap& headers,
                                          bool end_stream) override;
  Http::FilterHeadersStatus encodeHeaders(Http::ResponseHeaderMap& headers,
                                          bool end_stream) override;
  Http::FilterDataStatus encodeData(Buffer::Instance& data, bool end_stream) override;
  void onDestroy() override;

private:
  std::shared_ptr<bool> finished_;
  LookupRoles role_{LookupRoles::None};
  std::shared_ptr<SharedCache> cache_;
  std::string cache_key_;
  std::shared_ptr<DistributedEntry> fetcher_entry_;
  void finishFetching();
  std::shared_ptr<const CacheEntry> active_hit_entry_;
};

} // namespace MyCacheFilter
} // namespace HttpFilters
} // namespace Extensions
} // namespace Envoy