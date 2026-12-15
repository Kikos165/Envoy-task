#include "source/extensions/filters/http/My_cache/filter.h"

#include "source/common/common/logger.h"

namespace Envoy {
namespace Extensions {
namespace HttpFilters {
namespace MyCacheFilter {

std::shared_ptr<CacheEntry>> SharedCache::get(std::string_view key,
           std::vector<std::string>& out_chunks) {
            if (auto it = hashe_map_.find(some_key); it != hashe_map_.end()) {
              lru_list_.splice(lru_list_.begin(), lru_list_, it->second->lru_it)
              return std::make_shared<CacheEntry>(it.second());
            } 
            else {
              return nullptr;
            }
}
/*struct CacheEntry {
  Http::ResponseHeaderMapPtr header_map;
  std::vector<std::string> chunks;
  size_t total_bytes{0};
  std::chrono::steady_clock::time_point expires_at;
  std::list<std::string>::iterator lru_it;
};*/

// std::list<std::string> lru_list_ ABSL_GUARDED_BY(mu_);
// absl::flat_hash_map<absl::string_view, CacheEntry> hashe_map_ ABSL_GUARDED_BY(mu_);
// 

void SharedCache::put(std::string key, CacheEntry&& cache_entry,
                      std::vector<std::string>&& chunks, std::chrono::seconds ttl) {
  absl::MutexLock lock(&mu_);

  lru_list_.emplace_front(std::move(key));
  cache_entry.lru_it = lru_list_.begin();
  cache_entry.chunks = std::move(chunks);
  cache_entry.expires_at = std::chrono::steady_clock::now() + ttl;

  absl::string_view key_view(lru_list_.front());
  hashe_map_.emplace(key_view, std::make_shared<CacheEntry>(std::move(cache_entry)));
}

Http::FilterHeadersStatus MyFilter::decodeHeaders(Http::RequestHeaderMap:& headers, bool) {
  // from client na backend
  std::string request_str = 
  return Http::FilterHeadersStatus::Continue;
}

Http::FilterHeadersStatus MyFilter::encodeHeaders(Http::ResponseHeaderMap& headers, bool end_stream) {
  // from backend to client
  return Http::FilterHeadersStatus::Continue;
}
 
Http::FilterDataStatus MyFilter::encodeData(Buffer::Instance& data, bool end_stream) {
   
}

} // namespace MyCacheFilter
} // namespace HttpFilters
} // namespace Extensions
} // namespace Envoy
