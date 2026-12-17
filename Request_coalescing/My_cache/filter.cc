#include "source/extensions/filters/http/My_cache/filter.h"

#include "source/common/common/logger.h"
#include "source/common/http/header_map_impl.h"

namespace Envoy {
namespace Extensions {
namespace HttpFilters {
namespace MyCacheFilter {

std::shared_ptr<CacheEntry> SharedCache::get(std::string_view key) {
  absl::MutexLock lock(&mu_);
  if (auto it = hashe_map_.find(key); it != hashe_map_.end()) {
    lru_list_.splice(lru_list_.begin(), lru_list_, (it->second).lru_it);
    return std::make_shared<CacheEntry>(it->second);
  } else
    return nullptr;
}

void SharedCache::put(std::string&& key, CacheEntry&& cache_entry,
                      std::vector<std::string>&& chunks, std::chrono::seconds ttl) {
  absl::MutexLock lock(&mu_);

  lru_list_.emplace_front(std::move(key));
  cache_entry.lru_it = lru_list_.begin();
  cache_entry.chunks = std::move(chunks);
  cache_entry.expires_at = std::chrono::steady_clock::now() + ttl;

  absl::string_view key_view(lru_list_.front());
  hashe_map_.emplace(key_view, std::make_shared<CacheEntry>(std::move(cache_entry)));
}

Http::FilterHeadersStatus MyFilter::decodeHeaders(Http::RequestHeaderMap& headers,
                                                  bool end_stream) {
  // from client to envoy
  if (headers.getMethodValue() != "GET" || !end_stream) {
    return Http::FilterHeadersStatus::Continue;
  }

  cache_key_ =
      absl::StrCat(headers.getMethodValue(), ":", headers.getHostValue(), headers.getPathValue());
  auto cache_entry_ptr = cache_->get(cache_key_);

  // Cache MISS
  if (cache_entry_ptr == nullptr) {
    should_cache_ = true;
    return Http::FilterHeadersStatus::Continue;
  }

  // Cache HIT
  auto cloned_headers =
      Http::createHeaderMap<Http::ResponseHeaderMapImpl>(*cache_entry_ptr->header_map);
  cloned_headers->addCopy(Http::LowerCaseString("x-cache"), "HIT");

  bool has_body = !cache_entry_ptr->chunks.empty();
  decoder_callbacks_->encodeHeaders(std::move(cloned_headers), !has_body, "cache_hit");

  for (size_t i = 0; i < cache_entry_ptr->chunks.size(); ++i) {
    bool is_last = (i + 1 == cache_entry_ptr->chunks.size());
    Buffer::OwnedImpl buf(cache_entry_ptr->chunks[i]);
    decoder_callbacks_->encodeData(buf, is_last);
  }
  return Http::FilterHeadersStatus::StopIteration;
}

Http::FilterHeadersStatus MyFilter::encodeHeaders(Http::ResponseHeaderMap& headers,
                                                  bool end_stream) {
  // from backend to envoy
  // what to do here ?
  //
  return Http::FilterHeadersStatus::Continue;
}

Http::FilterDataStatus MyFilter::encodeData(Buffer::Instance& data, bool end_stream) {}

} // namespace MyCacheFilter
} // namespace HttpFilters
} // namespace Extensions
} // namespace Envoy
