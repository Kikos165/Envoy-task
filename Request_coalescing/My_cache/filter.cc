#include "source/extensions/filters/http/My_cache/filter.h"

#include "source/common/buffer/buffer_impl.h"
#include "source/common/common/logger.h"
#include "source/common/http/header_map_impl.h"

#include "absl/strings/numbers.h"
#include "absl/strings/str_cat.h"

namespace Envoy {
namespace Extensions {
namespace HttpFilters {
namespace MyCacheFilter {

std::shared_ptr<CacheEntry> SharedCache::get(absl::string_view key) {
  absl::MutexLock lock(&mu_);
  if (auto it = hashe_map_.find(key); it != hashe_map_.end()) {
    if (it->second->expires_at < std::chrono::steady_clock::now()) {
      auto list_it = it->second->lru_it;
      current_bytes_ -= it->second->total_bytes;
      hashe_map_.erase(it);
      lru_list_.erase(list_it);
      return nullptr;
    }
    lru_list_.splice(lru_list_.begin(), lru_list_, it->second->lru_it);
    return it->second;
  } else
    return nullptr;
}

void SharedCache::put(std::string key, Http::ResponseHeaderMapPtr headers,
                      std::vector<std::string> chunks, size_t total_bytes,
                      std::chrono::seconds ttl) {

  absl::MutexLock lock(&mu_);

  if (total_bytes > max_bytes_) {
    return;
  }

  // request was with same key was already there, so we remove it
  if (auto old_it = hashe_map_.find(key); old_it != hashe_map_.end()) {
    auto old_list_it = old_it->second->lru_it;
    current_bytes_ -= old_it->second->total_bytes;
    hashe_map_.erase(old_it);
    lru_list_.erase(old_list_it);
  }

  while (!lru_list_.empty() && max_bytes_ < current_bytes_ + total_bytes) {
    const auto& lru_key = lru_list_.back();
    if (auto it = hashe_map_.find(lru_key); it != hashe_map_.end()) {
      current_bytes_ -= it->second->total_bytes;
      hashe_map_.erase(it);
    }
    lru_list_.pop_back();
  }

  lru_list_.push_front(std::move(key));
  auto begin_it = lru_list_.begin();
  absl::string_view key_sv(*begin_it);

  auto sh_ptr = std::make_shared<CacheEntry>();
  sh_ptr->header_map = std::move(headers);
  sh_ptr->chunks = std::move(chunks);
  sh_ptr->total_bytes = total_bytes;
  sh_ptr->expires_at = std::chrono::steady_clock::now() + ttl;
  sh_ptr->lru_it = begin_it;

  hashe_map_.emplace(key_sv, std::move(sh_ptr));
  current_bytes_ += total_bytes;
}

Http::FilterHeadersStatus MyFilter::decodeHeaders(Http::RequestHeaderMap& headers,
                                                  bool end_stream) {
  // from client to envoy
  if (headers.getMethodValue() != "GET" || !end_stream) {
    return Http::FilterHeadersStatus::Continue;
  }

  cache_key_ = absl::StrCat(headers.getMethodValue(), ":", headers.getHostValue(), ":",
                            headers.getPathValue());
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
  if (!should_cache_) {
    return Http::FilterHeadersStatus::Continue;
  }

  if (headers.getStatusValue() != "200") {
    should_cache_ = false;
    return Http::FilterHeadersStatus::Continue;
  }

  constexpr size_t max_file_length = 4 * 1024 * 1024;
  const absl::string_view content_length_sv = headers.getContentLengthValue();
  if (!content_length_sv.empty()) {
    size_t content_length = 0;
    if (!absl::SimpleAtoi(content_length_sv, &content_length) || content_length > max_file_length) {
      should_cache_ = false;
      return Http::FilterHeadersStatus::Continue;
    }
  }

  captured_headers_ = Http::createHeaderMap<Http::ResponseHeaderMapImpl>(headers);
  headers.addCopy(Http::LowerCaseString("x-cache"), "MISS");

  // The header will not be followed by any other datac, because of end_stream == true, so we store
  // just the header
  if (end_stream) {
    cache_->put(std::move(cache_key_), std::move(captured_headers_), std::move(captured_chunks_), 0,
                std::chrono::seconds(30));
    should_cache_ = false;
  }
  return Http::FilterHeadersStatus::Continue;
}

Http::FilterDataStatus MyFilter::encodeData(Buffer::Instance& data, bool end_stream) {
  if (!should_cache_) {
    return Http::FilterDataStatus::Continue;
  }

  constexpr size_t MaxFileLength = 4 * 1024 * 1024;
  const uint64_t chunk_len = data.length();

  if (chunk_len > MaxFileLength || MaxFileLength < captured_bytes_ + chunk_len) {
    should_cache_ = false;
    captured_chunks_.clear();
    captured_headers_.reset();
    return Http::FilterDataStatus::Continue;
  }

  if (chunk_len > 0) {
    captured_bytes_ += static_cast<size_t>(chunk_len);
    captured_chunks_.push_back(data.toString());
  }

  if (end_stream) {
    cache_->put(std::move(cache_key_), std::move(captured_headers_), std::move(captured_chunks_),
                captured_bytes_, std::chrono::seconds(30));
    should_cache_ = false;
  }

  return Http::FilterDataStatus::Continue;
}

} // namespace MyCacheFilter
} // namespace HttpFilters
} // namespace Extensions
} // namespace Envoy
