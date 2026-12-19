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

void SharedCache::promoteNextWaiter(absl::string_view key) {
  Waiter waiter;
  std::string key_copy;

  {
    absl::MutexLock lock(&mu_);
    auto it = processing_map_.find(key);
    if (it == processing_map_.end()) {
      return;
    }
    if (it->second.empty()) {
      processing_map_.erase(it);
      return;
    }
    waiter = std::move(it->second.back());
    it->second.pop_back();
    key_copy = std::string(key);
  }

  waiter.dispatcher->post([self = shared_from_this(),
                           waiter = std::move(waiter),
                           key_copy = std::move(key_copy)]() {

    if (!*waiter.finished_) {
      self->promoteNextWaiter(key_copy);
      return;
    }
    waiter.promote();
  });
}

void MyFilter::onDestroy() {
  if (role_ == LookupRoles::Waiter) {
    if (finished_) {
      *finished_ = false;
    }
  } else if (role_ == LookupRoles::Fetcher && finished_ && !*finished_) {
    cache_->promoteNextWaiter(cache_key_);
  }
}

//
void SharedCache::notifyWaiters(std::vector<Waiter> waiters,
                                std::shared_ptr<CacheEntry> entry) {
  for (auto& waiter : waiters) {
    waiter.dispatcher->post([callbacks = waiter.callbacks,
                             connected = waiter.finished_, entry]() {
      if (!*connected) {
        return;
      }
      if (entry == nullptr) {
        callbacks->continueDecoding();
        return;
      }
      auto cloned_headers =
          Http::createHeaderMap<Http::ResponseHeaderMapImpl>(*entry->header_map);
      cloned_headers->addCopy(Http::LowerCaseString("x-cache"), "COALESCED");

      const bool has_body = !entry->chunks.empty();
      callbacks->encodeHeaders(std::move(cloned_headers), !has_body, "cache_coalesced");
      for (size_t i = 0; i < entry->chunks.size(); ++i) {
        if (!*connected) {
          return;
        }
        const bool is_last = (i + 1 == entry->chunks.size());
        Buffer::OwnedImpl buf(entry->chunks[i]);
        callbacks->encodeData(buf, is_last);
      }
    });
  }
}

void SharedCache::inform_waiters(absl::string_view key,
                                 std::shared_ptr<CacheEntry> entry) {
  std::vector<Waiter> waiters;
  {
    absl::MutexLock lock(&mu_);
    if (auto it = processing_map_.find(key); it != processing_map_.end()) {
      waiters = std::move(it->second);
      processing_map_.erase(it);
    }
  }
  notifyWaiters(std::move(waiters), std::move(entry));
}

void SharedCache::put(std::string key, Http::ResponseHeaderMapPtr headers,
                      std::vector<std::string> chunks, size_t total_bytes,
                      std::chrono::seconds ttl) {
  std::vector<Waiter> waiters;
  std::shared_ptr<CacheEntry> entry;

  {
    absl::MutexLock lock(&mu_);
    absl::string_view lookup_key = key;

    if (total_bytes <= max_bytes_) {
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
      lookup_key = key_sv;

      auto sh_ptr = std::make_shared<CacheEntry>();
      sh_ptr->header_map = std::move(headers);
      sh_ptr->chunks = std::move(chunks);
      sh_ptr->total_bytes = total_bytes;
      sh_ptr->expires_at = std::chrono::steady_clock::now() + ttl;
      sh_ptr->lru_it = begin_it;

      entry = sh_ptr;
      hashe_map_.emplace(key_sv, std::move(sh_ptr));
      current_bytes_ += total_bytes;
    }

    if (auto it = processing_map_.find(lookup_key); it != processing_map_.end()) {
      waiters = std::move(it->second);
      processing_map_.erase(it);
    }
  }

  notifyWaiters(std::move(waiters), std::move(entry));
}
//

LookupRoles SharedCache::fetchOrWait(absl::string_view key, Waiter waiter) {
  absl::MutexLock lock(&mu_);
  if (auto it = processing_map_.find(key); it != processing_map_.end()) {
      it->second.push_back(std::move(waiter));
      return LookupRoles::Waiter;
  }
  else {
      processing_map_.emplace(std::string(key), std::vector<Waiter>());
      return LookupRoles::Fetcher;
  }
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

      auto promote_fn = [this]() {
      role_ = LookupRoles::Fetcher;
      *finished_ = false;  
      decoder_callbacks_->continueDecoding();
    };

    Waiter waiter{&decoder_callbacks_->dispatcher(), decoder_callbacks_,
                finished_, std::move(promote_fn)};

    // fetch or wait for the cache entry to be ready
    auto role = cache_->fetchOrWait(cache_key_, std::move(waiter));
    if (role == LookupRoles::Waiter) {
      role_ = LookupRoles::Waiter;
      return Http::FilterHeadersStatus::StopIteration;
    }
    else if (role == LookupRoles::Fetcher) {
      role_ = LookupRoles::Fetcher;
      *finished_ = false;
      return Http::FilterHeadersStatus::Continue;
    }
    //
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
  if (role_ != LookupRoles::Fetcher) {
    return Http::FilterHeadersStatus::Continue;
  }

  if (headers.getStatusValue() != "200") {
    cache_->inform_waiters(cache_key_, nullptr);
    *finished_ = true; 
    role_ = LookupRoles::None;
    return Http::FilterHeadersStatus::Continue;
  }

  constexpr size_t max_file_length = 4 * 1024 * 1024;
  const absl::string_view content_length_sv = headers.getContentLengthValue();
  if (!content_length_sv.empty()) {
    size_t content_length = 0;
    if (!absl::SimpleAtoi(content_length_sv, &content_length) || content_length > max_file_length) {
      // inform waiters that file is too large to cache
      *finished_ = true; 
      role_ = LookupRoles::None;
      cache_->inform_waiters(cache_key_, nullptr);
      return Http::FilterHeadersStatus::Continue;
    }
  }

  captured_headers_ = Http::createHeaderMap<Http::ResponseHeaderMapImpl>(headers);
  headers.addCopy(Http::LowerCaseString("x-cache"), "MISS");

  // The header will not be followed by any other data, because of end_stream == true, so we store
  // just the header
  if (end_stream) {
    cache_->put(cache_key_, std::move(captured_headers_), std::move(captured_chunks_), 0,
                std::chrono::seconds(30));
    *finished_ = true; 
    role_ = LookupRoles::None;
  }
  return Http::FilterHeadersStatus::Continue;
}

Http::FilterDataStatus MyFilter::encodeData(Buffer::Instance& data, bool end_stream) {
  if (role_ != LookupRoles::Fetcher) {
    return Http::FilterDataStatus::Continue;
  }

  constexpr size_t MaxFileLength = 4 * 1024 * 1024;
  const uint64_t chunk_len = data.length();

  if (chunk_len > MaxFileLength || MaxFileLength < captured_bytes_ + chunk_len) {
    captured_chunks_.clear();
    captured_headers_.reset();
    *finished_ = true; 
    role_ = LookupRoles::None;
    cache_->inform_waiters(cache_key_, nullptr);
    return Http::FilterDataStatus::Continue;
  }

  if (chunk_len > 0) {
    captured_bytes_ += static_cast<size_t>(chunk_len);
    captured_chunks_.push_back(data.toString());
  }

  if (end_stream) {
    cache_->put(cache_key_, std::move(captured_headers_), std::move(captured_chunks_),
                captured_bytes_, std::chrono::seconds(30));
    *finished_ = true;
    role_ = LookupRoles::None;
  }
  return Http::FilterDataStatus::Continue;
}

} // namespace MyCacheFilter
} // namespace HttpFilters
} // namespace Extensions
} // namespace Envoy
