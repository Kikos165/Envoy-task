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

void SharedCache::failCoalescing(absl::string_view key,
                                 std::shared_ptr<DistributedEntry> fetcher_entry) {
  if (!fetcher_entry) {
    return;
  }

  bool headers_sent = false;
  std::vector<Waiter> waiters;

  {
    absl::MutexLock lock(&mu_);
    headers_sent = (fetcher_entry->headers != nullptr);
    if (headers_sent) {
      if (auto it = processing_map_.find(key);
          it != processing_map_.end() && it->second == fetcher_entry) {
        processing_map_.erase(it);
      }
      waiters = std::move(fetcher_entry->waiters);
    }
  }

  if (!headers_sent) {
    promoteNextWaiter(key, std::move(fetcher_entry));
    return;
  }

  for (auto& waiter : waiters) {
    waiter.dispatcher->post([callbacks = waiter.callbacks, connected = waiter.finished_]() {
      if (!*connected) {
        return;
      }
      callbacks->resetStream(Http::StreamResetReason::LocalReset, "");
    });
  }
}

void MyFilter::finishFetching() {
  if (finished_) {
    *finished_ = true;
  }
  role_ = LookupRoles::None;
  fetcher_entry_.reset();
}

void SharedCache::promoteNextWaiter(absl::string_view key,
                                    std::shared_ptr<DistributedEntry> fetcher_entry) {
  Waiter waiter;
  std::string key_copy;

  {
    absl::MutexLock lock(&mu_);
    auto it = processing_map_.find(key);
    if (it == processing_map_.end() || it->second != fetcher_entry) {
      return;
    }

    if (it->second->waiters.empty()) {
      processing_map_.erase(it);
      return;
    }

    waiter = std::move(it->second->waiters.back());
    it->second->waiters.pop_back();
    key_copy = std::string(key);
  }

  auto* dispatcher = waiter.dispatcher;
  dispatcher->post([self = shared_from_this(), waiter = std::move(waiter),
                    fetcher_entry = std::move(fetcher_entry),
                    key_copy = std::move(key_copy)]() mutable {
    if (!*waiter.finished_) {
      self->promoteNextWaiter(key_copy, std::move(fetcher_entry));
      return;
    }
    waiter.promote(std::move(fetcher_entry));
  });
}

/**
 *  This function is called when any client connection is closed
 */
void MyFilter::onDestroy() {
  if (role_ == LookupRoles::Waiter) {
    if (finished_) {
      *finished_ = false;
    }
  } else if (role_ == LookupRoles::Fetcher && finished_ && !*finished_) {
    cache_->failCoalescing(cache_key_, std::move(fetcher_entry_));
  }
}

const Http::LowerCaseString& xCacheHeader() {
  static const Http::LowerCaseString kXCache("x-cache");
  return kXCache;
}

constexpr absl::string_view HIT = "HIT";
constexpr absl::string_view COALESCED = "COALESCED";
constexpr absl::string_view MISS = "MISS";

void sendHitResponse(Http::StreamDecoderFilterCallbacks& callbacks, const CacheEntry& entry) {
  auto cloned_headers = Http::ResponseHeaderMapImpl::create();
  if (entry.headers) {
    for (const auto& [key, value] : *entry.headers) {
      cloned_headers->addReference(key, value);
    }
  }
  cloned_headers->addReference(xCacheHeader(), HIT);

  const bool has_body = !entry.chunks.empty();
  callbacks.encodeHeaders(std::move(cloned_headers), !has_body, "cache_hit");

  for (size_t i = 0; i < entry.chunks.size(); ++i) {
    const bool is_last = (i + 1 == entry.chunks.size());
    Buffer::OwnedImpl buf(*entry.chunks[i]);
    callbacks.encodeData(buf, is_last);
  }
}

void SharedCache::unlockedPut(absl::string_view key, DistributedEntry& fetcher_entry,
                              std::chrono::seconds ttl) {
  if (fetcher_entry.total_bytes <= max_bytes_) {
    if (auto old_it = hashe_map_.find(key); old_it != hashe_map_.end()) {
      auto old_list_it = old_it->second->lru_it;
      current_bytes_ -= old_it->second->total_bytes;
      hashe_map_.erase(old_it);
      lru_list_.erase(old_list_it);
    }

    while (!lru_list_.empty() && max_bytes_ < current_bytes_ + fetcher_entry.total_bytes) {
      const auto& lru_key = lru_list_.back();
      if (auto it = hashe_map_.find(lru_key); it != hashe_map_.end()) {
        current_bytes_ -= it->second->total_bytes;
        hashe_map_.erase(it);
      }
      lru_list_.pop_back();
    }

    lru_list_.push_front(std::string(key));
    auto begin_it = lru_list_.begin();
    absl::string_view key_sv(*begin_it);

    auto sh_ptr = std::make_shared<CacheEntry>();
    sh_ptr->headers = std::move(fetcher_entry.headers);
    sh_ptr->chunks = std::move(fetcher_entry.chunks);
    sh_ptr->total_bytes = fetcher_entry.total_bytes;
    sh_ptr->expires_at = std::chrono::steady_clock::now() + ttl;
    sh_ptr->lru_it = begin_it;

    hashe_map_.emplace(key_sv, std::move(sh_ptr));
    current_bytes_ += fetcher_entry.total_bytes;
  }
}

LookupResult SharedCache::fetchOrWait(absl::string_view key, Waiter waiter) {
  absl::MutexLock lock(&mu_);
  LookupResult result;

  // CACHE HIT
  if (auto it = hashe_map_.find(key); it != hashe_map_.end()) {
    if (it->second->expires_at < std::chrono::steady_clock::now()) {
      auto list_it = it->second->lru_it;
      current_bytes_ -= it->second->total_bytes;
      hashe_map_.erase(it);
      lru_list_.erase(list_it);
    } else {
      lru_list_.splice(lru_list_.begin(), lru_list_, it->second->lru_it);
      result.role = LookupRoles::Hit;
      result.entry = it->second;
      return result;
    }
  }

  // CACHE MISS
  // check if there is an ongoing fetch for the same key
  if (auto it = processing_map_.find(key); it != processing_map_.end()) {
    result.role = LookupRoles::Waiter;
    if (it->second->headers != nullptr) {
      auto snap = std::make_shared<CacheEntry>();
      snap->headers = it->second->headers;
      snap->chunks = it->second->chunks;
      result.entry = std::move(snap);
    }
    it->second->waiters.push_back(std::move(waiter));
    return result;
  }

  result.role = LookupRoles::Fetcher;
  result.fetcher_entry_ = std::make_shared<DistributedEntry>();
  processing_map_.emplace(std::string(key), result.fetcher_entry_);
  return result;
}

/**
 * check if the entry is in cache and not expired, if so return it, otherwise return nullptr
 */
std::shared_ptr<const CacheEntry> SharedCache::tryLookup(absl::string_view key) {
  absl::MutexLock lock(&mu_);
  auto it = hashe_map_.find(key);
  if (it == hashe_map_.end()) {
    return nullptr;
  }

  if (it->second->expires_at < std::chrono::steady_clock::now()) {
    auto list_it = it->second->lru_it;
    current_bytes_ -= it->second->total_bytes;
    hashe_map_.erase(it);
    lru_list_.erase(list_it);
    return nullptr;
  }

  lru_list_.splice(lru_list_.begin(), lru_list_, it->second->lru_it);
  return it->second;
}

/**
 * from client to envoy
 */
Http::FilterHeadersStatus MyFilter::decodeHeaders(Http::RequestHeaderMap& headers,
                                                  bool end_stream) {
  if (headers.getMethodValue() != "GET" || !end_stream) {
    return Http::FilterHeadersStatus::Continue;
  }

  std::string lookup_key;
  absl::StrAppend(&lookup_key, headers.getMethodValue(), ":", headers.getHostValue(), ":",
                  headers.getPathValue());

  if (auto hit = cache_->tryLookup(lookup_key); hit != nullptr) {
    active_hit_entry_ = std::move(hit);
    sendHitResponse(*decoder_callbacks_, *active_hit_entry_);
    return Http::FilterHeadersStatus::StopIteration;
  }
  finished_ = std::make_shared<bool>(true);
  cache_key_ = std::move(lookup_key);

  auto promote_fn = [this](std::shared_ptr<DistributedEntry> entry) {
    role_ = LookupRoles::Fetcher;
    fetcher_entry_ = std::move(entry);
    *finished_ = false;
    decoder_callbacks_->continueDecoding();
  };

  Waiter waiter{&decoder_callbacks_->dispatcher(), decoder_callbacks_, finished_,
                std::move(promote_fn)};

  auto res = cache_->fetchOrWait(cache_key_, std::move(waiter));

  if (res.role == LookupRoles::Fetcher) {
    role_ = LookupRoles::Fetcher;
    fetcher_entry_ = std::move(res.fetcher_entry_);
    *finished_ = false;
    return Http::FilterHeadersStatus::Continue;
  }

  if (res.role == LookupRoles::Waiter) {
    role_ = LookupRoles::Waiter;
    if (res.entry != nullptr) {
      active_hit_entry_ = std::move(res.entry);
      auto cloned = Http::ResponseHeaderMapImpl::create();
      if (active_hit_entry_->headers) {
        for (const auto& [key, value] : *active_hit_entry_->headers) {
          cloned->addReference(key, value);
        }
      }
      cloned->addReference(xCacheHeader(), COALESCED);
      decoder_callbacks_->encodeHeaders(std::move(cloned), false, "cache_coalesced");

      for (const auto& chunk : active_hit_entry_->chunks) {
        if (!*finished_) {
          return Http::FilterHeadersStatus::StopIteration;
        }
        if (chunk && !chunk->empty()) {
          Buffer::OwnedImpl buf(*chunk);
          decoder_callbacks_->encodeData(buf, false);
        }
      }
    }
    return Http::FilterHeadersStatus::StopIteration;
  }

  active_hit_entry_ = std::move(res.entry);
  sendHitResponse(*decoder_callbacks_, *active_hit_entry_);
  return Http::FilterHeadersStatus::StopIteration;
}

/**
 * We publish headers to all waiters waiting to the answer from the backend
 */
void SharedCache::publishHeaders(absl::string_view key,
                                 std::shared_ptr<DistributedEntry> fetcher_entry,
                                 std::shared_ptr<const CachedHeaders> shared_headers,
                                 bool end_stream, std::chrono::seconds ttl) {
  std::vector<Waiter> waiters_copy;

  {
    absl::MutexLock lock(&mu_);
    fetcher_entry->headers = shared_headers;
    waiters_copy = fetcher_entry->waiters;

    if (end_stream) {
      unlockedPut(key, *fetcher_entry, ttl);
      processing_map_.erase(key);
    }
  }

  for (auto& waiter : waiters_copy) {
    waiter.dispatcher->post(
        [callbacks = waiter.callbacks, connected = waiter.finished_, shared_headers, end_stream]() {
          if (!*connected) {
            return;
          }
          auto cloned = Http::ResponseHeaderMapImpl::create();
          if (shared_headers) {
            for (const auto& [header_key, header_val] : *shared_headers) {
              cloned->addCopy(header_key, header_val);
            }
          }
          cloned->addReference(xCacheHeader(), COALESCED);
          callbacks->encodeHeaders(std::move(cloned), end_stream, "cache_coalesced");
        });
  }
}

/**
 * Cancels coalescing for all waiters waiting to the answer from the backend
 */
void SharedCache::abortCoalescing(absl::string_view key) {
  std::vector<Waiter> waiters;
  {
    absl::MutexLock lock(&mu_);
    if (auto it = processing_map_.find(key); it != processing_map_.end()) {
      waiters = std::move(it->second->waiters);
      processing_map_.erase(it);
    }
  }

  for (auto& waiter : waiters) {
    waiter.dispatcher->post([callbacks = waiter.callbacks, connected = waiter.finished_]() {
      if (!*connected) {
        return;
      }
      callbacks->continueDecoding();
    });
  }
}

/**
 * from backend to envoy
 */
Http::FilterHeadersStatus MyFilter::encodeHeaders(Http::ResponseHeaderMap& headers,
                                                  bool end_stream) {

  if (role_ != LookupRoles::Fetcher) {
    return Http::FilterHeadersStatus::Continue;
  }

  if (headers.getStatusValue() != "200") {
    cache_->abortCoalescing(cache_key_);
    finishFetching();
    return Http::FilterHeadersStatus::Continue;
  }

  // max 4MB file size limit for caching, otherwise load from backend one by one
  constexpr size_t MaxFileLength = 4 * 1024 * 1024;
  const absl::string_view content_length_sv = headers.getContentLengthValue();
  if (!content_length_sv.empty()) {
    size_t content_length = 0;
    if (!absl::SimpleAtoi(content_length_sv, &content_length) || content_length > MaxFileLength) {
      // inform waiters that file is too large to cache
      cache_->abortCoalescing(cache_key_);
      finishFetching();
      return Http::FilterHeadersStatus::Continue;
    }
  }

  auto cached_headers = std::make_shared<CachedHeaders>();
  cached_headers->reserve(headers.size());
  headers.iterate([&cached_headers](const Http::HeaderEntry& header) -> Http::HeaderMap::Iterate {
    cached_headers->emplace_back(Http::LowerCaseString(header.key().getStringView()),
                                 std::string(header.value().getStringView()));
    return Http::HeaderMap::Iterate::Continue;
  });
  headers.addReference(xCacheHeader(), MISS);

  constexpr size_t max_ttl = 30;
  cache_->publishHeaders(cache_key_, fetcher_entry_, std::move(cached_headers), end_stream,
                         std::chrono::seconds(max_ttl));

  if (end_stream) {
    finishFetching();
  }
  return Http::FilterHeadersStatus::Continue;
}

void SharedCache::publishChunk(absl::string_view key,
                               const std::shared_ptr<DistributedEntry>& fetcher_entry,
                               std::shared_ptr<const std::string> chunk, bool end_stream,
                               std::chrono::seconds ttl) {

  constexpr size_t MaxFileLength = 4 * 1024 * 1024;
  const size_t chunk_len = chunk ? chunk->size() : 0;
  std::vector<Waiter> waiters_copy;

  {
    absl::MutexLock lock(&mu_);
    if (!fetcher_entry->caching_aborted &&
        (chunk_len > MaxFileLength || MaxFileLength - fetcher_entry->total_bytes < chunk_len)) {
      fetcher_entry->caching_aborted = true;
      fetcher_entry->chunks.clear();
      processing_map_.erase(key);
    }

    if (!fetcher_entry->caching_aborted && chunk_len > 0) {
      fetcher_entry->total_bytes += chunk_len;
      fetcher_entry->chunks.push_back(chunk);
    }

    if (end_stream) {
      if (!fetcher_entry->caching_aborted) {
        unlockedPut(key, *fetcher_entry, ttl);
        processing_map_.erase(key);
      }
      waiters_copy = std::move(fetcher_entry->waiters);
    } else {
      waiters_copy = fetcher_entry->waiters;
    }
  }

  for (auto& waiter : waiters_copy) {
    waiter.dispatcher->post(
        [callbacks = waiter.callbacks, connected = waiter.finished_, chunk, end_stream]() {
          if (!*connected) {
            return;
          }
          Buffer::OwnedImpl buf;
          if (chunk && !chunk->empty()) {
            buf.add(*chunk);
          }
          callbacks->encodeData(buf, end_stream);
        });
  }
}

Http::FilterDataStatus MyFilter::encodeData(Buffer::Instance& data, bool end_stream) {
  if (role_ != LookupRoles::Fetcher) {
    return Http::FilterDataStatus::Continue;
  }

  constexpr size_t max_ttl = 30;
  std::shared_ptr<const std::string> chunk;
  if (data.length() > 0) {
    chunk = std::make_shared<const std::string>(data.toString());
  }

  cache_->publishChunk(cache_key_, fetcher_entry_, std::move(chunk), end_stream,
                       std::chrono::seconds(max_ttl));

  if (end_stream) {
    finishFetching();
  }
  return Http::FilterDataStatus::Continue;
}

} // namespace MyCacheFilter
} // namespace HttpFilters
} // namespace Extensions
} // namespace Envoy