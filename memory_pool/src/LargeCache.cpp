#include "LargeCache.h"
#include "PageCache.h"

#include <algorithm>
#include <chrono>
#include <condition_variable>
#include <exception>
#include <thread>
#include <vector>

namespace xmd_memoryPool {
namespace {
std::atomic<size_t> threadLimitBytes{8 * 1024 * 1024};
std::atomic<uint64_t> nextOwner{1};
uint64_t milliseconds()
{
    return static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::steady_clock::now().time_since_epoch()).count());
}
void increment(std::atomic<uint64_t>& value)
{
    // Each counter has a single writer; readers only take snapshots.
    value.store(value.load(std::memory_order_relaxed) + 1, std::memory_order_relaxed);
}
}

class LargeCacheManager
{
public:
    static LargeCacheManager& instance()
    {
        static LargeCacheManager manager;
        return manager;
    }

    LargeCacheManager()
    {
        // Join the collector before PageCache's static destruction.
        (void)PageCache::getInstance();
        clock_.store(milliseconds(), std::memory_order_relaxed);
    }

    ~LargeCacheManager()
    {
        {
            std::lock_guard<std::mutex> guard(mutex_);
            stopping_ = true;
        }
        wake_.notify_all();
        if (collector_.joinable()) collector_.join();
    }

    bool configure(size_t budget, uint64_t idle)
    {
        if (idle != 0 && (idle < 10 || idle > 86400000)) return false;
        std::lock_guard<std::mutex> guard(mutex_);
        if (frozen_) return false;
        budget_ = budget;
        idle_ = idle;
        interval_ = std::max<uint64_t>(10, std::min<uint64_t>(100, idle / 2));
        if (idle)
        {
            try { collector_ = std::thread([this] { collect(); }); }
            catch (const std::exception&)
            {
                budget_ = SIZE_MAX;
                idle_ = 0;
                return false;
            }
        }
        frozen_ = true;
        return true;
    }

    void add(LargeCache* cache)
    {
        std::lock_guard<std::mutex> guard(mutex_);
        frozen_ = true;
        cache->automatic_ = idle_ != 0;
        cache->preferSharedRemote_ = budget_ != SIZE_MAX || idle_ != 0;
        cache->lastUse_ = clock_.load(std::memory_order_relaxed);
        caches_.push_back(cache);
    }

    void remove(LargeCache* cache)
    {
        std::lock_guard<std::mutex> guard(mutex_);
        caches_.erase(std::find(caches_.begin(), caches_.end(), cache));
    }

    bool reserve(size_t required, size_t& lease)
    {
        if (budget_ == SIZE_MAX) return true;
        if (required <= lease) return true;
        const size_t missing = required - lease;
        const size_t desired = std::max(missing, size_t(1024 * 1024));
        size_t current = leased_.load(std::memory_order_relaxed);
        for (;;)
        {
            const size_t available = budget_ - current;
            if (available < missing) return false;
            const size_t grant = std::min(desired, available);
            if (leased_.compare_exchange_weak(current, current + grant,
                                              std::memory_order_relaxed))
            {
                lease += grant;
                return true;
            }
        }
    }

    void release(size_t& lease)
    {
        if (lease) leased_.fetch_sub(lease, std::memory_order_relaxed);
        lease = 0;
    }

    uint64_t clock() const { return clock_.load(std::memory_order_relaxed); }

private:
    void collect()
    {
        std::unique_lock<std::mutex> guard(mutex_);
        while (!wake_.wait_for(guard, std::chrono::milliseconds(interval_), [this] { return stopping_; }))
        {
            const uint64_t now = milliseconds();
            clock_.store(now, std::memory_order_relaxed);
            bool sweepPages = false;
            for (auto* cache : caches_)
            {
                std::unique_lock<std::mutex> cacheGuard(cache->mutex_, std::try_to_lock);
                if (!cacheGuard || now - cache->lastUse_ < idle_ + interval_ ||
                    cache->lastSweptUse_ == cache->lastUse_) continue;
                if (cache->hits_.load(std::memory_order_relaxed) == 0 &&
                    cache->misses_.load(std::memory_order_relaxed) == 0 &&
                    cache->remoteFrees_.load(std::memory_order_relaxed) == 0) continue;
                const size_t bytes = cache->bytes_;
                cache->flush();
                cache->lastSweptUse_ = cache->lastUse_;
                sweepPages = true;
            }
            guard.unlock();
            if (sweepPages) PageCache::getInstance().releaseCachedPages();
            guard.lock();
        }
    }

    std::mutex mutex_;
    std::condition_variable wake_;
    std::vector<LargeCache*> caches_;
    std::thread collector_;
    std::atomic<uint64_t> clock_{0};
    std::atomic<size_t> leased_{0};
    size_t budget_ = SIZE_MAX;
    uint64_t idle_ = 0, interval_ = 100;
    bool stopping_ = false, frozen_ = false;
};

LargeCache::LargeCache() : manager_(&LargeCacheManager::instance()),
                         ownerId_(nextOwner.fetch_add(1, std::memory_order_relaxed))
{
    manager_->add(this);
}

LargeCache::~LargeCache()
{
    manager_->remove(this);
    flush();
}

std::unique_lock<std::mutex> LargeCache::lock()
{
    std::unique_lock<std::mutex> guard(mutex_, std::defer_lock);
    if (automatic_)
    {
        guard.lock();
        lastUse_ = manager_->clock();
    }
    return guard;
}

size_t LargeCache::hotIndex(size_t pages)
{
    const size_t bytes = pages * PageCache::pageSize();
    return bytes == 512 * 1024 ? 0 : (bytes == 1024 * 1024 ? 1 : (bytes == 2 * 1024 * 1024 ? 2 : 3));
}

bool LargeCache::reserve(size_t required) { return manager_->reserve(required, lease_); }

void LargeCache::shrink(size_t limit)
{
    while (bytes_ > limit)
    {
        Span** list = &head_;
        if (!*list)
            for (size_t i = 0; i < 3; ++i)
                if (hot_[i]) { list = &hot_[i]; break; }
        Span* span = *list;
        *list = span->next;
        span->next = nullptr;
        bytes_ -= span->numPages * PageCache::pageSize();
        PageCache::getInstance().deallocateSpan(span);
    }
    if (bytes_ == 0) manager_->release(lease_);
}

Span* LargeCache::take(size_t pages)
{
    allocatesLocally_ = true;
    const size_t limit = threadLimitBytes.load(std::memory_order_relaxed);
    if (bytes_ > limit) shrink(limit);
    const size_t i = hotIndex(pages);
    Span** link = i < 3 ? &hot_[i] : &head_;
    while (*link)
    {
        Span* span = *link;
        if (span->numPages == pages)
        {
            *link = span->next;
            span->next = nullptr;
            bytes_ -= span->numPages * PageCache::pageSize();
            increment(hits_);
            return span;
        }
        link = &span->next;
    }
    increment(misses_);
    return nullptr;
}

bool LargeCache::store(Span* span)
{
    const size_t limit = threadLimitBytes.load(std::memory_order_relaxed);
    if (bytes_ > limit) shrink(limit);
    const size_t spanBytes = span->numPages * PageCache::pageSize();
    if (spanBytes > limit || bytes_ > limit - spanBytes || !reserve(bytes_ + spanBytes)) return false;
    const size_t i = hotIndex(span->numPages);
    Span*& head = i < 3 ? hot_[i] : head_;
    span->next = head;
    head = span;
    bytes_ += spanBytes;
    return true;
}

void LargeCache::flush()
{
    shrink(0);
    allocatesLocally_ = false;
}

bool LargeCache::noteFree(uint64_t owner)
{
    const bool remote = owner != ownerId_;
    if (remote) increment(remoteFrees_);
    return remote;
}

bool LargeCache::configure(size_t bytes, uint64_t idle) { return LargeCacheManager::instance().configure(bytes, idle); }
void LargeCache::setThreadLimit(size_t bytes) { threadLimitBytes.store(bytes, std::memory_order_relaxed); }
size_t LargeCache::threadLimit() { return threadLimitBytes.load(std::memory_order_relaxed); }
} // namespace xmd_memoryPool
