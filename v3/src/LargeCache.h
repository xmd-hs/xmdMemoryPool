#pragma once

#include <xmd/MemoryPool.h>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <mutex>

namespace xmd_memoryPool {
struct Span;
class LargeCacheManager;

class LargeCache
{
public:
    LargeCache();
    ~LargeCache();
    std::unique_lock<std::mutex> lock();
    Span* take(size_t pages);
    bool store(Span* span);
    void shrink(size_t limit);
    void flush();
    bool noteFree(uint64_t owner);
    bool shareRemote() const { return preferSharedRemote_ && !allocatesLocally_; }
    uint64_t ownerId() const { return ownerId_; }

    static bool configure(size_t totalBytes, uint64_t idleMilliseconds);
    static void setThreadLimit(size_t bytes);
    static size_t threadLimit();

private:
    friend class LargeCacheManager;
    static size_t hotIndex(size_t pages);
    bool reserve(size_t required);

    LargeCacheManager* manager_;
    Span* head_ = nullptr;
    Span* hot_[3] = {nullptr, nullptr, nullptr};
    size_t bytes_ = 0, lease_ = 0;
    uint64_t ownerId_ = 0, lastUse_ = 0, lastSweptUse_ = UINT64_MAX;
    bool automatic_ = false;
    bool allocatesLocally_ = false;
    bool preferSharedRemote_ = false;
    std::mutex mutex_;
    std::atomic<uint64_t> hits_{0}, misses_{0}, remoteFrees_{0};
};
} // namespace xmd_memoryPool
