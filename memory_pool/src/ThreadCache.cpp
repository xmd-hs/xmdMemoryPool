#include "ThreadCache.h"
#include "CentralCache.h"
#include "PageCache.h"
#include "Platform.h"
#include "LargeCache.h"
#include <algorithm>
#include <cstdint>
namespace xmd_memoryPool
{
namespace
{
size_t lookupSizeClass(void* ptr)
{
    const size_t ps = PageCache::pageSize();
    if (const PageTag* tag = pageTagIfValid(ptr, ps))
        return tag->sizeClass;
    return FREE_LIST_SIZE;
}
LargeCache& localLargeCache()
{
    static thread_local LargeCache cache;
    return cache;
}
size_t debugBlockIndex(const Span* span, const void* ptr)
{
    const auto* start = static_cast<const char*>(span->pageAddr);
    const auto* target = static_cast<const char*>(ptr);
    if (target < start)
        return static_cast<size_t>(-1);
    const size_t offset = static_cast<size_t>(target - start);
    if (span->blockSize == 0)
        return static_cast<size_t>(-1);
    if (span->blocksPerPage > 0)
    {
        const size_t ps = PageCache::pageSize();
        const size_t pageIndex = offset / ps;
        const size_t offsetInPage = offset % ps;
        const size_t usable = ps - kPageTagBytes;
        if (offsetInPage >= usable || offsetInPage % span->blockSize != 0)
            return static_cast<size_t>(-1);
        return pageIndex * span->blocksPerPage + offsetInPage / span->blockSize;
    }
    if (offset % span->blockSize != 0)
        return static_cast<size_t>(-1);
    return offset / span->blockSize;
}
bool debugMarkAllocated(Span* span, void* ptr)
{
    if (!kDebugGuardsEnabled)
        return true;
    if (!span || span->isLarge)
        return true;
    std::lock_guard<std::mutex> lock(span->debugMutex);
    const size_t blockIndex = debugBlockIndex(span, ptr);
    if (blockIndex >= span->debugAllocMap.size())
        return false;
    if (span->debugAllocMap[blockIndex] != 0)
        return false;
    span->debugAllocMap[blockIndex] = 1;
    return true;
}
bool debugValidateAndMarkFreed(Span* span, void* ptr, size_t expectedIndex)
{
    if (!kDebugGuardsEnabled)
        return true;
    if (!span)
        return false;
    std::lock_guard<std::mutex> lock(span->debugMutex);
    if (span->isLarge)
    {
        if (ptr != span->pageAddr || !span->debugLargeAllocated)
            return false;
        span->debugLargeAllocated = false;
        return true;
    }
    if (expectedIndex != static_cast<size_t>(-1) && span->sizeClass != expectedIndex)
        return false;
    const size_t blockIndex = debugBlockIndex(span, ptr);
    if (blockIndex >= span->debugAllocMap.size())
        return false;
    if (span->debugAllocMap[blockIndex] == 0)
        return false;
    span->debugAllocMap[blockIndex] = 0;
    return true;
}
void* allocateLargeObject(size_t size)
{
    const size_t ps = PageCache::pageSize();
    if (size > SIZE_MAX - (ps - 1))
        return nullptr;
    size_t numPages = (size + ps - 1) / ps;
    auto& cache = localLargeCache();
    auto guard = cache.lock();
    if (Span* span = cache.take(numPages))
    {
        span->inFreeList = false;
        span->blockSize = size;
        span->allocationOwner = cache.ownerId();
        if (kDebugGuardsEnabled)
            span->debugLargeAllocated = true;
        return span->pageAddr;
    }
    Span* span = PageCache::getInstance().allocateLargeSpan(numPages);
    if (!span)
        return nullptr;
    span->blockSize = size;
    span->blockCount = 1;
    span->freeCount = 0;
    span->sizeClass = static_cast<size_t>(-1);
    span->allocationOwner = cache.ownerId();
    if (kDebugGuardsEnabled)
    {
        span->debugAllocMap.clear();
        span->debugLargeAllocated = true;
    }
    return span->pageAddr;
}
bool freeLargeObject(Span* span)
{
    if (!span || span->inFreeList)
        return false;
    auto& cache = localLargeCache();
    auto guard = cache.lock();
    const bool remote = cache.noteFree(span->allocationOwner);
    if (remote && cache.shareRemote())
    {
        PageCache::getInstance().deallocateSpan(span);
        return true;
    }
    if (cache.store(span))
    {
        span->inFreeList = true;
        if (kDebugGuardsEnabled)
            span->debugLargeAllocated = false;
        return true;
    }
    PageCache::getInstance().deallocateSpan(span);
    return true;
}
}
ThreadCache::ThreadCache() {
    (void)localLargeCache().ownerId();
    freeList_.fill(nullptr);
    freeListSize_.fill(0);
    for (size_t i = 0; i < FREE_LIST_SIZE; ++i)
        cacheLimit_[i] = static_cast<std::uint16_t>(maxCachedBlocks(SizeClass::getSize(i)));
    // Register only after the worker cache is fully initialized.
    CentralCache::getInstance().registerThread();
}
ThreadCache::~ThreadCache()
{
    flushAll();
    auto& cache = localLargeCache();
    auto guard = cache.lock();
    cache.flush();
    // Flush before returning this worker's shard slot for reuse.
    CentralCache::getInstance().unregisterThread();
}
void ThreadCache::flushAll()
{
    for (size_t i = 0; i < FREE_LIST_SIZE; ++i)
    {
        if (freeList_[i] && freeListSize_[i] > 0)
        {
            CentralCache::getInstance().pushTransfer(freeList_[i], freeListSize_[i], i);
            freeList_[i] = nullptr;
            freeListSize_[i] = 0;
        }
    }
}
size_t ThreadCache::maxCachedBlocks(size_t size) const
{
    constexpr size_t kBaseCacheBytes = 256 * 1024;
    size_t n = std::max(size_t(1), kBaseCacheBytes / std::max(size, ALIGNMENT));
    if (size <= 32) return 4096;
    if (size <= 64) return 2048;
    if (size <= 256) return 1024;
    if (size <= 1024) return 256;
    if (size <= 4096) return 512;
    if (size <= 64 * 1024) return 64;
    return std::min(n, size_t(128));
}
bool ThreadCache::shouldReturnToCentralCache(size_t index) const
{
    return freeListSize_[index] > cacheLimit_[index];
}
size_t ThreadCache::getBatchNum(size_t size) const
{
    constexpr size_t kMaxBatchBytes = 256 * 1024;
    size_t n = std::max(size_t(1), kMaxBatchBytes / std::max(size, ALIGNMENT));
    if (size <= 32) n = std::min(n, size_t(512));
    else if (size <= 64) n = std::min(n, size_t(256));
    else if (size <= 256) n = std::min(n, size_t(256));
    else if (size <= 1024) n = std::min(n, size_t(32));
    else
    {
        n = std::min(n, size_t(32));
        if (size >= 4096)
            n = std::max(n, size_t(8));
        if (size >= 64 * 1024 && CentralCache::getInstance().activeThreadCount() > 1)
            n = std::max(n, size_t(16));
            n = std::max(n, size_t(8));
    }
    return std::max(size_t(1), n);
}
bool ThreadCache::freeSmall(void* ptr, size_t index)
{
    if (index >= FREE_LIST_SIZE)
        return false;
    *reinterpret_cast<void**>(ptr) = freeList_[index];
    freeList_[index] = ptr;
    freeListSize_[index]++;
    if (shouldReturnToCentralCache(index))
        returnToCentralCache(index);
    return true;
}
void* ThreadCache::allocate(size_t size)
{
    if (XMD_UNLIKELY(size >= MAX_BYTES))
        return allocateLargeObject(size);
    const size_t index = SizeClass::getIndex(size);
    if (void* ptr = freeList_[index])
    {
        recordThreadCacheHit(index);
        void* next = *reinterpret_cast<void**>(ptr);
        freeList_[index] = next;
        --freeListSize_[index];
        if (next)
            XMD_PREFETCH(next);
        if (kDebugGuardsEnabled)
        {
            Span* span = PageCache::getInstance().findSpan(ptr);
            if (!debugMarkAllocated(span, ptr))
                return nullptr;
        }
        return ptr;
    }
    recordThreadCacheMiss(index);
    return fetchFromCentralCache(index);
}
void* ThreadCache::allocateAligned(size_t size, size_t alignment)
{
    if (alignment == 0 || (alignment & (alignment - 1)) != 0)
        return nullptr;
    if (alignment <= ALIGNMENT)
        return allocate(size);
    if (size > SIZE_MAX - (alignment - 1))
        return nullptr;
    size_t need = (size + alignment - 1) & ~(alignment - 1);
    if (need <= MAX_BYTES)
    {
        size_t index = SizeClass::getIndex(need);
        while (index < FREE_LIST_SIZE && (SizeClass::getSize(index) % alignment) != 0)
            ++index;
        if (index < FREE_LIST_SIZE)
            need = SizeClass::getSize(index);
    }
    return allocate(need);
}
bool ThreadCache::deallocate(void* ptr)
{
    if (!ptr)
        return false;
    const size_t mappedClass = lookupSizeClass(ptr);
    if (mappedClass < FREE_LIST_SIZE)
    {
        if (kDebugGuardsEnabled)
        {
            Span* span = PageCache::getInstance().findSpan(ptr);
            if (!debugValidateAndMarkFreed(span, ptr, mappedClass))
                return false;
        }
        return freeSmall(ptr, mappedClass);
    }
    if (Span* span = PageCache::getInstance().findSpan(ptr))
    {
        if (!debugValidateAndMarkFreed(span, ptr, span->isLarge ? static_cast<size_t>(-1) : span->sizeClass))
            return false;
        if (span->isLarge)
            return freeLargeObject(span);
        return freeSmall(ptr, span->sizeClass);
    }
    if (Span* large = PageCache::getInstance().findLargeSpan(ptr))
    {
        if (!debugValidateAndMarkFreed(large, ptr, static_cast<size_t>(-1)))
            return false;
        return freeLargeObject(large);
    }
    return false;
}
bool ThreadCache::deallocate(void* ptr, size_t size)
{
    if (!ptr)
        return false;
    if (size >= MAX_BYTES)
    {
        Span* span = PageCache::getInstance().findLargeSpan(ptr);
        if (!span)
            span = PageCache::getInstance().findSpan(ptr);
        if (!span || !span->isLarge)
            return false;
        if (!debugValidateAndMarkFreed(span, ptr, static_cast<size_t>(-1)))
            return false;
        return freeLargeObject(span);
    }
    const size_t index = SizeClass::getIndex(size);
    if (index >= FREE_LIST_SIZE)
        return deallocate(ptr);
    if (kDebugGuardsEnabled)
    {
        Span* span = PageCache::getInstance().findSpan(ptr);
        if (!debugValidateAndMarkFreed(span, ptr, index))
            return false;
    }
    return freeSmall(ptr, index);
}
void ThreadCache::trim()
{
    for (size_t index = 0; index < FREE_LIST_SIZE; ++index)
    {
        const size_t warmBlocks = getBatchNum(SizeClass::getSize(index));
        while (freeListSize_[index] > warmBlocks)
            returnToCentralCache(index);
    }
}
void ThreadCache::releaseUnused()
{
    flushAll();
    auto& cache = localLargeCache();
    auto guard = cache.lock();
    cache.flush();
}
void ThreadCache::setLargeCacheLimit(size_t bytes)
{
    LargeCache::setThreadLimit(bytes);
    auto& cache = localLargeCache();
    auto guard = cache.lock();
    cache.shrink(bytes);
}
size_t ThreadCache::largeCacheLimit()
{
    return LargeCache::threadLimit();
}
bool ThreadCache::configureLargeCache(size_t bytes, std::uint64_t idle)
{
    return LargeCache::configure(bytes, idle);
}
void* ThreadCache::fetchFromCentralCache(size_t index)
{
    const size_t size = SizeClass::getSize(index);
    const size_t batchNum = getBatchNum(size);
    size_t fetchedCount = 0;
    void* start = CentralCache::getInstance().fetchRange(index, batchNum, fetchedCount);
    if (!start)
        return nullptr;
    void* result = start;
    freeList_[index] = *reinterpret_cast<void**>(start);
    freeListSize_[index] += fetchedCount > 0 ? fetchedCount - 1 : 0;
    if (fetchedCount > 0)
        recordCentralRefill(index, fetchedCount);
    if (kDebugGuardsEnabled)
    {
        Span* span = PageCache::getInstance().findSpan(result);
        if (!debugMarkAllocated(span, result))
            return nullptr;
    }
    return result;
}
void ThreadCache::returnToCentralCache(size_t index)
{
    size_t batchNum = freeListSize_[index];
    if (batchNum <= 1)
        return;
    size_t keepNum = std::max(batchNum / 2, size_t(1));
    keepNum = std::min(keepNum, static_cast<size_t>(cacheLimit_[index]));
    if (keepNum >= batchNum)
        return;
    void* splitNode = freeList_[index];
    for (size_t i = 0; i < keepNum - 1; ++i)
    {
        if (!splitNode)
            return;
        splitNode = *reinterpret_cast<void**>(splitNode);
    }
    if (!splitNode)
        return;
    void* nextNode = *reinterpret_cast<void**>(splitNode);
    *reinterpret_cast<void**>(splitNode) = nullptr;
    freeListSize_[index] = keepNum;
    if (nextNode)
    {
        recordCentralFlush(index, batchNum - keepNum);
        CentralCache::getInstance().pushTransfer(nextNode, batchNum - keepNum, index);
    }
}
}
