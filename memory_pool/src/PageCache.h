#pragma once
#include "Common.h"
#include "Platform.h"
#include <atomic>
#include <cstdint>
#include <map>
#include <mutex>
#include <unordered_map>
#include <utility>
#include <vector>
namespace xmd_memoryPool
{
struct Span
{
    // Preserve the original system mapping across split and merge.
    void*  pageAddr = nullptr;
    size_t numPages = 0;
    void*  originAddr = nullptr;
    size_t originPages = 0;
    size_t blockSize = 0;
    size_t blockCount = 0;
    size_t freeCount = 0;
    size_t sizeClass = 0;
    size_t blocksPerPage = 0;
    void*  freeList = nullptr;
    Span* next = nullptr;
    bool  inFreeList = false;
    bool  isLarge = false;
    uint64_t allocationOwner = 0;
    std::atomic<size_t> centralShard{static_cast<size_t>(-1)};
    std::vector<std::uint8_t> debugAllocMap;
    bool debugLargeAllocated = false;
    std::mutex debugMutex;
};
constexpr uint64_t kPageTagMagic = 0x586D64506F6F6C31ULL;
struct PageTag
{
    uint64_t magic;
    uint32_t sizeClass;
    uint32_t _pad;
};
constexpr size_t kPageTagBytes = sizeof(PageTag);
inline uint64_t pageTagCookie(uintptr_t pageBase)
{
    return kPageTagMagic ^ pageBase ^ (pageBase >> 17);
}
inline PageTag* pageTagOf(void* ptr, size_t pageSize)
{
    const uintptr_t mask = static_cast<uintptr_t>(pageSize) - 1;
    const uintptr_t page = reinterpret_cast<uintptr_t>(ptr) & ~mask;
    return reinterpret_cast<PageTag*>(page + pageSize - kPageTagBytes);
}
inline const PageTag* pageTagIfValid(const void* ptr, size_t pageSize)
{
    const auto* tag = pageTagOf(const_cast<void*>(ptr), pageSize);
    const uintptr_t mask = static_cast<uintptr_t>(pageSize) - 1;
    const uintptr_t page = reinterpret_cast<uintptr_t>(ptr) & ~mask;
    if (tag->magic != pageTagCookie(page))
        return nullptr;
    if (tag->sizeClass >= FREE_LIST_SIZE)
        return nullptr;
    return tag;
}
class PageMap
{
public:
    static constexpr size_t kBits = 12;
    static constexpr size_t kSize = size_t(1) << kBits;
    PageMap() = default;
    ~PageMap();
    PageMap(const PageMap&) = delete;
    PageMap& operator=(const PageMap&) = delete;
    void set(uintptr_t pageId, Span* span);
    void clear(uintptr_t pageId);
    Span* get(uintptr_t pageId) const;
    Span* getCached(uintptr_t pageId, void*& cachedLeaf, uintptr_t& cachedLeafId) const;
private:
    // Leaves outlive lock-free readers and cached leaf pointers.
    struct Leaf
    {
        std::atomic<Span*> slots[kSize];
        Leaf()
        {
            for (auto& s : slots)
                s.store(nullptr, std::memory_order_relaxed);
        }
    };
    struct Node
    {
        std::atomic<void*> slots[kSize];
        Node()
        {
            for (auto& s : slots)
                s.store(nullptr, std::memory_order_relaxed);
        }
    };
    Leaf* getOrCreateLeaf(std::atomic<void*>& slot);
    mutable std::mutex growMutex_;
    std::atomic<Node*> root_[kSize]{};
};
class PageCache
{
public:
    static PageCache& getInstance()
    {
        static PageCache instance;
        return instance;
    }
    static size_t pageSize() { return systemPageSize(); }
    Span* allocateSpan(size_t numPages);
    Span* allocateLargeSpan(size_t numPages);
    void  deallocateSpan(Span* span);
    Span* findSpan(void* ptr);
    Span* findLargeSpan(void* ptr);
    void publishSpan(Span* span);
    size_t reservedBytes();
    size_t cachedPageBytes();
    std::pair<size_t, size_t> memoryUsage();
    void setCachedPageLimit(size_t bytes);
    size_t cachedPageLimit();
    size_t releaseCachedPages();
private:
    PageCache() = default;
    ~PageCache();
    PageCache(const PageCache&) = delete;
    PageCache& operator=(const PageCache&) = delete;
    void* systemAlloc(size_t& numPages);
    bool  removeFromFreeList(Span* span);
    void  registerPages(Span* span);
    void  unregisterPages(Span* span);
    void  redirectPages(Span* from, Span* to);
    void releaseOrigin(Span* span, std::unique_lock<std::mutex>* lock = nullptr);
    size_t reclaimCachedPagesLocked(size_t targetPages);
    std::map<size_t, Span*>::iterator findFreeSpan(size_t pages);
    static bool retainFreeBucket(size_t pages);
    Span* findSpanFromPageMap(void* ptr) const;
    uintptr_t pageId(void* ptr) const;
    std::map<size_t, Span*> freeSpans_;
    PageMap pageMap_;
    PageMap largePageMap_;
    std::unordered_map<void*, Span*> largeSpans_;
    std::unordered_map<void*, size_t> systemAllocs_;
    size_t reservedBytes_ = 0;
    size_t cachedFreePages_ = 0;
    size_t cachedPageLimitBytes_ = 32 * 1024 * 1024;
    std::mutex mutex_;
};
}
