#include "PageCache.h"
#include <unordered_set>
namespace xmd_memoryPool
{
PageMap::~PageMap()
{
    for (size_t r = 0; r < kSize; ++r)
    {
        Node* mid = root_[r].exchange(nullptr, std::memory_order_relaxed);
        if (!mid)
            continue;
        for (size_t m = 0; m < kSize; ++m)
        {
            auto* leaf = static_cast<Leaf*>(mid->slots[m].exchange(nullptr, std::memory_order_relaxed));
            delete leaf;
        }
        delete mid;
    }
}
PageMap::Leaf* PageMap::getOrCreateLeaf(std::atomic<void*>& slot)
{
    void* existing = slot.load(std::memory_order_acquire);
    if (existing)
        return static_cast<Leaf*>(existing);
    std::lock_guard<std::mutex> lock(growMutex_);
    existing = slot.load(std::memory_order_relaxed);
    if (existing)
        return static_cast<Leaf*>(existing);
    Leaf* leaf = new Leaf();
    slot.store(leaf, std::memory_order_release);
    return leaf;
}
void PageMap::set(uintptr_t pageId, Span* span)
{
    const uintptr_t rootIndex = (pageId >> (2 * kBits)) & (kSize - 1);
    const uintptr_t midIndex = (pageId >> kBits) & (kSize - 1);
    const uintptr_t leafIndex = pageId & (kSize - 1);
    Node* mid = root_[rootIndex].load(std::memory_order_acquire);
    if (!mid)
    {
        std::lock_guard<std::mutex> lock(growMutex_);
        mid = root_[rootIndex].load(std::memory_order_relaxed);
        if (!mid)
        {
            mid = new Node();
            root_[rootIndex].store(mid, std::memory_order_release);
        }
    }
    Leaf* leaf = getOrCreateLeaf(mid->slots[midIndex]);
    leaf->slots[leafIndex].store(span, std::memory_order_release);
}
void PageMap::clear(uintptr_t pageId)
{
    const uintptr_t rootIndex = (pageId >> (2 * kBits)) & (kSize - 1);
    const uintptr_t midIndex = (pageId >> kBits) & (kSize - 1);
    const uintptr_t leafIndex = pageId & (kSize - 1);
    Node* mid = root_[rootIndex].load(std::memory_order_acquire);
    if (!mid)
        return;
    auto* leaf = static_cast<Leaf*>(mid->slots[midIndex].load(std::memory_order_acquire));
    if (!leaf)
        return;
    leaf->slots[leafIndex].store(nullptr, std::memory_order_release);
}
Span* PageMap::get(uintptr_t pageId) const
{
    const uintptr_t rootIndex = (pageId >> (2 * kBits)) & (kSize - 1);
    const uintptr_t midIndex = (pageId >> kBits) & (kSize - 1);
    const uintptr_t leafIndex = pageId & (kSize - 1);
    Node* mid = root_[rootIndex].load(std::memory_order_acquire);
    if (!mid)
        return 0;
    auto* leaf = static_cast<Leaf*>(mid->slots[midIndex].load(std::memory_order_acquire));
    if (!leaf)
        return 0;
    return leaf->slots[leafIndex].load(std::memory_order_acquire);
}
Span* PageMap::getCached(uintptr_t pageId, void*& cachedLeaf, uintptr_t& cachedLeafId) const
{
    const uintptr_t leafId = pageId >> kBits;
    const uintptr_t leafIndex = pageId & (kSize - 1);
    Leaf* leaf = nullptr;
    if (cachedLeaf && cachedLeafId == leafId)
    {
        leaf = static_cast<Leaf*>(cachedLeaf);
    }
    else
    {
        const uintptr_t rootIndex = (pageId >> (2 * kBits)) & (kSize - 1);
        const uintptr_t midIndex = leafId & (kSize - 1);
        Node* mid = root_[rootIndex].load(std::memory_order_acquire);
        if (!mid)
        {
            cachedLeaf = nullptr;
            cachedLeafId = leafId;
            return 0;
        }
        leaf = static_cast<Leaf*>(mid->slots[midIndex].load(std::memory_order_acquire));
        cachedLeaf = leaf;
        cachedLeafId = leafId;
        if (!leaf)
            return 0;
    }
    return leaf->slots[leafIndex].load(std::memory_order_acquire);
}
PageCache::~PageCache()
{
    std::lock_guard<std::mutex> lock(mutex_);
    std::unordered_set<Span*> spans;
    for (auto& kv : largeSpans_)
        spans.insert(kv.second);
    largeSpans_.clear();
    for (auto& kv : freeSpans_)
    {
        for (Span* span = kv.second; span; span = span->next)
            spans.insert(span);
    }
    freeSpans_.clear();
    const size_t ps = systemPageSize();
    for (const auto& allocation : systemAllocs_)
    {
        const uintptr_t first = reinterpret_cast<uintptr_t>(allocation.first) / ps;
        for (size_t page = 0; page < allocation.second / ps; ++page)
            if (Span* span = pageMap_.get(first + page))
                spans.insert(span);
    }
    for (Span* span : spans)
        delete span;
    for (auto& alloc : systemAllocs_)
        freePages(alloc.first, alloc.second);
    systemAllocs_.clear();
}
uintptr_t PageCache::pageId(void* ptr) const
{
    return reinterpret_cast<uintptr_t>(ptr) >> systemPageShift();
}
void PageCache::registerPages(Span* span)
{
    const size_t ps = systemPageSize();
    auto id = reinterpret_cast<uintptr_t>(span->pageAddr) / ps;
    for (size_t i = 0; i < span->numPages; ++i)
        pageMap_.set(id + i, span);
}
void PageCache::unregisterPages(Span* span)
{
    const size_t ps = systemPageSize();
    auto id = reinterpret_cast<uintptr_t>(span->pageAddr) / ps;
    for (size_t i = 0; i < span->numPages; ++i)
        pageMap_.clear(id + i);
}
void PageCache::redirectPages(Span* from, Span* to)
{
    const size_t ps = systemPageSize();
    auto id = reinterpret_cast<uintptr_t>(from->pageAddr) / ps;
    for (size_t i = 0; i < from->numPages; ++i)
        pageMap_.set(id + i, to);
}
void PageCache::publishSpan(Span* span)
{
    // Publish initialized metadata before CentralCache exposes the blocks.
    registerPages(span);
}
Span* PageCache::findSpanFromPageMap(void* ptr) const
{
    return pageMap_.get(pageId(ptr));
}
Span* PageCache::findLargeSpan(void* ptr)
{
    if (!ptr)
        return nullptr;
    static thread_local void* leaf = nullptr;
    static thread_local uintptr_t leafId = ~uintptr_t(0);
    Span* span = largePageMap_.getCached(pageId(ptr), leaf, leafId);
    return span && span->pageAddr == ptr ? span : nullptr;
}
namespace
{
thread_local void* t_mapLeaf = nullptr;
thread_local uintptr_t t_mapLeafId = ~uintptr_t(0);
}
Span* PageCache::findSpan(void* ptr)
{
    if (!ptr)
        return nullptr;
    return pageMap_.getCached(pageId(ptr), t_mapLeaf, t_mapLeafId);
}
size_t PageCache::reservedBytes()
{
    std::lock_guard<std::mutex> lock(mutex_);
    return reservedBytes_;
}
size_t PageCache::cachedPageBytes()
{
    std::lock_guard<std::mutex> lock(mutex_);
    return cachedFreePages_ * systemPageSize();
}
void PageCache::setCachedPageLimit(size_t bytes)
{
    std::lock_guard<std::mutex> lock(mutex_);
    cachedPageLimitBytes_ = bytes;
    reclaimCachedPagesLocked(bytes / systemPageSize());
}
std::pair<size_t, size_t> PageCache::memoryUsage()
{
    std::lock_guard<std::mutex> guard(mutex_);
    return {reservedBytes_, cachedFreePages_ * systemPageSize()};
}
size_t PageCache::cachedPageLimit()
{
    std::lock_guard<std::mutex> lock(mutex_);
    return cachedPageLimitBytes_;
}
size_t PageCache::releaseCachedPages()
{
    std::lock_guard<std::mutex> lock(mutex_);
    return reclaimCachedPagesLocked(0);
}
size_t PageCache::reclaimCachedPagesLocked(size_t targetPages)
{
    const size_t ps = systemPageSize();
    size_t released = 0;
    for (auto it = freeSpans_.begin(); it != freeSpans_.end() && cachedFreePages_ > targetPages;)
    {
        Span** link = &it->second;
        while (*link && cachedFreePages_ > targetPages)
        {
            Span* span = *link;
            if (span->pageAddr != span->originAddr || span->numPages != span->originPages)
            {
                link = &span->next;
                continue;
            }
            *link = span->next;
            cachedFreePages_ -= span->numPages;
            released += span->numPages * ps;
            span->next = nullptr;
            span->inFreeList = false;
            releaseOrigin(span);
        }
        if (!it->second)
            it = freeSpans_.erase(it);
        else
            ++it;
    }
    return released;
}
void* PageCache::systemAlloc(size_t& numPages)
{
    const size_t ps = systemPageSize();
    const size_t gran = systemAllocGranularity();
    if (numPages > SIZE_MAX / ps)
        return nullptr;
    size_t bytes = numPages * ps;
    if (bytes > SIZE_MAX - (gran - 1))
        return nullptr;
    bytes = (bytes + gran - 1) & ~(gran - 1);
    numPages = bytes / ps;
    void* ptr = allocPages(bytes);
    if (!ptr)
        return nullptr;
    systemAllocs_.emplace(ptr, bytes);
    reservedBytes_ += bytes;
    return ptr;
}
void PageCache::releaseOrigin(Span* span, std::unique_lock<std::mutex>* lock)
{
    largeSpans_.erase(span->pageAddr);
    if (findSpanFromPageMap(span->pageAddr) == span)
        unregisterPages(span);
    void* addr = span->originAddr;
    size_t bytes = span->originPages * systemPageSize();
    auto it = systemAllocs_.find(addr);
    if (it != systemAllocs_.end())
    {
        reservedBytes_ -= it->second;
        systemAllocs_.erase(it);
    }
    // Remove lookup entries before destroying metadata or releasing the mapping.
    if (lock) lock->unlock();
    delete span;
    freePages(addr, bytes);
}
Span* PageCache::allocateSpan(size_t numPages)
{
    if (numPages == 0)
        numPages = 1;
    std::lock_guard<std::mutex> lock(mutex_);
    auto it = findFreeSpan(numPages);
    if (it != freeSpans_.end())
    {
        Span* span = it->second;
        largeSpans_.erase(span->pageAddr);
        cachedFreePages_ -= span->numPages;
        it->second = span->next;
        if (!it->second && !retainFreeBucket(it->first))
            freeSpans_.erase(it);
        span->next = nullptr;
        span->inFreeList = false;
        if (span->numPages > numPages)
        {
            Span* rest = new Span;
            rest->pageAddr = static_cast<char*>(span->pageAddr) + numPages * systemPageSize();
            rest->numPages = span->numPages - numPages;
            rest->originAddr = span->originAddr;
            rest->originPages = span->originPages;
            rest->inFreeList = true;
            rest->next = nullptr;
            auto& list = freeSpans_[rest->numPages];
            rest->next = list;
            list = rest;
            cachedFreePages_ += rest->numPages;
            registerPages(rest);
            span->numPages = numPages;
            registerPages(span);
        }
        else if (findSpanFromPageMap(span->pageAddr) != span)
        {
            registerPages(span);
        }
        return span;
    }
    size_t allocPagesCount = numPages;
    void* memory = systemAlloc(allocPagesCount);
    if (!memory)
        return nullptr;
    Span* span = new Span;
    span->pageAddr = memory;
    span->numPages = allocPagesCount;
    span->originAddr = memory;
    span->originPages = allocPagesCount;
    registerPages(span);
    return span;
}
Span* PageCache::allocateLargeSpan(size_t numPages)
{
    if (numPages == 0)
        numPages = 1;
    std::lock_guard<std::mutex> lock(mutex_);
    auto it = findFreeSpan(numPages);
    if (it != freeSpans_.end())
    {
        Span* span = it->second;
        cachedFreePages_ -= span->numPages;
        it->second = span->next;
        if (!it->second && !retainFreeBucket(it->first))
            freeSpans_.erase(it);
        span->next = nullptr;
        span->inFreeList = false;
        if (span->numPages > numPages)
        {
            Span* rest = new Span;
            rest->pageAddr = static_cast<char*>(span->pageAddr) + numPages * systemPageSize();
            rest->numPages = span->numPages - numPages;
            rest->originAddr = span->originAddr;
            rest->originPages = span->originPages;
            rest->inFreeList = true;
            rest->next = nullptr;
            auto& list = freeSpans_[rest->numPages];
            rest->next = list;
            list = rest;
            cachedFreePages_ += rest->numPages;
            registerPages(rest);
            span->numPages = numPages;
            if (findSpanFromPageMap(span->pageAddr) == span)
                unregisterPages(span);
        }
        else if (findSpanFromPageMap(span->pageAddr) == span)
        {
            unregisterPages(span);
        }
        span->isLarge = true;
        largeSpans_[span->pageAddr] = span;
        largePageMap_.set(pageId(span->pageAddr), span);
        return span;
    }
    size_t allocPagesCount = numPages;
    void* memory = systemAlloc(allocPagesCount);
    if (!memory)
        return nullptr;
    Span* span = new Span;
    span->pageAddr = memory;
    span->numPages = allocPagesCount;
    span->originAddr = memory;
    span->originPages = allocPagesCount;
    span->isLarge = true;
    largeSpans_[span->pageAddr] = span;
    largePageMap_.set(pageId(span->pageAddr), span);
    return span;
}
void PageCache::deallocateSpan(Span* span)
{
    if (!span)
        return;
    std::unique_lock<std::mutex> lock(mutex_);
    const bool wasLarge = span->isLarge;
    if (wasLarge)
    {
        largePageMap_.clear(pageId(span->pageAddr));
        if (span->pageAddr != span->originAddr || span->numPages != span->originPages)
            largeSpans_.erase(span->pageAddr);
    }
    span->freeList = nullptr;
    span->blockSize = 0;
    span->blockCount = 0;
    span->freeCount = 0;
    span->sizeClass = 0;
    if (span->blocksPerPage > 0)
    {
        const size_t ps = systemPageSize();
        auto* base = static_cast<char*>(span->pageAddr);
        for (size_t p = 0; p < span->numPages; ++p)
        {
            auto* tag = reinterpret_cast<PageTag*>(base + (p + 1) * ps - kPageTagBytes);
            tag->magic = 0;
            tag->sizeClass = 0;
        }
    }
    span->blocksPerPage = 0;
    span->isLarge = false;
    span->next = nullptr;
    span->debugAllocMap.clear();
    span->debugLargeAllocated = false;
    const bool completeOrigin = span->pageAddr == span->originAddr &&
                                span->numPages == span->originPages;
    if (wasLarge && !completeOrigin)
        registerPages(span);
    if (!wasLarge || !completeOrigin)
    {
        void* nextAddr = static_cast<char*>(span->pageAddr) + span->numPages * systemPageSize();
        Span* nextSpan = findSpanFromPageMap(nextAddr);
        if (nextSpan && nextSpan != span && nextSpan->inFreeList &&
            nextSpan->pageAddr == nextAddr &&
            nextSpan->originAddr == span->originAddr)
        {
            if (removeFromFreeList(nextSpan))
            {
                span->numPages += nextSpan->numPages;
                redirectPages(nextSpan, span);
                delete nextSpan;
            }
        }
        if (span->pageAddr != span->originAddr)
        {
            void* prevPtr = static_cast<char*>(span->pageAddr) - 1;
            Span* prevCandidate = findSpanFromPageMap(prevPtr);
            if (prevCandidate && prevCandidate != span && prevCandidate->inFreeList &&
                prevCandidate->originAddr == span->originAddr)
            {
                void* prevEnd = static_cast<char*>(prevCandidate->pageAddr) +
                                prevCandidate->numPages * systemPageSize();
                if (prevEnd == span->pageAddr && removeFromFreeList(prevCandidate))
                {
                    redirectPages(span, prevCandidate);
                    prevCandidate->numPages += span->numPages;
                    delete span;
                    span = prevCandidate;
                }
            }
        }
    }
    const size_t maxCachedPages = cachedPageLimitBytes_ / systemPageSize();
    if (span->originAddr == span->pageAddr && span->numPages == span->originPages &&
        (cachedFreePages_ > maxCachedPages || span->numPages > maxCachedPages - cachedFreePages_))
    {
        releaseOrigin(span, wasLarge ? &lock : nullptr);
        return;
    }
    span->inFreeList = true;
    auto& list = freeSpans_[span->numPages];
    span->next = list;
    list = span;
    cachedFreePages_ += span->numPages;
}
bool PageCache::removeFromFreeList(Span* span)
{
    auto it = freeSpans_.find(span->numPages);
    if (it == freeSpans_.end())
        return false;
    Span*& list = it->second;
    if (list == span)
    {
        cachedFreePages_ -= span->numPages;
        list = span->next;
        if (!list && !retainFreeBucket(it->first))
            freeSpans_.erase(it);
        span->next = nullptr;
        span->inFreeList = false;
        return true;
    }
    Span* prev = list;
    while (prev && prev->next)
    {
        if (prev->next == span)
        {
            cachedFreePages_ -= span->numPages;
            prev->next = span->next;
            span->next = nullptr;
            span->inFreeList = false;
            return true;
        }
        prev = prev->next;
    }
    return false;
}
bool PageCache::retainFreeBucket(size_t pages)
{
    const size_t ps = systemPageSize();
    return pages == 512 * 1024 / ps || pages == 1024 * 1024 / ps || pages == 2 * 1024 * 1024 / ps;
}
std::map<size_t, Span*>::iterator PageCache::findFreeSpan(size_t pages)
{
    auto it = freeSpans_.lower_bound(pages);
    while (it != freeSpans_.end() && !it->second) ++it;
    return it;
}
}
