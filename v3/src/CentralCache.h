#pragma once
#include "Common.h"
#include "PageCache.h"
#include <array>
#include <atomic>
#include <vector>
namespace xmd_memoryPool
{
// Shard capacity follows active workers; span ownership never moves.
constexpr size_t kCentralShardCount = 256;
constexpr size_t kCentralMinShardCount = 16;
constexpr size_t kCentralShardsPerThread = 2;
// The lock protects the partial-span list.
struct CacheShard
{
    alignas(64) std::atomic_flag lock;
    Span* partial;
};
struct SpanFreeGroup
{
    Span* span = nullptr;
    void* head = nullptr;
};
// One intrusive lock-free return stack per size class.
struct alignas(64) TransferBin
{
    std::atomic<void*> head{nullptr};
    std::atomic<size_t> count{0};
};
class CentralCache
{
public:
    static CentralCache& getInstance()
    {
        static CentralCache instance;
        return instance;
    }
    void* fetchRange(size_t index, size_t batchNum, size_t& fetchedCount);
    void  returnRange(void* start, size_t blockCount, size_t index);
    void  pushTransfer(void* head, size_t count, size_t index);
    void  drainTransfers();
    void registerThread();
    void unregisterThread();
    size_t activeThreadCount() const
    {
        return activeThreads_.load(std::memory_order_relaxed);
    }
private:
    CentralCache();
    CentralCache(const CentralCache&) = delete;
    CentralCache& operator=(const CentralCache&) = delete;
    enum class ReturnAction
    {
        None,
        FullSpan,
        Retry
    };
    size_t localShardId() const;
    size_t shardIndex(size_t sizeClassIndex, size_t shardId) const;
    Span* createSpan(size_t index);
    void  unlinkPartial(size_t shardIndex, Span* span);
    size_t popRangeFromShardLocked(size_t shardIdx, size_t limit,
                                   void*& head, void*& tail);
    size_t popTransfer(size_t index, size_t limit, void*& head, void*& tail);
    size_t transferCap(size_t index) const;
    ReturnAction returnSpanGroupLocked(Span* span, void* head, size_t shardIndex, size_t sizeClassIndex);
    void returnGroups(size_t index, size_t preferredShardId,
                      const std::vector<SpanFreeGroup>& groups);
    void collectGroups(void* list, size_t index, std::vector<SpanFreeGroup>& groups);
    std::array<CacheShard, FREE_LIST_SIZE * kCentralShardCount> shards_{};
    std::array<TransferBin, FREE_LIST_SIZE> transfer_{};
    std::atomic<size_t> activeThreads_{0};
    std::atomic<size_t> activeShardCount_{kCentralMinShardCount};
    std::array<std::atomic<bool>, kCentralShardCount> shardSlots_{};
    // ThreadCache returns its slot after flushing local lists.
    static thread_local size_t tlsShardSlot_;
};
}
