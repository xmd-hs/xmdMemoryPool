

#pragma once

#include <xmd/MemoryPool.h>

#include <algorithm>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <thread>

#if defined(_MSC_VER) && (defined(_M_IX86) || defined(_M_X64))
#include <intrin.h>
#endif

namespace xmd_memoryPool
{

#ifndef XMD_MEMORY_POOL_DEBUG_GUARDS
#define XMD_MEMORY_POOL_DEBUG_GUARDS 0
#endif

#ifndef XMD_MEMORY_POOL_STATS_ENABLED
#define XMD_MEMORY_POOL_STATS_ENABLED 0
#endif

constexpr bool kDebugGuardsEnabled = XMD_MEMORY_POOL_DEBUG_GUARDS != 0;
constexpr bool kStatsEnabled = XMD_MEMORY_POOL_STATS_ENABLED != 0;

constexpr size_t ALIGNMENT = kAlignment;
constexpr size_t MAX_BYTES = kMaxBytes;
constexpr size_t kMaxSizeClasses = 96;

#if defined(__GNUC__) || defined(__clang__)
#define XMD_LIKELY(x) __builtin_expect(!!(x), 1)
#define XMD_UNLIKELY(x) __builtin_expect(!!(x), 0)
#define XMD_PREFETCH(p) __builtin_prefetch(static_cast<const void*>(p), 1, 3)
#else
#define XMD_LIKELY(x) (x)
#define XMD_UNLIKELY(x) (x)
#if defined(_MSC_VER) && (defined(_M_IX86) || defined(_M_X64))
#define XMD_PREFETCH(p) _mm_prefetch(static_cast<const char*>(static_cast<const void*>(p)), _MM_HINT_T0)
#else
#define XMD_PREFETCH(p) ((void)0)
#endif
#endif

#if defined(_MSC_VER) && (defined(_M_IX86) || defined(_M_X64))
inline void cpuPause() { _mm_pause(); }
#elif defined(__x86_64__) || defined(__i386__)
inline void cpuPause() { __builtin_ia32_pause(); }
#elif defined(__aarch64__)
inline void cpuPause() { asm volatile("yield"); }
#else
inline void cpuPause() { std::this_thread::yield(); }
#endif

void recordCentralLockWait(std::uint64_t count);

// Short critical-section lock with bounded yielding under contention.
class SpinLock
{
public:
    explicit SpinLock(std::atomic_flag& flag) : flag_(flag)
    {
        int spins = 0;
#if defined(__linux__)
        constexpr int kYieldThreshold = 256;
#else
        constexpr int kYieldThreshold = 1024;
#endif
        while (flag_.test_and_set(std::memory_order_acquire))
        {
            ++spins;
            cpuPause();
            if (spins >= kYieldThreshold)
                std::this_thread::yield();
        }
        if (spins > 0)
            recordCentralLockWait(1);
    }

    ~SpinLock()
    {
        flag_.clear(std::memory_order_release);
    }

    SpinLock(const SpinLock&) = delete;
    SpinLock& operator=(const SpinLock&) = delete;

private:
    std::atomic_flag& flag_;
};

// Generate the size-class geometry and lookup maps at compile time.
struct SizeClassTable
{
    size_t sizes[kMaxSizeClasses]{};
    size_t count = 0;
};

constexpr SizeClassTable makeSizeClassTable()
{
    SizeClassTable table{};
    size_t align = ALIGNMENT;
    size_t size = 0;
    while (table.count < kMaxSizeClasses)
    {
        size += align;
        if (size > MAX_BYTES)
            break;
        table.sizes[table.count++] = size;
        if (size >= align * 8)
            align *= 2;
    }
    return table;
}

constexpr SizeClassTable kSizeClassTable = makeSizeClassTable();
constexpr size_t FREE_LIST_SIZE = kSizeClassTable.count;

struct SmallIndexMap
{
    uint8_t values[257]{};
    constexpr uint8_t& operator[](size_t i) { return values[i]; }
    constexpr const uint8_t& operator[](size_t i) const { return values[i]; }
};

constexpr SmallIndexMap makeSmallIndexMap()
{
    SmallIndexMap map{};
    size_t index = 0;
    for (size_t n = 0; n <= 256; ++n)
    {
        size_t bytes = n == 0 ? ALIGNMENT : n;
        while (index + 1 < kSizeClassTable.count &&
               kSizeClassTable.sizes[index] < bytes)
            ++index;
        map[n] = static_cast<uint8_t>(index);
    }
    return map;
}

constexpr SmallIndexMap kSmallIndexMap = makeSmallIndexMap();
static_assert(kSmallIndexMap[0] == 0, "zero-byte requests must use the first size class");

constexpr size_t kIndexMapEntries = MAX_BYTES / ALIGNMENT + 1;

struct IndexMap
{
    uint8_t values[kIndexMapEntries]{};
    constexpr uint8_t& operator[](size_t i) { return values[i]; }
    constexpr const uint8_t& operator[](size_t i) const { return values[i]; }
};

constexpr IndexMap makeIndexMap()
{
    IndexMap map{};
    size_t index = 0;
    for (size_t unit = 0; unit < kIndexMapEntries; ++unit)
    {
        const size_t bytes = unit == 0 ? ALIGNMENT : unit * ALIGNMENT;
        while (index + 1 < kSizeClassTable.count &&
               kSizeClassTable.sizes[index] < bytes)
            ++index;
        map[unit] = static_cast<uint8_t>(index);
    }
    return map;
}

constexpr IndexMap kIndexMap = makeIndexMap();

static_assert(FREE_LIST_SIZE > 0 && FREE_LIST_SIZE <= kMaxSizeClasses, "invalid size class count");
static_assert(kSizeClassTable.sizes[0] == ALIGNMENT, "first size class must be ALIGNMENT");
static_assert(kSizeClassTable.sizes[FREE_LIST_SIZE - 1] == MAX_BYTES, "last size class must cover MAX_BYTES");

class SizeClass
{
public:
    static constexpr size_t classCount() { return FREE_LIST_SIZE; }

    static constexpr size_t getSize(size_t index)
    {
        return kSizeClassTable.sizes[index];
    }

    static size_t roundUp(size_t bytes)
    {
        if (bytes > MAX_BYTES)
            return (bytes + ALIGNMENT - 1) & ~(ALIGNMENT - 1);
        return getSize(getIndex(bytes));
    }

    static size_t getIndex(size_t bytes)
    {
        if (bytes <= 256)
            return kSmallIndexMap[bytes];
        if (bytes > MAX_BYTES)
            return FREE_LIST_SIZE;
        return kIndexMap[(bytes + ALIGNMENT - 1) / ALIGNMENT];
    }
};

void recordAllocation(size_t size);
void recordFree(bool sized);
void recordCentralRefill(size_t index, size_t count);
void recordCentralFlush(size_t index, size_t count);
void recordThreadCacheHit(size_t index);
void recordThreadCacheMiss(size_t index);

}
