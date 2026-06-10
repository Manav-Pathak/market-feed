#pragma once

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <stdexcept>
#include <vector>

namespace fasttick {

inline bool is_power_of_two(std::size_t value) noexcept
{
    return value != 0 && (value & (value - 1)) == 0;
}

template <typename T>
class SpscRingBuffer {
public:
    explicit SpscRingBuffer(std::size_t capacity)
        : capacity_(capacity),
          mask_(capacity - 1),
          buffer_(capacity)
    {
        if (!is_power_of_two(capacity)) {
            throw std::invalid_argument("SPSC ring buffer capacity must be a power of two");
        }
    }

    SpscRingBuffer(const SpscRingBuffer&) = delete;
    SpscRingBuffer& operator=(const SpscRingBuffer&) = delete;

    bool enqueue(const T& item) noexcept
    {
        const auto head = head_.load(std::memory_order_relaxed);
        const auto tail = tail_.load(std::memory_order_acquire);

        if (head - tail >= capacity_) {
            total_dropped_.fetch_add(1, std::memory_order_relaxed);
            return false;
        }

        buffer_[head & mask_] = item;
        head_.store(head + 1, std::memory_order_release);
        total_enqueued_.fetch_add(1, std::memory_order_relaxed);
        return true;
    }

    bool dequeue(T& item) noexcept
    {
        const auto tail = tail_.load(std::memory_order_relaxed);
        const auto head = head_.load(std::memory_order_acquire);

        if (tail == head) {
            return false;
        }

        item = buffer_[tail & mask_];
        tail_.store(tail + 1, std::memory_order_release);
        return true;
    }

    std::size_t capacity() const noexcept
    {
        return capacity_;
    }

    std::size_t fill() const noexcept
    {
        const auto head = head_.load(std::memory_order_acquire);
        const auto tail = tail_.load(std::memory_order_acquire);
        return head >= tail ? head - tail : 0;
    }

    double fill_percent() const noexcept
    {
        return (static_cast<double>(fill()) / static_cast<double>(capacity_)) * 100.0;
    }

    std::uint64_t total_enqueued() const noexcept
    {
        return total_enqueued_.load(std::memory_order_relaxed);
    }

    std::uint64_t total_dropped() const noexcept
    {
        return total_dropped_.load(std::memory_order_relaxed);
    }

private:
    const std::size_t capacity_;
    const std::size_t mask_;
    std::vector<T> buffer_;

    alignas(64) std::atomic<std::size_t> head_{0};
    alignas(64) std::atomic<std::size_t> tail_{0};
    alignas(64) std::atomic<std::uint64_t> total_enqueued_{0};
    alignas(64) std::atomic<std::uint64_t> total_dropped_{0};
};

} // namespace fasttick
