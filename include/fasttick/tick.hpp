#pragma once

#include <array>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <string_view>

namespace fasttick {

inline constexpr std::size_t kSymbolCount = 5;
inline constexpr std::size_t kRollingVwapWindow = 1000;

enum class Symbol : std::size_t {
    AAPL = 0,
    GOOG = 1,
    MSFT = 2,
    TSLA = 3,
    AMZN = 4,
};

inline constexpr std::array<std::string_view, kSymbolCount> kSymbolNames{
    "AAPL", "GOOG", "MSFT", "TSLA", "AMZN"
};

inline constexpr std::array<double, kSymbolCount> kBasePrices{
    190.00, 178.00, 425.00, 176.00, 185.00
};

inline std::size_t symbol_index(Symbol symbol) noexcept
{
    return static_cast<std::size_t>(symbol);
}

inline std::string_view symbol_name(Symbol symbol) noexcept
{
    return kSymbolNames[symbol_index(symbol)];
}

inline std::uint64_t high_resolution_time_ns() noexcept
{
    const auto now = std::chrono::high_resolution_clock::now().time_since_epoch();
    return static_cast<std::uint64_t>(
        std::chrono::duration_cast<std::chrono::nanoseconds>(now).count());
}

struct Tick {
    Symbol symbol{Symbol::AAPL};
    double bid{0.0};
    double ask{0.0};
    double last{0.0};
    std::uint64_t volume{0};
    std::uint64_t timestamp_ns{0};
    bool benchmark_sample{false};
};

} // namespace fasttick
