#include "fasttick/spsc_ring_buffer.hpp"
#include "fasttick/tick.hpp"

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <cstdlib>
#include <iomanip>
#include <iostream>
#include <limits>
#include <memory>
#include <random>
#include <sstream>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

namespace fasttick {

using TickBuffer = SpscRingBuffer<Tick>;
using BufferArray = std::array<TickBuffer*, kSymbolCount>;

struct Config {
    std::uint64_t rate_per_second{100000};
    std::size_t capacity{65536};
    int warmup_seconds{5};
    int measure_seconds{10};
    bool print_stats{true};
};

struct AtomicSymbolStats {
    std::atomic<double> last{0.0};
    std::atomic<double> bid{0.0};
    std::atomic<double> ask{0.0};
    std::atomic<double> high{0.0};
    std::atomic<double> low{0.0};
    std::atomic<double> vwap{0.0};
    std::atomic<std::uint64_t> total_volume{0};
};

struct BenchmarkResult {
    std::size_t samples{0};
    double mean_latency_ns{0.0};
    std::uint64_t p99_latency_ns{0};
    std::uint64_t max_latency_ns{0};
    double throughput{0.0};
};

class BenchmarkRecorder {
public:
    explicit BenchmarkRecorder(std::size_t reserve_hint)
    {
        latencies_ns_.reserve(reserve_hint);
    }

    void start()
    {
        latencies_ns_.clear();
        processed_samples_.store(0, std::memory_order_relaxed);
        measuring_.store(true, std::memory_order_release);
    }

    void stop()
    {
        measuring_.store(false, std::memory_order_release);
    }

    bool is_measuring() const noexcept
    {
        return measuring_.load(std::memory_order_acquire);
    }

    void record_latency(const Tick& tick, std::uint64_t dequeue_time_ns)
    {
        if (!tick.benchmark_sample) {
            return;
        }

        const auto latency = dequeue_time_ns >= tick.timestamp_ns
            ? dequeue_time_ns - tick.timestamp_ns
            : 0;
        latencies_ns_.push_back(latency);
        processed_samples_.fetch_add(1, std::memory_order_relaxed);
    }

    BenchmarkResult summarize(double measurement_seconds)
    {
        BenchmarkResult result;
        result.samples = latencies_ns_.size();
        result.throughput = measurement_seconds > 0.0
            ? static_cast<double>(processed_samples_.load(std::memory_order_relaxed)) / measurement_seconds
            : 0.0;

        if (latencies_ns_.empty()) {
            return result;
        }

        long double total = 0.0;
        for (const auto latency : latencies_ns_) {
            total += static_cast<long double>(latency);
        }

        std::sort(latencies_ns_.begin(), latencies_ns_.end());
        const auto p99_index = static_cast<std::size_t>(
            std::ceil(static_cast<double>(latencies_ns_.size()) * 0.99)) - 1;

        result.mean_latency_ns = static_cast<double>(total / latencies_ns_.size());
        result.p99_latency_ns = latencies_ns_[std::min(p99_index, latencies_ns_.size() - 1)];
        result.max_latency_ns = latencies_ns_.back();
        return result;
    }

private:
    std::atomic<bool> measuring_{false};
    std::atomic<std::uint64_t> processed_samples_{0};
    std::vector<std::uint64_t> latencies_ns_;
};

class RollingVwap {
public:
    void push(double price, std::uint64_t volume) noexcept
    {
        if (count_ == entries_.size()) {
            const auto& old = entries_[write_index_];
            price_volume_sum_ -= old.price * static_cast<double>(old.volume);
            volume_sum_ -= old.volume;
        } else {
            ++count_;
        }

        entries_[write_index_] = Entry{price, volume};
        price_volume_sum_ += price * static_cast<double>(volume);
        volume_sum_ += volume;
        write_index_ = (write_index_ + 1) % entries_.size();
    }

    double value() const noexcept
    {
        if (volume_sum_ == 0) {
            return 0.0;
        }
        return price_volume_sum_ / static_cast<double>(volume_sum_);
    }

private:
    struct Entry {
        double price{0.0};
        std::uint64_t volume{0};
    };

    std::array<Entry, kRollingVwapWindow> entries_{};
    std::size_t write_index_{0};
    std::size_t count_{0};
    double price_volume_sum_{0.0};
    std::uint64_t volume_sum_{0};
};

class TickGenerator {
public:
    TickGenerator(BufferArray buffers,
                  std::uint64_t rate_per_second,
                  std::atomic<bool>& stop_requested,
                  std::atomic<bool>& producer_done,
                  BenchmarkRecorder& benchmark)
        : buffers_(buffers),
          rate_per_second_(rate_per_second),
          stop_requested_(stop_requested),
          producer_done_(producer_done),
          benchmark_(benchmark),
          rng_(std::random_device{}())
    {
        prices_ = kBasePrices;
    }

    void run()
    {
        const auto interval_ns = std::max<std::uint64_t>(1, 1000000000ULL / rate_per_second_);
        auto next_tick_time = std::chrono::steady_clock::now();
        std::size_t symbol_cursor = 0;

        while (!stop_requested_.load(std::memory_order_acquire)) {
            produce(symbol_cursor);
            symbol_cursor = (symbol_cursor + 1) % kSymbolCount;

            next_tick_time += std::chrono::nanoseconds(interval_ns);
            wait_until(next_tick_time);
        }

        producer_done_.store(true, std::memory_order_release);
    }

private:
    void produce(std::size_t symbol_index)
    {
        auto tick = next_tick(symbol_index);
        tick.benchmark_sample = benchmark_.is_measuring();
        tick.timestamp_ns = high_resolution_time_ns();
        buffers_[symbol_index]->enqueue(tick);
    }

    Tick next_tick(std::size_t index)
    {
        static constexpr double kTinyPositivePrice = 0.01;

        const auto noise = price_noise_(rng_);
        const auto drift = drift_(rng_);
        auto& price = prices_[index];
        price = std::max(kTinyPositivePrice, price * (1.0 + drift + noise));

        const auto spread = std::max(0.01, price * spread_fraction_(rng_));
        const auto half_spread = spread / 2.0;

        Tick tick;
        tick.symbol = static_cast<Symbol>(index);
        tick.last = price;
        tick.bid = std::max(kTinyPositivePrice, price - half_spread);
        tick.ask = price + half_spread;
        tick.volume = static_cast<std::uint64_t>(volume_distribution_(rng_));
        return tick;
    }

    static void wait_until(std::chrono::steady_clock::time_point target)
    {
        using namespace std::chrono;
        constexpr auto sleep_margin = microseconds(100);

        while (true) {
            const auto now = steady_clock::now();
            if (now >= target) {
                return;
            }

            if (target - now > sleep_margin) {
                std::this_thread::sleep_until(target - sleep_margin);
            } else {
                std::this_thread::yield();
            }
        }
    }

    BufferArray buffers_;
    std::uint64_t rate_per_second_;
    std::atomic<bool>& stop_requested_;
    std::atomic<bool>& producer_done_;
    BenchmarkRecorder& benchmark_;
    std::array<double, kSymbolCount> prices_{};
    std::mt19937_64 rng_;
    std::normal_distribution<double> price_noise_{0.0, 0.00008};
    std::normal_distribution<double> drift_{0.00000002, 0.00000001};
    std::uniform_real_distribution<double> spread_fraction_{0.00005, 0.00030};
    std::uniform_int_distribution<int> volume_distribution_{1, 1000};
};

class Aggregator {
public:
    Aggregator(BufferArray buffers,
               std::array<AtomicSymbolStats, kSymbolCount>& stats,
               std::atomic<bool>& producer_done,
               BenchmarkRecorder& benchmark,
               std::atomic<std::uint64_t>& total_processed)
        : buffers_(buffers),
          stats_(stats),
          producer_done_(producer_done),
          benchmark_(benchmark),
          total_processed_(total_processed)
    {
        highs_.fill(std::numeric_limits<double>::lowest());
        lows_.fill(std::numeric_limits<double>::max());
    }

    void run()
    {
        std::size_t cursor = 0;

        while (!producer_done_.load(std::memory_order_acquire) || any_buffer_has_data()) {
            bool did_work = false;

            for (std::size_t attempts = 0; attempts < kSymbolCount; ++attempts) {
                const auto index = (cursor + attempts) % kSymbolCount;
                Tick tick;

                if (buffers_[index]->dequeue(tick)) {
                    consume(tick);
                    cursor = (index + 1) % kSymbolCount;
                    did_work = true;
                    break;
                }
            }

            if (!did_work) {
                std::this_thread::yield();
            }
        }
    }

private:
    bool any_buffer_has_data() const noexcept
    {
        for (const auto* buffer : buffers_) {
            if (buffer->fill() > 0) {
                return true;
            }
        }
        return false;
    }

    void consume(const Tick& tick)
    {
        const auto dequeue_time_ns = high_resolution_time_ns();
        benchmark_.record_latency(tick, dequeue_time_ns);

        const auto index = symbol_index(tick.symbol);
        rolling_vwap_[index].push(tick.last, tick.volume);

        if (processed_by_symbol_[index] == 0) {
            highs_[index] = tick.last;
            lows_[index] = tick.last;
        } else {
            highs_[index] = std::max(highs_[index], tick.last);
            lows_[index] = std::min(lows_[index], tick.last);
        }

        total_volume_[index] += tick.volume;
        ++processed_by_symbol_[index];

        auto& stat = stats_[index];
        stat.last.store(tick.last, std::memory_order_relaxed);
        stat.bid.store(tick.bid, std::memory_order_relaxed);
        stat.ask.store(tick.ask, std::memory_order_relaxed);
        stat.high.store(highs_[index], std::memory_order_relaxed);
        stat.low.store(lows_[index], std::memory_order_relaxed);
        stat.vwap.store(rolling_vwap_[index].value(), std::memory_order_relaxed);
        stat.total_volume.store(total_volume_[index], std::memory_order_relaxed);

        total_processed_.fetch_add(1, std::memory_order_relaxed);
    }

    BufferArray buffers_;
    std::array<AtomicSymbolStats, kSymbolCount>& stats_;
    std::atomic<bool>& producer_done_;
    BenchmarkRecorder& benchmark_;
    std::atomic<std::uint64_t>& total_processed_;
    std::array<RollingVwap, kSymbolCount> rolling_vwap_{};
    std::array<double, kSymbolCount> highs_{};
    std::array<double, kSymbolCount> lows_{};
    std::array<std::uint64_t, kSymbolCount> total_volume_{};
    std::array<std::uint64_t, kSymbolCount> processed_by_symbol_{};
};

class StatsReporter {
public:
    StatsReporter(BufferArray buffers,
                  std::array<AtomicSymbolStats, kSymbolCount>& stats,
                  std::atomic<bool>& reporting,
                  std::atomic<std::uint64_t>& total_processed)
        : buffers_(buffers),
          stats_(stats),
          reporting_(reporting),
          total_processed_(total_processed)
    {
    }

    void run()
    {
        using namespace std::chrono_literals;
        auto previous_processed = total_processed_.load(std::memory_order_relaxed);

        while (reporting_.load(std::memory_order_acquire)) {
            std::this_thread::sleep_for(1s);
            if (!reporting_.load(std::memory_order_acquire)) {
                break;
            }

            const auto current_processed = total_processed_.load(std::memory_order_relaxed);
            const auto throughput = current_processed - previous_processed;
            previous_processed = current_processed;
            print_table(throughput);
        }
    }

private:
    void print_table(std::uint64_t throughput)
    {
        std::ostringstream output;
        output << "\nfasttick live stats\n";
        output << "throughput: " << throughput << " ticks/sec processed\n";
        output << std::left
               << std::setw(8) << "symbol"
               << std::right
               << std::setw(12) << "last"
               << std::setw(12) << "bid"
               << std::setw(12) << "ask"
               << std::setw(12) << "high"
               << std::setw(12) << "low"
               << std::setw(12) << "VWAP"
               << std::setw(14) << "volume"
               << std::setw(14) << "buffer_fill%"
               << std::setw(12) << "dropped"
               << '\n';
        output << std::string(130, '-') << '\n';

        output << std::fixed << std::setprecision(4);
        for (std::size_t index = 0; index < kSymbolCount; ++index) {
            const auto symbol = static_cast<Symbol>(index);
            const auto& stat = stats_[index];
            output << std::left
                   << std::setw(8) << symbol_name(symbol)
                   << std::right
                   << std::setw(12) << stat.last.load(std::memory_order_relaxed)
                   << std::setw(12) << stat.bid.load(std::memory_order_relaxed)
                   << std::setw(12) << stat.ask.load(std::memory_order_relaxed)
                   << std::setw(12) << stat.high.load(std::memory_order_relaxed)
                   << std::setw(12) << stat.low.load(std::memory_order_relaxed)
                   << std::setw(12) << stat.vwap.load(std::memory_order_relaxed)
                   << std::setw(14) << stat.total_volume.load(std::memory_order_relaxed)
                   << std::setw(14) << buffers_[index]->fill_percent()
                   << std::setw(12) << buffers_[index]->total_dropped()
                   << '\n';
        }
        output << std::flush;
        std::cout << output.str();
    }

    BufferArray buffers_;
    std::array<AtomicSymbolStats, kSymbolCount>& stats_;
    std::atomic<bool>& reporting_;
    std::atomic<std::uint64_t>& total_processed_;
};

void initialize_stats(std::array<AtomicSymbolStats, kSymbolCount>& stats)
{
    for (std::size_t index = 0; index < kSymbolCount; ++index) {
        const auto price = kBasePrices[index];
        stats[index].last.store(price, std::memory_order_relaxed);
        stats[index].bid.store(price - 0.01, std::memory_order_relaxed);
        stats[index].ask.store(price + 0.01, std::memory_order_relaxed);
        stats[index].high.store(price, std::memory_order_relaxed);
        stats[index].low.store(price, std::memory_order_relaxed);
        stats[index].vwap.store(price, std::memory_order_relaxed);
        stats[index].total_volume.store(0, std::memory_order_relaxed);
    }
}

void print_usage(const char* program)
{
    std::cout
        << "Usage: " << program << " [options]\n\n"
        << "Options:\n"
        << "  --rate N          Total feed rate in ticks/sec (default 100000)\n"
        << "  --capacity N      Per-symbol ring capacity, power of two (default 65536)\n"
        << "  --warmup N        Warmup seconds before benchmark (default 5)\n"
        << "  --measure N       Benchmark measurement seconds (default 10)\n"
        << "  --no-stats        Disable once-per-second live stats table\n"
        << "  --help            Show this help\n";
}

std::uint64_t parse_u64(const std::string& value, const std::string& option_name)
{
    if (value.empty() || value.front() == '-') {
        throw std::invalid_argument("Invalid numeric value for " + option_name + ": " + value);
    }

    std::size_t parsed_chars = 0;
    const auto parsed = std::stoull(value, &parsed_chars);
    if (parsed_chars != value.size()) {
        throw std::invalid_argument("Invalid numeric value for " + option_name + ": " + value);
    }
    return static_cast<std::uint64_t>(parsed);
}

int parse_nonnegative_int(const std::string& value, const std::string& option_name)
{
    const auto parsed = parse_u64(value, option_name);
    if (parsed > static_cast<std::uint64_t>(std::numeric_limits<int>::max())) {
        throw std::invalid_argument("Value for " + option_name + " is too large: " + value);
    }
    return static_cast<int>(parsed);
}

Config parse_config(int argc, char** argv)
{
    Config config;

    for (int i = 1; i < argc; ++i) {
        const std::string arg = argv[i];
        const auto read_value = [&](const std::string& option_name) -> std::string {
            if (i + 1 >= argc) {
                throw std::invalid_argument("Missing value for " + option_name);
            }
            return argv[++i];
        };

        if (arg == "--rate") {
            config.rate_per_second = parse_u64(read_value(arg), arg);
        } else if (arg == "--capacity") {
            config.capacity = static_cast<std::size_t>(parse_u64(read_value(arg), arg));
        } else if (arg == "--warmup") {
            config.warmup_seconds = parse_nonnegative_int(read_value(arg), arg);
        } else if (arg == "--measure") {
            config.measure_seconds = parse_nonnegative_int(read_value(arg), arg);
        } else if (arg == "--no-stats") {
            config.print_stats = false;
        } else if (arg == "--help") {
            print_usage(argv[0]);
            std::exit(EXIT_SUCCESS);
        } else {
            throw std::invalid_argument("Unknown option: " + arg);
        }
    }

    if (config.rate_per_second == 0) {
        throw std::invalid_argument("--rate must be greater than zero");
    }
    if (!is_power_of_two(config.capacity)) {
        throw std::invalid_argument("--capacity must be a power of two");
    }
    if (config.measure_seconds <= 0) {
        throw std::invalid_argument("--measure must be greater than zero");
    }
    if (config.warmup_seconds < 0) {
        throw std::invalid_argument("--warmup must be zero or greater");
    }

    return config;
}

void print_benchmark(const BenchmarkResult& result)
{
    std::cout << "\nfasttick benchmark result\n";
    std::cout << "samples:       " << result.samples << '\n';
    std::cout << std::fixed << std::setprecision(2);
    std::cout << "mean latency:  " << result.mean_latency_ns << " ns\n";
    std::cout << "p99 latency:   " << result.p99_latency_ns << " ns\n";
    std::cout << "max latency:   " << result.max_latency_ns << " ns\n";
    std::cout << "throughput:    " << result.throughput << " ticks/sec processed\n";
}

int run(int argc, char** argv)
{
    const auto config = parse_config(argc, argv);

    std::array<std::unique_ptr<TickBuffer>, kSymbolCount> owned_buffers;
    BufferArray buffers{};
    for (std::size_t index = 0; index < kSymbolCount; ++index) {
        owned_buffers[index] = std::make_unique<TickBuffer>(config.capacity);
        buffers[index] = owned_buffers[index].get();
    }

    std::array<AtomicSymbolStats, kSymbolCount> stats;
    initialize_stats(stats);

    const auto reserve_hint = static_cast<std::size_t>(
        std::min<std::uint64_t>(config.rate_per_second * static_cast<std::uint64_t>(config.measure_seconds),
                                20000000ULL));

    BenchmarkRecorder benchmark(reserve_hint);
    std::atomic<bool> stop_requested{false};
    std::atomic<bool> producer_done{false};
    std::atomic<bool> reporting{config.print_stats};
    std::atomic<std::uint64_t> total_processed{0};

    TickGenerator generator(buffers, config.rate_per_second, stop_requested, producer_done, benchmark);
    Aggregator aggregator(buffers, stats, producer_done, benchmark, total_processed);
    StatsReporter reporter(buffers, stats, reporting, total_processed);

    std::cout << "fasttick starting: rate=" << config.rate_per_second
              << " ticks/sec, capacity=" << config.capacity
              << " per symbol, warmup=" << config.warmup_seconds
              << "s, measure=" << config.measure_seconds << "s\n";

    std::thread producer_thread(&TickGenerator::run, &generator);
    std::thread consumer_thread(&Aggregator::run, &aggregator);
    std::thread reporter_thread;
    if (config.print_stats) {
        reporter_thread = std::thread(&StatsReporter::run, &reporter);
    }

    if (config.warmup_seconds > 0) {
        std::cout << "warming up for " << config.warmup_seconds << " seconds...\n";
        std::this_thread::sleep_for(std::chrono::seconds(config.warmup_seconds));
    }

    std::cout << "measuring for " << config.measure_seconds << " seconds...\n";
    benchmark.start();
    std::this_thread::sleep_for(std::chrono::seconds(config.measure_seconds));
    benchmark.stop();

    stop_requested.store(true, std::memory_order_release);
    producer_thread.join();
    consumer_thread.join();

    reporting.store(false, std::memory_order_release);
    if (reporter_thread.joinable()) {
        reporter_thread.join();
    }

    const auto result = benchmark.summarize(static_cast<double>(config.measure_seconds));
    print_benchmark(result);
    return EXIT_SUCCESS;
}

} // namespace fasttick

int main(int argc, char** argv)
{
    try {
        return fasttick::run(argc, argv);
    } catch (const std::exception& ex) {
        std::cerr << "fasttick error: " << ex.what() << '\n';
        return EXIT_FAILURE;
    }
}
