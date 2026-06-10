# fasttick

`fasttick` is a small C++17 low-latency market data pipeline. It simulates a
five-symbol feed, transports ticks through per-symbol lock-free SPSC ring
buffers, aggregates rolling market stats, and reports latency/throughput over a
warmup plus measurement benchmark run.

## Architecture

```text
                         +------------------------+
                         |   Tick Generator       |
                         |   1 producer thread    |
                         |   random-walk prices   |
                         +-----------+------------+
                                     |
                  +------------------+------------------+
                  |                  |                  |
                  v                  v                  v
          +-------------+    +-------------+    +-------------+
          | AAPL SPSC   |    | GOOG SPSC   |    | MSFT SPSC   |
          | ring buffer |    | ring buffer |    | ring buffer |
          +------+------+    +------+------+    +------+------+
                 |                  |                  |
                 +------------------+------------------+
                                    |
                  +-----------------+------------------+
                  |                                    |
                  v                                    v
          +-------------+                      +-------------+
          | TSLA SPSC   |                      | AMZN SPSC   |
          | ring buffer |                      | ring buffer |
          +------+------+                      +------+------+
                 |                                    |
                 +------------------+-----------------+
                                    |
                                    v
                         +------------------------+
                         | Consumer / Aggregator  |
                         | 1 consumer thread      |
                         | round-robin dequeue    |
                         | rolling 1000-tick VWAP |
                         +-----------+------------+
                                     |
                                     v
                         +------------------------+
                         | Stats Reporter         |
                         | 1 reporter thread      |
                         | table every second     |
                         +------------------------+
```

## Build

```bash
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build
```

The target uses C++17 and compiles with `-O2`.

## Run

```bash
./build/fasttick
```

Default settings:

- Feed rate: `100000` ticks/sec total
- Ring capacity: `65536` slots per symbol
- Warmup: `5` seconds
- Measurement: `10` seconds

Options:

```text
--rate N          Total feed rate in ticks/sec
--capacity N      Per-symbol ring capacity, power of two
--warmup N        Warmup seconds before benchmark
--measure N       Benchmark measurement seconds
--no-stats        Disable live per-second stats table
--help            Show usage
```

Example short run:

```bash
./build/fasttick --warmup 1 --measure 3 --rate 100000
```

## Sample Output

```text
fasttick starting: rate=100000 ticks/sec, capacity=65536 per symbol, warmup=5s, measure=10s
warming up for 5 seconds...

fasttick live stats
throughput: 99982 ticks/sec processed
symbol          last         bid         ask        high         low        VWAP        volume  buffer_fill%     dropped
----------------------------------------------------------------------------------------------------------------------------------
AAPL        190.4112    190.3929    190.4295    191.2246    188.9021    190.2764     100132142        0.0000           0
GOOG        178.6924    178.6718    178.7131    179.2402    177.2208    178.5849      99844091        0.0000           0
MSFT        426.1038    426.0572    426.1504    427.4483    423.8028    425.9921     100023772        0.0000           0
TSLA        175.8420    175.8231    175.8609    177.9204    174.6127    175.9907      99883821        0.0000           0
AMZN        185.3197    185.3020    185.3374    186.0182    184.3316    185.2669     100011425        0.0000           0
measuring for 10 seconds...

fasttick benchmark result
samples:       999940
mean latency:  742.31 ns
p99 latency:   2140 ns
max latency:   18752 ns
throughput:    99994.00 ticks/sec processed
```

Actual numbers depend on CPU, scheduler, WSL load, terminal output, and the
configured rate.

## Design Decisions

### Lock-free SPSC over mutex

The transport path has exactly one producer thread and one consumer thread per
symbol buffer. That lets `fasttick` use a single-producer/single-consumer ring
instead of a mutex-protected queue. The producer and consumer only coordinate
through atomic head/tail counters, avoiding kernel blocking, lock convoying,
and wakeup overhead on the hot path.

### Per-symbol buffers

Each symbol gets its own fixed-capacity ring buffer. This keeps queue ownership
simple, preserves the SPSC contract, and prevents a burst in one symbol from
directly occupying transport capacity for every other symbol. The aggregator
polls the five queues round-robin so quieter symbols still get regular service.

### Memory ordering

The queue uses monotonically increasing `head` and `tail` counters:

- Producer reads `head` relaxed because only the producer writes it.
- Producer reads `tail` with acquire to observe consumer progress before
  deciding whether the ring is full.
- Producer writes the tick payload, then publishes the new `head` with release.
- Consumer reads `tail` relaxed because only the consumer writes it.
- Consumer reads `head` with acquire so it sees the payload published before the
  producer's release-store.
- Consumer advances `tail` with release so the producer can safely reuse slots.

Counters for enqueued/dropped ticks are atomic and relaxed because they are
observability metrics; they do not guard payload visibility.

### Fixed capacity and power-of-two masking

The ring capacity must be a power of two, defaulting to `65536`. The queue maps
unbounded counters to slots using `index & (capacity - 1)`, which is cheaper
than modulo in the hot path.

### Rolling VWAP

The aggregator keeps a fixed 1000-entry rolling window per symbol. Each update
subtracts the overwritten tick's price-volume contribution and adds the new one,
so VWAP remains O(1) per tick.
