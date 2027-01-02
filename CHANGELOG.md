# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

While on `0.x.y`, minor versions (`0.x.0`) may introduce breaking API or wire-format
changes; patch versions (`0.x.y`) are reserved for bug fixes and backwards-compatible
improvements.

## [Unreleased]

## [0.1.0] - 2027-01-02

Initial pre-1.0 release covering roadmap Phases A through D.

### Added
- **Fixed-size fan-in pipeline (`pipeline<T>` / `fixed_channel<T>`):**
  - Per-producer bounded SPSC rings with runtime power-of-two capacity, lazy allocation at
    `register_producer()`, and two acquire/release pairs with zero atomic RMW on the ring path.
  - Read-mostly active-producer bitmap (`detail::active_set`) with lazy clearing, a `seq_cst`
    Dekker wakeup handshake, and two-level hierarchy scaling beyond 64 producers per shard.
  - Consumer sharding (`options::consumers`) with disjoint contiguous slot ranges and per-shard
    bitmaps, park state, and sinks.
  - Externally driven consumer mode (`options::own_threads == false`) via `poll()` and `run()`.
  - Backpressure-aware sink contract (`sink_for`, optional `on_idle()` and `close()`, `null_sink`,
    and exception-boundary `unsafe_sink`).
  - Bounded two-mode shutdown (`stop_mode::drain` with deadline and `stop_mode::abort`) and
    four-state slot lifecycle (`free -> claiming -> active -> retiring -> free`).
  - Best-effort consumer thread naming/pinning (`detail/thread.hpp`) and ambient NUMA node
    binding (`detail/numa.hpp`, `VirtualAllocExNuma` / `mbind`) with first-touch fallback.
- **Variable-length zero-copy pipeline (`bytes_pipeline<>` / `bytes_channel`):**
  - Policy-based drain seam (`channel_for`, `staged_channel`, `claimable_channel`,
    `peekable_channel`, `drain_for`, `drains_into`, `staged_drain`, `zero_copy_drain`).
  - Pad-to-wrap 8-byte-aligned framing (`event.hpp`, `event_header`, `for_each_event`),
    zero-copy producer `try_claim()`/`commit()`, and exact-count (`write(2)`) mid-frame partial
    release with zero consumer staging buffer.
- **Packaging, versioning, and documentation:**
  - CMake install rules, `tributary::tributary` export set, `tributary-config.cmake`, and
    generated `<tributary/version.hpp>` (`TRIBUTARY_VERSION*` macros and `tributary::version_*`
    constants).
  - Standalone [example/](example/main.cpp) built against the installed package via
    `find_package(tributary CONFIG REQUIRED)`.
  - [docs/DESIGN.md](docs/DESIGN.md) documenting memory-ordering proofs, cache-line layout
    decisions, the `Drain` seam, and when a mutex is the better choice.
  - 9 unit/stress test suites and 6-phase benchmark harness (`bench/`), including `bench/bytes.cpp`
    and CLI phase selection.
  - Multi-platform CI covering Linux x86-64 (`gcc-14`, `clang`, Release / ASan+UBSan / TSan /
    `TRIBUTARY_CACHE_LINE=128`), Linux ARM64 (Release / TSan), Windows x64 (MSVC / `clang-cl` /
    `clang++` ASan), macOS ARM64 (Release / TSan), installed-example smoke test, `clang-format`,
    and `clang-tidy`.

### Fixed
- Keep `retire_pending` armed (and clear with `exchange(false, acq_rel)`) whenever
  `reclaim_retired()` skips a retiring slot whose ring still holds buffered events, preventing
  emptied retired slots from stalling registration under busy churn.

[Unreleased]: https://github.com/shaia/tributary/compare/v0.1.0...HEAD
[0.1.0]: https://github.com/shaia/tributary/releases/tag/v0.1.0
