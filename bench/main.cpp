// Runs the gate phases. The exit code is the verdict.
//
// With no arguments, runs every phase in order. Pass one or more phase names
// (e.g. `tributary_bench bytes`) to run a subset -- useful when profiling one
// path without mixing another channel's code into the sample set.

#include "harness.hpp"
#include "phases.hpp"

#include <cstdio>
#include <string_view>
#include <thread>

// A sanitized or debug binary produces numbers that are wrong by an order of
// magnitude while looking entirely plausible. Benchmarking one by accident is an
// easy mistake and a very confusing one, so say so loudly rather than letting
// the reader find out later, or never.
#if defined(__has_feature)
#  if __has_feature(address_sanitizer) || __has_feature(thread_sanitizer)
#    define TRIBUTARY_BENCH_SANITIZED 1
#  endif
#endif
#if defined(__SANITIZE_ADDRESS__) || defined(__SANITIZE_THREAD__)
#  define TRIBUTARY_BENCH_SANITIZED 1
#endif

namespace {

struct phase_entry {
    std::string_view name;
    void (*run)();
};

constexpr phase_entry kPhases[] = {
    {"correctness", tributary::bench::bench_correctness},
    {"throughput", tributary::bench::bench_throughput},
    {"backpressure", tributary::bench::bench_backpressure},
    {"scan_ab", tributary::bench::bench_scan_ab},
    {"sharding", tributary::bench::bench_sharding},
    {"bytes", tributary::bench::bench_bytes},
};

void print_usage() {
    std::fprintf(stderr, "usage: tributary_bench [phase...]\nphases:");
    for (const auto& p : kPhases)
        std::fprintf(stderr, " %.*s", static_cast<int>(p.name.size()), p.name.data());
    std::fprintf(stderr, "\n");
}

}  // namespace

int main(int argc, char** argv) {
    for (int i = 1; i < argc; ++i) {
        const std::string_view arg(argv[i]);
        if (arg == "-h" || arg == "--help" || arg == "--list") {
            print_usage();
            return 0;
        }
        bool known = false;
        for (const auto& p : kPhases) {
            if (p.name == arg) {
                known = true;
                break;
            }
        }
        if (!known) {
            std::fprintf(stderr, "unknown phase: %.*s\n", static_cast<int>(arg.size()), arg.data());
            print_usage();
            return 2;
        }
    }

    std::printf("tributary bench\n");
    std::printf("hardware_concurrency: %u\n", std::thread::hardware_concurrency());

    bool suspect = false;
#ifndef NDEBUG
    std::printf("\n  *** WARNING: built without NDEBUG -- these are debug-build numbers ***\n");
    suspect = true;
#endif
#ifdef TRIBUTARY_BENCH_SANITIZED
    std::printf("\n  *** WARNING: sanitizer build -- throughput runs 10-40x low ***\n");
    suspect = true;
#endif
    if (suspect) {
        std::printf("  *** Reconfigure: -DCMAKE_BUILD_TYPE=Release, no TRIBUTARY_SANITIZER ***\n");
    }

    if (argc == 1) {
        // Correctness first: if ordering or accounting is broken, the phases
        // that follow are measuring the speed of something that does not work.
        for (const auto& p : kPhases) p.run();
    } else {
        for (int i = 1; i < argc; ++i) {
            const std::string_view arg(argv[i]);
            for (const auto& p : kPhases) {
                if (p.name == arg) p.run();
            }
        }
    }
    return tributary::bench::overall_verdict();
}
