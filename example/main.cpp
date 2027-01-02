// Smoke-test example built against the installed tributary package.
//
// Exercises both the fixed-size pipeline and the variable-length zero-copy
// bytes_pipeline, plus the generated version header. Exits 0 only if every
// event arrives intact with exact accounting.

#include <tributary/event.hpp>
#include <tributary/pipeline.hpp>
#include <tributary/version.hpp>

#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <span>
#include <string>
#include <thread>
#include <vector>

namespace {

struct fixed_event {
    std::uint32_t producer_id;
    std::uint32_t seq;
};

struct alignas(tributary::default_traits::cache_line) counting_sink {
    std::size_t write(std::span<const fixed_event> batch) noexcept {
        events += batch.size();
        return batch.size();
    }
    std::uint64_t events = 0;
};

struct alignas(tributary::default_traits::cache_line) log_sink {
    std::size_t write(std::span<const std::byte> frames) noexcept {
        const std::size_t used =
            tributary::for_each_event(frames, [this](std::span<const std::byte> payload) {
                ++events;
                payload_bytes += payload.size();
            });
        if (used != frames.size()) ++torn;
        wire_bytes += frames.size();
        return frames.size();
    }
    std::uint64_t events = 0;
    std::uint64_t payload_bytes = 0;
    std::uint64_t wire_bytes = 0;
    std::uint64_t torn = 0;
};

bool run_fixed_example() {
    constexpr std::uint32_t kProducers = 4;
    constexpr std::uint32_t kPerProducer = 25'000;

    tributary::options opt;
    opt.max_producers = kProducers;
    opt.ring_capacity = 4096;

    tributary::pipeline<fixed_event> pipe(opt);
    counting_sink sink;
    pipe.start(sink);

    std::vector<std::thread> threads;
    threads.reserve(kProducers);
    for (std::uint32_t p = 0; p < kProducers; ++p) {
        threads.emplace_back([&pipe] {
            auto h = pipe.register_producer();
            if (!h) return;
            for (std::uint32_t s = 1; s <= kPerProducer; ++s) {
                (void)h.push(fixed_event{h.id(), s});
            }
        });
    }
    for (auto& t : threads) t.join();
    pipe.stop(tributary::stop_mode::drain);

    const auto st = pipe.snapshot();
    const std::uint64_t offered = std::uint64_t{kProducers} * kPerProducer;
    return pipe.drain_completed() && st.pushed + st.dropped == offered && sink.events == st.pushed;
}

bool run_bytes_example() {
    constexpr std::uint32_t kProducers = 4;
    constexpr std::uint32_t kPerProducer = 5'000;

    tributary::options opt;
    opt.max_producers = kProducers;
    opt.ring_capacity = 1U << 18;
    opt.drain_batch = 16U << 10;

    tributary::bytes_pipeline<> pipe(opt);
    log_sink sink;
    pipe.start(sink);

    std::vector<std::thread> threads;
    threads.reserve(kProducers);
    for (std::uint32_t p = 0; p < kProducers; ++p) {
        threads.emplace_back([&pipe] {
            auto h = pipe.register_producer();
            if (!h) return;
            for (std::uint32_t s = 1; s <= kPerProducer; ++s) {
                const std::string line =
                    "producer=" + std::to_string(h.id()) + " seq=" + std::to_string(s);
                if (auto c = h.try_claim(line.size()); c.valid()) {
                    std::memcpy(c.bytes().data(), line.data(), line.size());
                    (void)h.commit(c, line.size());
                }
            }
        });
    }
    for (auto& t : threads) t.join();
    pipe.stop(tributary::stop_mode::drain);

    const auto st = pipe.snapshot();
    const std::uint64_t offered = std::uint64_t{kProducers} * kPerProducer;
    return pipe.drain_completed() && st.pushed + st.dropped == offered &&
           sink.events == st.pushed && sink.torn == 0 && st.consumed == sink.wire_bytes;
}

}  // namespace

int main() {
    static_assert(TRIBUTARY_VERSION == tributary::version_number);
    std::printf("tributary %.*s example\n", static_cast<int>(tributary::version_string.size()),
                tributary::version_string.data());
    if (!run_fixed_example()) {
        std::fprintf(stderr, "fixed_example failed\n");
        return 1;
    }
    if (!run_bytes_example()) {
        std::fprintf(stderr, "bytes_example failed\n");
        return 1;
    }
    std::printf("ok\n");
    return 0;
}
