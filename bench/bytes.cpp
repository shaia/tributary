// Phase 6 -- variable-length events (bytes_pipeline).
//
// Phase C exists for a different regime than fixed_channel: 64-to-1024-byte
// payloads (a log line, a telemetry frame, a packet), where copying every event
// out into a staging buffer is no longer 1-2 ns and avoiding the copy matters
// more than gathering multiple rings into one sink call.
//
// Producers write straight into ring memory with try_claim/commit; the consumer
// hands the sink spans of ring memory directly through zero_copy_drain. Neither
// side stages a copy.
//
// Two parts:
//
//   1. Ordering and framing check under mixed variable-length load (64..512 B,
//      including non-8-aligned lengths so slack zeroing and pad-to-wrap both
//      run): every accepted event decodes via for_each_event with zero torn or
//      malformed frames and strict per-producer order.
//   2. Throughput sweep across payload sizes (64, 256, 512, 1024 B, plus mixed
//      64..512 B) against a wire-stream sink that touches sampled bytes of each
//      offered span without copying -- the shape of a socket or file sink, and
//      a representative workload for the Phase C gate's profile.

#include "harness.hpp"
#include "phases.hpp"

#include <tributary/event.hpp>
#include <tributary/pipeline.hpp>

#include <algorithm>
#include <cstdio>
#include <cstring>
#include <span>
#include <string>
#include <thread>
#include <vector>

namespace tributary::bench {
namespace {

constexpr std::uint32_t kCheckProducers = 8;
constexpr std::uint32_t kCheckPerProducer = 50'000;

constexpr std::uint32_t kProducers = 4;
constexpr int kReps = 3;
constexpr std::int64_t kRunNs = 300'000'000;  // 0.3 s of saturating load per run
constexpr std::uint64_t kClockEvery = 256;
constexpr std::size_t kRingBytes = 1U << 20;         // 1 MiB per producer
constexpr std::size_t kDrainBatchBytes = 64U << 10;  // 64 KiB cap per sink call

struct payload_spec {
    const char* label;
    std::size_t min_bytes;
    std::size_t max_bytes;
};

constexpr payload_spec kSpecs[] = {
    {"64 B", 64, 64},       {"256 B", 256, 256},        {"512 B", 512, 512},
    {"1024 B", 1024, 1024}, {"mixed 64..512", 64, 512},
};

struct xorshift64 {
    std::uint64_t s;
    std::uint64_t next() noexcept {
        s ^= s << 13;
        s ^= s >> 7;
        s ^= s << 17;
        return s;
    }
    std::size_t in(std::size_t lo, std::size_t hi) noexcept {
        return lo == hi ? lo : lo + static_cast<std::size_t>(next() % (hi - lo + 1));
    }
};

// Write an 8-byte (producer_id, seq) header plus a deterministic body directly
// into claimed ring memory. Touches every cache line of the payload so the
// write traffic is real rather than an untouched reservation.
void fill_payload(std::span<std::byte> dst, std::uint32_t pid, std::uint32_t seq) noexcept {
    std::memcpy(dst.data(), &pid, sizeof pid);
    std::memcpy(dst.data() + sizeof pid, &seq, sizeof seq);
    const auto tag = static_cast<std::byte>((pid * 31U + seq) & 0xffU);
    if (dst.size() > 8) {
        // Touch one byte per cache line plus the final byte so the producer
        // really faults/dirties the span without turning this into a memset
        // benchmark at 1024 B.
        for (std::size_t i = 8; i < dst.size(); i += 64) dst[i] = tag;
        dst.back() = tag;
    }
}

// --- Part 1: decoding sink (correctness & framing) --------------------------

class decoding_byte_sink {
public:
    explicit decoding_byte_sink(std::uint32_t max_producers)
        : last_(max_producers, 0), seen_(max_producers, 0) {}

    std::size_t write(std::span<const std::byte> frames) noexcept {
        const std::size_t consumed = for_each_event(frames, [this](std::span<const std::byte> p) {
            if (p.size() < 8) {
                ++malformed_;
                return;
            }
            std::uint32_t pid = 0;
            std::uint32_t seq = 0;
            std::memcpy(&pid, p.data(), sizeof pid);
            std::memcpy(&seq, p.data() + sizeof pid, sizeof seq);
            const auto tag = static_cast<std::byte>((pid * 31U + seq) & 0xffU);
            if (p.size() > 8 && (p[8] != tag || p.back() != tag)) {
                ++malformed_;
                return;
            }
            if (pid < last_.size()) {
                if (seen_[pid] != 0 && seq <= last_[pid]) ++out_of_order_;
                seen_[pid] = 1;
                last_[pid] = seq;
            } else {
                ++malformed_;
            }
            ++events_;
        });
        if (consumed != frames.size()) ++torn_;
        bytes_ += frames.size();
        ++batches_;
        return frames.size();
    }

    [[nodiscard]] std::uint64_t events() const noexcept { return events_; }
    [[nodiscard]] std::uint64_t bytes() const noexcept { return bytes_; }
    [[nodiscard]] std::uint64_t batches() const noexcept { return batches_; }
    [[nodiscard]] std::uint64_t malformed() const noexcept { return malformed_; }
    [[nodiscard]] std::uint64_t out_of_order() const noexcept { return out_of_order_; }
    [[nodiscard]] std::uint64_t torn() const noexcept { return torn_; }

private:
    std::vector<std::uint32_t> last_;
    std::vector<std::uint8_t> seen_;
    std::uint64_t events_ = 0;
    std::uint64_t bytes_ = 0;
    std::uint64_t batches_ = 0;
    std::uint64_t malformed_ = 0;
    std::uint64_t out_of_order_ = 0;
    std::uint64_t torn_ = 0;
};

void run_correctness_check() {
    options opt;
    opt.max_producers = kCheckProducers;
    opt.ring_capacity = kRingBytes;
    opt.drain_batch = kDrainBatchBytes;
    opt.scan = scan_policy::bitmap;
    opt.full = full_policy::drop_newest;

    bytes_pipeline<> pipe(opt);
    decoding_byte_sink sink(kCheckProducers);
    pipe.start(sink);

    start_gate gate(kCheckProducers);
    std::vector<std::thread> ts;
    ts.reserve(kCheckProducers);
    for (std::uint32_t p = 0; p < kCheckProducers; ++p) {
        ts.emplace_back([&pipe, &gate, p] {
            auto h = pipe.register_producer();
            gate.arrive_and_wait();
            if (!h) return;
            xorshift64 rng{0x9e3779b97f4a7c15ULL ^ (p + 1ULL)};
            for (std::uint32_t s = 1; s <= kCheckPerProducer; ++s) {
                const std::size_t n = rng.in(64, 512);
                auto c = h.try_claim(n);
                if (!c.valid()) continue;
                fill_payload(c.bytes(), h.id(), s);
                (void)h.commit(c, n);
            }
        });
    }
    for (auto& t : ts) t.join();
    pipe.stop(stop_mode::drain);

    const auto st = pipe.snapshot();
    const std::uint64_t offered = std::uint64_t{kCheckProducers} * kCheckPerProducer;
    check(pipe.drain_completed(), "bytes drain finished within deadline");
    check(st.pushed + st.dropped == offered, "bytes pushed + dropped == offered");
    check(sink.events() == st.pushed, "every accepted variable-length event decoded at sink");
    check(st.consumed == sink.bytes(), "consumed bytes == wire bytes delivered to sink");
    check(sink.malformed() == 0, "zero malformed payloads across variable sizes and wraps");
    check(sink.out_of_order() == 0, "per-producer sequence ordering held");
    check(sink.torn() == 0, "every accept-all batch ended cleanly on a frame boundary");
}

// --- Part 2: throughput sweep (wire-stream sink) ----------------------------

// Samples the offered ring span without copying or decoding every byte, just as
// Phase 2's drain_sink does: prevents the compiler from eliding the span while
// keeping the queue and zero_copy_drain — not a full-buffer hash — on the hot
// path of the profile.
struct wire_sink {
    std::size_t write(std::span<const std::byte> frames) noexcept {
        if (!frames.empty()) {
            const std::size_t stride = frames.size() < 32 ? 1 : frames.size() / 32;
            std::uint64_t h = checksum;
            for (std::size_t i = 0; i < frames.size(); i += stride)
                h = (h ^ static_cast<std::uint8_t>(frames[i])) * 0x100000001b3ULL;
            checksum = h;
        }
        bytes += frames.size();
        ++batches;
        return frames.size();
    }
    std::uint64_t checksum = 0xcbf29ce484222325ULL;
    std::uint64_t bytes = 0;
    std::uint64_t batches = 0;
};

struct bytes_run_result {
    double offered_mps = 0.0;
    double accepted_pct = 0.0;
    double sustained_mps = 0.0;
    double sustained_gib_s = 0.0;
    double avg_batch_kib = 0.0;
};

bytes_run_result one_throughput_run(const payload_spec& spec) {
    options opt;
    opt.max_producers = kProducers;
    opt.ring_capacity = kRingBytes;
    opt.drain_batch = kDrainBatchBytes;
    opt.scan = scan_policy::bitmap;
    opt.full = full_policy::drop_newest;

    bytes_pipeline<> pipe(opt);
    wire_sink sink;
    pipe.start(sink);

    std::vector<std::uint64_t> attempts(kProducers, 0);
    std::vector<std::int64_t> elapsed(kProducers, 0);
    start_gate gate(kProducers);
    std::vector<std::thread> ts;
    ts.reserve(kProducers);
    for (std::uint32_t p = 0; p < kProducers; ++p) {
        ts.emplace_back([&pipe, &gate, &attempts, &elapsed, p, spec] {
            auto h = pipe.register_producer();
            gate.arrive_and_wait();
            if (!h) return;
            xorshift64 rng{0xd1b54a32d192ed03ULL ^ (p + 1ULL)};
            std::uint64_t n = 0;
            const std::int64_t t0 = now_ns();
            std::int64_t dt = 0;
            do {
                for (std::uint64_t k = 0; k < kClockEvery; ++k) {
                    const std::size_t len = rng.in(spec.min_bytes, spec.max_bytes);
                    ++n;
                    auto c = h.try_claim(len);
                    if (!c.valid()) continue;
                    fill_payload(c.bytes(), h.id(), static_cast<std::uint32_t>(n));
                    (void)h.commit(c, len);
                }
                dt = now_ns() - t0;
            } while (dt < kRunNs);
            attempts[p] = n;
            elapsed[p] = dt;
        });
    }
    for (auto& t : ts) t.join();
    pipe.stop(stop_mode::drain);

    const auto st = pipe.snapshot();
    std::uint64_t total = 0;
    std::int64_t wall = 0;
    for (std::uint32_t p = 0; p < kProducers; ++p) {
        total += attempts[p];
        wall = std::max(wall, elapsed[p]);
    }
    const double secs = static_cast<double>(wall) / 1e9;
    constexpr double kGiB = 1024.0 * 1024.0 * 1024.0;

    const std::string at = std::string(" at ") + spec.label;
    check(st.pushed + st.dropped == total, "pushed + dropped == offered" + at);
    check(st.consumed == sink.bytes, "consumed bytes == sink wire bytes" + at);
    check(sink.batches > 0, "sink received batches" + at);

    bytes_run_result r;
    r.offered_mps = static_cast<double>(total) / secs / 1e6;
    r.accepted_pct =
        total > 0 ? static_cast<double>(st.pushed) / static_cast<double>(total) * 100.0 : 0.0;
    r.sustained_mps = static_cast<double>(st.pushed) / secs / 1e6;
    r.sustained_gib_s = static_cast<double>(sink.bytes) / secs / kGiB;
    r.avg_batch_kib = sink.batches > 0 ? static_cast<double>(sink.bytes) /
                                             static_cast<double>(sink.batches) / 1024.0
                                       : 0.0;
    return r;
}

bytes_run_result median_throughput_run(const payload_spec& spec) {
    (void)one_throughput_run(spec);  // warm-up: first touch, page faults, thread start

    std::vector<double> off, acc, sus, gib, batch;
    off.reserve(kReps);
    acc.reserve(kReps);
    sus.reserve(kReps);
    gib.reserve(kReps);
    batch.reserve(kReps);

    for (int i = 0; i < kReps; ++i) {
        const bytes_run_result r = one_throughput_run(spec);
        off.push_back(r.offered_mps);
        acc.push_back(r.accepted_pct);
        sus.push_back(r.sustained_mps);
        gib.push_back(r.sustained_gib_s);
        batch.push_back(r.avg_batch_kib);
    }

    bytes_run_result m;
    m.offered_mps = median_of(off);
    m.accepted_pct = median_of(acc);
    m.sustained_mps = median_of(sus);
    m.sustained_gib_s = median_of(gib);
    m.avg_batch_kib = median_of(batch);
    return m;
}

}  // namespace

void bench_bytes() {
    constexpr std::size_t kLevels = std::size(kSpecs);

    std::printf("\n=== phase 6: variable-length events (bytes_pipeline) ===\n");
    std::printf(
        "correctness: %u producers x %u mixed 64..512 B events (try_claim/commit + "
        "for_each_event)\n",
        static_cast<unsigned>(kCheckProducers), static_cast<unsigned>(kCheckPerProducer));
    run_correctness_check();

    std::printf(
        "\nthroughput: %u saturating producers, %zu KiB ring/producer, %zu KiB drain cap, "
        "%.1f s, warm-up discarded, median of %d\n\n",
        static_cast<unsigned>(kProducers), kRingBytes / 1024, kDrainBatchBytes / 1024,
        static_cast<double>(kRunNs) / 1e9, kReps);

    bytes_run_result rows[kLevels];
    for (std::size_t i = 0; i < kLevels; ++i) rows[i] = median_throughput_run(kSpecs[i]);

    std::printf(
        "payload       | offered M/s  accepted | sustained M/s  wire GiB/s | avg batch KiB\n");
    std::printf(
        "--------------+-----------------------+---------------------------+--------------\n");
    for (std::size_t i = 0; i < kLevels; ++i) {
        std::printf("%-13s | %11.2f  %7.1f%% | %13.2f  %10.2f | %13.1f\n", kSpecs[i].label,
                    rows[i].offered_mps, rows[i].accepted_pct, rows[i].sustained_mps,
                    rows[i].sustained_gib_s, rows[i].avg_batch_kib);
    }
    std::printf("\n");

    note("wire GiB/s counts every byte handed to the sink (8-byte headers, slack, and wrap");
    note("padding included) -- the exact bytes a socket or file sink writes verbatim.");
    note("producers write directly into ring memory via try_claim/commit; the consumer hands");
    note("ring spans directly to wire_sink via zero_copy_drain with no staging buffer.");

    phase_verdict("phase 6: bytes");
}

}  // namespace tributary::bench
