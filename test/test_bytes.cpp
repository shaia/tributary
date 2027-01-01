// The variable-length event model: bytes_channel on its own, then through a
// real pipeline with zero_copy_drain.
//
// Most of what can go wrong here goes wrong silently -- a padding frame
// miscounted, a release that lands one byte short, a capped peek that ends
// mid-frame -- and shows up only as a decoder reading garbage later. So almost
// every test here ends the same way: take the exact byte stream the consumer
// was handed, decode it from position 0, and compare it event for event with
// what was pushed. A stream that decodes cleanly to exactly the input is the
// one property that covers all of those at once.

#include "harness.hpp"

#include <tributary/pipeline.hpp>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <limits>
#include <span>
#include <string>
#include <thread>
#include <vector>

using namespace tributary;
using namespace tributary::test;

namespace {

using channel = bytes_channel<>;
using bytes = std::vector<std::byte>;

// --- the contract, at compile time ------------------------------------------

static_assert(channel_for<channel>, "the pipeline's own requirement");
static_assert(claimable_channel<channel>, "writable in place: try_claim/commit");
static_assert(peekable_channel<channel>, "readable in place: peek/release");
static_assert(!staged_channel<channel>,
              "and NOT drainable by copying out -- there is no fixed element to copy");
static_assert(drain_for<zero_copy_drain<channel>>, "the strategy meets the pipeline's requirement");
static_assert(std::is_same_v<bytes_pipeline<>::drain_type, zero_copy_drain<channel>>,
              "and is the one bytes_pipeline actually uses");

// --- helpers -----------------------------------------------------------------

// Deterministic, so a failure reproduces.
struct rng {
    std::uint64_t s;
    std::uint64_t next() noexcept {
        s ^= s << 13;
        s ^= s >> 7;
        s ^= s << 17;
        return s;
    }
    std::size_t in(std::size_t lo, std::size_t hi) noexcept {  // inclusive
        return lo + static_cast<std::size_t>(next() % (hi - lo + 1));
    }
};

// A payload whose every byte depends on who sent it, which event it is and
// where in the event it sits, so a shifted, truncated or swapped payload
// cannot compare equal. At 8 bytes and up the first 8 are (pid, seq), which is
// what lets a sink seeing several producers check per-producer order.
bytes payload(std::uint32_t pid, std::uint32_t seq, std::size_t len) {
    bytes v(len);
    for (std::size_t k = 0; k < len; ++k)
        v[k] = static_cast<std::byte>((pid * 131U + seq * 31U + k * 7U) & 0xFFU);
    if (len >= 8) {
        std::memcpy(v.data(), &pid, 4);
        std::memcpy(v.data() + 4, &seq, 4);
    }
    return v;
}

void append(bytes& to, std::span<const std::byte> b) {
    to.insert(to.end(), b.begin(), b.end());
}

std::vector<bytes> decode(std::span<const std::byte> stream, std::size_t* used = nullptr) {
    std::vector<bytes> out;
    const std::size_t n = for_each_event(
        stream, [&](std::span<const std::byte> p) { out.emplace_back(p.begin(), p.end()); });
    if (used != nullptr) *used = n;
    return out;
}

// Every frame start in a stream, plus its end -- walked by hand rather than
// with for_each_event, so a bug in that function cannot hide one in the ring.
std::vector<std::size_t> boundaries(std::span<const std::byte> stream) {
    std::vector<std::size_t> at{0};
    std::size_t p = 0;
    while (stream.size() - p >= frame_header_size) {
        const auto len = read_header(stream.data() + p).frame_length;
        if (len < frame_header_size || len % frame_alignment != 0 || len > stream.size() - p) break;
        p += len;
        at.push_back(p);
    }
    return at;
}

bool is_boundary(const std::vector<std::size_t>& b, std::size_t pos) {
    return std::binary_search(b.begin(), b.end(), pos);
}

// Pushes one event by claim/commit, the zero-copy path.
bool claim_push(channel& ch, std::span<const std::byte> p) {
    auto c = ch.try_claim(p.size());
    if (!c.valid()) return false;
    if (!p.empty()) std::memcpy(c.bytes().data(), p.data(), p.size());
    ch.commit(c, p.size());
    return true;
}

// Drains everything currently published, accepting all of it.
void drain_all(channel& ch, bytes& rx) {
    for (;;) {
        const auto b = ch.peek(std::numeric_limits<std::size_t>::max());
        if (b.empty()) return;
        append(rx, b);
        ch.release(b.size());
    }
}

// --- the channel on its own --------------------------------------------------

void test_round_trip() {
    std::printf("exact payload round trip\n");
    channel ch(16384);  // ~6 KiB of frames, so no wrap: this is the plain path
    std::vector<bytes> sent;
    bytes rx;

    // Every length from 0 to 100 exercises every slack value many times, and
    // alternating push and claim covers both producer paths.
    for (std::uint32_t i = 0; i <= 100; ++i) {
        sent.push_back(payload(1, i, i));
        const bool ok = (i % 2 == 0) ? ch.try_push(sent.back()) : claim_push(ch, sent.back());
        if (!ok) {
            check(false, "push " + std::to_string(i) + " fit in an empty 16 KiB ring");
            return;
        }
    }
    check_eq(ch.pushed(), 101U, "every event counted once");

    drain_all(ch, rx);
    std::size_t used = 0;
    const auto got = decode(rx, &used);
    check_eq(used, rx.size(), "the stream is whole frames end to end");
    check(got == sent, "decoded payloads are exactly what was pushed, in order");
    check(ch.empty_now(), "the ring is empty once everything is released");
    check_eq(ch.size_now(), 0U, "and size_now agrees");

    std::size_t expect_bytes = 0;
    for (const auto& p : sent) expect_bytes += frame_length_for(p.size());
    check_eq(rx.size(), expect_bytes, "each event cost exactly frame_length_for(payload)");
}

void test_wrap_with_padding() {
    std::printf("\nwrap with padding\n");
    channel ch(64);  // frames up to 32 bytes

    // Two frames filling [0, 48), then consume them: head = tail = 48.
    bytes rx;
    check(ch.try_push(payload(1, 0, 24)), "a 32-byte frame at 0");
    check(ch.try_push(payload(1, 1, 8)), "a 16-byte frame at 32");
    const std::byte* ring_start = ch.peek(1024).data();
    drain_all(ch, rx);

    // A 24-byte frame does not fit in the 16 bytes before the wrap, so the
    // producer must pad [48, 64) and write the event at offset 0.
    const auto big = payload(1, 2, 16);
    auto c = ch.try_claim(big.size());
    check(c.valid(), "a frame that needs a wrap is claimable when the ring has room");
    check(c.bytes().data() == ring_start + frame_header_size,
          "the claim was placed at offset 0, after the wrap, not straddling it");
    std::memcpy(c.bytes().data(), big.data(), big.size());
    ch.commit(c, big.size());
    check_eq(ch.size_now(), 16U + 24U, "size counts the padding frame as well as the event");

    const auto pad = ch.peek(1024);
    check_eq(pad.size(), 16U, "the first peek stops at the wrap point: just the padding frame");
    const auto h = read_header(pad.data());
    check_eq(h.type, static_cast<std::uint16_t>(frame_type::padding), "and it is a padding frame");
    check_eq(h.frame_length, 16U, "filling exactly the tail of the lap");
    std::size_t used = 0;
    check(decode(pad, &used).empty() && used == 16, "for_each_event skips it, and consumes it");
    append(rx, pad);
    ch.release(pad.size());

    const auto data = ch.peek(1024);
    check(data.data() == ring_start, "the next peek starts at offset 0");
    append(rx, data);
    ch.release(data.size());
    const auto got = decode(rx);
    check(got.size() == 3 && got[2] == big,
          "the wrapped event arrives intact, after the other two");
}

void test_zero_length_and_maximum_size() {
    std::printf("\nzero-length and maximum-size events\n");
    {
        channel ch(64);
        auto c = ch.try_claim(0);
        check(c.valid(), "a zero-length claim is valid");
        check(c.bytes().empty(), "and has no bytes to write");
        ch.commit(c, 0);
        bytes rx;
        drain_all(ch, rx);
        check_eq(rx.size(), frame_header_size, "a zero-length event costs one header");
        const auto got = decode(rx);
        check(got.size() == 1 && got[0].empty(), "and decodes as one empty event");
    }

    constexpr std::size_t cap = 256;
    channel probe(cap);
    check_eq(probe.max_payload(), cap / 2 - frame_header_size,
             "the largest payload is half the ring less a header");
    check(!probe.try_claim(probe.max_payload() + 1).valid(), "one byte more is refused outright");

    // The guarantee note 3 in bytes_channel.hpp makes: a maximum-size event
    // fits an empty ring whatever offset its head was left at. Walk every
    // frame-aligned offset.
    bool all_fit = true;
    bool all_intact = true;
    for (std::size_t off = 0; off < cap; off += frame_alignment) {
        channel ch(cap);
        bytes skip;
        for (std::size_t k = 0; k < off / frame_alignment; ++k) (void)ch.try_push({});
        drain_all(ch, skip);

        const auto p = payload(2, static_cast<std::uint32_t>(off), ch.max_payload());
        if (!claim_push(ch, p)) {
            all_fit = false;
            continue;
        }
        bytes rx;
        drain_all(ch, rx);
        const auto got = decode(rx);
        if (got.size() != 1 || got[0] != p) all_intact = false;
    }
    check(all_fit, "a maximum-size event fits an empty ring at every head offset");
    check(all_intact, "and arrives intact at every one, padded or not");
}

void test_commit_less_than_claimed() {
    std::printf("\ncommit less than claimed\n");
    channel ch(64);
    bytes rx;

    // Dirty a whole lap with 0xFF so the slack test below is not passing on
    // freshly zeroed storage.
    const bytes ff(24, std::byte{0xFF});
    check(ch.try_push(ff) && ch.try_push(ff), "dirtied the ring");
    drain_all(ch, rx);
    rx.clear();

    auto c = ch.try_claim(20);
    check(c.valid(), "claimed 20");
    std::memcpy(c.bytes().data(), "hello", 5);
    ch.commit(c, 5);
    check(!c.valid(), "a committed claim is spent");

    const auto b = ch.peek(1024);
    check_eq(b.size(), frame_length_for(5),
             "the frame is sized by what was used, not what was claimed");
    const auto h = read_header(b.data());
    check_eq(h.slack, 3U, "with slack 3");
    bool zeroed = true;
    for (std::size_t k = frame_header_size + 5; k < b.size(); ++k)
        zeroed = zeroed && b[k] == std::byte{0};
    check(zeroed, "and the slack is zeroed rather than leaking the previous lap");
    append(rx, b);
    ch.release(b.size());
    const auto got = decode(rx);
    check(got.size() == 1 && got[0].size() == 5 && std::memcmp(got[0].data(), "hello", 5) == 0,
          "the event decodes to the 5 bytes committed");
}

void test_abandoned_claim() {
    std::printf("\nabandoned claim\n");
    channel ch(64);
    bytes rx;
    check(ch.try_push(payload(3, 0, 24)) && ch.try_push(payload(3, 1, 8)), "head and tail at 48");
    drain_all(ch, rx);
    rx.clear();

    // Would need a padding frame. Abandon it.
    {
        auto c = ch.try_claim(16);
        check(c.valid(), "a claim that needs padding");
    }
    check_eq(ch.size_now(), 0U, "an abandoned claim publishes nothing");

    // A frame that fits before the wrap must now go at 48, with no padding
    // frame left behind by the abandoned claim.
    const auto small = payload(3, 2, 4);
    check(claim_push(ch, small), "a smaller claim after it");
    const auto b = ch.peek(1024);
    check_eq(b.size(), frame_length_for(4), "only the one frame is published");
    check_eq(read_header(b.data()).type, static_cast<std::uint16_t>(frame_type::data),
             "and it is the data frame, not a stray padding frame");
    append(rx, b);
    ch.release(b.size());
    const auto got = decode(rx);
    check(got.size() == 1 && got[0] == small, "it decodes intact");
}

void test_full_and_recover() {
    std::printf("\nfull ring, then recovery\n");
    channel ch(256);
    std::uint32_t n = 0;
    while (ch.try_push(payload(4, n, 8))) ++n;
    check_eq(n, 256U / 16U, "exactly capacity / frame events fit");
    check_eq(ch.size_now(), 256U, "and they fill it to the byte");
    check_eq(ch.high_water(), 256U, "high water reached the capacity");
    check(!ch.try_claim(0).valid(), "even a zero-length event is refused when full");

    const auto b = ch.peek(16);
    check_eq(b.size(), 16U, "a capped peek returns one frame");
    ch.release(10);  // mid-frame
    check(!ch.try_claim(8).valid(), "10 freed bytes do not hold a 16-byte frame");
    check(ch.try_claim(0).valid(),
          "but do hold an 8-byte one: free space is byte-exact, not rounded to frames");
    const auto rest = ch.peek(16);
    check_eq(rest.size(), 6U, "after a mid-frame release, the next peek is the frame's remainder");
    ch.release(rest.size());
    check(ch.try_push(payload(4, n, 0)), "16 free bytes take a new frame");
}

// The consumer side under every combination of cap and short accept, against
// an interleaved producer. This is where peek's cap walk and release's
// c_next_frame_ bookkeeping are exercised together.
void test_capped_peek_and_mid_frame_release() {
    std::printf("\ncapped peek and mid-frame release\n");
    constexpr std::uint32_t kEvents = 20'000;
    channel ch(1024);
    rng r{0x9E3779B97F4A7C15ULL};

    std::vector<bytes> sent;
    bytes rx;
    struct obs {
        std::size_t start, end, cap;
    };
    std::vector<obs> peeks;
    std::uint32_t seq = 0;

    // Bounded, roughly 50x what a correct run needs: a consumer that stops
    // making progress must fail this test, not hang it.
    std::uint32_t rounds = 0;
    constexpr std::uint32_t kMaxRounds = 2'000'000;
    while ((seq < kEvents || !ch.empty_now()) && ++rounds < kMaxRounds) {
        // Produce a few, as many as fit.
        for (int k = 0; k < 4 && seq < kEvents; ++k) {
            const auto p = payload(5, seq, r.in(0, 120));
            if (!claim_push(ch, p)) break;
            sent.push_back(p);
            ++seq;
        }
        // Consume with a random cap, accepting a random prefix -- often mid-frame.
        const std::size_t cap = r.in(1, 300);
        const auto b = ch.peek(cap);
        if (b.empty()) continue;
        peeks.push_back({rx.size(), rx.size() + b.size(), cap});
        const std::size_t take = (r.next() % 4 == 0) ? b.size() : r.in(0, b.size());
        append(rx, b.first(take));
        ch.release(take);
    }

    check(rounds < kMaxRounds, "the consumer kept making progress");
    std::size_t used = 0;
    const auto got = decode(rx, &used);
    check_eq(used, rx.size(), "the concatenated stream is whole frames");
    check_eq(got.size(), sent.size(), "every event arrived");
    check(got == sent, "the stream decodes to exactly what was pushed, through every short accept");

    const auto bounds = boundaries(rx);
    bool ends_on_boundary = true;
    bool within_cap = true;
    for (const auto& p : peeks) {
        if (!is_boundary(bounds, p.end)) ends_on_boundary = false;
        // Over the cap only when the span is the single frame (or remainder of
        // one) that the start sits in -- the progress guarantee.
        const auto next = std::upper_bound(bounds.begin(), bounds.end(), p.start);
        if (p.end - p.start > p.cap && (next == bounds.end() || *next != p.end)) within_cap = false;
    }
    check(ends_on_boundary, "every peek, capped or not, ended on a frame boundary (" +
                                std::to_string(peeks.size()) + " peeks)");
    check(within_cap, "and exceeded its cap only to cover the one frame it started in");
}

// SPSC across two real threads, with wraps on most laps. This is the test the
// TSan legs exist for.
void test_two_thread_stress() {
    std::printf("\ntwo-thread stress\n");
    constexpr std::uint32_t kEvents = 100'000;
    channel ch(4096);
    std::atomic<bool> done{false};

    std::thread producer([&] {
        rng r{7};
        for (std::uint32_t i = 0; i < kEvents; ++i) {
            const auto p = payload(6, i, r.in(0, 200));
            while (!claim_push(ch, p)) std::this_thread::yield();
        }
        done.store(true, std::memory_order_release);
    });

    bytes rx;
    rng r{11};
    for (;;) {
        const auto b = ch.peek(r.in(1, 2048));
        if (b.empty()) {
            if (done.load(std::memory_order_acquire) && ch.empty_now()) break;
            std::this_thread::yield();
            continue;
        }
        const std::size_t take = (r.next() % 3 == 0) ? r.in(0, b.size()) : b.size();
        append(rx, b.first(take));
        ch.release(take);
    }
    producer.join();

    std::vector<bytes> sent;
    rng r2{7};
    for (std::uint32_t i = 0; i < kEvents; ++i) sent.push_back(payload(6, i, r2.in(0, 200)));
    std::size_t used = 0;
    const auto got = decode(rx, &used);
    check_eq(used, rx.size(), "the stream is whole frames");
    check(got == sent, "every event crossed the thread boundary intact and in order");
    check_eq(ch.pushed(), kEvents, "and was counted once");
}

// --- through a pipeline --------------------------------------------------------

options bytes_options() {
    options opt;
    opt.max_producers = 8;
    opt.ring_capacity = 1U << 16;
    opt.drain_batch = 16U << 10;  // bytes
    return opt;
}

// Decodes every batch it is handed and checks it as it goes. It always
// accepts everything, so every batch must start on a frame boundary and
// decode completely.
class decoding_sink {
public:
    std::size_t write(std::span<const std::byte> b) noexcept {
        ++batches_;
        std::size_t used = for_each_event(b, [this](std::span<const std::byte> p) {
            if (p.size() < 8) {
                ++malformed_;
                return;
            }
            std::uint32_t pid = 0;
            std::uint32_t seq = 0;
            std::memcpy(&pid, p.data(), 4);
            std::memcpy(&seq, p.data() + 4, 4);
            if (pid >= last_.size()) {
                ++malformed_;
                return;
            }
            const bytes expect = payload(pid, seq, p.size());
            if (!std::equal(p.begin(), p.end(), expect.begin(), expect.end())) ++malformed_;
            if (seen_[pid] != 0 && seq <= last_[pid]) ++out_of_order_;
            last_[pid] = seq;
            ++seen_[pid];
        });
        if (used != b.size()) ++torn_;
        return b.size();
    }

    std::uint64_t seen(std::uint32_t pid) const noexcept { return seen_[pid]; }
    std::uint64_t malformed() const noexcept { return malformed_; }
    std::uint64_t out_of_order() const noexcept { return out_of_order_; }
    std::uint64_t torn() const noexcept { return torn_; }
    std::uint64_t batches() const noexcept { return batches_; }

private:
    std::vector<std::uint32_t> last_ = std::vector<std::uint32_t>(8, 0);
    std::vector<std::uint64_t> seen_ = std::vector<std::uint64_t>(8, 0);
    std::uint64_t malformed_ = 0;
    std::uint64_t out_of_order_ = 0;
    std::uint64_t torn_ = 0;
    std::uint64_t batches_ = 0;
};

static_assert(sink_for<decoding_sink, bytes_pipeline<>::batch_type>);
static_assert(drains_into<zero_copy_drain<channel>, channel, decoding_sink>);

void test_pipeline_many_producers() {
    std::printf("\npipeline: many producers, decoded in the sink\n");
    constexpr std::uint32_t kProducers = 6;
    constexpr std::uint32_t kEvents = 20'000;

    options opt = bytes_options();
    opt.full = full_policy::spin_then_drop;
    bytes_pipeline<> pipe(opt);
    decoding_sink sink;
    pipe.start(sink);

    std::vector<std::uint64_t> ok(kProducers, 0);
    std::vector<std::thread> threads;
    start_gate gate(kProducers);
    for (std::uint32_t pid = 0; pid < kProducers; ++pid) {
        threads.emplace_back([&, pid] {
            auto h = pipe.register_producer();
            gate.arrive_and_wait();
            if (!h) return;
            rng r{pid + 100ULL};
            for (std::uint32_t seq = 0; seq < kEvents; ++seq) {
                const auto p = payload(pid, seq, r.in(8, 600));
                bool pushed = false;
                if (seq % 2 == 0) {
                    pushed = h.push(p);
                } else {
                    auto c = h.try_claim(p.size());
                    if (c.valid()) {
                        std::memcpy(c.bytes().data(), p.data(), p.size());
                        pushed = h.commit(c, p.size());
                    }
                }
                if (pushed) ++ok[pid];
            }
        });
    }
    for (auto& t : threads) t.join();
    pipe.stop(stop_mode::drain);

    const auto st = pipe.snapshot();
    std::uint64_t total_ok = 0;
    bool per_producer = true;
    for (std::uint32_t pid = 0; pid < kProducers; ++pid) {
        total_ok += ok[pid];
        if (sink.seen(pid) != ok[pid]) per_producer = false;
    }
    check(pipe.drain_completed(), "the drain finished inside its deadline");
    check_eq(st.pushed + st.dropped, std::uint64_t{kProducers} * kEvents,
             "pushed + dropped == offered");
    check_eq(st.pushed, total_ok, "pushed counts exactly the events callers were told succeeded");
    check(per_producer, "every producer's successful events all reached the sink");
    check_eq(sink.malformed(), 0U, "every payload decoded to exactly what its producer wrote");
    check_eq(sink.out_of_order(), 0U, "per-producer order held");
    check_eq(sink.torn(), 0U, "every batch handed to an accept-all sink was whole frames");
    check(sink.batches() > 0,
          "the sink was called (" + std::to_string(sink.batches()) + " batches)");
}

// A byte-stream sink in the shape of a socket taking short writes: 7 bytes a
// call, so nearly every accept ends mid-frame. Nothing may be lost or sent
// twice, which is exactly what rounding down to a frame boundary would break.
struct trickle_sink {
    std::size_t write(std::span<const std::byte> b) noexcept {
        const std::size_t n = std::min<std::size_t>(7, b.size());
        stream.insert(stream.end(), b.begin(), b.begin() + static_cast<std::ptrdiff_t>(n));
        return n;
    }
    bytes stream;
};

void test_pipeline_partial_accept() {
    std::printf("\npipeline: short writes mid-frame\n");
    constexpr std::uint32_t kEvents = 3'000;

    options opt = bytes_options();
    opt.own_threads = false;
    opt.ring_capacity = 1U << 18;  // holds the whole run: nothing drains until the pushes are done
    bytes_pipeline<> pipe(opt);
    trickle_sink sink;
    pipe.start(sink);

    std::vector<bytes> sent;
    {
        auto h = pipe.register_producer();
        check(h.valid(), "the producer got a slot");
        rng r{3};
        for (std::uint32_t i = 0; i < kEvents; ++i) {
            auto p = payload(0, i, r.in(0, 40));
            if (!h.push(p)) break;
            sent.push_back(std::move(p));
        }
    }

    int passes = 0;
    while (pipe.poll(0, sink) > 0 && ++passes < 200'000) {
    }
    pipe.stop(stop_mode::drain);
    while (pipe.poll(0, sink) > 0 && ++passes < 200'000) {
    }
    pipe.close(0, sink);

    std::size_t used = 0;
    const auto got = decode(sink.stream, &used);
    check(passes < 200'000, "the drain terminated rather than spinning");
    check_eq(sent.size(), kEvents, "every push fit");
    check_eq(used, sink.stream.size(), "the byte stream the sink wrote is whole frames end to end");
    check(got == sent, "and decodes to exactly what was pushed: nothing lost, nothing sent twice");

    const auto st = pipe.snapshot();
    check(st.sink_backpressure > 0, "short accepts were counted as backpressure");
    check_eq(st.consumed, sink.stream.size(), "consumed counts bytes, and every one the sink took");
}

// Decision 3 for the shipped strategy: a sink that refuses, then recovers,
// with no new events arriving to drive another offer.
//
// The counters are atomic because the test reads them while the consumer is
// still running and still refusing; plain counters there are a data race the
// TSan legs would rightly call. stream_ needs nothing: the consumer does not
// touch it until the sink opens, and the test reads it only after stop() has
// joined.
class stalling_byte_sink {
public:
    std::size_t write(std::span<const std::byte> b) noexcept {
        if (!open_.load(std::memory_order_acquire)) {
            refusals_.fetch_add(1, std::memory_order_relaxed);
            return 0;
        }
        stream_.insert(stream_.end(), b.begin(), b.end());
        return b.size();
    }
    // Counted only after a refusal, so the wait below means the idle path ran
    // while a retry was owed -- not merely that the pipeline was quiet.
    bool on_idle() noexcept {
        if (refusals_.load(std::memory_order_relaxed) > 0)
            idle_calls_while_owed_.fetch_add(1, std::memory_order_relaxed);
        return false;
    }
    void open() noexcept { open_.store(true, std::memory_order_release); }
    const bytes& stream() const noexcept { return stream_; }
    std::uint64_t refusals() const noexcept { return refusals_.load(std::memory_order_relaxed); }
    std::uint64_t idle_calls_while_owed() const noexcept {
        return idle_calls_while_owed_.load(std::memory_order_relaxed);
    }

private:
    std::atomic<bool> open_{false};
    bytes stream_;
    std::atomic<std::uint64_t> refusals_{0};
    std::atomic<std::uint64_t> idle_calls_while_owed_{0};
};

void test_pipeline_stalled_sink_recovers() {
    std::printf("\npipeline: stalled sink recovers\n");
    constexpr std::uint32_t kEvents = 200;

    bytes_pipeline<> pipe(bytes_options());
    stalling_byte_sink sink;
    pipe.start(sink);

    std::vector<bytes> sent;
    {
        auto h = pipe.register_producer();
        check(h.valid(), "the producer got a slot");
        for (std::uint32_t i = 0; i < kEvents; ++i) {
            auto p = payload(0, i, 8 + i % 50);
            if (h.push(p)) sent.push_back(std::move(p));
        }
    }
    // Without this wait the sink could open before the consumer ever refused,
    // and the test would pass without the retry path having run at all.
    const bool settled = wait_until([&sink] { return sink.idle_calls_while_owed() > 0; });
    check(sink.refusals() > 0, "the sink actually refused (the setup is real)");
    check(sink.stream().empty(), "nothing was delivered while it was refusing");
    check(settled, "the idle path was reached while a retry was owed");

    sink.open();
    pipe.stop(stop_mode::drain);
    check(pipe.drain_completed(), "the drain finished once the sink recovered");
    check(decode(sink.stream()) == sent, "and everything arrived, in order");
}

void test_pipeline_oversized_is_a_counted_drop() {
    std::printf("\npipeline: oversized event\n");
    options opt = bytes_options();
    opt.ring_capacity = 1024;
    opt.own_threads = false;
    bytes_pipeline<> pipe(opt);
    decoding_sink sink;
    pipe.start(sink);
    {
        auto h = pipe.register_producer();
        const bytes too_big(1024 / 2 - frame_header_size + 1);
        check(!h.push(too_big), "an event over half the ring is refused");
        check(!h.try_claim(too_big.size()).valid(), "by either path");
        check(h.push(payload(0, 0, 1024 / 2 - frame_header_size)),
              "the maximum itself is accepted");
        const auto st = pipe.snapshot();
        check_eq(st.dropped, 2U, "both refusals were counted as drops, not lost silently");
    }
    while (pipe.poll(0, sink) > 0) {
    }
    pipe.stop(stop_mode::drain);
    pipe.close(0, sink);
    check_eq(sink.seen(0), 1U, "the maximum-size event was delivered");
}

}  // namespace

int main() {
    test_round_trip();
    test_wrap_with_padding();
    test_zero_length_and_maximum_size();
    test_commit_less_than_claimed();
    test_abandoned_claim();
    test_full_and_recover();
    test_capped_peek_and_mid_frame_release();
    test_two_thread_stress();
    test_pipeline_many_producers();
    test_pipeline_partial_accept();
    test_pipeline_stalled_sink_recovers();
    test_pipeline_oversized_is_a_counted_drop();
    return summary("test_bytes");
}
