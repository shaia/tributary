#pragma once
//
// Bounded single-producer / single-consumer ring of variable-length events.
//
// A bip-style byte ring: free-running byte counters over a power-of-two buffer,
// with every event written as one frame (see event.hpp) and PAD-TO-WRAP -- when
// a frame will not fit before the wrap point, the producer fills the tail with a
// padding frame and writes the event at offset 0. No frame ever straddles the
// wrap, so the consumer can hand the sink a contiguous, frame-aligned span of
// the ring's own memory. There is no staging buffer on this path at all, and
// that is the reason the channel exists: `fixed_channel` copies out because for
// a 32-byte event the copy is ~1-2 ns and buys cross-ring batching; for a
// 500-byte log line the copy is the cost.
//
// The ordering is fixed_channel's, unchanged: tail_ release-stored by the
// producer and acquired by the consumer, head_ the same in the other direction,
// no read-modify-write on either side. So is the layout -- a producer line, a
// consumer line, separate storage -- and for the same reasons; see
// fixed_channel.hpp for the argument rather than a second copy of it here.
//
// THREE THINGS THAT ARE NOT OBVIOUS.
//
// 1. try_claim writes nothing. The padding frame a wrap needs, and the data
//    frame's own header, are both written by commit, immediately before the
//    release store that publishes them. A claim that is abandoned therefore
//    leaves no trace and needs no `abort`: the next try_claim recomputes from
//    the same tail. (claimable_channel's note on abort anticipated a channel
//    that pads eagerly; this one does not, so it needs none.)
//
// 2. head_ may stop mid-frame. The consumer releases exactly what the sink
//    accepted, the way write(2) reports bytes sent -- rounding down to a frame
//    boundary and re-offering the partial frame would make a socket sink send
//    those bytes twice. The cost is one consumer-private cursor, c_next_frame_,
//    tracking where the next whole frame starts, so the fairness cap in peek()
//    still ends batches on a frame boundary.
//
// 3. The largest frame is half the ring. With pad-to-wrap a frame of length F
//    needs F contiguous bytes, and on an empty ring whose head sits at offset o
//    the longest contiguous run is max(o, capacity - o) >= capacity/2. Anything
//    up to half the ring therefore always fits eventually; anything larger
//    could be refused forever on an empty ring, so it is refused always, and
//    counted as a drop, rather than sometimes.

#include "detail/alloc.hpp"
#include "detail/counter.hpp"
#include "event.hpp"
#include "traits.hpp"

#include <algorithm>
#include <atomic>
#include <bit>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <limits>
#include <span>

namespace tributary {
inline namespace TRIBUTARY_ABI {

template <class Traits = default_traits>
class alignas(Traits::cache_line) bytes_channel {
public:
    // A push takes the payload bytes and frames them; a batch is a run of whole
    // frames (or, after a short write, the tail of one and then whole frames).
    using value_type = std::span<const std::byte>;
    using batch_type = std::span<const std::byte>;

    static constexpr std::size_t cache_line = Traits::cache_line;

    // Reserved ring memory, handed back to commit. The pipeline never looks
    // inside it.
    class claim {
    public:
        claim() = default;

        // Distinct from bytes().empty(): a zero-length event is a valid claim.
        [[nodiscard]] bool valid() const noexcept { return payload_ != nullptr; }
        [[nodiscard]] std::span<std::byte> bytes() const noexcept { return {payload_, size_}; }

    private:
        friend class bytes_channel;

        std::byte* payload_ = nullptr;
        std::size_t size_ = 0;
        std::uint64_t pos_ = 0;  // free-running position of the data frame's header
        std::size_t pad_ = 0;    // padding frame to emit just before it; 0 if none
    };
    using claim_type = claim;

    // capacity is in bytes and must be a power of two; options::validate()
    // enforces that. Below 16 no frame fits (see note 3), which is useless but
    // safe -- every claim is refused and counted -- so it is asserted rather
    // than made an error.
    explicit bytes_channel(std::size_t capacity) : storage_(capacity) {
        assert(capacity >= 16 && std::has_single_bit(capacity) &&
               "capacity must be a power of two, and at least 16 to hold any frame at all");
        p_buf_ = storage_.data();
        p_mask_ = capacity - 1;
        p_max_frame_ = max_frame_for(capacity);
        c_buf_ = storage_.data();
        c_mask_ = capacity - 1;
    }

    bytes_channel(const bytes_channel&) = delete;
    bytes_channel& operator=(const bytes_channel&) = delete;

    // The largest payload one event can carry: half the ring, less a header.
    [[nodiscard]] std::size_t max_payload() const noexcept {
        return p_max_frame_ >= frame_header_size ? p_max_frame_ - frame_header_size : 0;
    }

    [[nodiscard]] std::size_t capacity() const noexcept {
        return static_cast<std::size_t>(c_mask_) + 1;
    }

    // --- producer side -----------------------------------------------------

    // Reserve room for an `n`-byte payload. Publishes nothing and writes
    // nothing: see note 1.
    claim_type try_claim(std::size_t n) noexcept {
        // p_max_frame_ is 0 or a multiple of 8 that is >= 8, so passing this
        // check also bounds frame_length_for(n) by p_max_frame_.
        if (p_max_frame_ == 0 || n > p_max_frame_ - frame_header_size) return {};
        const std::size_t frame = frame_length_for(n);

        const std::uint64_t t = tail_.load(std::memory_order_relaxed);  // sole writer
        const std::uint64_t cap = p_mask_ + 1;
        const std::uint64_t off = t & p_mask_;
        // Pad to the wrap when the frame would straddle it. off and cap are both
        // multiples of 8, so a padding frame always has room for its header.
        const std::uint64_t pad = (off + frame > cap) ? cap - off : 0;
        const std::uint64_t need = pad + frame;

        if (t + need - cached_head_ > cap) {
            // Believed full. Only now pay for the consumer's line; acquire
            // pairs with the consumer's release of head_, so bytes it has
            // finished reading are safe for us to overwrite.
            cached_head_ = head_.load(std::memory_order_acquire);
            if (t + need - cached_head_ > cap) return {};
        }

        claim_type c;
        c.pos_ = t + pad;
        c.pad_ = static_cast<std::size_t>(pad);
        c.payload_ = p_buf_ + ((t + pad) & p_mask_) + frame_header_size;
        c.size_ = n;
        return c;
    }

    // Publish `used` bytes of a claim (used <= what was claimed), and consume
    // the claim: committing it again is a no-op, not a second event.
    void commit(claim_type& c, std::size_t used) noexcept {
        assert(c.valid() && "commit of a claim that failed or was already committed");
        assert(used <= c.size_ && "committed more than was claimed");
        assert(tail_.load(std::memory_order_relaxed) + c.pad_ == c.pos_ &&
               "a claim was committed after a later one: claims are strictly one at a time");
        if (!c.valid()) return;
        used = std::min(used, c.size_);

        // Both headers are written here, after the caller's payload writes and
        // before the release store below, so the store publishes all of it.
        if (c.pad_ != 0) {
            write_header(p_buf_ + ((c.pos_ - c.pad_) & p_mask_),
                         event_header{static_cast<std::uint32_t>(c.pad_),
                                      static_cast<std::uint16_t>(frame_type::padding), 0});
        }
        const std::size_t frame = frame_length_for(used);
        const std::size_t slack = frame - frame_header_size - used;
        std::byte* const hdr = p_buf_ + (c.pos_ & p_mask_);
        write_header(hdr, event_header{static_cast<std::uint32_t>(frame),
                                       static_cast<std::uint16_t>(frame_type::data),
                                       static_cast<std::uint16_t>(slack)});
        // At most 7 bytes. Without this the slack carries whatever an earlier
        // event left there, and a sink writing frames verbatim ships it.
        if (slack != 0) std::memset(hdr + frame_header_size + used, 0, slack);

        const std::uint64_t end = c.pos_ + frame;
        // Release: publishes the payload, both headers and the slack.
        tail_.store(end, std::memory_order_release);
        c.payload_ = nullptr;

        // After the publish, for the same reason fixed_channel does it there.
        pushed_.bump();
        high_water_.raise_to(end - cached_head_);
    }

    // The copying path, for a caller whose bytes are already in hand.
    bool try_push(const value_type& v) noexcept {
        claim_type c = try_claim(v.size());
        if (!c.valid()) return false;
        if (!v.empty()) std::memcpy(c.payload_, v.data(), v.size());
        commit(c, v.size());
        return true;
    }

    void note_drop(std::uint64_t n = 1) noexcept { dropped_.bump(n); }

    // --- consumer side -----------------------------------------------------

    // The published bytes starting at head, contiguous and in ring memory.
    //
    // Ends on a frame boundary at or before head + max_bytes -- except that it
    // always covers at least the frame head is in, so a cap smaller than one
    // frame cannot stall the drain. Never crosses the wrap point; the bytes
    // after it come back from the next call. Empty when nothing is published.
    //
    // The span stays valid until the next release().
    batch_type peek(std::size_t max_bytes) noexcept {
        const std::uint64_t h = head_.load(std::memory_order_relaxed);  // sole writer
        if (h == cached_tail_) {
            cached_tail_ = tail_.load(std::memory_order_acquire);
            if (h == cached_tail_) {
                c_peek_end_ = h;
                return {};
            }
        }
        const std::uint64_t cap = c_mask_ + 1;
        // tail is a frame boundary, and so is the wrap point whenever tail has
        // passed it -- the last frame of a lap always ends exactly there.
        const std::uint64_t lap_end = h + (cap - (h & c_mask_));
        const std::uint64_t avail_end = std::min(cached_tail_, lap_end);

        std::uint64_t end = avail_end;
        if (avail_end - h > max_bytes) {
            // Only when capping: walk headers to find the last boundary that
            // fits. They are headers the sink is about to read anyway.
            assert(c_next_frame_ >= h && c_next_frame_ <= avail_end);
            end = c_next_frame_;
            while (end < avail_end) {
                const std::uint64_t len = read_header(c_buf_ + (end & c_mask_)).frame_length;
                // A header this walk reaches is always a published frame start.
                // If it is not, the cursor is corrupt, and a zero length would
                // spin here forever rather than fail.
                assert(len >= frame_header_size && len % frame_alignment == 0 &&
                       "header walk left the frame chain");
                if (end > h && end + len - h > max_bytes) break;
                end += len;
            }
        }
        c_peek_end_ = end;
        return batch_type(c_buf_ + (h & c_mask_), static_cast<std::size_t>(end - h));
    }

    // Free the first `n` bytes of the last peek, `n` being exactly what the
    // sink accepted -- mid-frame included; see note 2.
    void release(std::size_t n) noexcept {
        if (n == 0) return;
        const std::uint64_t h = head_.load(std::memory_order_relaxed);
        const std::uint64_t to = h + n;
        assert(to <= c_peek_end_ && "released more than was peeked");

        // Keep c_next_frame_ on the first frame start >= the new head. A full
        // accept ends on a boundary peek already found, which is the common
        // case and costs nothing. A short one walks the headers it passed --
        // and must do so before the store below, after which the producer is
        // free to overwrite them.
        if (to == c_peek_end_) {
            c_next_frame_ = to;
        } else {
            while (c_next_frame_ < to) {
                const std::uint64_t len =
                    read_header(c_buf_ + (c_next_frame_ & c_mask_)).frame_length;
                assert(len >= frame_header_size && len % frame_alignment == 0 &&
                       "header walk left the frame chain");
                c_next_frame_ += len;
            }
        }

        // Release: the sink's reads of the peeked span must not sink past this
        // store, or the producer could overwrite bytes still being written out.
        head_.store(to, std::memory_order_release);
    }

    // Authoritative emptiness check for the consumer; refreshes the cache.
    bool empty_now() noexcept {
        cached_tail_ = tail_.load(std::memory_order_acquire);
        return head_.load(std::memory_order_relaxed) == cached_tail_;
    }

    // --- observer side -----------------------------------------------------

    // Bytes published and not yet released. Reads only the two atomics.
    std::uint64_t size_now() const noexcept {
        const std::uint64_t t = tail_.load(std::memory_order_acquire);
        const std::uint64_t h = head_.load(std::memory_order_acquire);
        return t - h;
    }

    // Events, events, and bytes respectively.
    std::uint64_t pushed() const noexcept { return pushed_.get(); }
    std::uint64_t dropped() const noexcept { return dropped_.get(); }
    std::uint64_t high_water() const noexcept { return high_water_.get(); }

    std::uint64_t take_pushed() noexcept { return pushed_.take(); }
    std::uint64_t take_dropped() noexcept { return dropped_.take(); }
    void reset_stats() noexcept {
        pushed_.store(0);
        dropped_.store(0);
        high_water_.store(0);
    }

private:
    using counter_t = detail::counter<Traits::collect_stats>;

    // Half the ring, rounded down to the frame alignment, and no more than the
    // header's 32-bit length can say.
    static constexpr std::size_t max_frame_for(std::size_t capacity) noexcept {
        constexpr std::size_t limit =
            std::numeric_limits<std::uint32_t>::max() & ~(frame_alignment - 1);
        return std::min(capacity / 2, limit) & ~(frame_alignment - 1);
    }

    // --- producer line: 8 x 8 bytes, exactly one line at 64 -----------------
    alignas(cache_line) std::atomic<std::uint64_t> tail_{0};
    std::uint64_t cached_head_{0};  // producer-private
    std::byte* p_buf_{nullptr};
    std::uint64_t p_mask_{0};
    std::size_t p_max_frame_{0};
    TRIBUTARY_NO_UNIQUE_ADDRESS counter_t pushed_;
    TRIBUTARY_NO_UNIQUE_ADDRESS counter_t dropped_;
    TRIBUTARY_NO_UNIQUE_ADDRESS counter_t high_water_;

    // --- consumer line -----------------------------------------------------
    alignas(cache_line) std::atomic<std::uint64_t> head_{0};
    std::uint64_t cached_tail_{0};  // consumer-private
    std::byte* c_buf_{nullptr};
    std::uint64_t c_mask_{0};
    std::uint64_t c_next_frame_{0};  // first frame start >= head_; consumer-private
    std::uint64_t c_peek_end_{0};    // end of the last peek; consumer-private

    // --- cold --------------------------------------------------------------
    alignas(cache_line) detail::aligned_array<std::byte, cache_line> storage_;
};

}  // namespace TRIBUTARY_ABI
}  // namespace tributary
