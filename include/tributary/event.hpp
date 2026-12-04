#pragma once
//
// The frame format a variable-length channel writes and a sink reads.
//
// Every event in a `bytes_channel` is one frame: an 8-byte header, the payload,
// and up to 7 bytes of slack so the next frame starts 8-aligned. A batch handed
// to a sink is a run of whole frames laid end to end, so a sink that writes it
// to a socket or a file writes this format verbatim, and a sink that decodes it
// in-process walks it with `for_each_event`.
//
// PADDING FRAMES ARE PART OF THE FORMAT, NOT AN ARTIFACT TO BE HIDDEN. When an
// event will not fit before the ring's wrap point, the producer fills the tail
// with one padding frame and writes the event at offset 0. That is what keeps
// every event contiguous -- no event straddles the wrap -- and so what lets the
// consumer hand the sink ring memory directly instead of copying it out. The
// alternative, stripping padding before the sink sees it, would need either a
// copy or a header walk on every drain, and both defeat the point. Aeron makes
// the same choice for the same reason. `for_each_event` skips them.
//
// Host byte order, and no version field. This is an in-process format that
// happens to be cheap to write out unchanged; a sink that sends it to a
// different machine owns the translation.

#include "traits.hpp"

#include <cstddef>
#include <cstdint>
#include <cstring>
#include <span>

namespace tributary {
inline namespace TRIBUTARY_ABI {

enum class frame_type : std::uint16_t {
    data = 1,
    // Fills the ring's tail before a wrap. Its body is unspecified -- it is
    // whatever the ring held there before, which is earlier events from the
    // same producer. Never zeroed, because it can be up to half the ring.
    padding = 2,
};

struct event_header {
    std::uint32_t frame_length;  // whole frame incl. this header; a multiple of 8, >= 8
    std::uint16_t type;          // a frame_type
    std::uint16_t slack;         // 0..7; payload length = frame_length - 8 - slack
};
static_assert(sizeof(event_header) == 8, "the header is a wire element: its size is the format");

inline constexpr std::size_t frame_alignment = 8;
inline constexpr std::size_t frame_header_size = sizeof(event_header);

// The frame an event of `payload` bytes occupies. Zero-length events are legal
// and cost one header.
[[nodiscard]] constexpr std::size_t frame_length_for(std::size_t payload) noexcept {
    return (frame_header_size + payload + (frame_alignment - 1)) & ~(frame_alignment - 1);
}

// Read through memcpy rather than a cast: the bytes are ring memory, and an
// `event_header*` aimed at them would be an object that was never created there.
[[nodiscard]] inline event_header read_header(const std::byte* p) noexcept {
    event_header h;
    std::memcpy(&h, p, sizeof h);
    return h;
}

inline void write_header(std::byte* p, const event_header& h) noexcept {
    std::memcpy(p, &h, sizeof h);
}

// Calls `fn(std::span<const std::byte> payload)` for each data frame in
// `frames`, in order, skipping padding.
//
// `frames` must start on a frame boundary. That holds for every batch a
// bytes pipeline hands a sink as long as the sink only ever accepts whole
// frames -- which an in-process decoder does naturally. A sink that accepts a
// byte count ending mid-frame (a socket that took a short write) is told about
// the rest of that frame on the next offer, starting mid-frame; it is a byte
// stream at that point, and must not be decoded with this.
//
// Returns the bytes consumed as whole frames. Less than `frames.size()` means
// the span ended mid-frame or held a header that cannot be valid; decoding
// stops there rather than reading past the span.
template <class F>
std::size_t for_each_event(std::span<const std::byte> frames, F&& fn) {
    std::size_t at = 0;
    while (frames.size() - at >= frame_header_size) {
        const event_header h = read_header(frames.data() + at);
        const std::size_t len = h.frame_length;
        if (len < frame_header_size || len % frame_alignment != 0 || len > frames.size() - at ||
            h.slack >= frame_alignment || h.slack > len - frame_header_size)
            break;
        if (h.type == static_cast<std::uint16_t>(frame_type::data)) {
            fn(frames.subspan(at + frame_header_size, len - frame_header_size - h.slack));
        }
        at += len;
    }
    return at;
}

}  // namespace TRIBUTARY_ABI
}  // namespace tributary
