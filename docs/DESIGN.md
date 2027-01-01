# tributary — Design

This document collects the design arguments behind `tributary`: the memory-ordering proofs, the
cache-line layout rules, the extension seam between fixed-size and variable-length channels, the
four silent-failure pitfalls that shaped the implementation, and the honest boundary for when a
`std::mutex` and a `std::deque` is the better engineering choice.

---

## 1. Architecture and core tradeoff

`tributary` solves one specific problem: moving high-rate events from many producer threads to one
or more consumer threads with low, flat push latency, bounded memory, and no indefinite producer
blocking.

The single constraint that makes the rest of the architecture possible is **per-producer ordering
only**. Global ordering across producers requires a shared point of serialisation, and every shared
point of serialisation is a written cache line on every push. Giving up global ordering means no
producer ever has to agree with another producer about anything:

```text
producer 1 ──> bounded SPSC ring ──┐
producer 2 ──> bounded SPSC ring ──┤
producer 3 ──> bounded SPSC ring ──┼──> consumer shard ──> drain strategy ──> sink
producer N ──> bounded SPSC ring ──┘
```

Each producer owns one bounded single-producer / single-consumer (SPSC) ring. Each consumer shard
owns a contiguous, disjoint range of producer slots, its own active-producer bitmap, its own park
state, and its own sink instance. No two consumer shards share a written cache line.

---

## 2. Memory ordering

Every atomic operation in `tributary` falls into one of four protocols: the SPSC ring itself, the
slot lifetime state machine, the active-producer bitmap wakeup handshake, and consumer parking.

### 2.1 SPSC rings (`fixed_channel.hpp`, `bytes_channel.hpp`)

Both rings use free-running unsigned 64-bit counters (`tail_` written only by the producer, `head_`
written only by the consumer) over a power-of-two buffer, with **no atomic read-modify-write on
either side**.

Two acquire/release pairs carry all data-visibility guarantees:

1. **Producer → consumer (`tail_`):**
   - Producer writes the event bytes into ring storage, then executes
     `tail_.store(new_tail, memory_order_release)`.
   - Consumer loads `tail_.load(memory_order_acquire)` (only when its consumer-private `cached_tail_`
     says the ring looks empty), then reads the published bytes.
   - *Guarantee:* every payload and header write happens-before the consumer reads them.
2. **Consumer → producer (`head_`):**
   - Consumer finishes reading (either copying out in `fixed_channel::pop_batch` or returning from
     `sink.write()` in `zero_copy_drain`), then executes
     `head_.store(new_head, memory_order_release)`.
   - Producer loads `head_.load(memory_order_acquire)` (only when its producer-private `cached_head_`
     says the ring looks full), then overwrites the freed slots.
   - *Guarantee:* the consumer's reads cannot sink past `head_.store(release)`, so the producer can
     never overwrite memory the consumer or sink is still reading. This pairing is easy to overlook
     because `head_` looks like a liveness hint; on weakly-ordered hardware (ARM64) it is a
     correctness requirement.

Both `cached_head_` and `cached_tail_` are private to their respective threads and non-atomic;
external observers (`size_now()`) read only the two atomics directly.

### 2.2 Slot lifetime state machine (`pipeline.hpp`)

Each slot moves through a four-state cycle:

```text
free ──(CAS acquire by registrant)──> claiming ──(store release)──> active
  ▲                                                                   │
  │                                                      (handle dtor: store release)
  └────(consumer only, after empty_now(): store release)──── retiring ◄┘
```

- **`claiming` is load-bearing.** Without it, a registering thread would have to publish `active`
  before its ring is constructed or reset, letting a consumer probing between those two steps
  dereference a null or unreset channel.
- **Only the consumer publishes `free`, and only after `channel->empty_now()`.** A departing
  producer marks its slot `retiring`, sets `shard.retire_pending`, and wakes the consumer, but it
  cannot free its own slot because the consumer may be mid-batch inside its ring.
- **Counter rollover.** Before publishing `free`, `reclaim_retired()` transfers the departing
  channel's `pushed` and `dropped` counters (`take_pushed()` / `take_dropped()`) into the pipeline's
  lifetime `retired_pushed_` / `retired_dropped_` accumulators. Without this, slot reuse erases the
  predecessor's history and `pushed + dropped == offered` breaks under churn.

### 2.3 Two-level active bitmap and Dekker wakeup proof (`detail/active_set.hpp`)

A cache line *read* by 64 cores sits in **Shared** state in all 64 L1 caches and costs each an L1
hit. Contention occurs only on **writes**, which require Exclusive ownership and invalidate every
other copy. The design rule is therefore not "avoid shared state" — it is **make shared state
read-mostly**.

Bits are **set eagerly and cleared lazily** (only in `idle_work()`, right before parking — never
after an active drain pass). Clearing on every empty drain produces write churn proportional to
throughput: across 800,000 events from 8 active producers, eager clearing caused **582,954** bitmap
writes; lazy clearing dropped that to **16** (two per producer).

#### Leaf-level Dekker argument

A false positive (bit set, ring empty) costs one cheap probe. A false negative (bit clear, ring
non-empty) strands an event until the producer pushes again. To make false negatives impossible:

- **Producer (`signal()`, called strictly after `tail_.store(..., release)`):**
  ```cpp
  std::atomic_thread_fence(std::memory_order_seq_cst);
  if (t.leaf->load(std::memory_order_relaxed) & t.bit) return false;
  const std::uint64_t prev_leaf = t.leaf->fetch_or(t.bit, std::memory_order_seq_cst);
  ```
- **Consumer (`reap()`, called on the idle path before parking):**
  ```cpp
  leaf.fetch_and(~bit, std::memory_order_seq_cst);
  if (still_busy(slot)) leaf.fetch_or(bit, std::memory_order_release);
  ```

`still_busy(slot)` performs an authoritative `tail_.load(memory_order_acquire)`.

By the total order `S` of `seq_cst` operations:
- Either the producer's `seq_cst` fence precedes the consumer's `leaf.fetch_and(~bit)` in `S` → the
  producer's earlier `tail_` release store is visible to the consumer's subsequent `still_busy()`,
  so the consumer sees the ring non-empty and re-sets the bit.
- Or the consumer's `leaf.fetch_and(~bit)` precedes the producer's `seq_cst` fence in `S` → the
  producer's subsequent `leaf.load()` sees the cleared bit, enters the slow path, and re-sets the
  bit with `fetch_or`.

**Why the fence cannot move below the check:** x86-64 TSO preserves LoadLoad, LoadStore, and
StoreStore, and reorders **exactly one pair: StoreLoad**. Moving `fence(seq_cst)` into the slow path
leaves an unfenced `tail_` store followed by a `leaf` load: the producer can read the stale `1` bit
while `tail_` is still in its store buffer, skip `fetch_or`, and let the consumer clear the bit,
observe the old `tail_`, and sleep. Release/acquire cannot express StoreLoad. That fence is the
exact cost measured as the delta between `no-signal` and `+bitmap` in `bench/throughput.cpp`.

#### Second level (>64 producers)

Up to 64 producers use one leaf word (`t.summary == nullptr`) and pay nothing for the hierarchy.
Above 64 producers per shard, `summary_` holds one bit per cache-line-padded leaf word:

1. **Producer fast path never reads `summary_`.** If its leaf bit is set, `reap()` cannot have
   cleared the corresponding summary bit: `maintain_summary()` only clears a summary bit after
   observing `leaves_[w] == 0` with `seq_cst`.
2. **Slow path (`prev_leaf == 0`).** The leaf `fetch_or(seq_cst)` is a full barrier before
   `summary_.fetch_or(seq_cst)`; `maintain_summary()` executes `summary_.fetch_and(~wbit, seq_cst)`
   before re-checking `leaf.load(seq_cst) != 0`. This is the identical Dekker proof one tier up.
   `signal()` returns `true` only on the whole-shard `0 → non-0` transition (`prev_summary == 0`),
   so a burst across many producers triggers one notify rather than *N*.
3. **Preemption repair.** A producer preempted between its leaf `fetch_or` and its summary
   `fetch_or` leaves a non-empty leaf word with a clear summary bit. `reap()` therefore sweeps
   *every* leaf word (not only those currently set in `summary_`) and repairs any missing summary
   bit on the idle path, preventing a preemption window from turning into a `park_timeout` latency
   spike.

#### Park/wake handshake and defense in depth

`park()` stores `sh.parked.store(true, seq_cst)` and then re-checks `sh.active.any()` (a `seq_cst`
load) before sleeping on `park_cv.wait_for(lk, cfg_.park_timeout)`. `wake_if_parked()` runs only
after `signal()`'s `seq_cst` RMW and loads `sh.parked.load(seq_cst)`.

In addition, `idle_work()` executes one unconditional `drain_full()` immediately before `park()`,
and `park_cv` always uses a bounded `wait_for(park_timeout)`. Going to sleep is the only moment
where a bug becomes an unbounded stall, and it is also the one moment where an O(slots) scan is
cheap.

#### Why ARM64 TSan is the CI leg that counts

On x86-64 (TSO), plain loads already behave like acquire and plain stores like release, so missing
acquire/release annotations pass silently. ARM64 (`aarch64`) is weakly ordered and exposes them.
CI runs TSan on both Linux x86-64 and Linux ARM64 (and macOS ARM64) with `RelWithDebInfo` (so `-O0`
doesn't mask concurrency windows) and `TSAN_OPTIONS="halt_on_error=1 exitcode=66"` (without which
TSan can print a report and still exit `0`).

---

## 3. Four silent-failure decisions

Each of these looks like an implementation detail, passes naive unit tests and TSan when done wrong,
and fails silently in production.

### 3.1 Producer counters never share a cache line with consumer probe metadata

Placing `pushed`/`dropped`/`high_water` inside `alignas(64) producer_slot` alongside `channel` and
`state` causes false sharing *within* the slot: `alignas(64)` only separates slot *i* from slot
*i + 1*. Every push takes the line exclusive to increment counters, invalidating the consumer's
probe line.

- **Solution:** `producer_slot` holds only `{channel, state, shard}` (consumer-read-mostly, bytes
  0–23). Per-push counters live inside the channel's producer-owned line next to `tail_`, which the
  producer already holds exclusive on every publish. Immutable pointer/mask fields (`p_slots_`/
  `p_mask_` and `c_slots_`/`c_mask_`) are duplicated into both lines so neither hot path touches a
  third metadata line. Verified with `-Xclang -fdump-record-layouts`, not inspection.

### 3.2 Single-writer counters use relaxed load+store, not RMW

`pushed` and `dropped` have exactly one writer while a slot is `active` (`reclaim_retired()` only
calls `exchange(0)` after retirement). Using `fetch_add` puts a `lock xadd` (~15–20 cycles) inside
an 18–29 ns push for zero semantic gain.

- **Solution:** `detail::counter::bump()` performs a relaxed load, add, and relaxed store (~1 cycle
  on a line already owned exclusive). `add()` (`fetch_add`) is kept separate for genuinely
  multi-writer counters (`notifies`, `retired_pushed_`, `active_set::writes_`). When
  `Traits::collect_stats == false`, `counter<false>` is an empty type under
  `TRIBUTARY_NO_UNIQUE_ADDRESS`, shrinking the cache line rather than merely skipping stores.

### 3.3 A backpressured sink must never strand its remainder

If `flush()` runs only when a drain pass moved new events, a partial write followed by silence
leaves the unaccepted remainder stranded forever — right when a stalled downstream recovers.

- **Solution:** `sink::write` returns an accepted count; the drain strategy exposes `pending()`;
  `idle_work()` checks `pending()`, calls optional `sink.on_idle()`, and unconditionally retries
  `flush()` before parking and on every `park_timeout`. Regression-guarded by
  `test_backpressure.cpp::test_stalled_sink_recovers` and `test_bytes.cpp`.

### 3.4 Retired slots are reclaimed on every pass, not only when idle

Gating `reclaim_retired()` behind the idle path (`if (n > 0) continue;`) starves registration under
sustained load: a busy consumer never goes idle, retired slots stay `retiring`, and new producers
silently receive invalid handles. On the 40-wave × 8-producer churn test through 16 slots, only
**144 of 320** registrations succeeded before this fix — and a churn test asserting only that
*registered* producers' events survived would never catch it.

- **Solution:** `reclaim_if_pending()` runs on **every** pass. Its fast path is a single acquire
  load of `sh.retire_pending` on a line the consumer owns (an L1 hit); the O(slots) scan executes
  only when a producer actually retired. Result: **320 of 320** registrations and a 2.5× faster
  churn test.

---

## 4. The `Drain` seam and why fixed and bytes channels differ

`basic_pipeline<Channel, Traits, Drain>` separates channel-agnostic lifecycle and synchronisation
(~700 lines of `pipeline.hpp`) from the event-delivery model (`drain.hpp`), avoiding two copies of
the lock-free protocol.

### 4.1 Two regimes, two strategies

- **Fixed-size small events (`fixed_channel<T>` + `staged_drain`):** For a 32-byte struct, copying
  into a consumer-local `std::vector<T>` staging buffer costs ~1–2 ns and buys cross-ring batching
  into a single sink call. `drain_batch` and `batch_capacity` are in events.
- **Variable-length larger events (`bytes_channel` + `zero_copy_drain`):** For a 500-byte log line,
  copying twice is the dominant cost and fewer events fit per batch anyway, so cross-ring batching
  matters less than avoiding the copy. Producers write directly into ring memory via
  `try_claim`/`commit`; the consumer hands ring memory directly to the sink via `peek`/`release`
  with no staging buffer at all. `ring_capacity` and `drain_batch` are in bytes; `batch_capacity`
  is unused.

The concept boundary in `channel.hpp` and `drain.hpp` enforces the split at `start()` time:

- `channel_for<C>` — minimum contract required by `basic_pipeline` (no `pop_batch`, no `peek`).
- `staged_channel<C>` — adds `pop_batch(T*, n)` (required by `staged_drain`).
- `claimable_channel<C>` — adds `try_claim(n)` / `commit(c, used)` (enables zero-copy producer
  methods via constrained member templates so `basic_pipeline<fixed_channel<T>>` still compiles).
- `peekable_channel<C>` — adds `peek(max)` / `release(n)` (required by `zero_copy_drain`).
- `drain_for<D>` / `drains_into<D, C, S>` / `flush_releases_ring<D>` — strategy contracts; the
  opt-in `flush_releases_ring` trait lets `flush_drain()` count bytes released during retries for
  zero-copy strategies without double-counting `staged_drain` (compiled away via `if constexpr`).

### 4.2 `bytes_channel` wire format and `write(2)` semantics

Each event in `bytes_channel` is framed with an 8-byte `event_header` (`frame_length`, `type`,
`slack`), 8-byte aligned, with **pad-to-wrap**: if a frame would straddle the ring wrap point,
`commit()` emits a `frame_type::padding` frame filling the tail and writes the data frame at offset
0, then zeros the 0–7 bytes of trailing slack before the `tail_` release store.

Four deliberate choices in `bytes_channel` and `zero_copy_drain`:

1. **`try_claim` writes nothing.** Both headers are written in `commit()`, so an abandoned claim
   leaves no trace and the seam needs no `abort()`.
2. **Maximum frame size is half the ring.** On an empty ring with head at offset *o*, the largest
   contiguous run is `max(o, capacity - o) >= capacity / 2`. Anything up to half always fits
   eventually; anything larger could stall forever on an empty ring and is refused immediately as a
   counted drop.
3. **Exact-count partial release (`write(2)` semantics).** Rounding a short accept *down* to a frame
   boundary and re-offering the partial frame would make a socket sink send already-transmitted
   bytes twice. `release(n)` frees exactly `n` bytes, mid-frame included, at the cost of one
   consumer-private cursor (`c_next_frame_`, tracking the next whole frame start `>= head_`).
4. **Two behavioural rules for zero-copy strategies:**
   - *Cache `Channel* owed_` on a short accept.* `owed_` cannot dangle because `reclaim_retired()`
     only frees empty rings and an owed ring still holds the unaccepted bytes.
   - *Offer no other ring while one is owed* (while still retrying `owed_` itself when visited), so
     at most one ring is ever owed and `final_drain()`'s bounded `flush()` retry preserves lossless
     shutdown.

### 4.3 Profile note on `bytes_channel::peek`

CPU sampling of `tributary_bench bytes` (2 kHz, 107,499 samples; 11,871 consumer samples) confirmed
**0 / 11,871 consumer samples** in `memcpy`/`memmove`/`memset`/staging (corroborated by
`llvm-objdump` showing zero copy calls in the consumer path) and **86–91 GiB/s** wire throughput at
512–1024 B. The profile also surfaced a real characteristic of the data structure: when a
variable-length ring backs up past `drain_batch` (64 KiB), `peek()`'s header-walk loop to end on a
frame boundary accounted for **49.2%** of consumer CPU on `mixed 64..512` B (where random frame
lengths defeat hardware stride prefetching, whereas fixed sizes prefetch cleanly). Size
`drain_batch` accordingly when running heavy variable-length workloads.

---

## 5. Ambient NUMA placement and ABI tagging

- **Ambient NUMA scope (`detail/numa.hpp`).** `options::numa_node` binds allocations via
  `numa::scoped_node` (a `thread_local` active for a single allocation) rather than adding a `node`
  parameter to channel constructors, keeping machine topology out of the `channel_for` concept.
  Because binding is best-effort (`VirtualAllocExNuma` on Windows, `mmap` + `mbind` on Linux,
  falling back to over-aligned `::operator new`), `aligned_deleter` stores a 1-byte `bound` flag so
  every block is freed through the matching deallocator. The flag fits in `_Compressed_pair`'s
  existing padding, keeping `producer_slot` at 64 bytes.
- **ABI namespace tag (`traits.hpp`).** `TRIBUTARY_CACHE_LINE` (default 64, or 128 on Apple Silicon)
  is baked into `inline namespace v1_cl<N>`. Linking two translation units compiled with different
  cache-line sizes fails at link time instead of corrupting memory silently.

---

## 6. When the mutex wins (and deliberate non-goals)

`tributary` is ~1,700 lines of lock-free C++ with a two-level Dekker handshake, a four-state slot
protocol, and a `seq_cst` fence whose absence produces a rare load-dependent stall. A
`std::mutex`-guarded `std::deque` is ten lines and obviously correct on inspection. That complexity
is a permanent maintenance tax.

Prefer the mutex when:

- **Your event rate is moderate** (below ~100k events/s the lock is uncontended).
- **You need global ordering across producers** (per-producer rings cannot provide it, and merging
  afterwards costs more than serialising upfront).
- **Producers are very few or very short-lived** (registration and `N × capacity` memory dominate).
- **Auditability outweighs throughput** (financial, medical, or safety-critical paths where any
  reviewer must be able to verify correctness by inspection).

### Deliberate non-goals

- **Multi-consumer per ring** (breaks the SPSC no-RMW design).
- **Global ordering** (requires a shared serialisation point on the push path).
- **Overwrite-oldest** (unsafe in a plain SPSC ring while the consumer is mid-read; requires
  sequence-numbered slots and reader validation — a different data structure).
- **Serialization/schema** (callers own payload encoding above `event_header`).
- **Rejected generics:** template `scan_policy`/`full_policy` (icache bloat for two perfectly
  predicted branches, breaks single-binary A/B), compile-time capacities (contradicts runtime
  sizing), virtual type-erased sinks (nothing to buy in a header-only library), and speculative
  heterogeneous sinks per shard.
