# tributary — roadmap

Approved roadmap. All paths are relative to this file, and the repository is self-contained: nothing
here — build, test, benchmark, or gate — depends on any sibling project.

## Context

The problem: many producer threads generate small events and push them to one consumer that batches
them to a sink. Very low latency, millions of events per second, minimal allocation, bounded memory,
producers must not block indefinitely, and order preserved **per producer only**.

That last clause is the one that grants rather than constrains. Global ordering could only be
established at a shared point of serialisation, and every shared point is a written cache line on the
push path. Per-producer ordering means no producer has to agree with another about anything, so the
answer is one bounded SPSC ring per producer, a single consumer draining them all, and a read-mostly
active-producer bitmap with a Dekker wakeup handshake so the consumer does not poll idle rings.

The ring, the slot lifetime protocol, the bitmap handshake, and the bounded two-mode shutdown are
domain-agnostic. What a library has to add on top is runtime sizing rather than a compile-time
capacity and event type, more than 64 producers, sharded consumers, variable-length events, and the
operational surface: an exception boundary, thread placement, NUMA, packaging, and TSan in CI.

---

## Four decisions that look like details and are not

Each of these is a shape the design deliberately does **not** have. Every one of them is silent when
wrong — no test fails, nothing crashes, the throughput is simply worse or the data is simply gone.
Document all four in `DESIGN.md`.

**1. Producer counters never share a line with the consumer's probe metadata.**
The tempting layout puts `ring` (8B), `state` (1B) and `pushed`/`dropped`/`high_water` (24B) together
in one slot struct — all inside the first 64-byte line. The producer writes those counters on *every
push*; the consumer reads `state` and dereferences `ring` on *every probe*, and under `full_scan`
reads `state` for every slot on every pass. The line ping-pongs between cores.

A trailing `pad[cache_line]` does not help, and reasoning about it is how the mistake survives review:
`alignas(64)` on the struct already separates slot *i* from slot *i+1*. The separation that matters is
*within* the slot.

→ Counters live next to `tail_` in the ring's producer-owned line, which the producer already holds
exclusive on every publish, so the write is free. `{channel, state}` is a consumer-read-mostly line.
Verified with `-Xclang -fdump-record-layouts`, not by inspection.

**2. Single-writer counters use a relaxed store, not an RMW.**
`pushed`/`dropped` have exactly one writer while the slot is `active` — the consumer's `exchange(0)`
in `reclaim_retired` only runs once the slot is `retiring` and the producer is gone. `fetch_add` would
be correct and needlessly expensive.

→ `detail::counter::bump()` is a relaxed load plus a relaxed store, keeping a `lock xadd`
(~15–20 cycles) out of an 18–29 ns push. `add()` remains for the genuinely multi-writer counters.

**3. A backpressured sink must never be able to strand its remainder.**
If `flush()` is reached only when a drain pass moved events, and returns early when nothing is
staged, then a sink holding a partial write has no way to retry it once the traffic stops. The
remainder sits there indefinitely — and it sits there precisely when the far side is in trouble.

→ `sink::write` returns an accepted count and the pipeline retains the remainder; an optional
`on_idle()` is called before parking and on every park timeout.
`test_backpressure.cpp::test_stalled_sink_recovers` holds this: a sink that refuses, then recovers,
with no new events arriving to drive another flush.

**4. Retired slots are reclaimed on every pass, not only when idle.**
Gating reclamation behind the idle path — after an `if (n > 0) continue;` — means it never runs on a
busy pass. A consumer with work to do never goes idle, so retired slots are never published `free` and
new producers cannot register even though slots are logically available. Every such failure is a
producer thread that silently produces nothing at all.

Measured on the churn test (40 waves of 8 producers through 16 slots): **144 of 320 registrations
succeeded**. A churn test that only asserts *registered* producers' events survive will never catch
this — it has to assert that registration itself succeeds.

→ `reclaim_if_pending()` runs on **every** pass. Its gate is an acquire load of a line the consumer
already owns — an L1 hit — and the O(slots) scan behind it happens only when a producer has actually
retired. 320 of 320 after, and the churn test got 2.5× faster. Regression-guarded in
`test_lifetime.cpp`.

---

## The two genuinely new pieces

### Two-level active bitmap (`detail/active_set.hpp`) — done

Up to 64 producers is one word with no summary at all. Above that, a summary word carries one bit per
leaf word, and there is one `active_set` **per consumer shard** so shards never share a written line.

The hot path stays at one contended line even with >64 producers. The reason is worth keeping written
down, because it is the part that is easy to break later:

- **Producer fast path reads only its leaf word** — `fence(seq_cst); if (leaf & bit) return;`.
- **The producer never checks the summary.** If it saw its leaf bit set, then by the Dekker argument
  the consumer's post-`fetch_and` re-check must observe the ring non-empty and re-set the leaf bit.
  `reap()` only clears a summary bit after reading `leaves_[w] == 0`, and a thread sees its own prior
  stores — so the summary cannot be cleared out from under a set leaf bit.
- **Slow path** (`prev_leaf == 0`): unconditional `summary_.fetch_or`. Dekker one level up — the leaf
  `fetch_or` is `seq_cst` (an RMW, hence a full barrier) before the summary op, and `reap()`'s
  summary `fetch_and` is `seq_cst` before its leaf load. Either reap sees the leaf bit and re-sets the
  summary, or the `fetch_or` lands after the clear.
- **Summary repair.** A producer preempted between its leaf and summary writes leaves a non-empty word
  with no summary bit, which `visit()` would never look at. `reap()` sweeps *every* word rather than
  only the ones the summary points at, closing that window for an O(words) read on the idle path.
  The alternative is to let the park timeout cover it, which turns a cheap idle-path read into a
  latency spike whose cause is invisible.
- **Notify** only when the whole shard went empty → non-empty. This is what keeps bitmap writes
  proportional to producer count rather than to throughput.

### Variable-length events (`bytes_channel`, `event.hpp`) — Phase C

A bip-style ring with free-running byte counters over a power-of-two buffer, and **pad-to-wrap**: when
an event won't fit before the wrap point, the producer emits a padding frame filling the tail and
writes the event at offset 0. No event straddles the wrap, so `peek()` returns a contiguous,
frame-aligned span with **zero copy** — the sink writes ring memory directly and there is no staging
buffer on this path at all.

```cpp
struct event_header {              // 8 bytes
    std::uint32_t frame_length;     // total incl. header, multiple of 8, >= 8
    std::uint16_t type;             // frame_type::data | frame_type::padding
    std::uint16_t slack;            // 0..7; payload_length = frame_length - 8 - slack
};
```

Padding frames reach the sink as an explicit, documented wire element (as Aeron does), which keeps
`peek()` O(1) instead of a header walk. `for_each_event(span, fn)` skips them for in-process
decoders.

Partial accept releases **exactly** the sink's accepted count, mid-frame included, and re-offers the
rest from the next byte. The sink never buffers, so memory stays bounded by the rings — this is what
makes backpressure end-to-end rather than deferred into a `pending_` vector.

*Amended when the channel was built.* This paragraph originally said to round the accepted count
**down to a frame boundary** and re-offer the partial frame. That is wrong for the sink this path
exists for: a socket that took a short write has already sent those bytes, and re-offering them sends
them twice. `write(2)` semantics — the count is what is gone — are right for a byte-stream sink, and
cost nothing for a decoding sink, which accepts whole frames anyway. The price is one
consumer-private cursor in `bytes_channel` (`c_next_frame_`, the next frame start at or after head),
so a capped `peek()` still ends batches on a frame boundary even when head is mid-frame.
`test_bytes.cpp` holds it with a sink that takes 7 bytes per call, so nearly every accept ends
mid-frame, and asserts the byte stream it wrote decodes to exactly what was pushed.

**Why fixed and bytes channels differ:** for 32-byte events the staging copy is ~1–2 ns and buys
batching across many rings into one sink call. For a 500-byte log line the copy is real and there are
fewer events per batch, so cross-ring batching matters less than avoiding the copy. Different
regimes, different answers — not an inconsistency, and say so in `DESIGN.md`.

#### The `Channel` parameter is now the seam this needs — done

`basic_pipeline<Channel, Traits>` looked like the extension point that will admit `bytes_channel`. It
was not one, and finding that out at the start of Phase C would have meant choosing under pressure
between forking the pipeline and threading `if constexpr` through five methods. The analysis below is
what the decision was made against; the decision itself is at the end of the section.

**What the pipeline requires of `Channel` today, none of it stated.** The parameter is an
unconstrained `class Channel`, while sinks — the easier of the two to get right — are constrained by
`sink_for`. The actual requirement is a `(std::size_t capacity)` constructor, the typedefs
`value_type` and `batch_type`, and eleven members: `try_push`, `note_drop`, `pop_batch`, `empty_now`,
`size_now`, `pushed`, `dropped`, `high_water`, `take_pushed`, `take_dropped`, `reset_stats`. A channel
missing one of them produces a template error from inside `drain_ring`, which says nothing about the
channel.

**Why `bytes_channel` cannot satisfy it.** Two independent reasons, either one fatal on its own:

- `drain_ring` copies out of the ring into `shard_state::stage`, a `std::vector<value_type>`, and
  `flush` compacts it with a `memmove` sized by `sizeof(value_type)`. The design above is zero-copy
  with **no staging buffer on that path at all**, and the Phase C gate is "no staging copy in the
  profile". The staging model is not an implementation detail of the consumer loop; it is the event
  model, spelled into it.
- `flush` advances `stage_head` by whatever count the sink returned. For a byte batch that count can
  land mid-frame — exactly what the design above forbids, since a partial accept must round **down to
  a frame boundary** before anything is released.

Note also that `options::batch_capacity` is documented in elements and has no meaning at all for a
channel with no staging buffer, while `ring_capacity` is already documented as elements-or-bytes.

**Where the split actually falls.** Channel-agnostic, and worth writing exactly once: the slot
lifetime protocol, the Dekker wakeup handshake, park/wake, `reclaim_retired`, the two-mode bounded
shutdown, stats aggregation. Fixed-channel-specific: `shard_state::stage`/`staged`/`stage_head`,
`drain_ring`, `flush`, and the meaning of `batch_capacity`. The first group is most of `pipeline.hpp`
and it is precisely the code the "things that are easy to get wrong" list is about — a fork would
duplicate the `seq_cst` fence ordering, the consumer-only publish of `free`, the unconditional
pre-park `reclaim_retired`, and the `claiming` intermediate state, and would then have to keep two
copies of each correct under a sanitizer that only runs in CI.

→ **Decided: the policy extraction, not the fork.** `basic_pipeline` gained a third parameter,
`Drain`, defaulting to `staged_drain<Channel, Traits>`; `channel.hpp` states the requirement above as
a concept and `drain.hpp` holds the strategy. Carry this into `DESIGN.md` when it is written.

It was not a close call, and the size of the thing being moved is why: the staging model reached into
exactly five places in a 761-line header — the three `shard_state` fields, `drain_ring`, `flush`, the
pre-park unstick in `idle_work`, and `final_drain`'s bounded retry. A fork would have duplicated the
other ~700 lines, which is the code the "things that are easy to get wrong" list is about, and would
then have needed both copies kept correct under a sanitizer that only runs in CI. The whole cost of
not forking was one policy class.

Three details in the result are worth keeping written down, because each is a place the seam could be
put back in the wrong spot later:

- **`pop_batch` is not in `channel_for`.** It copies into a caller-provided array of `value_type`,
  which presumes both a staging buffer and a fixed element size, so it sits in a second concept,
  `staged_channel`, which is what `staged_drain` asserts rather than what the pipeline asserts. That
  split *is* the seam. `test_ring.cpp` pins it with a channel that satisfies one and not the other,
  plus a channel one member short that satisfies neither — without that negative control, "fixed
  channel satisfies the concept" would be equally true of a vacuous concept.
- **`drain_batch` and `batch_capacity` moved out of `hot_config` into `drain_config`.** Both are
  denominated in whatever the channel counts, so they belong to the thing that interprets them. This
  is the note above about `batch_capacity` being meaningless to a channel with no staging buffer,
  applied.
- **`flush()` returns the accepted count.** It used to return void and the two callers compared
  `staged`/`stage_head` before and after to decide whether anything moved. That worked, but by
  accident: every exit path from `flush` leaves `stage_head` at 0, so from outside the function the
  variable is always 0 and only the change in `staged` carried the signal. Returning the count says
  the same thing directly, and is what a zero-copy strategy will have to return anyway.

**The gate, and how it was actually read.** This is a behaviour-preserving refactor of the measured
hot loop, so the gate was Phase A's throughput phase before and after: `ns/push` unchanged and still
flat from 4 to 32 producers, read as slope and one-sided.

That gate turned out to be unreadable on this machine on the day, and the benchmark's own control
column is what says so. `ns/push (no-signal)` is the raw ring with no pipeline in it — byte-identical
code in both arms — and across five alternating A/B pairs it differed **between the arms by −16% to
+74%**. Any difference in the columns under test was smaller than the noise on code that did not
change. The baseline binary failed the gate outright in three of its five runs, on three different
marginal checks; the refactored binary passed 122/122 in all five.

So the gate was read off the generated code instead, which is a stronger instrument for this
particular question and was available because nothing about the change is data-dependent:

```text
function                     base    new    ordered mnemonic sequence
producer::push               146     146    identical
basic_pipeline::stop         190     190    identical
drain_ring<drain_sink>       173     172    identical (one instruction's encoding wrapped)
```

`drain_ring` is where `staged_drain::take` and `flush` inline to, so that row is the refactored path
itself. The push path and the shutdown path are untouched and prove it. Two producer thread bodies
disassemble identically as well (340 and 330 instructions, zero differences).

**The quiet-machine re-run, and what it did and did not settle.** Three reps on a materially quieter
box — p99 in phase 4 fell from 20–50 µs to 3–6 µs, which is how you know it was quieter. Two of the
three were 122/122; the third tripped the 1-producer validity check at 69.8% success, with its whole
column set visibly degraded, and is a perturbed run rather than a result.

*Settled.* Phase 4 reproduces the recorded table on every statistic that carries a design claim:
bitmap p50 flat at **0.30 µs** from 8 to 64 registered, `probes/pass` **7.99 against 63.94** at 64,
and **16 bitmap writes** on every row of every rep. Phase 5 reproduces too — 1.83–1.95× per doubling
against the ≥1.50 gate, busiest shard at 51.6–52.2% and 26.5–27.1%, and absolute M/s *above* the
recorded figures. The gate criterion itself passes cleanly: `ns/push` does not climb from 4 to 32
producers, 26.3 → 11.7 no-signal and 36.3 → 24.8 with the handshake, falling in all three reps.

*Not settled, and it may not be settleable here.* The **absolute** phase 2 figures do not reproduce,
and the control column is again the reason to blame the machine rather than the change:

```text
producers | ns/push no-signal | ns/push +bitmap | sustained M/s
          | recorded    now   | recorded   now  | recorded   now
4         |     16.3    26.3  |     29.1   36.3 |    333.9  269.5
16        |     13.0    14.5  |     22.0   27.9 |    638.0  543.8
32        |     10.4    11.7  |     22.2   24.8 |    619.1  648.0
```

`no-signal` at 4 producers is ~60% above its recorded value, on the raw ring, which contains none of
the refactored code — and the pipeline columns deviate *less* than that control does. A change cannot
be responsible for a deviation smaller than the one measured on code it never touched.

The honest conclusion is that this is no longer a question about the refactor. **The Phase A absolute
table is a per-machine artifact and this is not that machine any more**, whatever else has changed
about it since. Re-establish the table before reading any absolute figure against it, exactly as the
Phase A gate section already says to do on other hardware. The shape claims — slope, probes/pass,
bitmap writes, shard ratios — are the portable ones, and all of them hold.

Doing this while `fixed_channel` was still the only channel is what made the code-level argument
available at all: with one instantiation, "identical instructions" is a claim about the whole
library rather than about one of two paths through it.

---

## Phases

Each ends at a gate that must pass before the next starts. Check in with the user at each gate.

### Phase A — core, fixed-size, single consumer

- [x] `traits.hpp`, `detail/alloc.hpp`, `detail/counter.hpp`
- [x] `fixed_channel<T>` — runtime capacity; `mask_`/`slots_` duplicated into both the producer and
      consumer lines (read-only, 16 bytes, removes a third line from every operation)
- [x] `detail/active_set.hpp`
- [x] `sink.hpp` — accepted-count concept, `on_idle`/`close` detection, `unsafe_sink` (decision 3)
- [x] `detail/thread.hpp`
- [x] `pipeline.hpp` — slot registry, consumer loop, stop modes, stats (decisions 1, 2 and 4)
- [x] Rings allocated at `register_producer`, not eagerly — an eager constructor commits
      `max_producers × ring_capacity × sizeof(T)` up front, 8 MiB at the defaults, whether or not the
      producers ever appear
- [x] Tests: ring unit + 2-thread stress, ordering/accounting, lifetime churn, backpressure, shutdown
      — 5 suites, all passing, zero warnings, ASan clean
- [x] **Gate:** `bench/` built and its four phases meeting the targets below — **81 checks, 0 failed**

#### Phase A gate targets

Four self-checking phases in one binary, non-zero exit on any violated invariant. The numeric targets
below are for **this machine — 32-core x86-64, clang 21, `-O2`, Release** — and are meaningless on
other hardware; re-establish them before reading a result on anything else.

**1. Correctness under stress.** 16 producers × 200k events, run under both scan policies. Asserts
per-producer sequence numbers arrive strictly increasing (gaps only where a drop was counted),
`pushed + dropped == offered` exactly, a `drain` stop loses nothing, and ring depth never exceeded
capacity. Plus producer churn: 40 waves × 8 producers recycled through the slots, asserting both that
every event from a retired producer is still drained **and that all 320 registrations succeed**.
Pass/fail only — no timing target.

**2. Throughput.** Push cost and overload are measured by **two separate runs**, because they cannot
share one. Push cost comes from paced bursts that fit; overload comes from a saturating loop. Warm-up
discarded, median of 3.

```text
           |     ns/push     |     ns/push     |  sustained M/s
           |    no-signal    |     +bitmap     |
producers  | target     got  | target     got  | target     got
1          |   61.5    14.0  |   99.3    40.1  |    9.9    23.1
4          |   18.5    16.3  |   37.3    29.1  |  107.0   333.9
16         |   19.4    13.0  |   35.4    22.0  |  362.6   638.0
32         |   29.4    10.4  |   41.7    22.2  |  135.8   619.1
```

**Every target beaten**, and sustained throughput by 3–4.5× at 16 and 32 producers.

The column that matters is `ns/push (no-signal)`: **10–16 ns, and it does not climb from 4 to 32
producers.** That is the whole design — a shared tail would show push cost *climbing* as the
contended line migrates between cores. Read it as slope, not as an absolute number, and read it
**one-sided**: cost *falling* as producers are added is the absence of contention, not a regression,
and a symmetric bound would fail the design for succeeding. (The 1-producer figure differs because a
lone producer outruns nothing and spends its time on a ring the consumer is actively draining; it is
not the interesting case.)

`+bitmap` costs ~9–26 ns/push on top: the price of a correct wakeup handshake. It is not free and
should not be reported as though it were.

Two methodology notes, both load-bearing:

- **Push cost cannot be measured on a saturating run.** Once the rings are full a failed `try_push`
  is a load and a compare — several times cheaper than a real push — and at 16 producers against one
  consumer most attempts fail. The column would then report the cost of *not* pushing, and would look
  impressively fast doing it. Measured here on paced bursts instead, with the success rate asserted
  above 99% so an invalid measurement fails rather than misleads.
- **`offered`/`accepted%` are deliberately absent from the table above.** The saturating run counts
  *attempts*, cheap failures included, so its offered figure (~4900 M/s at 32 producers) is not on the
  same yardstick as the target's 767.6 and comparing them would be meaningless. The pair still
  describes the drop policy correctly — 12.5% accepted at 32 producers, the single consumer being the
  ceiling and the surplus dropped by policy, the system behaving as designed — and the benchmark
  prints both.

**3. Backpressure and shutdown** against a deliberately slow sink: drops occur rather than blocking,
memory stays bounded, no producer blocks indefinitely, `abort` returns promptly, and a stalled sink
that later recovers still drains. Pass/fail only.

**4. Scan A/B.** 8 active producers at 100k ev/s each, varying how many idle producers are also
registered.

```text
                   |    p50 us     |  probes/pass  | bitmap writes
registered  scan   | target    got |  target   got | target    got
8           full   |    0.5   0.30 |     8.0  8.00 |    n/a     16
8           bitmap |    0.5   0.30 |     8.0  7.99 |      8     16
16          full   |    1.5   0.40 |    15.9 15.99 |    n/a     16
16          bitmap |    1.2   0.30 |     7.8  7.99 |      8     16
32          full   |    2.2   0.50 |    31.9 31.98 |    n/a     16
32          bitmap |    1.1   0.30 |     7.9  7.99 |      8     16
64          full   |    3.3   0.50 |    63.9 63.94 |    n/a     16
64          bitmap |    1.3   0.30 |     7.9  7.99 |      8     16
```

`got` is 8 active producers at 100k ev/s, 5 reps of 1 s, median per statistic, drop-free throughout.
**Every p50 target is beaten, by 3–5×**, and probes/pass matches to two decimals.

Three things are asserted, and one is deliberately not:

- `probes/pass` for `full_scan` tracks registration (8 → 16 → 32 → 64) while `bitmap` stays flat at
  ~8 regardless. This is the follow-up's claim, measured rather than assumed.
- **16 bitmap writes for 800k events** — two per producer, against a run that offered 800,000.
  Coalescing is the mechanism; this number is how you know it still holds. Before the lazy-clear fix
  the same shape of run wrote the bitmap **582,954** times.

  Two notes on this column. The count is **two** per producer, not one: a streaming producer sets its
  bit once, the consumer clears it on its way to sleep, and the producer sets it again on the next
  event. That is coalescing working, not leaking. And it is **non-zero under `full_scan` too** — the
  `n/a` above — because `scan_policy` here selects the scan *only* and the wakeup handshake runs
  under both. A target of `0` there would presume a design where `full_scan` also drops the
  handshake, which would vary two things at once and is exactly what this A/B refuses to do.
- `full_scan` p50 rises with registration (0.30 → 0.40 → 0.50 → 0.50 µs) while `bitmap` stays flat at
  0.30 throughout. p50 is the column that reproduces across runs, to within one 0.1 µs tick.
- **p99 and p99.9 are not a gate criterion and must not be made one.** Observed directly on two
  consecutive runs of the finished benchmark: `bitmap` p99 at 64 registered went **9.8 µs → 38.0 µs**
  while `full_scan` p99 at 8 registered went **28.3 µs → 7.3 µs**. Roughly 4×, in opposite
  directions, from the same binary minutes apart. The tail here is dominated by OS preemption and
  park/wake latency, both far larger than the scan cost being removed. On this machine, at this
  scale, the bitmap is a median-latency and CPU-efficiency optimisation, not a tail-latency one.
  Report the columns, draw no conclusion from them.

Sharding, `poll()`/`run()` and thread placement landed early with the pipeline (they were cheaper to
build in than to retrofit), but are only lightly tested — Phase B owns proving them, and now does:
`test/test_sharding.cpp` and `bench/sharding.cpp`.

### Phase B — production integration surface

- [x] Two-level `active_set` exercised with >64 producers
- [x] Sharded consumers: contiguous slot ranges, per-shard bitmap and park state on their own lines
- [x] `own_threads == false` + `poll()` / `run()`
- [x] `detail/numa.hpp` (`VirtualAllocExNuma` / `mbind`), first-touch as the portable default
- [x] `options::validate()` wired, `on_error` wired
- [x] Tests: missed-wakeup stress, >64 producers, shard disjointness, externally-driven mode —
      `test/test_sharding.cpp`; node binding and allocator pairing — `test/test_numa.cpp`
- [x] **Gate:** TSan clean on Linux x86_64 **and ARM64**; sharded throughput scales with shard count

#### Two deviations from the plan as written, recorded rather than left to be inferred

**1. The TSan CI legs were pulled forward from Phase D.** This gate cannot be read from a development
machine here — clang rejects `-fsanitize=thread` for `x86_64-pc-windows-msvc` — so for this phase CI
is not a packaging concern, it is the only instrument that can read the gate at all.
`.github/workflows/ci.yml` therefore exists early and holds **three legs only**: Linux x86-64 Release
as a control, and TSan on x86-64 and ARM64. Everything else Phase D lists — clang-tidy and
clang-format gates, MSVC, macOS, the `TRIBUTARY_CACHE_LINE=128` build, the installed-`example/` smoke
test — is still Phase D and still unwritten.

**2. `detail/numa.hpp` was deferred out of the first slice, and has now landed.** It was the one item
here with no correctness argument riding on it: placement is a runtime property of the machine,
`detail::make_aligned` was already the single choke point it plugs into, and no part of the gate
depended on it.

One design decision in it is not obvious and is worth recording, because the obvious shape is the
wrong one. The node is **ambient** — a `thread_local` set by `numa::scoped_node` around an
allocation — rather than a parameter. A parameter cannot reach the allocation that matters most:
`fixed_channel::storage_` is allocated *inside* the channel's constructor, so threading a node into
it means widening the `Channel` contract from `(std::size_t capacity)` to
`(std::size_t capacity, int node)`. That contract is about to be written down as a `channel_for`
concept in Phase C, and NUMA placement is a property of the machine, not of a channel type; encoding
it into the concept every future channel must satisfy is the wrong seam. The ambient scope is
exactly one allocation on the calling thread, which is what keeps it safe.

The second thing it forced: binding is best-effort, so an allocation now comes back either bound
(from `mmap`/`VirtualAllocExNuma`) or ordinary (from `::operator new`), and **which one is not
recoverable from the pointer**. Every owner therefore carries the flag — this is why
`aligned_deleter` is stateful. Freeing a bound block through `::operator delete` is undefined and
silent, so `test_numa.cpp` runs a full pipeline on a bound node specifically to put the pairing under
ASan and TSan. The flag lands in `_Compressed_pair`'s existing padding, so `producer_slot` is still
`sizeof=64` with all fields in bytes 0–23 — decision 1 above is intact, verified with the layout
dump rather than by reading the struct.

#### Sharded throughput — the half of the gate that can be measured locally

`bench/sharding.cpp`, phase 5, on the same 32-core x86-64 / clang 21 / `-O2` Release machine as the
Phase A targets:

```text
shards  producers/shard | sustained M/s   vs 1 shard | busiest shard
1       8               |         25.00       1.00x  |       100.0%
2       4               |         49.51       1.98x  |        50.8%
4       2               |         96.86       3.87x  |        25.9%
```

Gated at **≥1.5× per doubling**. Perfect 2× was never available — the rings, the bitmap and the
producers are shared work that does not halve — so a symmetric target would fail the design for being
imperfect rather than for being wrong. `busiest shard` is reported beside it because scaling measured
on an unbalanced run would be measuring the imbalance.

The sink cost is the load-bearing choice here, and it is the same methodological rule as the scan
A/B's one level up: **measure the mechanism in the regime it exists for.** Sharding helps when the
*sink*, not the queue, is the bottleneck. Against the near-free sink the other phases use, one
consumer already outruns eight saturating producers, the shard column comes out flat, and the phase
reports a true number that reads as "sharding does not work". Phase 5's sink therefore carries a
deliberate fixed per-event cost — which is also why its M/s figures are **not** throughput figures
for the library. Phase 2 has those.

#### TSan — the half of the gate only CI can read

Run against `6184cf8`, clang 18.1.3, `RelWithDebInfo`, `TSAN_OPTIONS=halt_on_error=1 exitcode=66`:

```text
leg                 result                    slowest suites
linux-x64-release   6/6 passed  (control)
linux-x64-tsan      6/6 passed
linux-arm64-tsan    6/6 passed  28.9 s total  test_sharding 16.0 s, test_pipeline 11.4 s
```

**Clean on the first real run, on both architectures.** Three things about reading this result:

- **ARM64 is the leg that counts**, and it is the one that had never been run. x86 is TSO and
  reorders exactly one pair, StoreLoad — the pair the Dekker handshake in `active_set.hpp` exists to
  survive — so a green x86 run is not evidence about the ordering argument. aarch64 is.
- `halt_on_error=1 exitcode=66` is what makes the leg mean anything. Without it TSan prints its
  report and the process still exits 0, ctest passes, and the gate silently asserts nothing.
- The suites really ran under the sanitizer rather than being skipped: the binaries CI linked carry
  the `_thread` suffix `TRIBUTARY_SAN_SUFFIX` adds, and `test_sharding` — the missed-wakeup and
  >64-producer stress — took 16.0 s of the 28.9 s.

The anticipated failure mode did not appear: TSan's `std::atomic_thread_fence` modelling is
conservative, and a report against the `seq_cst` fence in `active_set::signal` would have needed
reading against the argument there before being believed. Nothing to read.

### Phase C — variable-length events

- [x] Decide the drain seam **first**, while `fixed_channel` is still the only channel. Done: the
  `drain_strategy` extraction, as `channel.hpp` (`channel_for`, `staged_channel`) and `drain.hpp`
  (`drain_config`, `staged_drain`), with `Drain` as `basic_pipeline`'s third parameter. See "The
  `Channel` parameter is now the seam this needs" above for the decision, the gate, and the one
  thing still owed on it.
- [x] **Close the two remaining holes in that seam**, on the same argument and for the same reason:
  they are cheap now and get expensive the moment `bytes_channel` exists. Reading the merged code
  against what `bytes_channel` needs turned up two places the seam still did not admit it.

  **The producer handle had no zero-copy path.** `push` copies; the whole point of this phase is
  writing into ring memory. `claimable_channel` is now the producer-side sibling of
  `staged_channel` — the two are the ends of the same avoid-a-copy argument, and a channel may
  satisfy either, both or neither. `producer::try_claim`/`commit` are constrained on it.

  Two things in there are load-bearing. **`commit` carries the wakeup signal, not `try_claim`**:
  the signal must follow the release-store that publishes the event, and for a claim that store is
  at commit. And both members are **member templates with a defaulted parameter**, because a plain
  member returning `typename Channel::claim_type` has its declaration instantiated with the class,
  which would make merely naming `basic_pipeline<fixed_channel<T>>` a hard error.

  `claim_type` is channel-defined rather than a bare span, so `bytes_channel` can carry back the
  frame offset or the padding frame it had to emit. There is no `abort`: an uncommitted claim
  publishes nothing. Add one only if pad-to-wrap turns out to need unwinding.

  **`pending()`/`flush()` are handed no channel, and a zero-copy strategy owns no buffer.** The
  obvious fix — widen the concept — is wrong, because the pipeline does not know which channel is
  owed at idle time either and would have to scan. **No interface change.** Instead two behavioural
  rules, stated in `drain.hpp` and exercised by `test_seam.cpp`:

  1. *Cache the channel you are owed a retry on.* The pointer cannot dangle, and the argument is
     the interesting part: `reclaim_retired` publishes a slot `free` only after finding its ring
     empty, and a zero-copy strategy is owed a retry exactly when it has released nothing — so the
     ring is non-empty and the slot cannot be reclaimed underneath it. An invariant that already
     had to hold for another reason turns out to carry this one too.
  2. *Once the sink refuses within a pass, stop offering until a flush succeeds*, so at most one
     channel is ever owed. This is about shutdown honesty, not politeness: `final_drain` retries
     `flush()` alone, so a second owed ring would go out unreported and break the promise that a
     `drain` stop loses nothing and says so when it did not.

  **Gate:** the same code-level instrument the drain seam used, and it reads clean —
  `producer::push`, `drain_ring`, `stop` and `register_producer` all have identical ordered
  mnemonic sequences against `main`, and the bench TU's total `.text` is byte-for-byte 50106 in
  both. The change is additive. `test_seam.cpp` stands a variable-length channel and a zero-copy
  strategy up in place of the shipped pair and runs a real pipeline through them, so the seam is
  known to work rather than hoped to.
- [x] `event.hpp`, `bytes_channel`, `zero_copy_drain`, `bytes_pipeline`; zero-copy
  `try_claim`/`commit`; exact-count partial release (amended from frame-boundary rounding — see
  "Variable-length events" above).

  Four decisions in it that are not obvious from the code alone:

  **`try_claim` writes nothing.** The padding frame a wrap needs and the data frame's header are both
  written by `commit`, immediately before the release store. An abandoned claim leaves no trace, so
  `claimable_channel`'s deliberate lack of `abort` still holds: the case it anticipated, a channel
  that pads eagerly, did not arise.

  **The largest frame is half the ring.** With pad-to-wrap a frame needs contiguous space, and on an
  empty ring with head at offset *o* the longest contiguous run is max(*o*, capacity − *o*) ≥
  capacity/2. Anything up to half always fits eventually; anything larger could be refused forever
  on an empty ring, so it is refused always and counted as a drop. Tested at every head offset.

  **`zero_copy_drain::take` retries the ring it is owed.** Rule 2 forbids offering *other* rings
  while one is owed, not retrying that one. Returning 0 for it as well was correct and slow: a
  short write waited out the consumer's whole spin-and-yield ladder before the idle path retried it.

  **A flush that frees ring memory is consumption.** `consumed` was bumped only from `take`, which
  for `staged_drain` is all of it. A zero-copy `flush` releases ring memory itself, and the first
  run under-counted by exactly those bytes (32769 of 65536). The pipeline now routes every flush
  through `flush_drain`, which also counts it when the strategy declares `flush_releases_ring`.
  For `staged_drain` that is an `if constexpr` on false: `test_pipeline.cpp` compiles to identical
  code against `main` — 533 functions, none differing once assembler comments are stripped.

  Units: `pushed`/`dropped` stay in events; `consumed`, `high_water`, `ring_capacity` and
  `drain_batch` are in bytes for a `bytes_pipeline`. `batch_capacity` is unused there.
- [x] Tests (`test_bytes.cpp`, 83 checks): wrap-with-padding, exact payload round-trip, zero-length
  and maximum-size events, slack zeroing, abandoned claims, full-and-recover, randomised capped peeks
  with short accepts, a two-thread stress, and through a pipeline: six producers decoded in the
  sink, a 7-bytes-per-call sink, a stalled sink that recovers, and oversized events as counted
  drops. Mutation-checked: an unaligned peek cap, frame-boundary rounding, unzeroed slack and a
  missing padding header each fail the suite.
- [x] A `bytes` phase in `bench/` (`bench/bytes.cpp`, Phase 6, runnable standalone via
  `tributary_bench bytes`), so the gate's profile has something representative to run without mixing
  `staged_drain` from Phases 1–5 into the sample set. Part 1 validates framing, exact byte/event
  accounting, and per-producer order across 8 producers × 50k mixed 64–512 B events through
  `for_each_event`; Part 2 sweeps 4 saturating producers (`try_claim`/`commit`, 1 MiB rings, 64 KiB
  drain cap) across fixed and mixed payload sizes (67 checks, 0 failed):

  ```text
  payload       | offered M/s  accepted | sustained M/s  wire GiB/s | avg batch KiB
  --------------+-----------------------+---------------------------+--------------
  64 B          |      230.70     99.1% |        227.16       15.23 |           1.8
  256 B         |      288.19     73.4% |        211.48       52.01 |          14.6
  512 B         |      297.94     57.7% |        176.96       85.72 |          21.6
  1024 B        |      246.53     41.6% |         94.50       90.83 |          19.9
  mixed 64..512 |      576.75      8.5% |         47.59       13.23 |          30.5
  ```

  Measured on 24-thread x86-64, clang 23.1.6, `-O3`, Release.
- [x] **Gate:** ASan + TSan clean; no staging copy in the profile. *ASan:* `test_bytes` and
  `test_seam` are clean under clang ASan on Windows; it is not in CI yet. *TSan:* clean on both
  legs, first run, against `18dd420` (PR #6) with the Phase B configuration — clang 18.1.3,
  `RelWithDebInfo`, `halt_on_error=1 exitcode=66`. 9/9 suites on each; `test_bytes` took 1.36 s on
  arm64 and 1.22 s on x64, and its binary carries the `_thread` suffix, so it ran under the
  sanitizer rather than being skipped. This is the first time `bytes_channel`'s acquire/release
  pairs on `head_`/`tail_`, the consumer-private frame cursor, and the now-atomic test-sink counters
  met a race detector, and the arm64 leg is the one that could have disagreed. *Profile:* taken at
  2 kHz against `tributary_bench bytes` (`RelWithDebInfo` with CodeView PDB, symbolized with
  `llvm-symbolizer --inlines`, 107,499 total samples: 11,871 consumer, 47,416 producer) and paired
  with `llvm-objdump` on `bytes.cpp.obj`:
  - **Zero staging copies in the consumer profile (0 / 11,871 consumer samples)** in `memcpy`,
    `memmove`, `memset`, `staged_drain`, `pop_batch`, or any allocator, and `llvm-objdump` confirms
    zero calls to `memcpy`, `memmove`, or `memset` anywhere in the consumer drain path.
  - Consumer CPU breakdown: **53.9%** in `bytes_channel::peek` (49.2% at `bytes_channel.hpp:238`,
    the capping header-walk loop when a ring builds >64 KiB backlog), **37.5%** in
    `wire_sink::write` (the sink's own sampled touch), **6.2%** in atomic loads (`tail_` / active
    bitmap), and **2.4%** across `read_header`, `zero_copy_drain`, `head_` store, and OS wait/yield.
  - That 49.2% in `peek`'s capping walk explains the `mixed 64..512` row above: at constant payload
    size the hardware stride prefetcher predicts the header walk, whereas variable lengths turn it
    into a data-dependent pointer chase once the ring backs up past `drain_batch`. A real
    observation from taking the profile rather than arguing from construction.

### Phase D — packaging, CI, docs

- [x] Install rules, export set, `tributary-config.cmake`, generated `version.hpp`
  (`cmake/version.hpp.in` installed to `include/tributary/version.hpp`, `CMakeLists.txt`)
- [x] `example/` built against the **installed** package as a CI smoke test (`example/CMakeLists.txt`,
  `example/main.cpp` exercising `version.hpp`, `pipeline<T>`, and `bytes_pipeline<>`; verified
  locally via `cmake --install` + `find_package(tributary CONFIG REQUIRED)`)
- [x] CI (`.github/workflows/ci.yml`): ubuntu-24.04 (`gcc-14`, `clang`) Release / ASan+UBSan / TSan /
  `TRIBUTARY_CACHE_LINE=128`; ubuntu-24.04-arm Release / TSan; windows-2022 (MSVC, `clang-cl`,
  `clang++` ASan); macos-14 Release / TSan; installed-`example/` smoke test; `clang-format` and
  `clang-tidy` gates. Locally verified: MSVC `cl.exe` (9/9, zero warnings after `/wd4324` for
  intentional `alignas(cache_line)` padding), `clang-cl` (zero warnings), `TRIBUTARY_CACHE_LINE=128`
  (9/9, zero warnings), `clang-format --dry-run --Werror`, and `clang-tidy` across all 9 test
  instantiations (0 warnings in `include/tributary/`).
- [x] **Reconcile `.clang-format` first**, in a single formatting-only commit with no behaviour
  change (`fdadcf1` on `feat/phase-d`): added `IndentPPDirectives: AfterHash` (`PPIndentWidth: 2`),
  set `SpaceAfterTemplateKeyword: true` to match the codebase style, separated `<windows.h>` from
  `<processthreadsapi.h>` in `detail/thread.hpp`, and formatted `include/`, `test/`, and `bench/`.
- [x] `docs/DESIGN.md` — ordering arguments, the two-level bitmap proof, the four silent-failure
  decisions, the `Drain` seam and fixed-vs-bytes tradeoffs, ambient NUMA placement, ABI tagging, and
  "when the mutex wins".

---

## Non-goals

Multi-consumer *per ring* (the SPSC discipline is the design), global ordering across producers,
overwrite-oldest (needs sequence-numbered slots and reader validation — a different data structure),
and serialization/schema. Callers own their wire format above the frame header.

### Generics deliberately not added

The library is already generic where genericity pays: `fixed_channel<T, Traits>`,
`basic_pipeline<Channel, Traits>`, `Traits::collect_stats` compiling every counter down to nothing,
and duck-typed sinks behind `sink_for`/`has_on_idle`/`has_close`. The candidates below were considered
and rejected, and the one seam that *is* missing is the `Channel` drain path above — not any of these.

- **`scan_policy`/`full_policy` as template parameters.** The scan branch runs once per drain pass,
  amortised over up to `drain_batch` events; the full-policy branch is reached only after a push has
  already failed. Both are perfectly predicted. The price is two instantiations of the consumer loop —
  icache pressure on the exact loop being optimised — plus the loss of runtime reconfiguration and of
  the single-binary alternating A/B the benchmark methodology requires.
- **Compile-time `ring_capacity`/`drain_batch`.** Would fold the mask to a constant, but runtime
  sizing is a stated purpose of this library (see Context). Giving up a design goal to save a mask op
  is the wrong direction.
- **Allocator or NUMA placement as a template parameter.** `detail::make_aligned` is already the
  single choke point through which `numa.hpp` can swap in node-bound pages without touching a call
  site. Placement is a runtime property of the machine; `options::numa_node` is the right axis.
- **Type-erasing the sink behind a virtual `write`.** The indirect call amortises over a whole batch,
  so it is nearly free — but what it buys is a compile firewall and ABI stability, and this is a
  header-only library whose ABI tag already turns a mismatch into a link error. Nothing to buy.
- **Heterogeneous sinks per shard.** `start()` currently requires one sink *type* across all shards.
  A real but small generalisation with no known caller; leave it open rather than building it
  speculatively.
