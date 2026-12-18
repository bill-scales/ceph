# The Arena: a Regional Pool Memory Allocator

This document is the design of `ceph::oob::Arena`. It replaces the buddy allocator in `src/common/oob_arena.{h,cc}`, keeps the class name and most of its method names, and adds the memory that peers may read and write by RDMA (the EC gather buffers that `rdma-component-design.md` used to give to a separate pool of gather windows). How the RDMA layer uses it is in section 14 of `rdma-component-design.md`. The namespace and file names here are those of the prototype; `rdma-component-design.md` section 6 moves the class to `src/rdma/rdma_arena.{h,cc}` in the `ceph::rdma` namespace, and nothing else about it changes.

---

## 1. Background

The Arena is one pool of pinned memory (hugepages where the daemon allows them) from which every buffer of the out-of-band transfer path is taken: staging buffers, pull targets, BlueStore read targets, EC gather buffers and the RGW buffers of the cuObject server and of `rgw::rdma::rc::Service`. It is a regional pool allocator: the pool is cut into large **regions**, and the unit of RDMA key management is the region.

### 1.1 RDMA Access Modes & The Late-Landing Hazard

1. **Access Modes**:
   - Buffers in the pool can be the source or target of locally initiated RDMA operations (read, write), or of remotely initiated RDMA operations (a peer reads from or writes into the buffer).
2. **Retried Transmission Hazard**:
   - Where the transport can deliver a late duplicate of an operation that already completed (RUDI, reliable unordered delivery with retransmission that keeps no connection state), a packet from an earlier transmission can reach the buffer after the high-level operation is over.
   - **For a buffer that a peer reads or writes (a remote registration), the late packet can be a read as well as a write.** If the buffer has been given to a new allocation by then, a late write silently corrupts it, and a late read exposes its new contents. So a re-key is needed for read tokens as well as write tokens.
   - **A local buffer is different.** A buffer that this process's own RDMA reads or writes is never touched again once that operation completes, is cancelled (`fi_cancel()`) or is ended by closing the initiator. It needs no re-key and no quarantine, and can be reused as soon as the completion, the cancel or the close is seen (`rdma-component-design.md` 3.4.4.11).

### 1.2 Evaluation of Solutions for Late-Landing Data

#### Approach 1: Time-Based Buffer Quarantine (Rejected)
- **Concept**: hold a freed buffer for a time $T_{\text{drain}}$ after the RDMA completes.
- **Why Rejected**: $T_{\text{drain}}$ must exceed the worst-case time for in-flight data to drain, which depends on fabric topology, NIC retransmission timeouts, congestion control, pause frames and switch delays, and cannot be calculated. Too short a value corrupts data on a rare congested path; too long a value strands memory.

#### Approach 2: Hardware Key Invalidation by Re-Registration (Chosen)
- **Concept**: invalidate the remote key of the memory and issue a new one. A late packet that carries the old key is dropped by the receiving NIC.
- **Advantage**: a hardware-enforced guarantee, not a timing assumption.

#### What remains of a time bound
The Arena does not hold a freed buffer for a time. It does need to be told **when the peer's RDMA is over**, because a rekey must not cut off a write that is still legitimately in flight (it would error the peer's endpoint), and whether it ended cleanly. The caller knows that moment: it is the reply, or, where there is no reply, a failure outcome. It tells the Arena with `remote_rdma_complete(slice, outcome)` (7.4) with no time argument.

---

### 1.3 Why Memory Registration is Managed at the Region Level

Registration and re-registration (`ibv_reg_mr` / `ibv_rereg_mr`, `fi_mr_reg`, and so on) costs kernel and PCIe time that grows with the size registered. Doing it for each buffer would be too slow. Three granularities were considered:

#### Alternative A: Whole-Pool Rotating Keys
- Register the whole pool, and rotate the key handed to allocations.
- **Cons**: the cost of one re-registration is proportional to the pool (for example 2 GB), which gives long stalls compared with re-registering a region.

#### Alternative B: Overlapping Sliding Regions
- Overlapping regions with stepped offsets, so that a request can use space across a boundary.
- **Cons**: every byte belongs to more than one registration, so re-keying work doubles, and the locking and block ownership are complicated.

#### Chosen: Disjoint Non-Overlapping Regions
- The re-key cost is $O(\text{region\_size})$ and is spread over many allocations. The rekey runs on a background thread and, with hugepages, a region of a few hundred MB takes little time, so it is not on the allocation path.
- Each region is an independent state machine with its own lock and bitmaps.
- A region that never had a buffer for a peer in its cycle needs no re-key at all (the fast path).

#### Two kinds of registration
- **Local registration**: one registration of the whole pool for each transport backend, made by the backend as it is today, kept for the life of the pool and never re-keyed. It covers every local RDMA the backend posts, so a re-key can never fail a local operation in flight. Under libfabric's `FI_MR_ENDPOINT` it is registered **once for each initiator** (each thread's endpoint) and bound to it; without that mode, once on the domain (`rdma-component-design.md` 3.7.4, "Registrations by endpoint").
- **Remote registration**: one registration of each region, with remote write and remote read access, made through a `RegionProvider` of the lending backend (7.6), bound to the one target endpoint of the process under `FI_MR_ENDPOINT`. For cuObject, the registration is a DC-target memory region on the target's protection domain, not bound to an endpoint. **Only these are re-keyed.** A reset of an initiator (a cut-off) never touches them. The key of a region gives a peer access to every buffer in that region. For libfabric this is accepted because only trusted OSD processes read and write remotely; for a cuObject DC target, access is granted to whoever holds `cuobj_dc_key`, so the cluster configuration should change the default key.

---

### 1.4 Concurrency Modes

There is one Arena in a process. It has two ways to choose the region that a thread allocates from, and a limit that decides which way a thread gets:

1. **Shared** (`MODE_SHARED_ACTIVE_REGION`): all threads share one active region. For many threads that make infrequent, large allocations (RGW; OSD threads beyond the limit).
2. **Per-thread** (`MODE_PER_THREAD_ACTIVE_REGION`): a thread has its own active region, so that its allocations do not contend for a lock (Crimson reactors, and other threads that allocate often).

A thread's mode is chosen at its first allocation (7.7). The allocation algorithm, the data structures and the free path are the same in both.

---

## 2. Configuration

Everything dimensional is set at `create()`. The example values (2 GB, 256 MB regions, 64 MB) are those of the **RGW client**. The OSD takes a smaller maximum allocation and a smaller region size, so that it has more regions.

| Parameter | RGW client (example) | OSD (to be chosen) | Description |
| :--- | :--- | :--- | :--- |
| `size` | 2 GB | `oob_memory` | Total size of the pool. Rounded down to a multiple of 4 MiB. |
| `region_size` | 256 MB | smaller | Size of a region. A multiple of 4 MiB, so a region is a whole number of 64-word bitmaps and starts on a hugepage boundary. The last region may be shorter. If `size` is smaller than one region, the pool is one region. |
| `max_alloc` | 64 MB | smaller | The largest allocation. At most `region_size`. |
| `per_thread_limit` | 0 (all shared) | set at init, at least 2 less than the number of regions | The number of threads that may have a region of their own (7.7). |
| `remote_bytes_max` | not used | `rdma_lent_bytes_max` | The most that may be allocated with `remote_rdma` and not yet completed (7.3, 7.4). |
| `key_quarantine` | not used | from the backend | How long a region is held out when it cannot be re-keyed (4, `COOLING`). |
| `miss_limit` | 4 | 4 | Consecutive misses on a fragmented region before it is retired (7.3). |

Fixed: the block size, `BLOCK = 64 KiB`. It is the unit of allocation, and the only reason is that RDMA smaller than that gains nothing.

`create()` fails with an error string when `region_size` is not a multiple of 4 MiB, `max_alloc` is more than `region_size`, `per_thread_limit + 2` is more than the number of regions, or the memory cannot be mapped.

---

## 3. High-Level Architecture & Out-of-Band Metadata

### 3.1 Backing Memory Independence & Out-of-Band Rationale
The Arena does not touch the memory it manages. The pool can be provisioned from:
1. **Host DRAM**: pinned hugepages registered for RDMA.
2. **Device or remote memory**: an NVMe controller memory buffer (CMB), GPU memory, or CXL memory.

So all bookkeeping (bitmaps, counters, locks) is in host DRAM, apart from the pool. A CPU does not read headers across a PCIe bus, and the metadata is compact enough to stay in cache.

### 3.2 Buffer Descriptors & Address Derivation
A buffer is named by a **slice**: `offset` from the base of the pool, and `len`. The `len` of the slice that `alloc()` returns is the length that was asked for; the space taken is that length rounded up to a multiple of `BLOCK`. Everything else is calculated:

$$\text{region\_id} = \lfloor \text{offset} / \text{region\_size} \rfloor \qquad \text{block\_index} = \lfloor (\text{offset} \bmod \text{region\_size}) / \text{BLOCK} \rfloor$$
$$\text{block\_count} = \lceil \text{len} / \text{BLOCK} \rceil \qquad \text{extent} = \text{block\_count} \times \text{BLOCK}$$

A `free()` rounds `len` up in the same way, so the slice that `alloc()` returned, and the slice that `hold()` returned (whose `len` is the extent), both free the same space.

```
       Host DRAM                                           Pool memory (pinned hugepages)
┌───────────────────────────────────────┐            ┌─────────────────────────────────────────┐
│ Arena                                 │            │ Region 0 [Active - thread 0]            │
│  - cfg, mode, per-thread count        │            │  ├── [buffer 64 KB, local]              │
│  - Shared Active ID (shared mode)     │            │  └── [free space]                       │
│  - Global lock (rollover, claiming)   │            ├─────────────────────────────────────────┤
│  - Region table [0..N-1]              │            │ Region 1 [Active - shared]              │
│  - Background worker: rekey, cooling  │            │  ├── [buffer 4 MB, for a peer]          │
│                                       │            │  └── [free space]                       │
├───────────────────────────────────────┤            ├─────────────────────────────────────────┤
│ Thread-local slot (per thread):       │            │ Region 2 [Pending_Rekey]                │
│  - region id, per-thread or shared    │            │  └── [waiting for in-flight buffers]    │
├───────────────────────────────────────┤            ├─────────────────────────────────────────┤
│ Region metadata:                      │            │ Region 3 [Rekeying]                     │
│  - state, lock                        │            │  └── [worker re-keys the registration]  │
│  - has_remote_rdma, inflight_count    │            ├─────────────────────────────────────────┤
│  - occupied/alloc/start/remote/       │            │ Regions 4..7 [Idle]                     │
│    inflight bitmaps                   │            │  └── [available]                        │
│  - refs[] per allocation              │            │                                         │
│  - remote registration (key)          │            └─────────────────────────────────────────┘
└───────────────────────────────────────┘
```

---

## 4. Region State Machine & Lifecycle

```mermaid
stateDiagram-v2
    [*] --> Idle: create() (remote registration made by set_remote_provider())
    Idle --> Active: chosen when a thread's region (or the shared region) is retired

    Active --> Idle: rollover, inflight_count == 0, has_remote_rdma == false (fast path)
    Active --> Idle: rollover, inflight_count == 0, has_remote_rdma, not marked for re-key
    Active --> Rekeying: rollover, inflight_count == 0, has_remote_rdma, marked for re-key
    Active --> Pending_Rekey: rollover, inflight_count > 0

    Pending_Rekey --> Rekeying: last completion/free takes inflight_count to 0, marked for re-key
    Pending_Rekey --> Idle: last completion/free takes inflight_count to 0, not marked

    Rekeying --> Idle: worker re-keys the registration
    Rekeying --> Rekeying: -EINPROGRESS, worker retries after a backoff
    Rekeying --> Cooling: re-key failed (-EOPNOTSUPP or other)
    Cooling --> Idle: key_quarantine has passed
```

### State Definitions

1. **`IDLE`**: ready to become active. May hold surviving allocations from earlier cycles. A buffer freed in this state is free at once, and usable when the region next becomes active.

2. **`ACTIVE`**: the region that threads allocate from. Active from its first allocation in `roll_over()`.
   - Shared mode: one region is the shared active region.
   - Per-thread mode: each thread that has a region of its own has one active region. The shared active region exists in addition (for threads beyond the limit).
   - Records `has_remote_rdma` (set when `remote_token()` is called) and `inflight_count`.
   - **Active-free rule**: a buffer freed while its region is `ACTIVE` leaves `occupied_mask` but **stays in `alloc_mask`**, so it cannot be allocated again in this cycle. This is what makes a late duplicate harmless (a freed buffer's memory is not reused until the region has been re-keyed, or never held a remote buffer).

3. **`PENDING_REKEY`**: the region has been retired (full or miss limit reached), but holds buffers that are still in flight (`inflight_count > 0`), whether or not a token was issued yet. No new allocations. When `inflight_count` reaches 0 (via `remote_rdma_complete()` or `free()` of buffers with no token), the region goes to `REKEYING` if marked, or straight to `IDLE` if unmarked.

4. **`REKEYING`**: every in-flight buffer of the cycle is over. The worker re-keys the region's remote registration, so that the old key stops working and a new one is issued, and then the region becomes `IDLE`, without waiting for surviving local buffers still held to be freed.

5. **`COOLING`**: the re-key failed and the old key may still work (the provider handed back the old key, or an error). The region is held out for `key_quarantine`, and then becomes `IDLE`. This is the one place where a time hold remains. It is an exceptional path, and counts in `rekey_failures` with a log line.

---

## 5. Analysis of Allocation Strategies within a Region

Allocations that survive from earlier cycles are scattered over a region when it becomes active, so the allocator must find free runs between them and must also keep the active-free rule.

### Alternative 1: Monotonic Bump-Pointer
- **Infeasible**: it cannot skip a live buffer, or use a hole that was freed while the region was idle.

### Alternative 2: Triple-Bitmap Allocator *(Chosen)*

A region of $M$ blocks ($M = \text{region\_size} / \text{BLOCK}$, for example 4,096 for 256 MB) has three bit masks, and an array of reference counts:

1. **`occupied_mask`**: 1 if the block belongs to a live allocation.
2. **`alloc_mask`**: 1 if the block is unavailable in the current cycle (live, or freed in this cycle).
3. **`start_mask`**: 1 at the first block of each live allocation. It lets a pointer into the middle of a buffer find the buffer (`hold()`), lets `free()` check what it is given, and, with `occupied_mask`, gives the extent of an allocation: from its start bit up to the next start bit, the first block that is not occupied, or the end of the region.
4. **`refs[]`**: a `uint16_t` for each block, used at the start block of an allocation. Every allocation is reference counted (7.5).

Blocks beyond the end of a short last region are set in `occupied_mask` and `alloc_mask` for good, and the extent of an allocation never goes past the real end.

#### Operation
- **Activation (`IDLE` $\to$ `ACTIVE`)**: `alloc_mask = occupied_mask`; `has_remote_rdma = false`; `inflight_count = 0`; `misses = 0`. Space freed while the region was idle or being re-keyed is free at once; space freed while it was active is free now too; survivors stay protected.
- **`alloc(len)`**: take $K = \lceil len / \text{BLOCK} \rceil$ blocks by **first fit** in `alloc_mask` (a scan of at most $M/64$ words, with `std::countr_zero`), set them in `alloc_mask` and `occupied_mask`, set the start bit, set `refs = 1`, set the `inflight_mask` bit, and increment `inflight_count`.
- **`remote_token(slice, ofs, len)`**: sets `has_remote_rdma = true` and `remote_mask` bit if clear, reserves remote bytes.
- **`free`**: drop one reference. At zero, clear the blocks in `occupied_mask` and the start bit, and leave `alloc_mask` alone. If the buffer has no `remote_mask` bit, clear its `inflight_mask` bit and decrement `inflight_count`.
- **`remote_rdma_complete(slice, outcome)`**: clear `inflight_mask` bit; if `remote_mask` bit was set, clear it, release remote bytes, and record whether this RDMA needs a re-key (`needs_rekey_mark` on `outcome == FAILED` or `needs_rekey()`, 7.4); decrement `inflight_count`; if it reaches 0 in `PENDING_REKEY`, go on (4).

First fit is used, and not next-fit from a cursor, because a cursor loses the holes before it. The scan is one pass over the words of the region, so it is cheap.

#### Pros
- The active-free rule is a bit-mask copy at activation.
- No internal fragmentation beyond the rounding to 64 KiB.
- The masks of a region are small (512 bytes each for 4,096 blocks), and fit in cache.
- 64-bit word operations test 4 MB per instruction.

### Alternative 3: Buddy Allocator with Quarantine List
- Up to 50% waste from power-of-two sizes, and coalescing, and it does nothing about keys. (This is the allocator that this design replaces; note that it also rounded every request up to at least 1 MiB.)

### Alternative 4: Free-Range / Interval Tree with Quarantine Queue
- Needs heap nodes in host memory, with the latency and lock contention that brings.

---

## 6. Comprehensive Strategy Comparison

| Metric / Feature | Bump-Pointer | Buddy with Quarantine | Interval Tree with Quarantine | Triple-Bitmap (Chosen) |
| :--- | :--- | :--- | :--- | :--- |
| **Surviving allocations** | No | Yes | Yes | **Yes** |
| **Active-free rule** | N/A | queue + coalesce | queue + coalesce | **Native ($O(1)$ mask copy)** |
| **Allocation time** | $O(1)$ | $O(\log N)$ | $O(\log R)$ | **$O(\text{words}) \approx O(1)$** |
| **Free time** | $O(1)$ | $O(1)$ | $O(1)$ | **$O(\text{blocks}/64)$ bit clear** |
| **Internal fragmentation** | 0% | up to 50% | 0% | **rounding to 64 KiB only** |
| **Metadata (DRAM)** | ~32 B | ~8 KB | variable | **~1.5 KB of bitmaps and 8 KB of reference counts for a 256 MB region** |
| **Re-key fit** | Poor | Complex | Complex | **Optimal (region-level)** |

---

## 7. Recommended Solution & Detailed Design

The code in this section is the design in C++, not the final source. Locks are `ceph::mutex` (made with `ceph::make_mutex`), counters are `std::atomic`.

### 7.1 Public interface

```cpp
namespace ceph::oob {

struct ArenaConfig {
  uint64_t size = 0;
  uint64_t region_size = 256 << 20;
  uint64_t max_alloc = 64 << 20;
  unsigned per_thread_limit = 0;            ///< 0: every thread is shared
  uint64_t remote_bytes_max = UINT64_MAX;
  ceph::timespan key_quarantine = {};
  unsigned miss_limit = 4;
};

enum class outcome_t { CLEAN, FAILED };

class Arena : public std::enable_shared_from_this<Arena> {
public:
  static constexpr uint64_t BLOCK = 64 << 10;

  struct slice_t {
    uint64_t offset = 0;
    uint64_t len = 0;                       ///< from alloc(): the length asked for.  From hold(): the whole extent.
    explicit operator bool() const { return len != 0; }
  };

  /// Maps the pool (2 MiB aligned, MADV_DONTFORK, outside the heap, as today) and builds the regions.
  static std::shared_ptr<Arena> create(const ArenaConfig& cfg, std::string* err);
  ~Arena();                                 ///< stops the worker, deregisters the regions, unmaps

  char*    base() const;
  uint64_t size() const;
  char*    ptr(const slice_t& s) const { return base() + s.offset; }
  uint64_t min_alloc() const { return BLOCK; }
  uint64_t max_alloc() const;

  /// `len` rounded up to a multiple of BLOCK; 0 where alloc() would refuse it
  /// (len < BLOCK or len > max_alloc()).
  uint64_t round(uint64_t len) const;

  /// Allocates len bytes (BLOCK <= len <= max_alloc()). The space taken is round(len); the
  /// slice has len = len.  Empty slice on failure, with *err = -EINVAL (size out of range),
  /// -ENOMEM (no space). All allocations start as ordinary in-flight buffers (7.3, 7.4).
  slice_t alloc(uint64_t len, int* err = nullptr);

  /// Drops one reference. The last one frees the space (7.5).
  void free(const slice_t& s);

  /// As alloc(), as a buffer::ptr whose last reference runs free(). The ptr's length is `len`.
  ceph::buffer::ptr alloc_shared_ptr(uint64_t len, int* err = nullptr);

  /// Takes a reference to the buffer that contains [p, p+n) (7.5). *s is its whole extent.
  bool hold(const char* p, uint64_t n, slice_t* s);

  // --- peer access (7.4, 7.6) ---
  /// The caller calls this once for each buffer for which a token was issued. It may
  /// be called before the buffer is freed or after (only s.offset and s.len are used).
  /// outcome: CLEAN (success / declined) or FAILED (failed / cut off / bad CRC), which marks
  /// the region for a re-key (7.4). Also legal for a buffer that never got a token.
  void remote_rdma_complete(const slice_t& s, outcome_t outcome = outcome_t::CLEAN);
  /// Registers every region for peers with `p` (7.6). Call before the first remote allocation.
  int  set_remote_provider(std::shared_ptr<RegionProvider> p);
  /// The token naming [ofs, ofs+len) of a buffer. Makes the buffer remote on first call;
  /// can fail with -EOPNOTSUPP (no provider), -ENOMEM (remote cap), or -EALREADY (already completed).
  std::string remote_token(const slice_t& s, uint64_t ofs, uint64_t len) const;
  void remote_sync(const slice_t& s) const;

  struct stats_t;                           // 7.9
  stats_t stats() const;
  void dump(ceph::Formatter* f) const;
};

} // namespace ceph::oob
```

What goes, from the buddy Arena: `reserve()` and `unreserve()` (there are no windows to set aside), `alloc_shared()` (every allocation is reference counted), the static `MIN` and `MAX` (now `min_alloc()` and `max_alloc()`), the static `round()` (now a member), `stats_t::reserved`, and `free(offset, len)`.

### 7.2 Out-of-Band Data Structures

```cpp
enum class RegionState { IDLE, ACTIVE, PENDING_REKEY, REKEYING, COOLING };

struct Region {
  mutable ceph::mutex lock = ceph::make_mutex("Arena::Region::lock");
  RegionState state = RegionState::IDLE;
  uint32_t    id = 0;
  uint64_t    offset = 0;                   ///< id * region_size
  uint32_t    nblocks = 0;                  ///< real blocks (the last region may be short)

  bool        has_remote_rdma = false;      ///< remote_token() was called for a buffer in this cycle
  uint32_t    inflight_count = 0;           ///< buffers allocated in this cycle not yet completed or freed without token
  uint32_t    misses = 0;                   ///< consecutive misses on a fragmented region (7.3)
  uint64_t    retry_at = 0, cool_until = 0; ///< mono ns: re-key backoff, end of COOLING
  RegionReg   reg;                          ///< the remote registration (7.6)

  std::vector<uint64_t> occupied_mask;      ///< nblocks rounded up to 64, as words
  std::vector<uint64_t> alloc_mask;
  std::vector<uint64_t> start_mask;
  std::vector<uint64_t> remote_mask;        ///< bit at start block of each buffer made remote by remote_token()
  std::vector<uint64_t> inflight_mask;      ///< bit at start block set by alloc()
  std::vector<uint16_t> refs;               ///< per block; used at an allocation's first block
};
```

State is read and written under `lock`. The Arena also holds: the region table; `global_lock` (claiming an idle region, rollover, thread counting); `shared_active` (`std::atomic<uint32_t>`); `per_thread_count`; the remote-bytes counter; the worker's mutex and condition variable; and the counters of 7.9.

### 7.3 Allocation & Rollover

```cpp
slice_t Arena::alloc(uint64_t len, int* err) {
  if (len < BLOCK || len > cfg.max_alloc)                 return fail(err, -EINVAL, stats.failed_size);
  const uint32_t blocks = div_round_up(len, BLOCK);

  ThreadSlot& t = thread_slot();                          // 7.7: decides per-thread or shared at the first call
  // bounded: each pass that does not return activates a different region
  for (size_t attempt = 0; attempt <= regions.size(); ++attempt) {
    const uint32_t id = t.per_thread ? t.region : shared_active.load();
    if (id != NONE && (s = try_alloc(regions[id], blocks, len)))
      return s;
    if (!roll_over(t, id, blocks))
      break;                                              // nothing to change, or no idle region
  }
  return fail(err, -ENOMEM, no_idle_region_or_no_run);
}

slice_t Arena::try_alloc(Region& r, uint32_t blocks, uint64_t len) {
  std::lock_guard l(r.lock);
  if (r.state != RegionState::ACTIVE) return {};
  const uint32_t b = find_first_fit(r.alloc_mask, r.nblocks, blocks);   // word scan, countr_zero
  if (b == NOT_FOUND) return {};
  set_bits(r.alloc_mask, b, blocks);  set_bits(r.occupied_mask, b, blocks);
  set_bit(r.start_mask, b);  set_bit(r.inflight_mask, b);  r.refs[b] = 1;
  r.misses = 0;
  ++r.inflight_count;
  in_use += uint64_t(blocks) * BLOCK;  ++allocs;
  return {r.offset + uint64_t(b) * BLOCK, len};
}
```

```cpp
// true: another try is worth making.  false: give up (the caller fails with -ENOMEM).
bool Arena::roll_over(ThreadSlot& t, uint32_t id, uint32_t blocks) {
  std::lock_guard g(global_lock);
  if (!t.per_thread && shared_active.load() != id)
    return true;                                          // another thread already rolled it over

  if (id != NONE) {
    Region& old = regions[id];
    std::lock_guard l(old.lock);
    if (old.state == RegionState::ACTIVE &&
        free_blocks(old) >= blocks && ++old.misses < cfg.miss_limit)
      return false;                                       // fragmented, not worth retiring yet: fail this request only
  }
  const uint32_t next = find_idle_region(id);             // round robin from id+1, never id itself
  if (next == NONE)
    return false;                                         // the active region is left alone
  if (id != NONE)
    retire(regions[id]);                                  // IDLE, REKEYING or PENDING_REKEY, as in 4
  activate(regions[next]);                                // copy occupied_mask to alloc_mask, reset counters
  (t.per_thread ? t.region : shared_active) = next;
  return true;
}
```

A region is retired at once when it has fewer free blocks than the request needs (no layout of the free space could serve it). When it has enough blocks but no run of them (fragmentation), it takes `miss_limit` consecutive misses before it is retired, so that one oversized request does not take the shared active region from the threads that are fitting in it. The next idle region is found **before** the old one is retired, and never is the old one: a thread that finds no idle region leaves the active region as it was, and fails.

```cpp
void Arena::retire(Region& r) {                           // r.lock held
  if (r.inflight_count > 0)                  r.state = RegionState::PENDING_REKEY;
  else if (!r.has_remote_rdma)               r.state = RegionState::IDLE;          // fast path: no token was issued
  else                                       quiesced(r);                          // 7.4
}
```

`find_idle_region()` is a round-robin scan of the region table from `id + 1`. For a pool with many regions (more than 64) an `idle_mask` with `std::countr_zero` would replace it.

### 7.4 Remote RDMA Completion

The caller declares that a peer's RDMA into or out of a buffer is **over** (it finished cleanly or failed). It may do this long before the buffer is freed, and with no time argument.

```cpp
void Arena::remote_rdma_complete(const slice_t& s, outcome_t outcome) {
  const uint32_t id = s.offset / cfg.region_size;
  const uint32_t b = (s.offset % cfg.region_size) / BLOCK;
  const uint64_t extent = round(s.len);
  Region& r = regions[id];
  std::lock_guard l(r.lock);
  if (!test_bit(r.inflight_mask, b)) {
    ++bad_completes;
    ceph_assert_debug(false);                             // duplicate or invalid completion
    return;
  }
  clear_bit(r.inflight_mask, b);
  if (test_bit(r.remote_mask, b)) {
    clear_bit(r.remote_mask, b);
    release_remote_bytes(extent);
    if (outcome == outcome_t::FAILED || remote_provider->needs_rekey())
      r.needs_rekey_mark = true;                          // RUDI or failed: mark for re-key
  }
  ceph_assert_debug(r.inflight_count > 0);
  if (r.inflight_count > 0) --r.inflight_count;
  if (r.inflight_count == 0 && r.state == RegionState::PENDING_REKEY)
    quiesced(r);
}

void Arena::quiesced(Region& r) {                         // r.lock held; no in-flight buffer remains
  if (!r.needs_rekey_mark) { r.state = RegionState::IDLE; return; }
  r.needs_rekey_mark = false;                             // cleared when the re-key is queued
  r.state = RegionState::REKEYING;  wake_worker();
}
```

**The mark (lazy re-key).** The re-key is decided **per completion**, not once when the region is quiescent. Each call records, in `needs_rekey_mark` of the region, whether this RDMA makes a re-key necessary:

- the provider can deliver late duplicates (`needs_rekey()`, RUDI), for a read token as well as a write token (1.1); or
- the RDMA **failed**, or was **cut off**, so a late packet may still be in the fabric (`outcome == outcome_t::FAILED`).

`quiesced()` re-keys the region if it is marked, and only then may it become `IDLE`, so only then may it be reused, or moved to another thread (7.7). A region that never saw a marked completion goes straight to `IDLE`. A backend that never re-keys (`needs_rekey()` false) still marks a region for a failed or a cut-off RDMA, and so still needs a working `rekey_region()`: if it returns `-EOPNOTSUPP` the region takes the `COOLING` path, as for any provider that cannot re-key (9, item 5). A local RDMA never marks a region (1.1).

The slice must be the one that `alloc()` returned (the length asked for, not a trimmed one): the extent that is released from `remote_bytes` is `round(s.len)`, and after the buffer has been freed the masks no longer say what it was. The caller therefore keeps the original `buffer::ptr` (or its slice) for this call.

The Arena **detects duplicate completions** via `inflight_mask`. Making sure completion is called is for the layer above (for the EC gather, `gather_buffers_t`; for staging buffers, the staging-buffer owner; see section 3.7.3 of `rdma-component-design.md`). A duplicate completion is rejected, debug builds assert, and `bad_completes` counts it.

A **missing** completion for a buffer that received a token keeps the region in `PENDING_REKEY` for as long as the process runs, so every path that issues a token must reach completion.

### 7.5 Free, Reference Counts and `hold()`

```cpp
void Arena::free(const slice_t& s) {
  const auto [id, b, blocks] = locate(s);                 // from offset and round(len); range check
  Region& r = regions[id];
  std::lock_guard l(r.lock);
  if (!test_bit(r.start_mask, b) || extent_blocks(r, b) != blocks) { ++bad_frees; return; }
  if (--r.refs[b] > 0) return;
  clear_bits(r.occupied_mask, b, blocks);  clear_bit(r.start_mask, b);
  in_use -= uint64_t(blocks) * BLOCK;
  if (test_bit(r.inflight_mask, b) && !test_bit(r.remote_mask, b)) {
    clear_bit(r.inflight_mask, b);
    if (--r.inflight_count == 0 && r.state == RegionState::PENDING_REKEY)
      quiesced(r);
  }
  // alloc_mask is untouched: the blocks stay out of use until the region next becomes active
}

bool Arena::hold(const char* p, uint64_t n, slice_t* s) {
  // the greatest start bit at or before p's block; the extent is derived from the masks
  ...
  if (p + n > start + extent || r.refs[b] == UINT16_MAX) return false;
  ++r.refs[b];  *s = {r.offset + b * BLOCK, extent};
  return true;
}
```

- Every allocation has one reference at `alloc()`. `alloc_shared_ptr()` gives it to the `buffer::ptr`, whose deleter runs `free()`. `hold()` adds one, as the buddy Arena's did, for `write_staged()` and for the zero-copy hand-off of gather data.
- `hold(p, n)` is bounded by the **extent** (the rounded size), not by the length asked for. The padding after the data holds none, and no per-allocation length has to be stored.
- **Any thread may free.** `free()` takes the region lock whichever thread calls it, including a thread that is not the region's owner (7.7). The critical section is a few bit operations and a decrement, so a cross-thread free blocks the owner's `alloc()` for a short time only. There is no remote-free list: a lock-free list that the owner drains would add a second path through the region state for no gain that has been shown to be needed.
- A `free()` of an offset that does not start a live allocation, or whose rounded length is not the allocation's extent, is refused and counted (`bad_frees`).
- The last `free()` returns the blocks to `occupied_mask` only. They are not allocatable before the region's next activation (the active-free rule). A buffer's memory is therefore never reused while the region is active, and when the region has held a buffer for a peer, never before the key was replaced.

### 7.6 Remote Registration: `RegionProvider`

The Arena is written against an interface, not against a verbs structure. It is implemented by the backend that lends memory (`s_lender_backend` in `rdma-component-design.md`): `OfiBackend` over `ofi_rma_window_register` and its siblings, and `CuObjBackend` over the DC target (an `ibv_reg_mr` of each region on the target's protection domain, with remote read and remote write).

```cpp
struct RegionReg { void* handle = nullptr; uint64_t key = 0; };

class RegionProvider {
public:
  virtual ~RegionProvider() = default;
  /// Registers [base, base+len) for a peer to read and write (REMOTE_WRITE | REMOTE_READ), with
  /// IDEMPOTENT_SAFE where the provider needs it.  Bound to the process's one target endpoint or DC target.
  virtual int  register_region(void* base, size_t len, unsigned access, RegionReg* out) = 0;
  /// Makes the old key stop working and issues a new one.  Synchronous: on return the old key fails.
  ///   0: done.  -EINPROGRESS: the endpoint was busy, retry.  -EOPNOTSUPP or other: the old key
  ///   may still work and the registration is as it was.
  /// A provider that deregisters before it registers again must register the old range again on failure;
  /// the new key must differ from the old and from any retired key still in quarantine.
  virtual int  rekey_region(RegionReg*) = 0;
  virtual void deregister_region(RegionReg*) = 0;
  virtual std::string token(const RegionReg&, const void* addr, uint64_t len) const = 0;
  virtual void sync(const RegionReg&) const {}
  /// false for a backend that never re-keys for RUDI (cuObject; libfabric tcp, shm, verbs).
  /// An input to the mark of 7.4, not the only decision: a failed or cut-off RDMA marks a region too.
  virtual bool needs_rekey() const = 0;
  /// +1 when a token for a buffer is issued, -1 when that buffer is freed or its region re-keyed.
  /// The library polls the target on a timer only while the sum is above zero.  Default: nothing.
  virtual void live_add(int delta) {}
};
```

- `set_remote_provider()` registers every region (the initial registration of the state diagram). If one fails it deregisters the others and returns the error, and the Arena has no remote support: `remote_token()` fails with `-EOPNOTSUPP`.
- The backend still makes the **pool-wide local registration** itself, from `base()` and `size()`, as it does today. Under `FI_MR_ENDPOINT` it does so once for each initiator, and again when an initiator is reset (the library does this itself; `rdma-component-design.md` OI-30). The two registrations cover the same memory, and the provider must keep them apart. A provider with a registration cache can hand back an existing registration for memory that is already registered, and a re-key of one must never change the other. This is verified for each provider and for cuObject (section 11; `rdma-component-design.md` OI-25).
- **Live tokens.** `live_add(+1)` is called when `remote_token()` issues a token, and `live_add(-1)` when that buffer is freed or when its region is re-keyed (the Arena subtracts each token once; how it records that is an implementation detail). It lets the library poll the target on a timer only while a peer can write (`rdma-component-design.md` 3.4.4.10).
- `remote_token()` refuses a buffer whose `inflight_mask` bit is clear (`-EALREADY`). Otherwise it sets `has_remote_rdma = true` and the `remote_mask` bit and reserves remote bytes against `remote_bytes_max` (returning `-ENOMEM` if the cap is exceeded). The region is `ACTIVE` or `PENDING_REKEY` then, never `IDLE`, `REKEYING` or `COOLING`, because none of those can hold an in-flight buffer.
- For a backend that never re-keys, completion still has to be called: it is what lets the region roll over.
- cuObject registers a region for remote access through the **DC target** (`ibv_reg_mr` with remote write and remote read on the target's protection domain), while the cuObject server library's `registerBuffer()` of the whole Arena stays local only.
- `ibv_rereg_mr` can keep the same key, so a provider that uses it has to check that a new one was issued and return an error if not.

### 7.7 Threads

```cpp
struct ThreadSlot {
  std::weak_ptr<Arena> arena;  uint64_t gen = 0;          // the Arena this slot belongs to
  uint32_t region = NONE;      bool per_thread = false;
  ~ThreadSlot() { if (auto a = arena.lock(); a && per_thread) a->thread_exit(region); }
};
thread_local ThreadSlot tls_slot;
```

1. **First allocation.** A thread with no slot for this Arena (the slot belongs to another Arena, or none) takes a place in `per_thread_count` if it is below `per_thread_limit`, and then **has a region of its own for life**. If the limit is reached it uses the shared active region, and so does every later thread that comes while the count is at the limit. A mode is fixed for the life of a thread.
2. **Exit.** When a thread in per-thread mode exits, its slot's destructor runs `thread_exit()`: it retires the thread's region (as in 7.3, so it rolls over normally) and gives the place back to `per_thread_count`. A thread that was shared stays shared. Without this, short-lived threads would use up the limit and push later threads into shared mode.
3. **Limit.** `per_thread_limit + 2` is at most the number of regions: one for the shared active region and one for a region being re-keyed. `create()` checks it. Without that, threads of their own could take every idle region and leave the shared threads unable to retire a full region and take a new one.
4. A slot also keeps the Arena that it belongs to, so that tests that create more than one Arena in a process find a slot that is not theirs and start again.

The RGW client sets the limit to 0 (shared). The OSD sets it at init from the number of threads that will allocate often. Crimson uses per-thread mode for its reactors.

**Owner table and moves.** With one initiator for each thread (`rdma-component-design.md` 2.5, 3.4.4.9), a buffer is posted and completed by the thread that owns its region. The Arena therefore records the owner of each region:

- `owner[(addr - base) >> shift]` (`shift` = log2 of the region size) holds the id of the owning thread slot, or `NONE`. It is read with acquire ordering, so any thread can find the owner of a buffer from its address without taking a region lock, and it is written only under `global_lock` with release ordering.
- **A free from another thread** is the same `free()` as a free by the owner (7.5): it takes the region lock. The owner table is used to find the owner of a buffer for posting and completion, not to route frees.
- **A region moves** (a thread exits, or a leased initiator of a synchronous caller passes to another thread) only when it is idle, and, if it carries a mark (7.4), only after it has been re-keyed. A region that moves takes its capacity with it: the new owner's `per_thread_count` is unchanged, since the place moved with the thread.
- A region that is not idle stays with its owner until it is. `thread_exit()` of 2 retires the region as before; the owner entry is cleared when the region becomes `IDLE`.

### 7.8 Asynchronous Worker

One thread, started by `create()`, does the three kinds of timed work, and waits for the earliest of them or for a wake-up:

```cpp
void Arena::worker() {
  while (!shutdown) {
    wait_until(min over regions of retry_at/cool_until, worker_cv);
    for (Region& r : regions) {
      std::unique_lock l(r.lock);
      if (r.state == RegionState::COOLING && now >= r.cool_until) { r.state = RegionState::IDLE; continue; }
      if (r.state != RegionState::REKEYING || now < r.retry_at) continue;
      l.unlock();
      const int rc = remote_provider->rekey_region(&r.reg);            // no lock held
      l.lock();
      if (rc == 0)                { r.state = RegionState::IDLE; ++rekeys; }
      else if (rc == -EINPROGRESS){ r.retry_at = now + backoff(r); }    // 1, 2, 4 ... 100 ms
      else                        { r.state = RegionState::COOLING;     // the old key may still work
                                    r.cool_until = now + cfg.key_quarantine; ++rekey_failures; log_once(rc); }
    }
  }
}
```

A region goes to `IDLE` once the old key is invalid, without waiting for its surviving buffers to be freed. The wake-ups are explicit (`quiesced()`, shutdown), so there is no polling period.

### 7.9 Statistics and Dump

`stats()` returns a struct of relaxed atomics read without taking a region lock. `dump()` writes the same fields with a `pool_` prefix.

| Field | Meaning |
|---|---|
| `size`, `in_use` | pool size; bytes allocated (rounded to blocks) |
| `allocs`, `failed_size`, `failed_no_idle_region`, `failed_no_run`, `failed_remote_cap`, `failed_other` | counts, by cause (`failed` is their sum) |
| `quarantined_bytes` | freed in a cycle that has not ended (`alloc_mask` and not `occupied_mask`) |
| `remote_pending`, `remote_bytes` | buffers given a token and not yet declared over; the same in bytes (against `remote_bytes_max`) |
| `tokens_refused_completed` | tokens refused because the buffer was already completed |
| `regions_idle`, `_active`, `_pending_rekey`, `_rekeying`, `_cooling` | regions in each state |
| `pending_rekey_regions` | gauge: regions currently held in `PENDING_REKEY` by in-flight buffers |
| `rollovers`, `fast_rollovers` | regions retired; of these, those that needed no re-key |
| `rekeys`, `rekey_failures`, `rekey_ms_total`, `rekey_ms_max` | worker re-keys |
| `marked_regions`, `rollovers_unmarked` | regions that were marked for a re-key (7.4) by a RUDI or failed completion; regions that went `IDLE` with no mark after a remote cycle |
| `region_moves` | regions that passed to another owner (7.7) |
| `live_tokens` | tokens issued and not yet freed or re-keyed (7.6) |
| `bad_frees`, `bad_completes` | refused frees; completions that were duplicates or invalid |
| `threads_per_thread`, `threads_shared` | threads in each mode |

An optional per-region dump gives each region's state, counts and free blocks. `reserved` of the buddy Arena is gone.

---

## 8. Rules for Callers

1. **Completion is exactly once.** Every buffer for which `remote_token()` returned a token gets one `remote_rdma_complete()`, on every path, with an outcome (7.4). Calling it for a buffer with no token is also legal to release it early from in-flight.
2. **No reuse.** A buffer for a peer is used for one transfer. It is not reused for a resent request or for anything else: it is freed, and a new one is allocated. The protection of 1.2 is that an old key stops working; a buffer that is given to a new transfer under the same key is open to the old transfer's late writes.
3. **Read-only.** From the time its token is given to a peer until its region has been re-keyed (it is not known to the caller when that is), the **contents** of a buffer given to a peer are read-only. A late duplicate rewrites the bytes of the original write; a change made in place would be overwritten by it. Only a late duplicate that is byte-identical to the original is tolerated. A late duplicate of a **read** also matters: it returns whatever is in the buffer then, so a freed buffer of a region that is not yet re-keyed must not be reused (the active-free rule of 7.5 already ensures that).
4. **A token only for an in-flight buffer.** `remote_token()` provides a token only for a buffer that is still in flight: from `alloc()` until `remote_rdma_complete()` or, with no token, `free()`.
5. **Failure is `-ENOMEM`.** A size under 64 KiB, a size over `max_alloc()`, a pool with no room and the remote cap all give an empty slice. The caller falls back to an inline transfer.

---

## 9. Failure Modes & Edge Cases

1. **No idle region.** The active region is full, and every other region is active, `PENDING_REKEY`, `REKEYING` or `COOLING`. `alloc()` fails with `-ENOMEM` and does not change the active region.
2. **A request that fits no region** (fragmentation, a long-lived buffer in each). It is bounded: at most one attempt for each region, and a fragmented region that has enough free blocks is retired only after `miss_limit` misses.
3. **A peer's RDMA that is never declared over.** The region stays in `PENDING_REKEY`, and its bytes are out of use. Bounds: the owner's completion on every path; `remote_bytes_max`; smaller regions on the OSD, so that one such buffer holds less; `per_thread_limit + 2 <= regions`; and the rule that every path that gets a token calls `remote_rdma_complete()`. A region that is out for good is counted in `regions_pending_rekey`.
4. **Long-lived buffers** (the 64 MB per-session buffers of `rgw::rdma::rc::Service`). They are survivors: the region rolls over past them (their blocks are in `occupied_mask`), but they take space that no later cycle can use. A survivor must have been declared over (`remote_rdma_complete()`, which is legal with no token) or it holds its region in `PENDING_REKEY`. A buffer is made remote once. The RGW pool is sized with the number of sessions in mind.
5. **Re-key failure.** `-EINPROGRESS` is retried with a backoff; any other failure goes to `COOLING` for `key_quarantine`. A provider that fails after it has deregistered the old region must register it again before it returns. A registration cache that returns the old key again counts as a failure here (`rdma-component-design.md` OI-25).
6. **Fast path.** A region that held only local buffers, or whose remote RDMAs all completed without a mark (7.4), goes from `ACTIVE` to `IDLE` with no re-key (`fast_rollovers`).
7. **Double free, a wrong length, an address outside the pool.** `free()` checks the start bit and the extent, refuses the call and counts it (`bad_frees`).
8. **A thread that allocates after it has exited its slot, or a process that forks.** The memory is `MADV_DONTFORK`; a child must not use the Arena.
9. **Shutdown.** `~Arena()` runs when the last buffer is gone (a buffer holds a `shared_ptr`). It stops the worker, deregisters the regions, and then unmaps. The backends deregister their local registrations before they release their last reference.

---

## 10. Moving from the Buddy Arena

| Buddy `Arena` | `Arena` of this document |
|---|---|
| `create(size, err)` | `create(ArenaConfig, err)`: region size, maximum allocation, per-thread limit, remote cap |
| `alloc(len)`, `alloc_shared(len)` | `alloc(len)`: one call, always reference counted. A `len` under 64 KiB is refused (it used to be rounded up to 1 MiB). The slice's `len` is the length asked for |
| `round(len)` (static: power of two, 1 MiB to 64 MiB) | `round(len)` (member: a multiple of 64 KiB, 0 where refused) |
| `MIN`, `MAX` | `min_alloc()`, `max_alloc()` (the pool's configuration) |
| `free(offset, len)`, `free(slice)` | `free(slice)`: drops a reference |
| `alloc_shared_ptr(len)`, `hold()` | the same |
| `reserve()`, `unreserve()` | removed: a buffer becomes remote with `remote_token()` |
| `stats()`, `dump()` | the same names, new fields (7.9); `reserved` removed |
| (none) | `remote_rdma_complete(slice, outcome)`, `set_remote_provider()`, `remote_token()`, `remote_sync()` |

Callers that use `Arena::round` as a function (`arena_layout`) pass a lambda for the member. The tests of the old rounding (`test_oob_read_delivery.cc`, `test_rdma_token.cc`, `test_osd_ofi.cc`, `test_rgw_cuobj.cc`) change with it. A caller that asks for less than 64 KiB, or more than the pool's `max_alloc()`, gets an empty slice and takes its existing `-ENOMEM` path.

---

## 11. Open Configuration and Verification

Values to choose (not design questions):

- **OSD**: `max_alloc`, `region_size`, `per_thread_limit`, checked against the client read path (`arena_layout`) and the gather size, since a request above the maximum goes inline.
- **RGW**: the number of regions, to cover the staging buffers and the long-lived buffers of `rc::Service`.
- `remote_bytes_max` (`rdma_lent_bytes_max`) for the OSD, after measurement.
- `miss_limit` (4 is a starting value).

To verify, as tests (these go into the test plan of section 16 of `rdma-component-design.md`):

1. The pool-wide local registration and a region's remote registration coexist on every provider (`tcp`, `shm`, `verbs`, UET) and on cuObject (where the local registration is the cuObject server library's `registerBuffer()` and the remote one is the DC target's `ibv_reg_mr()` on its own protection domain), and a re-key of the remote key does not change the local one. Under `FI_MR_ENDPOINT`, the local registration is made once for each initiator and the same range may be registered several times; with a registration cache, a re-registered region may return its old key (`rdma-component-design.md` OI-25).
2. A DC-target region registered with remote read and remote write gives a peer a usable token, for a push and for a pull, and a re-key stops the old token.
3. Every consumer of gather data obeys the read-only rule (EC decode, `buffers_read`, the client-read push, and any bufferlist call that can write, such as `c_str()` and `rebuild()`).
4. `ofi_rma_window_register` accepts a window of region size on each provider.
5. `rekey_region()` is synchronous: on return a write with the old key fails.
6. Every path that drops a buffer allocated with `remote_rdma` reaches one completion (reply, cancel, interval change, PG stop, no reply).
7. The allocation tests: first fit around survivors, the active-free rule, a short last region, `hold()` on an interior pointer, a wrong-length `free()`, a request that fits no region (bounded), thread exit and the limit.
