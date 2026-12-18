# RDMA Tokens in the RADOS Client APIs — Design Document

Design document version 0.2, 16 Nov 2026
Author: bill_scales@uk.ibm.com, written by Bob

> **Branch with prototype:** `rdma-73164` (S3-over-RDMA series, `rdma.md` commits 4–6)
> **Scope of this document:** the *client-facing API shape* only — how a caller hands an
> RDMA token instead of a buffer to the Objecter, librados (C++ and C) and neorados.
> The OSD-side transport, wire protocol (`MOSDOp` delivery descriptors) and the RGW use
> of it are described in the documentation commits documented by `rdma.md` and are not
> redesigned here.

---

## 1. Approach & Planning

### Goal

A single, uniform, documented way for a RADOS client to say "use this RDMA window
instead of a buffer" on every large-data-transfer request — reads, sparse reads, writes,
and (internally) copy-get — across the Objecter, librados C++, librados C and neorados,
replacing the read/write-only prototype.

### Problem Statement

**What exists today.** The prototype lets a caller supply an opaque RDMA token (a
cuObject descriptor or a libfabric `ofi1` token naming a registered client memory window)
instead of a buffer. The OSD then RDMA-writes read data into the window ("push"), or
RDMA-reads write data out of it ("pull"). Per-op state travels in
`ObjectOperation::rdma_delivery` (one `ceph::rdma::delivery_t` per op, `src/common/rdma_token.h`)
and the reply result is handed to `rdma_oob_handler`.

The prototype API surface is:

| Layer | Prototype entry points |
|---|---|
| Objecter `ObjectOperation` (`src/osdc/Objecter.h`) | `set_rdma_delivery()`, `write_pulled()`, `write_full_pulled()` |
| librados C++ (`src/include/rados/librados.hpp`) | `ObjectReadOperation::set_rdma_delivery()`, `ObjectWriteOperation::write_pulled()`, `ObjectWriteOperation::write_full_pulled()`, `IoCtx::pool_rdma_delivery_lease()/_drain()`, nested `ObjectOperation::rdma_delivery_result` |
| librados C | none |
| neorados | none |

Only one consumer exists: RGW (`rgw_rados.cc` uses `op.read()` + `op.set_rdma_delivery()`;
`rgw_putobj_processor.cc` uses `write_full_pulled()`).

**What is wrong with it as a production API.**

1. **Coverage.** Only plain read and write/write_full are reachable. There is no append,
   no `IoCtx::read()/aio_read()/aio_write()` convenience calls, nothing in C or neorados,
   no copy-get. Sparse read works only because the modifier below happens to be attachable
   to it, and parts of the sparse path decline (see 3.6.4).
2. **Read and write are shaped differently.** A read is "build a normal read, then call
   `set_rdma_delivery()`", which mutates *the most recently added op*. A write is a
   dedicated op builder (`write_pulled`). Neither looks like the buffer version.
3. **The modifier style is fragile.** `set_rdma_delivery()` silently requests nothing when
   called on an empty operation (`librados_cxx.cc`: `if (o->size() == 0) { result->flags = DECLINED; return; }`),
   silently applies to the wrong op if another op has been added in between, and the OSD
   ignores a descriptor on a non-data op. None of these is a compile-time or call-time error.
4. **Four loose parameters repeated at every call site**: `token, base_offset, flags, result`.
5. **Inconsistent, direction-based names** (`write_pulled`, `write_full_pulled`,
   `set_rdma_delivery`) with no common marker a user or a tool could search for.
6. **The result type is nested in `ObjectOperation`** although it is used by both read and
   write operations.
7. **The Objecter's convenience builders do not carry RDMA state.** `take_rdma()` is called
   only from the four builders that accept an `ObjectOperation` (`prepare_mutate_op`,
   `mutate`, `prepare_read_op`, `read`); the simple `read(oid,off,len,...)`,
   `write(oid,off,len,bl,...)` etc. helpers cannot carry a token.

### Why Is This Important?

- RGW is the first consumer; librbd (and through it the NVMe-oF gateway), CephFS clients
  and `libradosstriper` are natural next consumers of GPU-direct / zero-copy I/O. An API
  that only covers two calls forces each of them to re-invent the same plumbing.
- The prototype API is unreleased (the descriptors are gated on `require_osd_release`
  `umbrella`), so this is the last cheap moment to change names and shapes. After release
  the C and C++ librados ABIs are frozen by `librados.map`.
- A uniform, mechanically derived naming scheme makes the API discoverable, documentable
  and bindable (Python/Cython, Go, Rust bindings).

### Scope

#### In Scope (Requirements)

- R1. Every data-path request that transfers a large payload has a way to take an RDMA
  token **instead of** a buffer: write, write_full, append, read, sparse read, and copy-get.
- R2. Coverage in: Objecter `ObjectOperation`, librados C++ (`ObjectReadOperation`,
  `ObjectWriteOperation`, `IoCtx` sync and aio), librados C (sync, aio, write-op/read-op),
  neorados (`ReadOp`, `WriteOp`).
- R3. A consistent naming rule: `<existing name>_rdma`.
- R4. Existing buffer-based APIs keep their signature, behaviour and ABI.
- R5. Behaviour of read (advisory, may be served inline) and write (mandatory pull, fails
  with `-EOPNOTSUPP` if the OSD cannot pull) is preserved and clearly documented per call.
- R6. The per-request result (bytes delivered, flags, CRC-64/NVME, CRC-32C, ranges) remains
  available, with a single result type shared by reads and writes.
- R7. Old clients against new OSDs and new clients against old OSDs keep working
  (descriptor withheld below `MOSDOp::RDMA_DELIVERY_RELEASE`, currently `umbrella`, result `DECLINED`).
- R8. Sparse reads work with tokens; copy-get can deliver its data chunk into a window.
- R9. The truncate-aware forms used by CephFS (`read_trunc`, `write_trunc`, the
  `sg_read`/`sg_write` scatter/gather helpers built on them) in the Objecter and the
  corresponding CephFS `Filer` wrappers (`read`, `read_trunc`, `write`, `write_trunc`)
  have `_rdma` versions (section 3.6.8, decisions Q8 and Q14).

#### Not in Scope

- The OSD-side transport, placement plans, wire encoding of `delivery_t` / `oob_result_t`.
- Window registration and token creation (owned by the caller). Fencing is owned by the
  Objecter (see [`rdma-lease-and-fencing.md`](rdma-lease-and-fencing.md:1)).
- RDMA for control-path operations: omap, xattrs, class calls, watch/notify, snapshots,
  pool/mon/mgr commands, locks, `checksum`, `stat`, `writesame` (see tables).
- Scatter-gather tokens (one op naming several windows). One op = one contiguous window.
- Python / Go / Rust bindings.
- `librbd` image-level API (`rbd_read` etc.) and `libradosstriper`: they will consume the
  `_rdma` calls of this design but each needs its own design for how an image or striped
  object maps onto a window (decision Q9: follow-on work).
- RDMA through the `ObjectCacher` (it caches data in buffer heads, so a window cannot
  bypass it).
- RDMA for `cmpext`, class `exec`/`call` and omap operations (decisions Q1, Q2, Q5; see 3.5).
- Crimson.

### Dependencies

- OSD support for pushing `SPARSE_READ` data on EC shard-direct reads
  (`read_push_possible()` in `src/osd/oob_read_delivery.cc` currently declines these).
- Client-side `SplitOp` fan-out of descriptors for sparse reads (see 3.6.4).
- OSD support for pushing the data section of a `COPY_GET` reply (new).
- `require_osd_release` `umbrella` and the `OSDMap` RDMA timing parameters (`rdma_delivery_lease`,
  `rdma_delivery_drain`, `rdma_cutoff_late_tolerance`) populated from `mon_rdma_*` options
  (see [`rdma-lease-and-fencing.md`](rdma-lease-and-fencing.md:1) 3.11).

### Customers & Stakeholders

| Role | Interest |
|---|---|
| RGW team | Existing consumer; must migrate off the prototype names. |
| librbd / NVMe-oF gateway team | Future consumer of `read`, `sparse_read`, `write`. |
| CephFS client / MDS team | Future consumer via the Objecter (`Filer`, `ObjectCacher`). |
| RADOS / OSD team | Owns copy-get delivery and the Objecter changes. |
| neorados users | Need parity in the asynchronous C++ API. |
| Documentation | librados API docs and Doxygen. |
| QE | New test matrix (see section 4). |

### Customer Facing Story / High-Level User Stories

1. As an application developer using librados C++, I want to call
   `read_rdma()`/`write_rdma()` with a token the same way I call `read()`/`write()` with a
   buffer, so that I can move data NIC-to-GPU without a host bounce. *MVP.*
   Acceptance: each Y-row in the C++ tables has a `_rdma` sibling with identical semantics
   apart from the buffer.
2. As a C application developer, I want `rados_read_rdma()` etc. so that I do not need C++
   to use RDMA. *Phase 2.* Acceptance: C rows in the tables are present, ABI-checked.
3. As a neorados user, I want `ReadOp::read_rdma()` / `WriteOp::write_rdma()` so my
   coroutine-based code can use RDMA. *Phase 2.*
4. As a storage developer reading sparse data into a window, I want the extent map back
   and the data placed at its logical position, so I can reassemble sparse objects with no
   copy. *MVP for C++, depends on OSD work.*
5. As an OSD developer, I want copy-get to deliver its data chunk straight into the
   destination OSD's window. *Phase 3.*

### Success Criteria

- The prototype names (`set_rdma_delivery`, `write_pulled`, `write_full_pulled`) are gone
  from the public headers and RGW builds against the new ones with no behavioural change
  (existing `src/test/librados/misc_cxx.cc`, `src/test/osdc/test_rdma_delivery.cc` and the
  RGW RDMA suites pass).
- Every Y row of the API tables exists and has a test that exercises the success path, the
  `DECLINED`/`-EOPNOTSUPP` path and the cancelled/timeout path.
- `abidiff` of `librados.so` against the previous build shows additions only.
- No new allocation or branch on the non-RDMA hot path (verified by the existing
  librados microbenchmarks).

### Impact on Dependent Products (optional)

IBM Fusion / ODF are not affected (no default-behaviour change). The NVMe-oF gateway and
RGW downstream builds must pick up the renamed prototype calls together with the library.

### High-Level Solution

**Recommendation:** add a parallel set of functions named `<existing>_rdma` in every layer
(**Option 1**), where an `rdma_token` value type replaces the buffer argument one-for-one.
Do not encode tokens in bufferlists (Option 2) and do not template the existing functions
(Option 3). For the C API, add the parallel `_rdma` functions (**C-Option 2**) for the core
data-path set, delivered after the C++ API.

```mermaid
flowchart TB
    subgraph Callers
      RGW[RGW]:::c
      RBD[librbd / NVMe-oF]:::c
      CFS[CephFS client]:::c
      NEO[neorados users]:::c
      CAPP[C applications]:::c
      OSDC[OSD copy-get]:::c
    end
    CAPP -->|rados_*_rdma| LRC[librados C API]
    RGW -->|IoCtx / Object*Operation::*_rdma| LRCXX[librados C++ API]
    RBD --> LRCXX
    LRC --> LRCXX
    NEO -->|ReadOp / WriteOp ::*_rdma| NR[neorados]
    LRCXX -->|ObjectOperation::*_rdma| OBJ[Objecter ObjectOperation]
    NR --> OBJ
    CFS -->|later| OBJ
    OSDC --> OBJ
    OBJ -->|one delivery_t per op| MSG[MOSDOp / MOSDOpReply oob result]
    classDef c fill:#eef,stroke:#88a;
```

The Objecter `ObjectOperation` is the single place that knows about `delivery_t`; every
higher layer is a thin translation. This is already how the prototype works and is why
adding the `_rdma` builders is cheap.

### User Experience

Before (prototype), RGW read and write:

```cpp
op.read(ofs, len, nullptr, nullptr);
op.set_rdma_delivery(token, base_offset, flags, &result);   // applies to "the last op"

wop.write_full_pulled(len, token, base_offset, flags, &result);
```

After:

```cpp
librados::rdma_token_t t{token, base_offset, flags, &result};

op.read_rdma(ofs, len, t, nullptr);        // advisory: may be served inline
wop.write_full_rdma(len, t);               // mandatory: -EOPNOTSUPP if OSD cannot pull
```

C:

```c
rados_rdma_result_t res = {0};
rados_rdma_token_t t = { .token = tok, .base_offset = 0,
                         .flags = LIBRADOS_RDMA_WANT_CRC64, .result = &res };
int r = rados_aio_read_rdma(io, "obj", comp, &t, len, off);
```

neorados:

```cpp
neorados::ReadOp op;
op.read_rdma(off, len, neorados::rdma_token{tok, base, flags, &res}, &ec);
co_await r.execute(obj, ioc, std::move(op), nullptr, asio::use_awaitable);
```

Key terms the user must learn: *token* (opaque, owned by the caller, names a registered
window), *base_offset* (offset of the op's first byte inside the window), *advisory* vs
*mandatory* transfer, *result* (what actually happened).

### Limitations

- **What:** One contiguous window per op.
  **Why:** `delivery_t` carries one token, one base offset per op.
  **Permanent or first-release?** First release; scatter-gather would be a new wire version.
- **What:** Sparse read with EC shard-direct reads and split reads deliver inline until
  the OSD/`SplitOp` work lands. **Why:** shard-space extent maps (`read_push_possible()`).
  **First-release restriction**; result reports `DECLINED`.
- **What:** `_rdma` APIs for control-path ops are not provided. **Why:** no bulk transfer.
  **Permanent**, revisit on demand.
- **What:** `sg_read_rdma`/`sg_write_rdma` on a striped layout (stripe_count > 1) send one op
  per buffer fragment instead of one per object. **Why:** the descriptor places linearly
  (3.6.8). **Permanent** until scatter-gather tokens exist; layouts with stripe_count 1 are
  unaffected.
- **What:** No `_rdma` for `cmpext`, class `exec`/`call` or omap. **Why:** payloads are small
  or structured (decisions Q1, Q2, Q5). **Permanent**, revisited if a class method or workload
  moves bulk data.
- **What:** The `_rdma` write needs a separate length argument. **Why:** a token has no
  intrinsic length (the window may be larger than the write). **Permanent.**

### Delivery Target

Upstream first, into the same release as the S3-over-RDMA series (`umbrella`).
Risk level: Low for the C++ librados/Objecter changes (additive, same code paths as the
prototype), Medium for sparse and copy-get (OSD work), Medium for the C API (new ABI
surface frozen forever). To be confirmed with the Project Manager and Dev/Test architects.

### Milestones

1. Design approved.
2. Common types + Objecter `_rdma` builders + librados C++ `Object*Operation` `_rdma`;
   RGW migrated; prototype names removed.
3. Sparse read: OSD EC-direct, `SplitOp`, API semantics, tests.
4. `IoCtx` sync/aio wrappers and neorados (including its `get_rdma_timing()`, 3.6.9).
5. Truncate-aware and scatter/gather Objecter helpers and CephFS `Filer` wrappers (3.6.8, decisions Q8, Q14).
6. C API (including `rados_get_rdma_timing()`; no C sparse read in the first release).
7. Copy-get delivery (Objecter + OSD).
8. Documentation and DST material complete.

### Standard Stories

**DST Material:** Yes — a short DST on how to trace an RDMA op end to end (token →
`delivery_t` → `oob_result_t` → result) and how to read the new debug output.

**Documentation:** Yes — librados Doxygen for every new call, `doc/rados/api/librados.rst`,
`doc/rados/api/libradospp.rst`, and the S3-over-RDMA document, which names the old calls.

### Risks

- **Risk:** The C struct layout is frozen once released.
  **Likelihood / Impact:** Medium / High.
  **Mitigation:** pass by pointer, include a `reserved` field that must be zero, and
  **review the structures in 3.4.1-3.4.3 as a separate review item before any
  implementation starts**. The structures in this document are a proposal.
- **Risk:** neorados embeds `ObjectOperation` in fixed-size storage (note on
  `rdma_oob_handler` in `Objecter.h`), so added members can break `impl_size`.
  **Likelihood / Impact:** Medium / Low. **Mitigation:** the `static_assert`s in
  `RADOS.cc` catch it at build time; grow `impl_size` if needed.

---

## 2. Externally-Visible Changes

### What Can Go Wrong

| Failure | How the caller sees it | What to do |
|---|---|---|
| Empty or over-long token (> `RDMA_TOKEN_MAX_LEN`, 640) | `-EINVAL` before the op is sent; `result->flags = DECLINED` | Fix the token |
| Cluster `require_osd_release` below `umbrella` | Read: served inline, `DECLINED`. Write: `-EOPNOTSUPP`, nothing sent | Fall back to the buffer API |
| OSD cannot or will not push (read) | Read succeeds with inline data (or `-EOPNOTSUPP`, see D1), `bytes == 0` | Treat as inline |
| OSD cannot pull (write) | `-EOPNOTSUPP` (nothing read from the window) or `-EIO` (read failed) | `-EOPNOTSUPP`: resend inline; `-EIO`: fence window, retry |
| Op times out or is cancelled | Default: deferred completion; Early: `NO_REPLY` and `quiet_at` | Default: wait for completion; Early: wait for `rdma_quiet_t` release callback (`s + A`). `rados_osd_op_timeout` is fully supported |
| `_rdma` call used on an op type it does not apply to | Compile error (function does not exist) | n/a — this is an advantage of dedicated functions over a modifier |
| Caller frees `result` / fallback buffer before completion | Undefined behaviour | Documented lifetime rule (3.4.4) |

### Command Line Interface (CLI)

No CLI changes. No Python/Dashboard/REST changes (the Python `rados` binding is not
extended in this work).

### Cluster Log & Health Checks

No new cluster log events or health checks. RDMA timing parameters are centralized in
the `OSDMap` (`mon_rdma_delivery_lease`, `mon_rdma_delivery_drain`, `mon_rdma_cutoff_late_tolerance`).
Pool-level lease/drain settings are removed.

### Other API Interfaces

This work **is** an API change: new additive functions in the Objecter (internal), librados
C++ (public, ABI-frozen via `librados.map`), librados C (public, ABI-frozen) and neorados
(public header, templated). Details are in section 3. No existing function changes
signature. The unreleased prototype names are removed.

No new performance statistics are required for Grafana; see 3.10 for optional counters.

---

## 3. Design

### 3.1 The three options for the C++ APIs

**Option 1 — Parallel interfaces.** For each buffer-taking data-path function `X`, add
`X_rdma` taking an `rdma_token` in place of the buffer.

**Option 2 — Token as a special buffer in a `bufferlist`.** Add a `buffer::raw` subclass
that carries a token; callers pass a bufferlist containing it to the existing functions.

**Option 3 — Polymorphic / templated APIs.** `template<class B> write(off, B&&)` (or a
`std::variant<bufferlist, rdma_token>` parameter) accepting either.

**Option 1b — Keep the prototype's modifier** (`set_rdma_delivery()` after a normal op),
generalised to all ops. Included for completeness because it is the smallest diff.

#### Option 2 in detail

A `bufferlist` is a rope of `ptr` into raw memory, and most code that receives one reads
the bytes. A token buffer has a length but **no addressable bytes**, so:

1. Any `c_str()`, `crc32c()`, `begin().copy()`, `rebuild()`, `hexdump`, `encode`, `append`
   copying, messenger CRC/secure-mode transform, compression or encryption on a bufferlist
   containing a token buffer dereferences nothing valid. Safety would require auditing every
   consumer of every bufferlist on the path, and a future change anywhere could break it.
2. Reads are *output* parameters. The Objecter does `**pb = p->outdata;` (it replaces the
   caller's bufferlist), so a pre-seeded token would be destroyed, and the inline fallback
   data and the token cannot both live in one bufferlist without inventing conventions.
3. The token is not the whole request. Flags (want CRC), advisory-vs-mandatory, and the
   result structure have no place in a buffer, so **a side channel and therefore an API
   change is needed anyway**.
4. No compile-time protection: a token can be passed to `omap_set`, `setxattr`, `cmpext`,
   `exec` input and fails (or corrupts) at run time.
5. No help for the C API (`char *`).
6. One genuine strength: `ptr(off, len)` slicing maps naturally to `base_offset + off`.
   That does not outweigh 1–4; the same effect is obtained with one explicit
   `base_offset`.

**Verdict: reject.**

#### Option 3 in detail

- Exported librados C++ functions live in the shared library; a template in the header
  can only be sugar that calls a non-template exported function — i.e. Option 1 underneath.
- With only two argument types, plain overloads give the same call syntax with none of the
  template error messages. `explicit` constructors on the token type avoid the
  `std::string → token` implicit-conversion trap.
- A `std::variant` parameter does allow *runtime* selection with one call
  (`op.write(off, use_rdma ? V{tok} : V{bl})`), but the caller still has to build either
  object, and RGW's two paths differ in more than the write call (see `rgw_rados.cc`
  `d->rdma` branch).
- Overloads on the same name also lose the greppable marker and complicate Cython and other
  bindings.
- neorados is already template-heavy, so templates would be natural there, but the
  non-template `_rdma` functions are still needed as the implementation.

**Verdict: not as the primary mechanism.** Because it sits *on top of* Option 1, thin
overload/variant sugar can be added later without an ABI change; choosing Option 1 does not
foreclose Option 3.

#### Option 1b in detail

Pros: tiny surface, applies to any op the Objecter supports. Cons: all of the prototype
problems 2–4 in section 1; can't be used for the simple `IoCtx::read` style calls (nothing to
"modify"); no compile-time checking; not expressible in C without a stateful "last op"
handle.

**Verdict: reject for the public API.** The same idea survives *inside* the Objecter as a
private helper used by the `_rdma` builders.

#### Comparison

| Criterion | 1: `_rdma` functions | 2: token in bufferlist | 3: templates / variant | 1b: modifier |
|---|---|---|---|---|
| Existing ABI unchanged | Yes (additive) | Yes, but behaviour of every bufferlist consumer changes | Yes (additive) | Yes |
| Compile-time misuse protection | **Strong** (function absent on unsupported ops) | None | Strong | None |
| Carries flags / result / fallback | Yes (in token struct) | **No** — needs side channel | Yes | Yes |
| Works for C | Yes | No | No | Awkward |
| Works for neorados | Yes | Yes | Yes | Awkward (no "last op" handle) |
| Review / audit cost | Per function | **Whole code base** | Per function | Low |
| Hot-path impact | None | Checks on every bufferlist op | None | None |
| Discoverable / greppable | **Yes** (`*_rdma`) | No | No | Partly |
| Code to write | ~50 functions (see 3.5.9) | Small, but risky | Same as 1 + sugar | Small |

**Recommendation: Option 1.**

### 3.2 The C API

| | C-Option 1: no RDMA in the C API | C-Option 2: parallel `_rdma` functions taking a token struct |
|---|---|---|
| Effort | None | 12 new public functions + 2 support functions + tests + docs |
| Who is excluded | All C consumers, all FFI-based bindings that go through `librados.h` | Nobody |
| ABI risk | None | New structs frozen at release |
| Consistency | C++ and C differ in capability | Same capability set (minus items the C API lacks, below) |
| Reversibility | Can add later | Cannot remove once released |

**Recommendation: C-Option 2, restricted to the core set in 3.5, delivered in phase 2
after the C++ API has proven the semantics.** It is the only option that keeps the C API,
which most language bindings and external applications use, at parity with C++.
If the C struct layout cannot be agreed in this review, C-Option 1 for the first release
loses nothing that cannot be added later.

Two gaps in the existing C API affect this:

1. **There is no sparse-read entry point in the C API at all** (no `sparse` in
   `librados.h`/`librados_c.cc`). `rados_read_op_sparse_read_rdma()` would have no
   non-RDMA sibling, breaking the "suffix on an existing name" rule. **Decision (Q4):
   the first release has no sparse read in the C API, with or without a token.** If C
   sparse reads are wanted later, the plain `rados_read_op_sparse_read()` /
   `rados_aio_sparse_read()` pair and the `_rdma` siblings are added together.
2. **There is no C equivalent of the cluster's RDMA timing values.** The per-pool accessors
   `IoCtx::pool_rdma_delivery_lease()/_drain()` are removed (the values are cluster-wide,
   `rdma-lease-and-fencing.md` 3.11), and their C counterparts are not added. Add
   `rados_get_rdma_timing()` instead (3.6.9).

### 3.3 Naming conventions

| Rule | Statement | Example |
|---|---|---|
| N1 | Suffix `_rdma` is appended to the **complete** existing name, after any prefix | `aio_read` → `aio_read_rdma`; `rados_write_op_write` → `rados_write_op_write_rdma` |
| N2 | The token argument replaces the buffer argument in the same position. Where the length was implicit in the buffer (`bl.length()`), an explicit `len` is added directly after the offset/token. Exception: scatter/gather helpers (`sg_read`, `sg_write`) take their length from the extents, so no `len` is added | `write(off, bl)` → `write_rdma(off, len, tok)`; `IoCtx::write(oid, bl, len, off)` → `write_rdma(oid, tok, len, off)` |
| N3 | Everything else (return value, completion, flags, `prval`, `ec`, snapshot argument) is unchanged | |
| N4 | Types: `librados::rdma_token_t`, `librados::rdma_result_t`, `rados_rdma_token_t`, `rados_rdma_result_t`, `neorados::rdma_token`, `neorados::rdma_result` | follows `obj_watch_t`, `snap_set_t`, `rados_*_t` |
| N5 | Flag constants: `librados::RDMA_WANT_CRC64`, `LIBRADOS_RDMA_WANT_CRC64` (cf. `LIBRADOS_OP_FLAG_*`) | |
| N6 | The words *pull*, *push*, *delivery* are **not** used in public names: direction is implied by the operation (read pushes, write pulls). Prototype names `write_pulled`, `write_full_pulled`, `set_rdma_delivery` are removed from the public API | |
| N7 | If one function has an `&`- and `&&`-qualified form (neorados), the `_rdma` function has both | |

Why a suffix and not a prefix: `write`, `write_full`, `write_full_rdma`, `write_rdma`
sort and tab-complete together; a prefix (`rdma_write`) scatters the family and would not
match the `aio_` / `rados_..._op_` structure. A single mechanical rule is also what a
binding generator or a documentation check needs.

### 3.4 Common types and semantics

> **NOTE — the structures in 3.4.1, 3.4.2 and 3.4.3 need a dedicated review before
> implementation (decision Q11).** The C structures in particular become part of the frozen
> `librados` ABI at first release: field order, sizes, the `reserved` field, how `ranges`
> are returned and the `fallback_*` members all need agreement from the librados/ABI
> owners. The C++ and neorados types are lower risk but share the same field set, so they
> should be reviewed together. Treat the layouts below as a proposal, not a decision.

#### 3.4.1 C++ librados types

```cpp
namespace librados {

inline constexpr uint32_t RDMA_WANT_CRC64  = 1;   // = rdma_delivery_t::FLAG_CRC64NVME
inline constexpr uint32_t RDMA_WANT_CRC32C = 8;   // = rdma_delivery_t::FLAG_CRC32C

// Release object for EARLY_COMPLETION requests. Reference counted. Wraps ceph::rdma::lease::quiet_t.
class rdma_quiet_t {
 public:
  static std::shared_ptr<rdma_quiet_t> create(std::function<void()> on_quiet);
  ceph::mono_clock::time_point quiet_at() const;   // latest known; a hint, not the signal
  void cancel();                                   // disarms on_quiet so destruction does not invoke it
};

struct rdma_range_t {            // was ObjectOperation::rdma_delivery_range
  uint64_t ofs = 0, len = 0, crc64 = 0;
  uint32_t crc32c = 0;
};

struct rdma_result_t {           // was ObjectOperation::rdma_delivery_result
  uint64_t bytes = 0;
  uint32_t flags = 0;            // CRC64_VALID, CRC32C_VALID, COMBINABLE, RANGES,
                                 // DECLINED, LANDED, RESENT, NO_REPLY, QUIET
  static constexpr uint32_t NO_REPLY = 1u << 7;  // timed out / cancelled; no OSD report
  static constexpr uint32_t QUIET    = 1u << 8;  // early mode: nothing pending for this op
  ceph::mono_clock::time_point quiet_at;         // early mode, when not QUIET
  std::vector<rdma_range_t> ranges;
  std::optional<uint64_t> crc64() const;
  std::optional<uint32_t> crc32c() const;
};

struct rdma_token_t {
  static constexpr uint32_t EARLY_COMPLETION = 1u << 4;

  explicit rdma_token_t(std::string token_, uint64_t base_offset_ = 0,
                        uint32_t flags_ = 0, rdma_result_t *result_ = nullptr,
                        bufferlist *fallback_ = nullptr,
                        std::shared_ptr<rdma_quiet_t> quiet_ = nullptr);
  std::string   token;           // opaque; <= RDMA_TOKEN_MAX_LEN
  uint64_t      base_offset;     // window offset of the op's first byte
  uint32_t      flags;           // RDMA_WANT_*, EARLY_COMPLETION
  rdma_result_t *result;         // optional; reset when the op is built
  bufferlist    *fallback;       // reads only: where inline data goes (see D1)
  std::shared_ptr<rdma_quiet_t> quiet; // required with EARLY_COMPLETION
};

class rdma_crc_fold {
 public:
  rdma_crc_fold(uint32_t want_flags);
  void append(const rdma_result_t&);
  std::optional<uint64_t> crc64() const;
  std::optional<uint32_t> crc32c() const;
};

enum class rdma_advice_t { OK, NO_TRANSPORT, CLUSTER_TOO_OLD };
int IoCtx::rdma_advice(const std::string& token, rdma_dir dir, rdma_advice_t *advice);
}
```

The prototype's nested types stay as `typedef`s (`ObjectOperation::rdma_delivery_result
= librados::rdma_result_t`) only if a released version needs them; since the prototype is
unreleased they can simply be removed.

Principle: **the token struct is the only new argument**. `base_offset`, flags, result and
fallback ride in the struct, so every `_rdma` function is the original with one parameter
swapped (N2), and future options (a deadline, a transfer hint) are added to the struct
without new overloads.

The struct is passed by `const rdma_token_t&` and copied at build time (the token string
is stored in the op); only `result` and `fallback` are pointers that must outlive the op.

#### 3.4.2 C types

```c
typedef struct rados_rdma_quiet *rados_rdma_quiet_t;
typedef void (*rados_rdma_quiet_cb_t)(void *arg);   /* must not block */
int  rados_rdma_quiet_create(rados_rdma_quiet_cb_t cb, void *arg, rados_rdma_quiet_t *out);
void rados_rdma_quiet_put(rados_rdma_quiet_t q);    /* drop caller reference */
int  rados_rdma_advice(rados_ioctx_t io, const char *token, int dir, int *advice);

typedef struct rados_rdma_range {
  uint64_t ofs, len, crc64;
  uint32_t crc32c;
} rados_rdma_range_t;

typedef struct rados_rdma_result {
  uint64_t bytes;
  uint64_t crc64;
  uint32_t flags;               /* LIBRADOS_RDMA_RESULT_*, NO_REPLY, QUIET */
  uint32_t crc32c;
  rados_rdma_range_t *ranges;   /* in: caller array, may be NULL          */
  uint32_t ranges_capacity;     /* in: entries in ranges[]                */
  uint32_t ranges_count;        /* out: entries needed; > capacity => truncated */
} rados_rdma_result_t;

typedef struct rados_rdma_token {
  const char *token;            /* NUL-terminated, <= 640 chars           */
  uint64_t base_offset;
  uint32_t flags;               /* LIBRADOS_RDMA_WANT_*, EARLY_COMPLETION */
  uint32_t reserved;            /* must be 0                               */
  rados_rdma_result_t *result;  /* optional                                */
  char *fallback_buf;           /* reads only, optional (D1)               */
  size_t fallback_len;
  rados_rdma_quiet_t quiet;     /* required with EARLY_COMPLETION          */
} rados_rdma_token_t;
```

Functions take `const rados_rdma_token_t *`. The C `ranges` array replaces the C++
`std::vector`; an overflowing result is flagged by `ranges_count > ranges_capacity`, never
by writing past the array. Tokens are ASCII (cuObject descriptors are 81 characters,
`ofi1` tokens at most 618) so NUL-terminated strings are sufficient.

#### 3.4.3 neorados types

neorados must not include `librados.hpp`, so it aliases/adapts the neutral client-part types in `ceph::rdma::lease` and `ceph::rdma::crc_fold`:

```cpp
namespace neorados {

using rdma_advice_t = ceph::rdma::lease::advice_t;

// Release object for EARLY_COMPLETION requests in neorados.
class rdma_quiet {
 public:
  static std::shared_ptr<rdma_quiet> create(fu2::unique_function<void()> on_quiet);
  ceph::mono_clock::time_point quiet_at() const;
  void cancel();
};

struct rdma_result {
  uint64_t bytes = 0;
  uint32_t flags = 0;            // NO_REPLY, QUIET, etc.
  static constexpr uint32_t NO_REPLY = 1u << 7;
  static constexpr uint32_t QUIET    = 1u << 8;
  ceph::mono_clock::time_point quiet_at;
  std::vector<rdma_range_t> ranges;
  std::optional<uint64_t> crc64() const;
  std::optional<uint32_t> crc32c() const;
};

struct rdma_token {
  static constexpr uint32_t EARLY_COMPLETION = 1u << 4;
  std::string token;
  uint64_t base_offset = 0;
  uint32_t flags = 0;
  rdma_result *result = nullptr;
  ceph::buffer::list *fallback = nullptr;
  std::shared_ptr<rdma_quiet> quiet;
};

class rdma_crc_fold { /* wraps ceph::rdma::crc_fold */ };

template<typename CompletionToken>
auto RADOS::rdma_advice(const std::string& token, rdma_dir dir, CompletionToken&& c);
}
```

#### 3.4.4 Lifetime and threading rules (documented per call)

- The token string is copied at build time; the caller may free it immediately.
- `result` and `fallback` must stay valid until the completion fires (default mode) or until the
  `rdma_quiet_t` release callback runs (early completion mode).
- **Default mode:** The Objecter defers delivery of completion and result handling until `max(reply, quiet_at)`
  (or `s + A` on timeout/cancel). When the completion runs, the window is quiet and safe to reuse.
- **Early mode:** The completion fires on reply. `result` indicates whether the window is already quiet (`QUIET`)
  or when it will be (`quiet_at`). The caller-supplied `rdma_quiet_t` is retained by the Objecter until `quiet_at`,
  and its `on_quiet` callback executes once all references are dropped.
- On cancel or timeout, `NO_REPLY` is set. Default mode defers completion to `s + A`; early mode completes
  immediately and holds `rdma_quiet_t` until `s + A`.
- `result` is reset when the op is **built** and filled once before the completion runs. It is written by the
  Objecter/finisher thread; read it only after completion.
- Shutdown: pending deferrals and releases are discarded without running callbacks.

#### 3.4.5 Semantic decisions

**D1 — read fallback.** A read is advisory: an OSD may reply with the data inline
(`bytes == 0`). Where does inline data go in an API with no buffer?

| | D1-a: caller supplies a fallback sink in the token | D1-b: library discards inline data and fails the op with `-EOPNOTSUPP` | D1-c: both (sink optional) |
|---|---|---|---|
| Host-memory callers | Natural | Costs an extra round trip | Natural |
| GPU-direct callers (no host staging buffer) | Must allocate a host buffer of `len` — defeats the purpose | Natural | Natural |
| Matches RGW prototype | RGW passes `pbl = nullptr` and treats "inline data seen" as the fallback signal | Same signal, as an error code | Same |
| Symmetry with write | No | **Yes**: write already uses `-EOPNOTSUPP` = "no transfer started, use the normal path" | Yes |

**Recommendation: D1-c.** `fallback` (C++/neorados) / `fallback_buf` (C) is optional. If
the OSD serves a read inline and a sink is supplied, the data goes to the sink and the op
succeeds with `result->bytes == 0`. If no sink is supplied, the library drops the inline
data and the op's `prval`/return is `-EOPNOTSUPP` with `DECLINED`/inline recorded in
`result`. In a compound op the error is per op.

**D2 — return value of `read_rdma`.** *(Q6: decided; mechanism checked in the source.)*
The return value of a synchronous call, and of an aio completion, is the number of bytes
read, whether placed out of band or returned inline, exactly as for `read`. The per-op `prval`
is 0 or a negative error, exactly as for `read` (it is **not** the byte count today either).
The split between placed and inline bytes is in `result->bytes`.

This needs explicit code, it does not fall out of the existing paths. A successful READ
leaves `rval == 0` on the OSD (`do_read()` only sets `result` on error), and librados
derives the count from the data length on the client: `IoCtxImpl::read()` returns
`bl.length()` and `C_aio_Complete::finish()` sets `rval = blp->length()` when the blob is
non-empty. A pushed read has its data stripped from the reply (`finish_op()` clears
`outdata`), so those paths would report 0. The `_rdma` wrappers therefore return
`result->bytes + inline length`; the C `rados_read_op_read_rdma()` sets `*bytes_read` the
same way.

**D3 — sparse read layout.** With a token, data is placed at its **logical** position:
extent *e* lands at `base_offset + (e.offset − read_offset)` (this is what
`sparse_plan()` in `src/osd/oob_placement.cc` implements). This differs from the inline
sparse read, where data is packed back to back in `data_bl`. The extent map is always
returned inline in the `std::map<uint64_t,uint64_t>` argument. **Holes are not written** —
the caller must zero (or already know) the unwritten bytes of its window. Recommendation:
keep logical placement (no copy for the caller) and document the hole rule loudly.
When the OSD serves the read inline the library returns the packed form in `fallback`
and sets `DECLINED`.

**D4 — which ops are advisory.** Reads (read, sparse read, copy-get) are advisory/degrade
to inline; writes (write, write_full, append) are mandatory pulls. This is a property of
the operation, not an option.

**D5 — prototype names.** Removed, not deprecated (never released).

**D6 — All-or-nothing RDMA for multi-op requests and split reads.** When a client request
contains multiple RDMA operations, or is split into multiple sub-reads (e.g., in
`SplitOp` across EC shards or balanced replicas), either all RDMA operations/sub-reads
must succeed out of band via RDMA, or all must be declined and returned inline in-band.
If a mixed reply occurs (some sub-reads placed out of band and some returned inline):
- The client library (`SplitOp` / `Objecter`) rejects assembling a hybrid response.
- `SplitOp::finish()` flags `-EAGAIN` (`"mixed inline/oob sub-replies, retrying inline"`).
- Because prior attempts may have unsettled writes in flight, the request is retried as an
  unsettled resend (`rdma_history_unsettled = true`, without `FLAG_PRIOR_SETTLED`).
- The OSD (`PrimaryLogPG::oob_read_declined`) declines RDMA for unsettled retries and
  delivers the entire request inline.
- Thus, callers and fallback sinks never observe a partially placed, partially inline
  compound read: the operation either lands 100% out of band via RDMA, or falls back 100%
  in-band (to the fallback sink, or `-EOPNOTSUPP` if no sink is provided).

### 3.5 API tables

Legend — **Dir**: R = library fills the buffer, W = library sends the buffer.
**RDMA?**: Y = RDMA version needed, N = not needed (control path / no bulk transfer).
Item counts are summarised at the end of this section.

**Decisions recorded for ops that do not get an `_rdma` version** (so that the N rows
below are deliberate, not omissions):

| Operations | Decision | Reason | Revisit when |
|---|---|---|---|
| `cmpext` (all layers) | No `_rdma` (Q1) | The compare payload is small (block compare-and-write), and an OSD pull for a compare would add an op type to the pull path | A workload compares multi-MiB ranges |
| Class `exec` / `call` input and output (all layers) | No `_rdma` (Q2) | Control path: payloads are small, structured and defined by each class | A class method moves bulk data |
| omap get/set (all layers) | No `_rdma` (Q5) | Structured key/value data decoded into containers; no bulk-window use case | A use case with large omap values appears |
| `libradosstriper`, `librbd` | Follow-on designs (Q9) | They map their own addressing onto a window; they build on the calls here | Each team starts RDMA work |

#### 3.5.1 Objecter `ObjectOperation` (`src/osdc/Objecter.h`) — internal API

| Function | Buffer | Dir | RDMA? | Proposed | Notes |
|---|---|---|---|---|---|
| `read(off,len,pbl,prval,ctx)` | `pbl` | R | Y | `read_rdma(off,len,tok,prval,ctx,tsize=0,tseq=0)` | optional trailing truncate parameters, as `sparse_read` has (3.6.8) |
| `read(off,len,ec,pbl)` | `pbl` | R | Y | `read_rdma(off,len,tok,ec)` | form used by neorados (no truncate parameters, as today) |
| `sparse_read(off,len,m,data_bl,prval,tsize,tseq)` | `data_bl` | R | Y | `sparse_read_rdma(...)` | extent map stays inline (D3) |
| `sparse_read(off,len,ec,m,data_bl)` | `data_bl` | R | Y | `sparse_read_rdma(...)` | neorados form |
| `sparse_read(off,len)` | none | R | N | — | adds the op only, no output wiring |
| `write(off,bl,tsize,tseq)` | `bl` | W | Y | `write_rdma(off,len,tok,tsize=0,tseq=0)` | one function covers this row and the next; truncate form used by CephFS `write_trunc` (Q8, 3.6.8) |
| `write(off,bl)` / `write(off,bl&&)` | `bl` | W | Y | `write_rdma(off,len,tok)` | replaces `write_pulled(off,len)` |
| `write_full(bl)` / `(bl&&)` | `bl` | W | Y | `write_full_rdma(len,tok)` | replaces `write_full_pulled(len)` |
| `append(bl)` / `(bl&&)` | `bl` | W | Y | `append_rdma(len,tok)` | |
| `writesame(off,write_len,bl)` | `bl` (small pattern) | W | N | — | the large length is *not* transferred |
| `zero`, `truncate`, `remove`, `mapext`, `stat` (all forms) | none / small out | — | N | — | no bulk data |
| `cmpext(off,cmp_bl,prval)`, `(…,ec,mismatch)`, `(off,len,buf,prval)` | `cmp_bl` | W | N | — | decision Q1: payloads are small |
| `checksum(...)` ×2 | init value / small out | — | N | — | result is a few bytes |
| `call(cname,method,indata,…)` (all 5+ overloads) | `indata`/`outbl` | W/R | N | — | decision Q2: control path |
| `copy_get(cursor,max,out_size,…,out_data,…,prval)` | `out_data` | R | **Y** | `copy_get_rdma(cursor,max,tok,…)` | **new**; see 3.6.5 |
| `copy_from`, `copy_from2` | none | — | N | — | OSD-to-OSD; the source OSD may use RDMA internally without an API |
| `getxattr`, `getxattrs`, `setxattr`, `rmxattr`, `cmpxattr` | small | — | N | — | |
| `omap_get_vals*`, `omap_get_keys*`, `omap_get_header`, `omap_get_vals_by_keys` | decoded containers | R | N | — | decision Q5 |
| `omap_set*`, `omap_rm_*`, `omap_clear`, `omap_cmp` | small/structured | W | N | — | decision Q5 |
| `set_alloc_hint`, `create`, `rollback`, `tmap_*`, `list_watchers`, `list_snaps`, `assert_*`, `cache_*`, `stat` | none/small | — | N | — | |
| `write_pulled(off,len)`, `write_full_pulled(len)` | — | — | — | removed | superseded by `write_rdma`, `write_full_rdma` |
| `set_rdma_delivery(tok,base,flags,handler)` | — | — | — | made private | becomes the shared helper used by the `_rdma` builders |

Each `_rdma` builder both **adds the op and sets its descriptor**, so the "last op"
coupling of the prototype disappears.

#### 3.5.2 Objecter high-level helpers (`src/osdc/Objecter.h`) — internal API

| Function | Buffer | Dir | RDMA? | Notes |
|---|---|---|---|---|
| `mutate(...)`, `prepare_mutate_op(...)`, `read(oid,oloc,ObjectOperation&,...)`, `prepare_read_op(...ObjectOperation&...)`, `read_primary` | via `ObjectOperation` | — | N (no change) | already carry RDMA state through `take_rdma()` |
| `read(oid,oloc,off,len,snap,pbl,...)`, `prepare_read_op(oid,off,len,...)`, `read_full` | `pbl` | R | N | librados/neorados route `_rdma` through `ObjectOperation`; no `_rdma` helper is added to avoid more 10-parameter signatures |
| `read_trunc(oid,oloc,off,len,snap,pbl,flags,trunc_size,trunc_seq,onfinish,objver,extra_ops,op_flags)` | `pbl` | R | **Y** | `read_trunc_rdma(oid,oloc,off,len,snap,tok,flags,trunc_size,trunc_seq,onfinish,objver,op_flags)` | decision Q8; builds an `ObjectOperation` and goes through `prepare_read_op()` (3.6.8) |
| `write(...)`, `prepare_write_op`, `append`, `write_full` | `bl` | W | N | same reasoning |
| `write_trunc(oid,oloc,off,len,snapc,bl,mtime,flags,trunc_size,trunc_seq,oncommit,objver,extra_ops,op_flags)` | `bl` | W | **Y** | `write_trunc_rdma(oid,oloc,off,len,snapc,tok,mtime,flags,trunc_size,trunc_seq,oncommit,objver,op_flags)` | decision Q8; goes through `prepare_mutate_op()` (3.6.8) |
| `writesame`, `trunc`, `zero`, `create`, `remove`, `setxattr`, `removexattr`, `getxattr(s)`, `stat`, `mapext`, `rollback_object`, `cmpext` | small/none | — | N | |
| `sg_read_trunc(extents,snap,bl,flags,trunc_size,trunc_seq,onfinish,op_flags)` | `bl` | R | **Y** | `sg_read_trunc_rdma(extents,snap,tok,flags,trunc_size,trunc_seq,onfinish,op_flags)` | decision Q8; one sub-op per buffer fragment, `base_offset` per fragment (3.6.8) |
| `sg_read(extents,snap,bl,flags,onfinish,op_flags)` | `bl` | R | **Y** | `sg_read_rdma(extents,snap,tok,flags,onfinish,op_flags)` | calls the above with 0, 0 |
| `sg_write_trunc(extents,snapc,bl,mtime,flags,trunc_size,trunc_seq,oncommit,op_flags)` | `bl` | W | **Y** | `sg_write_trunc_rdma(extents,snapc,tok,mtime,flags,trunc_size,trunc_seq,oncommit,op_flags)` | length comes from the extents (N2 exception) |
| `sg_write(extents,snapc,bl,mtime,flags,oncommit,op_flags)` | `bl` | W | **Y** | `sg_write_rdma(extents,snapc,tok,mtime,flags,oncommit,op_flags)` | calls the above with 0, 0 |
| `pg_read`, `pg_command`, `osd_command`, `mon_command`, notify/linger | small | — | N | |

#### 3.5.3 librados C++ — `ObjectOperation`, `ObjectWriteOperation`, `ObjectReadOperation`

| Function | Buffer | Dir | RDMA? | Proposed | Notes |
|---|---|---|---|---|---|
| `ObjectWriteOperation::write(off,bl)` | `bl` | W | Y | `write_rdma(off,len,tok)` | |
| `ObjectWriteOperation::write_full(bl)` | `bl` | W | Y | `write_full_rdma(len,tok)` | |
| `ObjectWriteOperation::append(bl)` | `bl` | W | Y | `append_rdma(len,tok)` | |
| `ObjectWriteOperation::write_pulled`, `write_full_pulled` | — | — | — | removed | replaced by the two rows above |
| `ObjectWriteOperation::writesame(off,write_len,bl)` | `bl` | W | N | — | |
| `ObjectWriteOperation::setxattr`, `tmap_update`, `tmap_put`, `omap_set_header` | `bl` | W | N | — | small |
| `ObjectWriteOperation::omap_set(map)` | `map<string,bufferlist>` | W | N | — | decision Q5 |
| `ObjectWriteOperation::exec(cls,method,inbl)` (+ template `exec`) | `inbl` | W | N | — | decision Q2 |
| `ObjectWriteOperation::create, remove, truncate, zero, rmxattr, snap_rollback, selfmanaged_snap_rollback, omap_clear, omap_rm_keys, omap_rm_range, copy_from, copy_from2, set_alloc_hint(2), cache_pin, cache_unpin, mtime(2), undirty` | none | — | N | — | |
| `ObjectOperation::cmpext(off,cmp_bl,prval)` | `cmp_bl` | W | N | — | decision Q1 |
| `ObjectOperation::cmpxattr`, `assert_version`, `assert_exists`, `omap_cmp`, `set_op_flags`, `exec` (read-only template) | small | — | N | — | |
| `ObjectReadOperation::read(off,len,pbl,prval)` | `pbl` | R | Y | `read_rdma(off,len,tok,prval)` | replaces `read()` + `set_rdma_delivery()` |
| `ObjectReadOperation::sparse_read(off,len,m,data_bl,prval,tsize,tseq)` | `data_bl` | R | Y | `sparse_read_rdma(off,len,m,tok,prval,tsize,tseq)` | D3 |
| `ObjectReadOperation::set_rdma_delivery` | — | — | — | removed | |
| `ObjectReadOperation::checksum(...)` | small | — | N | — | |
| `ObjectReadOperation::stat, stat2, getxattr, getxattrs, list_watchers, list_snaps, is_dirty, cache_flush, cache_try_flush, cache_evict` | small | — | N | — | |
| `ObjectReadOperation::omap_get_vals(2)`, `omap_get_keys(2)`, `omap_get_header`, `omap_get_vals_by_keys` | containers | R | N | — | decision Q5 |
| `ObjectReadOperation::exec(...)` | `inbl`/`outbl` | R | N | — | decision Q2 |

#### 3.5.4 librados C++ — `IoCtx` synchronous

| Function | Buffer | Dir | RDMA? | Proposed | Notes |
|---|---|---|---|---|---|
| `write(oid,bl,len,off)` | `bl` | W | Y | `write_rdma(oid,tok,len,off)` | |
| `append(oid,bl,len)` | `bl` | W | Y | `append_rdma(oid,tok,len)` | |
| `write_full(oid,bl)` | `bl` | W | Y | `write_full_rdma(oid,tok,len)` | |
| `read(oid,bl,len,off)` | `bl` | R | Y | `read_rdma(oid,tok,len,off)` | |
| `sparse_read(o,m,bl,len,off)` | `bl` | R | Y | `sparse_read_rdma(o,m,tok,len,off)` | |
| `writesame` | `bl` | W | N | — | |
| `cmpext(o,off,cmp_bl)` | `cmp_bl` | W | N | — | decision Q1 |
| `exec(oid,cls,method,inbl,outbl)` | both | W/R | N | — | decision Q2 |
| `checksum, remove, trunc, mapext, stat, stat2, getxattr(s), setxattr, rmxattr, tmap_update, lock_*, break_lock, list_lockers, notify*, watch*, hit_set_get, set_alloc_hint*, cache_*, snap_*, selfmanaged_*` | small/none | — | N | — | |
| `omap_get_vals(2)`, `omap_get_keys(2)`, `omap_get_header`, `omap_get_vals_by_keys`, `omap_set`, `omap_set_header` | containers | — | N | — | decision Q5 |
| `operate(oid, ObjectWriteOperation*, …)`, `operate(oid, ObjectReadOperation*, pbl, …)` | via op | — | N (no change) | — | carry per-op RDMA state already |
| `pool_rdma_delivery_lease`, `pool_rdma_delivery_drain` | — | — | exists | — | **removed**: the values are cluster-wide, not per pool (`rdma-lease-and-fencing.md` 3.11). Replaced by `Rados::get_rdma_timing()` (3.6.9) |

#### 3.5.5 librados C++ — `IoCtx` asynchronous

| Function | Buffer | Dir | RDMA? | Proposed | Notes |
|---|---|---|---|---|---|
| `aio_write(oid,c,bl,len,off)` | `bl` | W | Y | `aio_write_rdma(oid,c,tok,len,off)` | |
| `aio_append(oid,c,bl,len)` | `bl` | W | Y | `aio_append_rdma(oid,c,tok,len)` | |
| `aio_write_full(oid,c,bl)` | `bl` | W | Y | `aio_write_full_rdma(oid,c,tok,len)` | |
| `aio_read(oid,c,pbl,len,off)` | `pbl` | R | Y | `aio_read_rdma(oid,c,tok,len,off)` | |
| `aio_read(oid,c,pbl,len,off,snapid)` | `pbl` | R | Y | `aio_read_rdma(oid,c,tok,len,off,snapid)` | |
| `aio_sparse_read(oid,c,m,data_bl,len,off)` | `data_bl` | R | Y | `aio_sparse_read_rdma(oid,c,m,tok,len,off)` | |
| `aio_sparse_read(…,snapid)` | `data_bl` | R | Y | `aio_sparse_read_rdma(…,snapid)` | |
| `aio_writesame` | `bl` | W | N | — | |
| `aio_cmpext(oid,c,off,cmp_bl)` | `cmp_bl` | W | N | — | decision Q1 |
| `aio_exec` (template) | in/out | — | N | — | decision Q2 |
| `aio_remove, aio_getxattr(s), aio_setxattr, aio_rmxattr, aio_stat(2), aio_notify, aio_watch*, aio_unwatch, aio_unlock, aio_selfmanaged_snap_*, aio_flush*, aio_cancel` | small/none | — | N | — | |
| `aio_operate(...)` (all overloads) | via op | — | N (no change) | — | |

Implementation note: the simple `aio_read/aio_write` paths in `IoCtxImpl` use the
Objecter's simple helpers, which cannot carry a token. The `_rdma` wrappers will build an
`ObjectOperation` and use the `operate/aio_operate` path (which already tracks aio writes
for `aio_flush` — to be confirmed during implementation). The extra `ObjectOperation`
construction cost is irrelevant for large RDMA transfers and keeps the non-RDMA hot path
untouched.

#### 3.5.6 librados C

| Function | Buffer | Dir | RDMA? | Proposed | Notes |
|---|---|---|---|---|---|
| `rados_write(io,oid,buf,len,off)` | `buf` | W | Y | `rados_write_rdma(io,oid,tok,len,off)` | |
| `rados_write_full(io,oid,buf,len)` | `buf` | W | Y | `rados_write_full_rdma(io,oid,tok,len)` | |
| `rados_append(io,oid,buf,len)` | `buf` | W | Y | `rados_append_rdma(io,oid,tok,len)` | |
| `rados_read(io,oid,buf,len,off)` | `buf` | R | Y | `rados_read_rdma(io,oid,tok,len,off)` | `buf` role taken by `tok->fallback_buf` (D1) |
| `rados_aio_write(io,oid,c,buf,len,off)` | `buf` | W | Y | `rados_aio_write_rdma(io,oid,c,tok,len,off)` | |
| `rados_aio_append(io,oid,c,buf,len)` | `buf` | W | Y | `rados_aio_append_rdma(io,oid,c,tok,len)` | |
| `rados_aio_write_full(io,oid,c,buf,len)` | `buf` | W | Y | `rados_aio_write_full_rdma(io,oid,c,tok,len)` | |
| `rados_aio_read(io,oid,c,buf,len,off)` | `buf` | R | Y | `rados_aio_read_rdma(io,oid,c,tok,len,off)` | |
| `rados_write_op_write(op,buf,len,off)` | `buf` | W | Y | `rados_write_op_write_rdma(op,tok,len,off)` | |
| `rados_write_op_write_full(op,buf,len)` | `buf` | W | Y | `rados_write_op_write_full_rdma(op,tok,len)` | |
| `rados_write_op_append(op,buf,len)` | `buf` | W | Y | `rados_write_op_append_rdma(op,tok,len)` | |
| `rados_read_op_read(op,off,len,buf,bytes_read,prval)` | `buf` | R | Y | `rados_read_op_read_rdma(op,off,len,tok,bytes_read,prval)` | |
| *(no C sparse read exists)* | — | R | N | — | decision Q4: not in the first C release (3.2) |
| `rados_writesame`, `rados_aio_writesame`, `rados_write_op_writesame` | `buf` | W | N | — | |
| `rados_cmpext`, `rados_aio_cmpext`, `rados_write_op_cmpext`, `rados_read_op_cmpext` | `cmp_buf` | W | N | — | decision Q1 |
| `rados_exec`, `rados_aio_exec`, `rados_write_op_exec`, `rados_read_op_exec`, `rados_read_op_exec_user_buf` | in/out | — | N | — | decision Q2 |
| `rados_write_op_omap_set(2)`, `rados_read_op_omap_get_vals(2)` | arrays/iterators | — | N | — | decision Q5 |
| `rados_checksum`, `rados_read_op_checksum`, `rados_getxattr`, `rados_setxattr`, `rados_aio_getxattr(s)`, `rados_aio_setxattr`, `rados_write_op_setxattr`, `rados_*_op_stat`, `rados_notify2`, `rados_aio_notify`, watch, lock, snap, … | small | — | N | — | |
| `rados_write_op_operate(2)`, `rados_aio_write_op_operate(2)`, `rados_read_op_operate`, `rados_aio_read_op_operate` | via op | — | N (no change) | — | |
| *(none)* | — | — | Y | `rados_get_rdma_timing(cluster, &timing)` | support: C parity with `Rados::get_rdma_timing()` (3.6.9) |

#### 3.5.7 neorados (`src/include/neorados/RADOS.hpp`)

| Function | Buffer | Dir | RDMA? | Proposed | Notes |
|---|---|---|---|---|---|
| `ReadOp::read(off,len,out,ec)` | `out` | R | Y | `read_rdma(off,len,tok,ec)` | `&` and `&&` forms |
| `ReadOp::sparse_read(off,len,out,extents,ec)` | `out` | R | Y | `sparse_read_rdma(off,len,extents,tok,ec)` | D3; `&` and `&&` |
| `WriteOp::write(off,bl)` | `bl` | W | Y | `write_rdma(off,len,tok)` | `&` and `&&` |
| `WriteOp::write_full(bl)` | `bl` | W | Y | `write_full_rdma(len,tok)` | |
| `WriteOp::append(bl)` | `bl` | W | Y | `append_rdma(len,tok)` | |
| `WriteOp::writesame` | `bl` | W | N | — | |
| `Op::cmpext`, `ReadOp::cmpext`, `WriteOp::cmpext` | `cmp_bl` | W | N | — | decision Q1 |
| `Op::exec*` / `ClsMethod` exec, `ReadOp::exec`, `WriteOp::exec` | in/out | — | N | — | decision Q2 |
| `ReadOp::get_omap_vals*`, `get_omap_keys`, `get_omap_vals_by_keys`, `WriteOp::set_omap` | containers | — | N | — | decision Q5 |
| `ReadOp::get_xattr(s)`, `stat`, `checksum<T>`, `list_snaps`, `list_watchers`, `get_omap_header`; `WriteOp::create, remove, truncate, zero, rmxattr, setxattr, rollback, set_omap_header, clear_omap, rm_omap_*, set_alloc_hint, set_mtime, …` | small/none | — | N | — | |
| `RADOS::execute(Object, IOContext, ReadOp/WriteOp, …)` | via op | — | N (no change) | — | |
| `RADOS::notify`, `mon_command`, `osd_command`, `pg_command`, `mgr_command`, `watch` | small | — | N | — | |
| *(none)* | — | — | **Y** | `RADOS::get_rdma_timing()` (async, completion token) | decisions Q12 and Q15; replaces the lease and drain accessors that Q12 added. New function with no non-RDMA sibling, like `Rados::get_rdma_timing()` (3.6.9) |

#### 3.5.8 Other layers

| Layer | RDMA? | Notes |
|---|---|---|
| `libradosstriper` (`write`, `write_full`, `append`, `read`, `aio_*`) | Follow-on (Q9) | Natural fit: one token + per-stripe `base_offset`. Out of scope here; builds on `IoCtx::*_rdma`. Needs its own design |
| `librbd` image I/O (`aio_read`, `aio_write`, `sparse` reads) | Follow-on (Q9) | Uses `ObjectReadOperation`/`ObjectWriteOperation`, so inherits this work. Needs its own design |
| CephFS `Filer::read`, `read_trunc`, `write`, `write_trunc` (`src/osdc/Filer.h`) | **Y** (Q14) | Thin wrappers over `sg_*`: `read_rdma`, `read_trunc_rdma`, `write_rdma`, `write_trunc_rdma`. Map file ranges to extents and call `Objecter::sg_*_rdma` |
| `ObjectCacher` / `ObjecterWriteback` | N | Cache of buffer heads: data must pass through the cache, so a window cannot bypass it |
| `pybind/rados` | N | Python buffers; no RDMA requirement |
| `cls` (OSD-side class SDK) | N | Not a client API |
| `librados` test stub (`src/test/librados_test_stub/LibradosTestStub.cc`) | Y | Must implement the new functions (as "declined") so tests of librbd/RGW still link |

#### 3.5.9 Summary of new public/internal functions

| Layer | New functions | Removed prototype functions |
|---|---|---|
| Objecter `ObjectOperation` | 8 (`read_rdma`×2 forms, `sparse_read_rdma`×2 forms, `write_rdma`, `write_full_rdma`, `append_rdma`, `copy_get_rdma`) | `write_pulled`, `write_full_pulled`; `set_rdma_delivery` made private |
| Objecter helpers | 6 (`read_trunc_rdma`, `write_trunc_rdma`, `sg_read_rdma`, `sg_read_trunc_rdma`, `sg_write_rdma`, `sg_write_trunc_rdma`) | — |
| CephFS `Filer` | 4 (`read_rdma`, `read_trunc_rdma`, `write_rdma`, `write_trunc_rdma`) | — |
| librados C++ `Object*Operation` | 5 | `set_rdma_delivery`, `write_pulled`, `write_full_pulled` |
| librados C++ `Rados` / `IoCtx` | 2 (`get_rdma_timing`, `rdma_advice`) | `IoCtx::pool_rdma_delivery_lease`, `_drain` |
| librados C++ `IoCtx` sync | 5 | — |
| librados C++ `IoCtx` aio | 7 | — |
| librados C | 15 (12 ops + `rados_get_rdma_timing`, `rados_rdma_advice`, `rados_rdma_quiet_create/put`) | — |
| neorados | 7 (14 declarations with `&`/`&&`) (`get_rdma_timing`, `rdma_advice`, 5 op families) | — |
| Support utilities | `rdma_crc_fold`, `rdma_quiet_t` (and C/neorados equivalents) | — |
| **Total (Y rows only)** | **≈ 60** | |

### 3.6 Detailed design

#### 3.6.1 Structure and responsibilities

| Component | Responsibility |
|---|---|
| `ceph::rdma::rdma_delivery_t` (`src/rdma/rdma_token.h`) | Wire descriptor. Gains `int64_t send_stamp` for lease origin. |
| `ObjectOperation::*_rdma` builders | Add the op, set `rdma_delivery.back()` and install the result handler in one step. Only place that touches `rdma_delivery` |
| `librados::rdma_token_t` / `rados_rdma_token_t` / `neorados::rdma_token` | Public value types; validated and converted to `rdma_delivery_t` + handler by the librados/neorados layer |
| `rdma_result.h` (`copy_rdma_result`) | Wire `rdma_result_t` → public result. Exists for C++ librados; C and neorados layers adapt equivalents |
| `IoCtxImpl` `_rdma` wrappers | Build an `ObjectOperation` and call `operate`/`aio_operate` |
| `Objecter` | Implements lease origin, timeout handling, dynamic fence deferral (`max_quiet`), clock sync via `MOSDClockPing`, settlement and split-read fan-out |

#### 3.6.2 Correctness argument

The design must preserve five invariants. Each is argued from how the API is built.

- **I1 — a descriptor is attached to exactly the intended op.** In the prototype
  `set_rdma_delivery()` targets `rdma_delivery.back()`; a mistaken call order attaches it
  to the wrong op. In the new design the `_rdma` builder adds the op *and* sets the
  descriptor inside one function, so the vector `rdma_delivery` stays aligned with `ops`
  (`add_op()` already pushes an empty entry per op and asserts `size() == ops.size()`).
  There is no public function that sets a descriptor on an arbitrary op.
- **I2 — a write never silently loses its data.** The `_rdma` write builders never take a
  buffer; the op has `extent.length = len` and no `indata`, and carries `FLAG_PULL`
  (`delivery_t::is_pull()`). An OSD that cannot pull fails the op; the Objecter's existing
  `_rdma_pull_error()` fails it locally below `umbrella` or for a malformed token. So the
  only outcomes are *written in full* or *an error with nothing written*.
- **I3 — a read always yields correct data or a clear signal.** Either the OSD placed the
  bytes (and `result->bytes` says how many), or the reply carries them inline (and they go
  to the fallback sink, or the op fails with `-EOPNOTSUPP` per D1). The prototype already
  guarantees "degradation is always plain in-band data" at the OSD; D1 only decides what
  the client does with it.
- **I4 — no stale result.** The result is reset when the op is built and written once by
  the reply handler (as the prototype does in `reset_rdma_result()`); an op with no reply
  leaves flags 0, which the documentation defines as "a transfer may have started".
- **I5 — delivery mode atomicity across sub-ops and compound ops (All-or-Nothing RDMA).**
  If an operation comprises multiple sub-reads or RDMA ops (e.g., `SplitOp` across EC
  shards / replicas or `sg_read_rdma`), all sub-operations must succeed via RDMA or all must
  be declined inline (D6). A mixed reply is never exposed to the caller: `SplitOp` returns
  `-EAGAIN` and triggers an unsettled inline retry where OSDs decline RDMA and return all
  bytes in-band.

Acceptance criteria (section 1 success criteria) map to the design as: coverage →
tables 3.5.x; uniform naming → 3.3; ABI additive → 3.7; semantics preserved → I1–I5.

#### 3.6.3 Is there a simpler solution?

The simpler solution is Option 1b (keep the modifier, add `set_rdma_delivery` to write ops
and a similar one for `copy_get`). It is a smaller diff, and still fails requirements R2
(no way to express a simple `IoCtx::read` or a C call) and the misuse-protection goal. A
smaller variation of Option 1 — only the `ObjectOperation`-level `_rdma` functions and no
`IoCtx` wrappers — is a legitimate first milestone (milestone 2) and costs nothing in
design terms.

#### 3.6.4 Sparse reads

Current state (derived from the code in this branch):

- Client API: `set_rdma_delivery()` is documented as attachable after `sparse_read()`.
- OSD: `read_push_possible()` accepts `CEPH_OSD_OP_SPARSE_READ` for replicated pools and
  EC primary reads; `plan_read_push()` decodes the extent map, builds `sparse_plan()`
  (logical placement) and `finish_op()` leaves the extent map in the reply with an empty
  data blob.
- OSD declines (inline) for EC **shard-direct** sparse reads: "the fiemap extent map is in
  shard-offset space; interleaving sparse data is a follow-up".
- Client `SplitOp` (balanced / EC-direct split reads): per the `librados.hpp` comment,
  descriptors are fanned out for plain `CEPH_OSD_OP_READ` ops only
  (`SplitOp.cc`, "A sparse read's descriptor is not fanned out (a follow-up)"), so the
  sub-replies of a split sparse read arrive inline and its result reads `DECLINED`
  (`fold_rdma_result()`).
- Objecter: `CB_ObjectOperation_sparse_read` decodes `extents` then `data_bl`; with an
  empty data blob it succeeds with an empty `data_bl`, which is what the `_rdma` form needs.

Needed for R8:

1. API: `sparse_read_rdma` in all layers (tables), D3 semantics documented.
2. Objecter: result handler also reports the extent map and a hole rule; a unit test for a
   sparse read whose extents do not cover the range.
3. OSD: EC shard-direct sparse delivery (map shard-space extents to logical offsets).
4. `SplitOp`: fan out sparse-read descriptors and merge the extent maps.

Until 3 and 4 land, the API is complete and correct but those paths report `DECLINED` and
the inline sparse form is returned (D1 applies).

#### 3.6.5 Copy-get

`COPY_GET` is used by an OSD (`PrimaryLogPG::_copy_some()` → `ObjectOperation::copy_get()`
→ `Objecter::read()`) to fetch an object chunk by chunk from a source OSD for copy-from.
It is **not** exposed by librados, neorados or any public header (no occurrences in
`src/librados`, `src/neorados`, `src/include/rados`, `src/include/neorados`); its only
client is the OSD's own Objecter. So this item adds an Objecter-level function only.

Reply shape: `PrimaryLogPG::do_copy_get()` encodes a single `object_copy_data_t` into
`outdata`: size, mtime, `attrs`, `data` (up to `max`, default `osd_copyfrom_max_chunk` =
8 MiB), omap header, omap data, snaps, reqids, digests, and the continuation `cursor`.
Only `data` is bulk.

Proposal:

- `ObjectOperation::copy_get_rdma(cursor, max, tok, …)`: same parameters as `copy_get()`
  (it has 18 — factor the shared body into a private helper) with `out_data` replaced by
  the token. The window must hold at least `max` bytes starting at `tok.base_offset`.
- OSD (`do_copy_get`): when the op carries a descriptor, push `reply_obj.data` through the
  existing read-push machinery, then encode the reply with an empty `data` blob. Attrs,
  omap, snaps and reqids stay inline. The EC path (`C_CopyFrom_AsyncReadCb`) delivers data
  after an asynchronous read and needs the push to run in that callback; replicated pools
  use `objects_read_sync`.
- Result: `result->bytes` is the data length placed. The `cursor.data_offset` advance is
  unchanged, so the caller's loop is unchanged.
- Advisory like a read: on decline the reply carries `data` inline and the existing code
  path in `_copy_some()` uses `cop->data` as today.
- **Buffer allocation and fencing (Kind 3):** The buffer belongs to the *destination* OSD
  and is allocated from the OSD Arena (one buffer per chunk). The destination OSD submits
  the op in **early completion mode** (`EARLY_COMPLETION`) with an `rdma_quiet_t` whose
  `on_quiet` callback frees or recycles the buffer. If the copy op is cancelled or an
  interval change occurs, the OSD's Objecter retains the `rdma_quiet_t` reference until
  `s + A` before running the callback, safely fencing the memory.

#### 3.6.6 Security

- A token carries an rkey (a remote-memory capability). It must be treated like a
  credential: do **not** log the token string at default debug levels; log a fixed-length
  prefix or a hash. Existing `dout`s that print a token should be reviewed as part of the
  migration.
- Length-check at the API boundary (`<= RDMA_TOKEN_MAX_LEN`) in addition to the OSD's
  check; reject empty tokens with `-EINVAL` (matches the prototype).
- The library never dereferences the token; it only forwards it. No memory registration
  or key handling is added to librados.
- No cryptographic change.

#### 3.6.7 Memory, CPU, scalability

- Memory: per op the existing `delivery_t` (token string ≤ 640 bytes + 2×8) plus one
  handler allocation only when a result is requested (already lazily allocated). The
  `_rdma` wrappers add one `ObjectOperation` temporary for `IoCtx` convenience calls.
- CPU: no change to non-RDMA paths. The `_rdma` paths avoid bufferlist copies altogether.
- Scalability: unchanged; the number of in-flight RDMA ops is bounded by the caller's
  windows and the OSD's existing throttle.

#### 3.6.8 Truncate forms and scatter/gather (CephFS paths)

Decisions Q8 and Q14 add these now. The CephFS client reads and writes file data through
`Filer` → `Objecter::sg_read_trunc()` / `sg_write_trunc()` → `read_trunc()` / `write_trunc()`.
`Filer::read_rdma()`, `read_trunc_rdma()`, `write_rdma()`, and `write_trunc_rdma()` are thin
wrappers that use `Striper::file_to_extents()` to map file offsets to `ObjectExtent` lists and
forward directly to `Objecter::sg_*_rdma()`.

**Truncate parameters.** `truncate_size` and `truncate_seq` are fields of the op's extent
(`op.extent.truncate_size/seq`), applied by the OSD in `do_read()` and the write path
independently of how the data travels, so the descriptor does not interact with them.
`ObjectOperation::read_rdma()` and `write_rdma()` take them as optional trailing
parameters (default 0), as `sparse_read()` and `write(off,bl,tsize,tseq)` already do.

**Why new helpers are needed.** `read_trunc()` and `write_trunc()` take a `pbl`/`bl` and
build their ops directly. They accept an `extra_ops` argument, but `init_ops()` copies only
`extra_ops->ops` and not `rdma_delivery`, so a descriptor passed that way is lost.
`read_trunc_rdma()` and `write_trunc_rdma()` therefore build an `ObjectOperation` with the
`_rdma` builder and submit it through `prepare_read_op()` / `prepare_mutate_op()`, the paths
that already call `take_rdma()`.

**Scatter/gather and Striping Mechanics.**

When CephFS or `Filer` performs I/O on a file, `Striper::file_to_extents()` maps the contiguous logical file byte range `[offset, offset + len)` into a set of `ObjectExtent` structures. Each `ObjectExtent` identifies the target RADOS object (`oid`, `oloc`), the target byte range within that object (`offset`, `length`), and a list of `buffer_extents` (pairs of `{buffer_offset, length}`) indicating where those bytes map within the caller's memory buffer.

The interaction between striping and RDMA descriptors introduces a fundamental structural distinction between in-band CPU copies and zero-copy RDMA delivery:

1. **In-Band Path (CPU Bufferlists):**
   - **Writes:** In `sg_write_trunc()`, the client CPU iterates over `buffer_extents` and copies each non-contiguous chunk from the caller's memory into a single, packed, contiguous `bufferlist` of size `extent.length`. It then issues **a single RADOS op** to the target object.
   - **Reads:** In `_sg_read_finish()`, the OSD returns a contiguous `bufferlist` for the object extent. The client CPU iterates over `buffer_extents` and scatters the returned bytes into their respective offsets in the caller's buffer.

2. **RDMA Path (Linear Descriptors vs Non-Contiguous Memory):**
   - An RDMA delivery descriptor (`ceph::rdma::delivery_t`) carries a single `{token, base_offset, length}` tuple.
   - The OSD-side zero-copy engine maps object range `[O, O + L)` strictly linearly to memory window range `[base_offset, base_offset + L)`.
   - **There is no scatter/gather list inside a single RDMA wire descriptor.**
   - Consequently, when an object extent has multiple `buffer_extents` separated by stride gaps in the caller's memory window (which occurs whenever `stripe_count > 1`), a single RADOS op cannot place or pull data directly across those disjoint memory offsets.

**How Striped Layouts are Handled:**

To support striped layouts without requiring wire protocol or OSD-side changes, `Objecter::sg_*_rdma` handles `buffer_extents` as follows:

| Layout Case | `buffer_extents` per Extent | Op Breakdown & Behavior | Op Count |
|---|---|---|---|
| **Simple Layout** (`stripe_count == 1`, CephFS default) | Exactly 1 fragment per extent | **One RADOS op** per object extent. `base_offset = tok.base_offset + fragment.buffer_offset`. Data is linearly contiguous in both object and window. | 1 op per object (same as in-band) |
| **Striped Layout** (`stripe_count > 1`) | $K$ fragments per extent ($K > 1$) | Decomposed into **$K$ separate sub-ops** (each of size `stripe_unit`). Sub-op $k$ targets object range `[extent.offset + sum(len_{<k}), len_k)` with `base_offset = tok.base_offset + fragment_k.buffer_offset`, carrying the same token string. | $K$ ops per object (increased op fan-out) |
| **Single Extent Shortcut** (`extents.size() == 1` && 1 fragment) | Exactly 1 fragment | Directly dispatches a single `read_trunc_rdma()` or `write_trunc_rdma()`. | 1 op |

**Tradeoffs & Long-Term Roadmap:**

- **Current Tradeoff:** Preserves the core invariant that one wire descriptor maps to one contiguous window range (`I1`), requiring zero changes to OSD wire formats (`delivery_t`), OSD placement plans, or OSD-side NIC DMA engines. The cost is that striped files with `stripe_count > 1` generate $K$ smaller RADOS ops (each at least one `stripe_unit`) rather than one aggregated op per object.
- **Long-Term Solution (Scatter-Gather Tokens):** The long-term architecture for striped layouts is to introduce **scatter-gather token descriptors** (e.g., carrying an array of `{base_offset, length}` window segments per op). This would allow the OSD NIC to execute multi-segment scatter/gather DMA directly for a single RADOS op across non-contiguous memory slots. Scatter-gather tokens require a new wire protocol version, complex placement planning on OSDs, and updated completion/settling logic, and are therefore **explicitly out of scope** for this release.

**Result and completion.**
- The call has one `result`. It is the fold of the sub-op results; `SplitOp::fold_rdma_result()`
  already folds sub-read results into one (bytes summed, ranges gathered, `DECLINED` when
  nothing was sent), and is moved to a shared helper so the Objecter and SplitOp use the same
  rule. Which origin `crc_range_t.ofs` is relative to (token base or descriptor base) must be
  confirmed so that the aggregator rebases ranges to `tok.base_offset` correctly.
- Reads complete with the bytes read (D2): placed plus inline, summed over sub-ops.
- Writes keep today's semantics: no atomicity across objects; the completion carries the
  first error. A write is a mandatory pull, so one sub-op failing with `-EOPNOTSUPP` fails
  the call, and the caller falls back to the buffer API for the whole call.
- Reads are advisory, but per D6 / I5 (All-or-Nothing RDMA), a mixed response where some
  sub-ops deliver out of band and others return inline cannot be assembled. In that event,
  the client library retries the whole I/O inline without RDMA tokens, ensuring all data
  arrives in-band into the fallback sink (or fails uniformly with `-EOPNOTSUPP` if no sink
  was provided).

**Out.** `ObjectCacher`/`ObjecterWriteback` do not get an `_rdma` path (see 3.5.8).

#### 3.6.9 Cluster RDMA timing for callers outside the Objecter: `get_rdma_timing()`

**What is needed, and why.** The delivery lease, the drain and the late tolerance are three cluster-wide values in the `OSDMap` (`rdma-lease-and-fencing.md` 3.11). That design removes the per-pool accessors `IoCtx::pool_rdma_delivery_lease()` / `_drain()`, because the values no longer belong to a pool, and keeps the values internal to the library. This is enough for every RADOS op: the Objecter reads the values itself when it stamps an attempt and applies the fence (`rdma-lease-and-fencing.md` 3.2, 3.9).

It is not enough for a caller that moves data **without a RADOS op** and has to bound that transfer with the same values. RGW is that caller. A staged GET or PUT calls `RDMAExecutor::rdma_push()` or `rdma_pull()` directly ([`rdma-component-design.md`](rdma-component-design.md:1) 3.5.4). Those calls take `rdma_bounds` built from `timing.bounds_from(now)`. The transfer does not pass through the Objecter, so nothing there hands RGW the values, and with the pool accessors gone RGW uses `get_rdma_timing()` (which wraps `ceph::rdma::lease::timing_from(osdmap)`).

A second reason is a map change. A change to any of the three values is one `OSDMap` epoch in which every pool is force-resent and every PG re-peers (`rdma-lease-and-fencing.md` 3.11). A staged transfer that spans such an epoch is bounded by the old values and gets no help from the new ones, so it can simply time out. The caller must therefore read the values when each transfer starts, and not once at start-up, and must be able to tell which map they came from.

**Alternatives that were rejected.**

| Alternative | Why not |
|---|---|
| Keep `IoCtx::pool_rdma_delivery_lease()` / `_drain()` | The values are not per pool any more (they are in the `OSDMap`, because with tiering a client could not know which pool's values governed a transfer). An `IoCtx` argument would be ignored, and the tolerance has no accessor at all |
| A RGW option (or RGW reading `mon_rdma_delivery_lease` from its own configuration) | The `mon_rdma_*` options are read by the monitor. A copy in the RGW configuration can differ from the `OSDMap`, which is what the OSDs count with. The point of 3.11 is that nobody holds a second copy |
| A flat cap in RGW (12 s at the largest values) | It is the prototype's `delivery_fence()`, which makes every transfer wait for the worst case when the cluster is configured lower. Also, a budget longer than the cluster's can outlive the lease that the OSDs enforce |
| Make the Objecter carry the transfer | RGW's staged transfer is between RGW and the S3 client, with no RADOS op. Giving the Objecter a transfer job for it is a different design |
| Expose the whole `OSDMap` | It is not a public type of librados, and the caller needs three numbers |

**Interface.** The call is on the cluster handle, not on an `IoCtx`: the values are cluster-wide, and an RGW instance holds a `librados::Rados` (`RGWRados::rados`, `get_rados_handle()`).

```cpp
namespace librados {

struct rdma_timing_t {
  double   lease = 0;        // seconds: how long after the lease origin an OSD may still start a transfer
  double   drain = 0;        // seconds: how long after that the transfers already started may take
  double   tolerance = 0;    // seconds: how late a libfabric cut-off may end past lease + drain
  uint32_t epoch = 0;        // the OSDMap epoch the values were read from
};

class Rados {
 public:
  /**
   * The RDMA timing values of the cluster, from the OSDMap this client holds now.
   * Blocks until the client has its first OSDMap (as rdma_advice() does).
   * Returns 0 and fills *timing; or a negative errno:
   *   -EINVAL      timing is null
   *   -ENOTCONN    not connected
   *   -ETIMEDOUT   no OSDMap within rados_mon_op_timeout
   *   -EOPNOTSUPP  require_osd_release is below umbrella: the values are not published
   *                (rdma_advice() says CLUSTER_TOO_OLD)
   */
  int get_rdma_timing(rdma_timing_t *timing);
};
}
```

```c
typedef struct rados_rdma_timing {
  double   lease, drain, tolerance;   /* seconds */
  uint32_t epoch;
  uint32_t reserved;                  /* must be 0 */
} rados_rdma_timing_t;
/* As the C++ call. */
int rados_get_rdma_timing(rados_t cluster, rados_rdma_timing_t *timing);
```

```cpp
namespace neorados {
struct rdma_timing { double lease = 0, drain = 0, tolerance = 0; uint32_t epoch = 0; };
// Asynchronous, as RADOS::rdma_advice(): the completion signature is
// void(boost::system::error_code, rdma_timing). With an OSDMap (epoch != 0) it completes at
// once (posted, not inline); otherwise it waits with Objecter::wait_for_latest_osdmap().
template<typename CompletionToken>
auto RADOS::get_rdma_timing(CompletionToken&& token);
}
```

**Behaviour.**

- It is a **read of the current map**, in the same way as the accessors it replaces: `RadosClient::get_rdma_timing()` calls `wait_for_osdmap()` and reads the three fields under `Objecter::with_osdmap()`. It sends nothing, allocates nothing and takes no lock beyond the map's read lock, so a call for every staged transfer is acceptable. It is not on the non-RDMA hot path.
- The values are **a snapshot**. A map change after the call does not change them, and the caller does not need a notification: its transfer is bounded by its own budget and ends by `land_by` at the latest. `epoch` tells the caller which map the budget came from, for logs and for a test that changes the values during a transfer.
- **The Objecter does not use this call.** It reads the values of the map each attempt is stamped with, and keeps them for that attempt (`rdma-lease-and-fencing.md` 3.11, "Nothing is compared across epochs"). This call does not change what the library fences, so a caller that ignores it, or reads a value that is already out of date, cannot weaken the fence of a RADOS op.
- `tolerance` is not part of RGW's budget (the cuObject backend does not use it, and a libfabric cut-off bounds itself). It is returned so that a caller that computes its own fence (`A = lease + drain + tolerance`, `rdma-lease-and-fencing.md` B.3) has the same three values as the library, and so that no second accessor has to be added later.
- Below `umbrella` no descriptor can be sent and the fields are not published, so the call fails with `-EOPNOTSUPP` and the caller does not use RDMA. It never returns made-up defaults.

**How RGW uses it** (`rdma-component-design.md` 3.5.4):

```cpp
librados::rdma_timing_t t;
if (rados.get_rdma_timing(&t) < 0)
  return -ENOTSUP;                                 // inline HTTP, as for any other decline
auto budget = std::chrono::milliseconds(int64_t((t.lease + t.drain) * 1000));
ssize_t r = RDMAExecutor::rdma_pull(key, descr, plan, &in, budget);
```

**Tests** (`src/test/librados/misc_rdma_cxx.cc`, the C and neorados equivalents beside the other `_rdma` tests): the call returns the values the monitor published, and the epoch of the map they came from; a change of a `mon_rdma_*` option is seen by the next call and not by an earlier snapshot; `-EINVAL` for a null pointer; `-EOPNOTSUPP` below `umbrella`; the neorados call completes once when it has no map.

### 3.7 Upgrade & Backwards Compatibility

- **Source/ABI:** additive. C++ librados: new non-virtual member functions on
  `ObjectReadOperation`, `ObjectWriteOperation`, `IoCtx` and new namespace-scope types.
  **No virtual functions are added** (that would change the vtable exported via
  `librados.map`). `LIBRADOS_14.2.0` already exports `librados::v14_2_0::*`; C functions
  are covered by `rados_*` in `LIBRADOS_PRIVATE`. Verified at build by `abidiff`.
- **Prototype names** are removed; they have never been in a release (descriptors are gated
  on `require_osd_release` `umbrella`).
- **Mixed versions:** unchanged from the prototype. New client + old OSD: descriptors are
  withheld and results report `DECLINED`/`-EOPNOTSUPP`. Old client + new OSD: no
  descriptors, normal behaviour. No wire change in this work except copy-get (new OSD
  behaviour when a descriptor is present on `COPY_GET`; an OSD that does not know descriptors
  skips them, and one that does ignores a descriptor on an op it cannot push
  (`read_push_possible()`), so either replies inline — D4 advisory semantics hold).
- **neorados:** `impl_size` of `Op` may need to grow; neorados is a header API, so it is
  a source-level recompile for users.

### 3.8 Limits and Config Settings

Centralized config options: `mon_rdma_delivery_lease`, `mon_rdma_delivery_drain`,
`mon_rdma_cutoff_late_tolerance`. Pool-level options are removed. Compile-time constant:
`RDMA_TOKEN_MAX_LEN` (640, validated in the client API).

### 3.9 Security & Packaging

- New 3rd-party components: none. New package/container: none. Cryptographic changes: none.
- Security risk from the interface change: the token as a credential (3.6.6).

### 3.10 Debug Strategy & Performance Counters

- `ldout(cct, 20)` at op build time for each `_rdma` builder (op, off, len, base_offset,
  flags, token *prefix* only); result flags at completion.
- Existing admin-socket `dump_ops_in_flight` for the Objecter already shows ops; include a
  `rdma` marker when `has_rdma_delivery()`.
- Optional new Objecter counters (not required by the API): `rdma_ops`, `rdma_declined`
  (reads served inline), `rdma_pull_failed`. A high `rdma_declined` ratio is the first
  thing support will want to see.
- Callhome: no additional data.

---

## 4. Test/Validation Strategy

### 4.1 Existing Test Suite Inventory (Baseline)

The current RADOS client test suites in Ceph are comprehensive for in-band buffer operations:

| Test Suite / Directory | Approximate Existing Tests | Key Areas Covered |
|---|---|---|
| `src/test/osdc/` | ~30 tests (`test_rdma_delivery.cc`) | Wire descriptors, CRC folding, descriptor alignment, settle state, `take_rdma`. |
| `src/test/librados/` (C++ API) | ~300 tests | `io_cxx.cc` (~42), `aio_cxx.cc` (~60), `misc_cxx.cc` (~38), `split_op_cxx.cc` (~18), `tier_cxx.cc` (~78), `snapshots_cxx.cc` (~21), `stat_cxx.cc` (~9), `list_cxx.cc` (~20), `lock_cxx.cc` (~16), `asio.cc` (~29). |
| `src/test/librados/` (C API) | ~260 tests | `io.cc` (~24), `aio.cc` (~45), `c_read_operations.cc` (~17), `c_write_operations.cc` (~8), `misc.cc` (~12), `snapshots.cc` (~13), `stat.cc` (~9), `list.cc` (~11), `lock.cc` (~16), `pool.cc` (~9). |
| `src/test/neorados/` | ~89 coroutine tests (`CORO_TEST_F`) | `read_operations.cc` (~15), `write_operations.cc` (~8), `io.cc` (~14), `misc.cc` (~12), `snapshots.cc` (~11), `watch_notify.cc` (~7), `pool.cc` (~6), `list.cc` (~3), `cmd.cc` (~3), `ec_io.cc` (~2). |
| **Total Baseline** | **~680 tests** | Non-RDMA buffer-based I/O, control operations, snapshots, and administration. |

### 4.2 Required RDMA Test Coverage Matrix & New Test Estimates

To ensure functional equivalence with non-RDMA data paths, every data-path operation (reads, sparse reads, writes, write_full, append, truncate forms, scatter/gather, and copy-get) requires an equivalent set of RDMA test cases covering:
1. Normal success (out-of-band placement / pull).
2. Fallback to inline data (advisory reads with sink, or `-EOPNOTSUPP` without sink per D1-c).
3. Error conditions (empty token, malformed/over-length token, non-existent object, unaligned offsets, cancelled/timed-out operations).
4. Compound operations (multi-op requests with mixed/all RDMA ops, split-op retry behavior per D6/I5).
5. Data integrity verification (CRC-64/NVME, CRC-32C, range verification).

| Target Layer | Test File Strategy | Estimated New RDMA Tests | Scope & Scenarios Covered |
|---|---|---|---|
| **Objecter & Core Descriptors** | `src/test/osdc/test_rdma_delivery.cc` | ~20 new tests (total ~50) | `ObjectOperation` `*_rdma` builders, `take_rdma()` in all prepare paths, truncate helpers (`read_trunc_rdma`, `write_trunc_rdma`), scatter/gather helpers (`sg_*_rdma`), copy-get chunk delivery, descriptor alignment invariants (`I1`, `I2`). |
| **librados C++ API** | `src/test/librados/io_rdma_cxx.cc`<br>`src/test/librados/aio_rdma_cxx.cc`<br>`src/test/librados/split_op_rdma_cxx.cc`<br>`src/test/librados/misc_rdma_cxx.cc` | ~40 new tests | Sync `IoCtx::*_rdma`, `IoCtx::aio_*_rdma`, compound `ObjectReadOperation`/`ObjectWriteOperation` `*_rdma`, sparse read with logical hole placement (D3), return value semantics (D2), fallback sink handling (D1), split-op all-or-nothing retry (D6). The `Rados::get_rdma_timing()` tests are in `src/test/librados/misc_rdma_cxx.cc` (3.6.9). |
| **librados C API** | `src/test/librados/io_rdma.cc`<br>`src/test/librados/aio_rdma.cc`<br>`src/test/librados/c_read_operations_rdma.cc`<br>`src/test/librados/c_write_operations_rdma.cc` | ~30 new tests | C sync `rados_*_rdma`, C aio `rados_aio_*_rdma`, C op builders `rados_read_op_*_rdma` / `rados_write_op_*_rdma`, C struct layout assertions (`sizeof`, member offsets, `reserved == 0`), `rados_get_rdma_timing()`. |
| **neorados API** | `src/test/neorados/read_operations_rdma.cc`<br>`src/test/neorados/write_operations_rdma.cc`<br>`src/test/neorados/io_rdma.cc` | ~20 new tests | `ReadOp::*_rdma` and `WriteOp::*_rdma` (`&` and `&&` overloads), coroutine completions, async `get_rdma_timing()`, `error_code` mapping (`-EOPNOTSUPP`). |
| **CephFS Filer & Striping** | `src/test/osdc/test_filer_rdma.cc` | ~12 new tests | `Filer::read_rdma`, `read_trunc_rdma`, `write_rdma`, `write_trunc_rdma` over single-fragment (`stripe_count = 1`) and striped (`stripe_count > 1`) layouts; verifies sub-op decomposition and folded results. |
| **Total New Tests** | | **~120 new RDMA tests** | Full data-path equivalence across Objecter, librados (C/C++), neorados, and Filer. |

### 4.3 Test File Organization: Separate Mirror Files vs. Interleaved

We evaluated two architectural patterns for housing the new RDMA test cases:

- **Option A (Interleaving into existing files):** Inserting `TEST_P(LibRadosIo, ReadRdma)` directly into `io.cc` / `io_cxx.cc`.
  - *Pros:* Keeps related feature tests near their buffer counterparts.
  - *Cons:* Blurs dependencies; clutters baseline unit test runs; complicates testing on minimal or non-RDMA hardware; hinders targeted test execution.
- **Option B (Separate Mirror Files — Recommended):** Creating dedicated test files mirroring the existing names (e.g., `io_rdma_cxx.cc`, `aio_rdma_cxx.cc`, `io_rdma.cc`, `read_operations_rdma.cc`).
  - *Pros:*
    - Clean isolation of RDMA test fixtures, memory registration, and window allocation logic.
    - Allows building dedicated ctest targets (`unittest_librados_rdma`, `unittest_neorados_rdma`).
    - Standard non-RDMA unit test suites remain fast, self-contained, and completely independent of OFI/RDMA libraries.
    - Simplifies CI job filtering and optional execution on hardware-constrained runners.

**Decision:** Adopt **Option B (Separate Mirror Files)** for all end-to-end librados, neorados, and Filer integration tests. Pure descriptor/wire-format unit tests that require no network transport remain in `src/test/osdc/test_rdma_delivery.cc`.

### 4.4 Hardware Independence, Optional Execution, and CI Strategy

Not all developer systems, build environments, or CI runners have physical InfiniBand/RoCE adapters or kernel RDMA modules (`ib_uverbs`, `rdma_rxe`). The test suite is designed to accommodate all environments gracefully:

1. **Hardware-Free Unit Tests (Run Everywhere in `make check`):**
   - Tests in `test_rdma_delivery.cc` (wire descriptor serialization, CRC-64/NVME and CRC-32C folding, descriptor alignment, `_rdma_pull_error()` validation) and C struct layout `static_assert` tests execute entirely in memory with no network or hardware dependencies.

2. **Software Provider Emulation in CI (Full Stack without RDMA Hardware):**
   - In standard upstream CI and containerized environments, tests run against libfabric's software `tcp` or `sockets` provider (`WITH_OOB_OFI=ON`, `OFI_PROVIDER=tcp`).
   - This executes the complete out-of-band wire protocol, OSD placement engine, and client result delivery paths without requiring specialized network hardware.

3. **Graceful Skipping via `GTEST_SKIP()` on Unsupported Hosts:**
   - RDMA integration test fixtures probe for active OOB/RDMA transport initialization at runtime (`SetUp()`).
   - If the local environment lacks OFI providers or RDMA transport support, the fixture calls `GTEST_SKIP("RDMA/OFI transport unavailable on this host")`, marking the test as skipped rather than failing the build.

4. **GTest Filtering & Test Naming Conventions:**
   - All RDMA test fixtures and test cases adhere to the naming convention containing `*Rdma*` (e.g., `LibRadosIoRdmaPP.*`, `NeoRadosReadOpsRdma.*`).
   - Developers and CI scripts can easily filter test execution:
     - Run only RDMA tests: `--gtest_filter=*Rdma*`
     - Exclude RDMA tests on minimal environments: `--gtest_filter=-*Rdma*`

### 4.5 Additional Validation & Stress Dimensions

- **Data Integrity & CRC Stress:** Random offset/length read, write, append, and sparse-read tests over registered memory windows, verifying CRC-64/NVME and CRC-32C checksum verification end-to-end.
- **Sparse Read Hole Verification:** Verifies D3 by pre-filling windows with marker patterns and asserting that unwritten holes between extents remain strictly untouched.
- **Fault Injection & Settle State Verification:** Injects OSD kills, op timeouts, network stalls, and client cancels to verify window-reuse intervals (lease + drain + tolerance) and resend settle flags (`FLAG_PRIOR_SETTLED`).
- **Compatibility & Upgrade Testing:**
  - Old OSD + New Client: Validates that descriptors are withheld below `umbrella` and advisory reads gracefully degrade inline with `DECLINED` flags.
  - New OSD + Old Client: Validates standard in-band buffer operations remain 100% unaffected.
- **Performance Benchmarking:** Measures throughput, CPU utilization, and latency comparing `_rdma` zero-copy vs traditional buffer paths across payload sizes from 4 KiB to 8 MiB.

---

## 5. Maintenance (on Epic closure)

- Update the librados and S3-over-RDMA documentation (replace prototype names).
- Link the DST material and the `_rdma` API reference.
- Record follow-on work: `libradosstriper`, `librbd`, CephFS `sg_read/sg_write`,
  scatter-gather tokens, C sparse reads.

---

## Appendix A — Prototype inventory (this branch)

| Item | Location |
|---|---|
| `ObjectReadOperation::set_rdma_delivery` | `src/include/rados/librados.hpp`, `src/librados/librados_cxx.cc` |
| `ObjectWriteOperation::write_pulled`, `write_full_pulled` | same |
| `ObjectOperation::rdma_delivery_range/_result`, `RDMA_DELIVERY_WANT_CRC64/CRC32C` | `librados.hpp` |
| `IoCtx::pool_rdma_delivery_lease/_drain` | `librados.hpp`, `RadosClient.cc` |
| `ObjectOperation::set_rdma_delivery`, `write_pulled`, `write_full_pulled`, `rdma_delivery`, `rdma_oob_handler`, `take_rdma` | `src/osdc/Objecter.h` |
| `Objecter::Op::rdma_*` resend/settle state, `fan_out_rdma`, `_rdma_pull_error` | `src/osdc/Objecter.{h,cc}`, `SplitOp.{h,cc}` |
| `copy_rdma_result` | `src/librados/rdma_result.h` |
| Wire: `rdma_delivery_t`, `rdma_result_t`, `rdma_range_t` | `src/rdma/rdma_token.h` |
| Consumers | `src/rgw/driver/rados/rgw_rados.cc`, `rgw_putobj_processor.cc`, `src/rdma/lease/client/` |

## Appendix B — Issues resolved by previous reviews

### B.1 Decisions from review 1

| # | Question | Decision | Where applied |
|---|---|---|---|
| Q1 | RDMA version of `cmpext`? | **No.** Compare payloads are small | 3.5 decisions table; all `cmpext` rows are N |
| Q2 | RDMA version of class `exec`/`call`? | **No (agreed, documented).** Control path; revisit if a class method moves bulk data | Scope; 3.5 decisions table; Limitations; `exec`/`call` rows are N |
| Q3 | Sparse read layout | **Logical placement, holes untouched**, documented loudly (D3) | D3; Risks |
| Q4 | C API sparse read | **Left out of the first C release**, with and without a token; if added later, plain and `_rdma` functions are added together | 3.2; 3.5.6 |
| Q5 | Omap with tokens? | **No** | 3.5 decisions table; omap rows are N |
| Q6 | Return value of `read_rdma` | **Bytes read** (placed + inline). Checked against the source: it is not automatic, so the `_rdma` wrappers add `result->bytes` | D2 |
| Q7 | Copy-get window lifetime and fencing | **Per chunk**, allocated from OSD Arena, early completion mode with `rdma_quiet_t` holding the buffer | 3.6.5 |
| Q8 | Truncate forms and `sg_read`/`sg_write` for CephFS | **Add now** (reversal of the earlier suggestion) | R9; 3.5.1, 3.5.2; new 3.6.8; milestone 5; tests |
| Q9 | `libradosstriper`, `librbd` | **Follow-on designs (agreed, documented)** | Scope; 3.5 decisions table; 3.5.8 |
| Q10 | Read fallback | **D1-c**: optional fallback sink; without one an inline reply is `-EOPNOTSUPP` | D1 |
| Q11 | C struct layout | **Accepted as a proposal; the structures must be reviewed before implementation** | Note at 3.4.1; Risks |
| Q12 | neorados lease/drain accessors | **Add (async)**. Superseded by Q15: the call is now `RADOS::get_rdma_timing()` | 3.5.7; milestone 4 |
| Q13 | Mixed inline/OOB sub-ops in compound/split reads | **All-or-nothing (D6)**: if some sub-ops are placed OOB and some declined inline, retry the whole I/O inline. No hybrid state is exposed. | D6; I5; 3.6.8 |
| Q14 | CephFS `Filer` wrappers (`read`, `read_trunc`, `write`, `write_trunc`) | **Add `_rdma` siblings now**: `read_rdma`, `read_trunc_rdma`, `write_rdma`, `write_trunc_rdma` implemented as thin wrappers over `sg_*_rdma` | R9; 3.5.8; 3.5.9; 3.6.8; milestone 5 |

### B.2 Decisions from review 2

| # | Question | Decision | Where applied |
|---|---|---|---|
| Q15 | How does RGW read the lease and drain for a staged transfer, now that the pool accessors are gone ([`rdma-component-design.md`](rdma-component-design.md:1) 3.5.4)? | **Add a read-only `Rados::get_rdma_timing(rdma_timing_t*)`** with `lease`, `drain`, `tolerance` and the map `epoch`, from the client's current `OSDMap` (wrapping `timing_from(osdmap)`); blocks for the first map like `rdma_advice()`. C (`rados_get_rdma_timing`) and neorados (`RADOS::get_rdma_timing`) parity calls replace the lease and drain accessors that Q12 and 3.2 added. The per-pool accessors are removed | 3.5.4, 3.5.6, 3.5.7, 3.5.9, 3.6.9; milestones 4 and 6 |
