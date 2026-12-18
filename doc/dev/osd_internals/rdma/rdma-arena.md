# Managing Memory for RDMA Operations: the Out-of-Band Arena — Design Document

Design document version 0.4, 26 Nov 2026

> **Status:** draft for review. Nothing in this document is implemented except the prototype
> arena it starts from.
>
> **Review update to 0.4 (3.11, Q22 to Q30):** 3.11 is rewritten against `memory-pool.md` and
> section 14 of `rdma-component-design.md`, which register each region once for peers and have no
> per-buffer registration, cache of registered buffers or revoke. Q22 is restated as the question of
> OI-25 of the component design, Q23, Q25, Q26 and Q30 are closed as moot, and Q24 is reworded for the
> per-initiator registrations. No rule, extension or interface of this document was changed.
>
> **Changes from 0.3:** a review note, **3.11**, lists where this document and
> `rdma-component-design.md` sections 13 and 14 (gather windows replaced by arena buffers with
> per-buffer access, revoke and a registered-buffer cache) disagree, what each document would
> have to change, and open questions Q22 to Q30 in 3.8. No rule, extension or interface of this
> document was changed. The component design assumes that the changes proposed here are not
> implemented.
>
> **Changes from 0.2:** **Extension 3** (an arena that only registers memory that another
> allocator owns, such as SPDK's, and RDMA tokens for it) is added: the additions to Section 1,
> the design in 3.10, open questions Q14 to Q21 in 3.8, rules R14 to R18, and the tests in
> Section 4. The question it answers is whether the arena must change for that use: it must,
> in three small ways, and it does not make tokens (3.10.1). Extension 1 is amended where
> Extension 3 touches it (R3, the notes on Q1 and Q2, the table of 3.1, 3.3 and 3.5).
>
> **Changes from 0.1:** **Extension 2** (an arena over memory that already exists and is
> already pinned, such as an NVMe controller memory buffer) is added: the additions to
> Section 1, the design in 3.9, open questions Q7 to Q13 in 3.8, and the tests in Section 4.
> Extension 1 is amended where Extension 2 changes it (rules R7 and R8, the `region_t`
> description, the correctness argument points 3 and 4, the limits and dump fields of 3.5).
>
> **Scope of this version:** the prototype arena as it is today, **Extension 1** (memory
> registration hooks, modelled on SPDK's memory maps, in 3.2), **Extension 2** (an arena
> over borrowed memory, in 3.9) and **Extension 3** (a registration-only arena, and tokens
> for memory that another allocator owns, in 3.10). Further extensions are to be added as
> numbered subsections after 3.11 (3.12 onward) and as new rows in the tables of Section 1;
> the structure below is meant to take them without rewrites.
>
> **Companion documents:** `rdma.md` (the commits of the S3-over-RDMA prototype),
> `message-rdma-design.md`, `librados-rdma-api-design.md`, `rdma-lease-and-fencing.md`.
>
> **Source:** `src/common/oob_arena.h`, `src/common/oob_arena.cc` (the prototype).
> **Template:** `DesignDocTemplate.md`; guidance in `DesignDocGuidance.md`.

---

## 1. Approach & Planning

### Goal

Every daemon that moves data by RDMA gets the memory for it from one arena, and every
RDMA transport registers that memory through a hook the arena calls, so that adding,
removing or replacing a transport never touches the arena, and the arena never needs to
know which NICs or libraries exist. A daemon can also build an arena over memory that
already exists and is already pinned, such as an NVMe controller memory buffer (CMB),
and the same allocator and the same hooks manage it. Where another allocator owns the
memory, as SPDK does in the NVMe-oF gateway, the arena only registers it, and the
transports make RDMA tokens for any part of it.

### Problem Statement

A daemon that moves object data by RDMA (an OSD, or the RADOS Gateway) needs memory that
the NIC can read and write: it has to be registered with the NIC, which pins it and gives
it keys. Registering is slow, pins the pages, and counts against the locked-memory limit,
so a daemon registers one large region once, and takes the buffers for each transfer from
it, rather than registering a buffer per transfer.

The prototype does this with `ceph::oob::Arena` (`src/common/oob_arena.{h,cc}`):

- `Arena::create()` maps `oob_memory` bytes (default 2 GiB, in whole blocks of 64 MiB),
  aligned to 2 MiB, outside the heap, and marked `MADV_DONTFORK`.
- A buddy allocator hands out buffers of 1 MiB to 64 MiB (`alloc()`, `free()`); a
  reference-counted variant lets several owners hold one buffer (`alloc_shared()`,
  `hold()`, `alloc_shared_ptr()`); `reserve()` takes whole 64 MiB blocks in one run for
  windows that last as long as the daemon.
- The arena does **not** register anything. After it is created, each transport asks for
  its address and size and registers it itself:

  | Transport | Where | How it registers today |
  |---|---|---|
  | cuObject (OSD) | `osd_cuobj.cc` `do_init()` | `registerBuffer(arena->base(), arena->size())`, `deRegisterBuffer()` in `do_shutdown()` |
  | cuObject (RGW) | `rgw_cuobj.cc` `init()` | the same calls |
  | libfabric (OSD) | `osd_ofi.cc` `init()` | `cfg.stage_mem = arena->base(); cfg.stage_mem_len = arena->size();` and the endpoint registers it inside `Endpoint::open()` |
  | RC sessions (RGW) | `rgw_rdma_rc_session.cc` | a buffer per session, `ibv_reg_mr()` on the slice, deregistered when the session ends |
  | Gather windows (OSD) | `osd_cuobj.cc`, `osd_ofi.cc` | a run from `reserve()`, registered by the transport that lends the windows |

This has these consequences:

1. **The knowledge of when memory may be registered is spread over every transport.**
   Each one has to get the order right against the arena's creation and destruction. The
   only record of that order is a comment in `OSD.cc` ("after the executors, which
   registered it") and the member order of `OSDService`.
2. **The arena cannot tell whether anything has registered it.** `OSD::init()` infers it
   from "no executor started" and resets the arena. A failed registration leaves no
   trace in the arena's own diagnostics (`arena_*` fields of the dump).
3. **A new transport, or a second NIC, needs code in the arena's owner** (`OSD.cc`,
   `rgw_appmain.cc`) and a decision on where to put the registration, each time.
4. **The arena cannot be tested without an RDMA stack.** There is no unit test for it
   today; the tests that exercise it (`test_osd_ofi`, `test_rgw_cuobj*`) need a transport.
5. **The arena cannot change.** A later growth of the arena, or a second region (for
   example on another NUMA node) would have to be told to every transport by hand,
   because only the transports know about the registration.

The people affected are the developers of the transports, those who write tests for them,
and the support engineers who debug registration failures (which an operator sees as
"out-of-band transfers disabled on this osd").

**Extension 2: memory that already exists.** Some memory that a NIC can read and write is
not memory the daemon can map. An NVMe drive can expose a controller memory buffer (CMB), a
range of the drive's PCIe address space; a NIC that can reach it can move data to or from the
drive with no copy through host memory, and the CPU never touches the bytes. The prototype
cannot manage such memory: `Arena::create()` can only `mmap` its own anonymous memory, and the
allocator's sizes are compile-time constants (1 MiB to 64 MiB, whole 64 MiB blocks). The only
allocator that exists for a CMB is SPDK's, which is a bump allocator that never frees
(`nvme_pcie_ctrlr_alloc_cmb`), so a daemon that wants buffers of different lifetimes there
has to write one. The design below makes the arena's allocator work over a range that
someone else supplies and owns, and says what the arena must not do to such memory.

**Extension 3: memory that someone else allocates.** The NVMe-oF gateway
(`src/nvmeof/gateway`) combines SPDK with librbd and librados: SPDK's `bdev_rbd` module
passes a pointer into one of SPDK's own buffers to `rbd_aio_read()` or `rbd_aio_write()`,
and the data crosses the process in a copy. The RDMA tokens of the S3-over-RDMA work
(`rdma_token.h`) let an OSD move such data straight to or from a caller's buffer, if the
caller has registered the buffer for a peer and made a token for it. SPDK has an allocator
already; its memory is pinned huge pages that it announces by notification as they come and
go. The arena's buddy allocator would be a second allocator over memory that has one, and
the arena's regions are fixed when it is made. What the gateway needs from the arena is the
other half of its work: registering that memory, now and later, with each of Ceph's
transports, so that a token can be made for any part of it. Section 3.10 answers whether the
arena has to change for that. It does, in three small ways, and the arena does not make
tokens.

### Why Is This Important?

- A single, specified place for registration is a precondition for every other change to
  the arena that is planned (growing it, more than one region), because those changes are
  only safe if every registered consumer hears about them.
- It removes an ordering rule that is currently only a comment, which is the type of
  rule that gets broken by the next transport.
- It makes the arena testable in `make check` on machines without RDMA hardware, which
  is where most of the Ceph CI runs.
- SPDK, which Ceph already ships for NVMe-oF, solved the same problem the same way (see
  3.1), so the approach is familiar to the people who maintain it.
- (Extension 2) A transfer between a NIC and a drive's own memory removes the host memory
  copy and the host memory bandwidth it uses. That needs a buffer allocator over memory
  that is not the host's, and one that the same transports can register without knowing the
  difference.
- (Extension 3) The data of an NVMe-oF I/O is copied between SPDK's buffer and librbd's today.
  A token for SPDK's own buffer lets the OSD write or read it directly (the `_rdma` calls of
  `librados-rdma-api-design.md`). Without a registration that follows SPDK's memory, a token
  would need a registration for each I/O.

### Scope

#### In Scope (Requirements)

For Extension 1:

- The arena shall tell each transport, through a hook the transport supplies, when a region
  of the arena has to be registered and when it has to be deregistered. A transport shall
  not need the address or size of the arena for this.
- A transport that attaches after the arena has been created shall get every region that
  exists at that point, as if it had been attached from the start.
- If a transport cannot register a region, the arena shall report it to that transport's
  caller with the transport's own message, and shall leave no partial registration of
  that transport behind. Other transports shall not be affected.
- Deregistration shall be ordered so that the arena's memory is never unmapped while a
  transport still holds a registration of it, whatever the order in which the daemon shuts
  its parts down.
- Allocation and release of buffers (`alloc()`, `free()`, `alloc_shared()`, `hold()`)
  shall not become slower, and shall never wait for a registration.
- Deployment: no new configuration is required; `oob_memory` keeps its meaning.
- Upgrade: no wire, on-disk, or configuration change.
- Scale: a daemon has one arena and a handful of transports; the design shall work for
  more than one region per arena, though the prototype has exactly one.
- Supportability: the arena's dump shall show how many hooks are attached, how many regions
  there are, and the time each registration took and any failure.
- Platform: Linux, as the prototype's `mmap`/`madvise` use is.
- Failure scenarios that must be handled: registration refused (locked-memory limit,
  device gone, library error); registration that takes seconds; deregistration that
  fails; a transport that goes away while others stay; arena destroyed while a transport
  is still attached.

For Extension 2 (design in 3.9):

- `Arena::attach()` shall make an arena over a range of memory that the caller supplies,
  and shall not map, lock, advise (`madvise`) or unmap it. The caller stays responsible for
  the memory and is told, through a `release` callback, when the arena has no more use
  for it.
- The buffer sizes (smallest, largest) shall be a property of each arena, so that a range
  that is not a multiple of 64 MiB, or smaller than 64 MiB, can be managed. The host arena
  keeps 1 MiB, 64 MiB and its 2 MiB alignment.
- An arena shall have a kind of memory (`host` or `device_mmio`). On `device_mmio` the arena
  shall refuse the calls that give the CPU a reason to read the memory (`alloc_shared()`,
  `alloc_shared_ptr()`, `hold()`, `reserve()`), and shall never read or write the memory itself.
- `region_t` shall carry the kind and, when the provider has one, a dma-buf of the range, so
  that a hook can register device memory the way its NIC stack needs.
- `Arena::revoke()` shall stop the arena when the memory is going away, make every
  transport deregister, and call `release` exactly once, only when no transport holds a
  registration and no buffer is outstanding.
- A daemon shall be able to hold more than one arena (a host arena and one per CMB).
- A first provider, for the SPDK user-space NVMe driver's CMB, shall be written beside
  `src/blk/spdk/NVMEDevice.cc`.
- Deployment: no new configuration; Upgrade: no wire, on-disk or configuration change;
  Platform: Linux, a CMB-capable NVMe drive and a NIC that can register it (Q7); the host
  arena is unchanged for everyone else.
- Failure scenarios that must be handled: a range that is too small, null or misaligned;
  the NIC cannot register the device memory; the drive is reset or detached with transfers
  posted; a buffer still held when the arena goes away.

For Extension 3 (design in 3.10):

- An arena shall be possible with no allocator (a registration-only arena). It shall refuse
  every call that allocates or shares a buffer, and shall never read or write the memory.
- Regions shall be added to and removed from a registration-only arena while it lives. Each
  shall be registered with every hook in order; a transport that refuses a later region shall
  be dropped alone, and shall not make the addition fail for the others or for the provider.
  A removal shall return only after every transport has ended its keys for the region, and shall
  say if one could not.
- The arena shall state what a peer may do to its memory (remote write, remote read), and
  each hook shall register for that, or refuse.
- A transport shall be able to make a token for any part of one registered region, with no
  NIC call and no lock of the arena, for every I/O (the `TokenSource` contract). The arena
  shall not make tokens, hold keys or know their format.
- Two hook classes with a `TokenSource` shall be written: a cuObject descriptor over an mlx5
  DC target, and a libfabric window.
- A first provider shall feed an arena from SPDK's memory map notifications.
- Deployment: no new configuration; Upgrade: no wire, on-disk or configuration change;
  Platform: Linux; the DC target needs an mlx5 device; the host arena and the CMB arena do
  not change.
- Failure scenarios that must be handled: a transport that cannot register new memory; a token
  for a range across two regions or outside them; a removal that a NIC cannot complete; a bad
  range from the provider; the process ending with regions still registered.

#### Not in Scope

- **Per-buffer registration.** The RC transport of the RADOS Gateway registers each
  session's buffer on its own, with a key of its own that changes when the session ends
  (`rgw_rdma_rc_session.cc`). A key per buffer is a security property of that transport,
  and a region-wide hook cannot give it. It stays as it is.
- **Gather-window runs.** `reserve()` and `unreserve()` are unchanged. The transport that
  lends windows registers the run itself with the flags and keys it needs (3.2.7 and
  open question Q2).
- Changing how buffers are allocated (buddy allocator, 1 MiB to 64 MiB), the size of
  the arena, or `oob_memory`.
- Growth of the arena at run time, and more than one region (future extensions; the hook
  interface is made to allow them, but the prototype has one region).
- GPU memory (GPUDirect) registration; the hook is for host memory, and (Extension 2) for
  the one kind of device memory that a CMB is.
- The Ceph RDMA messenger's own memory manager (`src/msg/async/rdma/Infiniband.cc`), a
  different component with its own buffers.
- (Extension 2) **Choosing which arena a transfer uses**, and the daemon and OSD wiring that
  creates a CMB arena at start-up (Q12). Nothing yet allocates from a CMB arena.
- (Extension 2) **NVMe-driver DMA to or from the arena**: making the drive read or write the
  arena's buffers is work in the NVMe path, not in the arena.
- (Extension 2) **A CMB owned by the kernel `nvme` driver**, and **a CMB used for the drive's
  queues** (3.9.7, Q13).
- (Extension 2) **Persistent memory regions (PMR) and GPU memory** as providers. The interface
  does not exclude them; none is designed or tested here.
- (Extension 2) **MMIO-safe CPU copy helpers.** The arena never touches device memory; a
  consumer that must (to fill a small header, say) has to do it with its own MMIO-safe code.
- (Extension 3) **The call from `bdev_rbd` to librbd or librados that carries a token**, and
  the `librbd` image-level `_rdma` API: the librados design leaves both out (Q15). Nor is
  the data path of the gateway changed to use tokens.
- (Extension 3) **Deciding when a buffer may be reused** after a token was given out. The
  rule exists (`rgw_rdma_fence.h`, 3.10.7); applying it is the buffer owner's work, and a
  precondition of any use of tokens on SPDK's buffers.
- (Extension 3) **A key narrower than a region**, a registration for every I/O (as the RGW relay
  buffers do), and different access for different parts of SPDK's memory (Q17).
- (Extension 3) **Growth of an arena that has the buddy allocator**: only registration-only
  arenas take regions at run time. **Moving the RGW relay buffers or the OSD's gather pool** onto
  the new hooks.

### Dependencies

- `ofi-rma` (the libfabric RMA library, submodule `src/ofi-rma`, built with
  `WITH_OOB_OFI`). Today its endpoint registers `stage_mem` inside `open()`. Extension 1
  needs it to accept the region later, from a hook, and to keep it so that it can register
  it again for each initiator that it opens, and for an initiator that is reopened after a
  cut-off (`rdma-component-design.md` 3.4.4.9 and 3.7.4). That is a change in a library
  that is built separately; its version minimum (`ofi-rma>=0.4` in `src/CMakeLists.txt`)
  will rise. Jira: _to be assigned_.
- The cuObject server library (`cuObjServer::registerBuffer()` and `deRegisterBuffer()`).
  Extension 1 uses it as today, but calls it from the hook, possibly more than once per
  daemon in the future. Behaviour under repeated registration to be confirmed (Q4).
- (Extension 2) The SPDK user-space NVMe driver (`src/spdk`, `NVMEDevice`), for the first
  provider. Its CMB calls (`spdk_nvme_ctrlr_reserve_cmb`, `map_cmb`, `unmap_cmb`) are used
  as they are; no SPDK change is planned (Q9 asks what happens to the CMB at a controller reset).
- (Extension 2) NIC support for registering device memory, through a dma-buf or a BAR
  address. Which stacks have it is not known (Q7, Q8); without it the CMB arena cannot be
  attached to any transport.
- (Extension 2) PCIe peer-to-peer topology: the NIC and the drive have to be where the
  platform allows P2P (Q10 asks for a self-test).
- (Extension 2) Hardware: an NVMe drive with a CMB that supports read and write data
  (RDS/WDS), and an RDMA NIC, for the hardware tests (Section 4). Lead time: to be confirmed.
- (Extension 3) SPDK's environment layer: memory maps, `spdk_mem_register()` and its contract
  (huge pages, 2 MiB alignment, no in-flight DMA when unregistering), and the gateway's
  `bdev_rbd`. There are two copies of SPDK in the tree (Q14); neither changes.
- (Extension 3) A DC target or a libfabric endpoint in the gateway's process, owned by an object
  that does not exist there yet (Q18); an mlx5 device for the DC target.
- (Extension 3) NICs and providers whose deregistration ends a key at once (R18, Q19); `ofi-rma`
  window calls that make a token with no NIC call (Q21).
- (Extension 3) The librados `_rdma` calls (`librados-rdma-api-design.md`), and a librbd design
  that does not exist yet (Q15), for anything to use the tokens.
- Nothing else in-tree: the change is in `src/common`, `src/osd`, `src/rgw` and `src/blk/spdk`
  (and, for Extension 3, the code that links SPDK to librados, Q14).

### Customers & Stakeholders

- **Driving:** the component lead of the S3-over-RDMA work (the author of the prototype).
- **Impacted squads:** whoever owns the OSD out-of-band executors (`osd_cuobj`,
  `osd_ofi`), and whoever owns the RADOS Gateway's cuObject path (`rgw_cuobj`). They
  change code that they own, in small amounts (3.2.9).
- **Contributing teams:** QE for the S3-over-RDMA suites (`qa/`), which must run again on
  RDMA hardware; the `ofi-rma` library's maintainers (dependency above).
- **(Extension 2) The owner of the NVMe device path** (`src/blk/spdk`, `NVMEDevice`): the
  first provider lives in their code, the CMB is theirs to give up, and the drive's queue
  placement and reset handling are theirs. Q9 and Q11 need them.
- **(Extension 3) The owner of the NVMe-oF gateway** (`src/nvmeof/gateway`, SPDK's `bdev_rbd`):
  the provider and the rule for reusing a buffer are theirs (Q14, Q16). **The owner of librbd**
  (the image-level `_rdma` calls, Q15), and **a security reviewer** for the key that covers a
  whole region (Q17).
- **Customers:** none ask for this directly; it is internal, and the S3-over-RDMA
  customers are affected only through reliability and diagnosability.
- A private Slack channel for the epic, `#ceph-epic-<epic_number>-rdma-arena`, to be
  created when the epic number is known. Decisions made there are to be recorded here.

### Customer Facing Story / High-Level User Stories

The users of this work are mostly developers and support engineers; the stories say so.

1. **(MVP)** As a developer of an RDMA transport, I want to give the arena a hook that
   registers and deregisters memory so that I can add a transport without any change to the
   arena or to the code that creates it.
   - *Acceptance:* a transport that implements the hook interface and calls `subscribe()`
     gets `register_region()` once for each region, before it can allocate a buffer
     that it will use; and `deregister_region()` once for each, when it leaves.
   - *Acceptance:* `OSDCuObj`, `RGWCuObjServer` and `OSDOfi` no longer read `arena->base()`
     or `arena->size()` to register (checked by `grep` in review).
2. **(MVP)** As an operator, I want a clear message, naming the transport and the
   cause, when the NIC refuses the memory, and I want the other transports of the
   daemon to keep working so that one bad device does not turn off all out-of-band
   transfers.
   - *Acceptance:* with a fake hook that refuses, `subscribe()` returns null and an
     error that includes the hook's name and its message; a second hook that was
     already attached is still registered, and a new `alloc()` still works.
3. **(MVP)** As a developer without RDMA hardware, I want to test the arena with a fake
   hook so that the registration rules are covered by `make check`.
   - *Acceptance:* a new unit test (`unittest_oob_arena`) covers every rule of 3.2.4
     and 3.2.5 with no NIC and no root privileges.
4. **(MVP)** As a support engineer, I want the arena's dump to say which transports are
   attached and how long each registration took so that I can see a slow or failed
   registration without a debugger.
   - *Acceptance:* the dump has `arena_hooks`, `arena_regions`, `arena_register_failed`,
     `arena_deregister_failed` and, for each hook, its name, the state of each region
     and the duration of the last registration, and omits the arena's address.
5. **(Stretch)** As an author of a later change to the arena (growth, a second region), I
   want the hook interface to be per region so that I can add a region without touching
   any transport.
   - *Acceptance:* the unit test of story 3 adds a region to an arena with attached fake
     hooks through a test-only entry point, and each hook gets one `register_region()`.

Extension 2 is its own epic-sized piece of work: it has its own stories, numbered on from
the above, and (as the guidance asks) at most five.

6. **(MVP)** As a developer of the NVMe device path, I want to build an arena over a CMB
   that SPDK has already mapped, without the arena mapping, locking or unmapping it, so that I
   can allocate and free buffers of different sizes and lifetimes in it.
   - *Acceptance:* `Arena::attach()` over a test range of 10 MiB + 3 KiB, starting 4 KiB
     past a 1 MiB boundary, makes an arena whose buffers lie inside the range, are
     `min_block`-aligned, never overlap, and can all be freed to give back the full (trimmed)
     capacity (3.9.3, A1 to A3). The test's range comes from the test's own allocation; the
     arena does not unmap it (the test unmaps it after `release` is called), and its bytes
     are as the test left them.
7. **(MVP)** As a developer of an RDMA transport, I want the hook to be told that a region is
   device memory, and to be given its dma-buf when there is one, so that I register it the
   way my NIC stack needs, with no code in the transport that knows about NVMe.
   - *Acceptance:* a fake hook attached to a `device_mmio` arena gets `register_region()` with
     `kind == device_mmio` and the `dmabuf_fd` and offset given to `attach()`; a hook that
     returns an error leaves no registration, as in story 2.
8. **(MVP)** As the owner of the drive, I want to tell the arena that the CMB is going away
   (detach, reset), so that every transport deregisters before I unmap it and nothing is
   left posted against it.
   - *Acceptance:* with two fake hooks and a buffer outstanding, `revoke()` makes each hook
     get `deregister_region(r, true)` once, later `alloc()` returns null, `release` is called
     once and only after the last buffer is freed or abandoned, and a second `revoke()` does
     nothing (R11 to R13).
9. **(MVP)** As a developer who calls the arena without knowing what is under it, I want the
   calls that would make the CPU read device memory to fail at once and say why, so that a
   bufferlist is never built over a BAR.
   - *Acceptance:* on a `device_mmio` arena `alloc_shared()`, `alloc_shared_ptr()`, `hold()`
     and `reserve()` return null, count in `arena_refused`, and log once (R9, R10); on a
     host arena they behave as before.

Extension 3 has its own stories too, 10 to 13.

10. **(MVP)** As a developer of the NVMe gateway, I want an arena with no allocator that I tell
    about the memory SPDK registers and unregisters, so that Ceph's transports register SPDK's
    memory without a second allocator over it.
    - *Acceptance:* with two fake hooks, three `add_region()` calls give each hook three
      `register_region()` calls in order; a hook that subscribes afterwards gets the three
      (R1); `alloc()`, `alloc_shared()`, `hold()` and `reserve()` are refused and counted
      (R14); `remove_region()` deregisters in reverse order with `revoked` true (R15).
11. **(MVP)** As a developer of an RDMA transport, I want to be told what access a peer needs
    and to make a token for any part of a registered region with no NIC call, so that a
    token for every I/O is cheap.
    - *Acceptance:* a fake hook sees `access` in `region_t` (R16); a fake `TokenSource` gives a
      token for a range inside a region, `-ERANGE` for a range across two, and `-ENOENT` after
      the region was removed; the microbenchmark of the success criteria.
12. **(MVP)** As the owner of SPDK's side, I want `remove_region()` to return only when every
    transport has ended its keys, and to say when one could not, so that SPDK gives memory back
    only when no peer can write it.
    - *Acceptance:* every `deregister_region(r, true)` has returned when `remove_region()`
      returns; a hook that fails gives `-EBUSY` and `arena_deregister_failed` 1; the provider's
      notification returns 0 to SPDK in that case (3.10.5); a hook that cannot retire a key
      refuses at registration (R18).
13. **(MVP)** As a support engineer, I want a transport that cannot register new SPDK memory to
    be dropped alone, named in the log and the dump, so that the gateway goes on with the
    other transports, and inline for the rest.
    - *Acceptance:* a hook that refuses the second `add_region()`: the call returns 0, the hook
      gets `deregister_region()` for the first region, `evicted()` is true, the other hook
      has both regions, the dump names it, and its `TokenSource` gives `-ENOENT` (R17).

### Success Criteria

- The only call sites of a NIC registration for the arena's memory (`registerBuffer`
  for the arena, `fi_mr_reg`/`stage_mem` for the arena) are the three hook
  implementations; no transport reads the arena's address or size to register it.
- `unittest_oob_arena` passes with ThreadSanitizer and AddressSanitizer.
- The S3-over-RDMA QA suites (`qa/suites/rados` workunits listed in `rdma.md` section 10)
  pass unchanged with cuObject and with libfabric/verbs.
- `alloc()` plus `free()` throughput of the arena, measured by a microbenchmark that runs
  `N` threads in a loop, is within 2% of the prototype's with a hook attached.
- Startup and shutdown of an OSD with all supported transports leave the arena with
  `arena_hooks == 0` and no registration open, checked by a debug assertion at
  `~Arena()`.
- (Extension 2) The unit test of `attach()` passes with ThreadSanitizer and AddressSanitizer,
  for range sizes that are not multiples of the largest block, for ranges smaller than the
  largest block, and for misaligned starts, and shows that the arena never reads or writes
  the memory (the test fills the range with a pattern and checks it at the end).
- (Extension 2) On target hardware (Section 4): an RDMA write from a peer into a buffer of the
  CMB arena reads back correctly through the BAR, a read from it returns what was written,
  and after `revoke()` the NIC holds no registration of the range (checked with the stack's
  own tools). If the target NICs cannot register the range at all (Q7), the criterion is
  that every transport refuses cleanly and the arena stays usable by the others.
- (Extension 2) The `alloc()` plus `free()` microbenchmark of the host arena is within 2% of
  the prototype's with the per-arena geometry in place.
- (Extension 3) `unittest_oob_arena` covers R14 to R18 with fake hooks and a fake SPDK
  notification, passes with ThreadSanitizer and AddressSanitizer, and includes `add_region()`
  and `remove_region()` running against threads that call `token()`.
- (Extension 3) `token()` makes no NIC call and takes no lock of the arena. A microbenchmark with
  1000 regions and 1, 8 and 32 threads shows the per-thread rate at 8 threads within 10% of the
  rate at 1 (a proposal; the figure is to be settled with the first measurement).
- (Extension 3) On target hardware (Section 4): memory from SPDK, registered through the arena,
  is written by a test peer with a token for a part of a buffer, and the bytes read back
  correctly; after SPDK unregisters the memory, the peer's write with the same token fails and
  nothing lands in it. If R18 does not hold on a NIC (Q19), the criterion is that its hook
  refuses.

### Impact on Dependent Products (optional)

None known. IBM Fusion and ODF do not use the arena directly. Anyone who builds against
the `ofi-rma` library out of tree has to take its new version.

### High-Level Solution

A daemon has **one arena**: a block of memory that all of its RDMA transports share. The
arena splits it into buffers for the transfers. A transport that wants to use the arena
**subscribes** to it, giving it a small object (a **hook**) that has two actions: *register
this region with my NIC* and *deregister it*. The arena calls the hook for every region
it has, now and in the future. The transport keeps the NIC's handles (keys, handle
objects), because they are specific to its NIC and library. The arena never sees them.

```mermaid
flowchart LR
    subgraph daemon[OSD or RGW process]
        A[Arena<br/>one mapping, buddy allocator]
        H1[cuObject hook]
        H2[libfabric hook]
        A -- register_region / deregister_region --> H1
        A -- register_region / deregister_region --> H2
    end
    H1 -- registerBuffer --> N1[(NIC, cuObject library)]
    H2 -- fi_mr_reg --> N2[(NIC, libfabric provider)]
    T1[transfer buffers<br/>alloc / free] --- A
```

This is how SPDK does it: a library (NVMe-oF over RDMA, `lib/nvmf/rdma.c`) gives the
environment layer a notify callback, and the environment calls it with `REGISTER` for
every region of memory it has registered, now and later, and with `UNREGISTER` when the
region goes. The library calls `ibv_reg_mr()` or `ibv_dereg_mr()` in the callback.
Section 3.1 compares the two in detail.

Constraints that are permanent design choices:

- The arena does not know about NICs, libraries or keys. It knows about regions and hooks.
- A buffer never spans two regions, so a transfer's buffer has one registration per
  transport.
- A hook may block for as long as a registration takes (seconds, for gigabytes).
  Allocation never waits for it.

First-release restrictions: exactly one region; per-buffer registration and windows stay
outside the hook (see Limitations).

**Extension 2: an arena can borrow its memory.** The arena's allocator does not care where the
bytes come from. Today the arena is born with `create()`, which maps host memory and owns it.
Extension 2 adds a second way, `attach()`, which is given a range that someone else already
mapped and pinned, and which stays that someone's responsibility. The arena **borrows** it:
it carves buffers out of it, tells the hooks about it, and when it has no more use for it
calls the provider's `release`. A **provider** (for the first one, the SPDK NVMe driver code
for a drive's CMB) owns the range's life. Two things follow from the memory being different:

- the range's size and alignment are not the arena's choice, so the buffer sizes become a
  property of each arena (a CMB might be 8 MiB, a host arena is 2 GiB);
- the CPU must not read or write a BAR range as if it were RAM, so an arena has a **kind**,
  and an arena of kind `device_mmio` refuses the calls that would make the CPU read it, and
  never touches the memory itself.

The hooks of Extension 1 are the way to the NIC for both kinds: the transport is told the
kind and, if the provider has one, a dma-buf, and registers the region as its NIC stack
needs (3.9.6). When the provider's memory is going away (a drive removed or reset), the
provider calls `revoke()`, which makes every hook deregister before the provider unmaps.

```mermaid
flowchart LR
    subgraph daemon[OSD or RGW process]
        P1[host provider<br/>Arena::create: mmap]
        P2[CMB provider<br/>SPDK NVMe driver]
        A1[host arena<br/>kind = host]
        A2[CMB arena<br/>kind = device_mmio]
        H1[cuObject hook]
        H2[libfabric hook]
        P1 -- owns --> A1
        P2 -- attach / revoke / release --> A2
        A1 -- register_region --> H1
        A1 -- register_region --> H2
        A2 -- register_region<br/>kind, dma-buf --> H2
    end
    H1 --> N1[(NIC)]
    H2 --> N2[(NIC)]
    A2 -.- D[(NVMe drive<br/>CMB in its BAR)]
```

Which hooks attach to the CMB arena is up to the transports (a transport that cannot register
device memory refuses, and is not attached; there is no bounce through host memory). Which
arena a transfer uses is not decided here (Q12). The design is in 3.9; the alternatives that
were considered are F to J in 3.9.9.

**Extension 3: an arena that only registers.** Sometimes the memory has an allocator already,
and the process only needs it registered, so that a transport can name a part of it to a peer.
The arena is then made with **no allocator**: it keeps what Extension 1 gave it (hooks, replay,
order, unwinding, the dump) and refuses to allocate. Its provider tells it about regions as they
appear and disappear. A hook registers each region so that a **peer** can write or read it (the
arena states the access), and the transport that owns the hook also makes **tokens** for any
part of a registered region, with no NIC call, because registering a whole region once gives a
key that serves every buffer in it. The arena never sees a token or a key. For the NVMe-oF
gateway the provider is a memory map of SPDK, whose notifications are the calls that add and
remove regions.

```mermaid
flowchart LR
    subgraph gw[nvmf_tgt process of the NVMe-oF gateway]
        S[SPDK memory<br/>huge pages, SPDK's allocator]
        M[SPDK memory map<br/>notify REGISTER and UNREGISTER]
        A3[registration-only arena<br/>no allocator, remote access]
        H3[window hook and TokenSource<br/>DC target or libfabric window]
        B[bdev_rbd<br/>buffer pointer and length]
        S --> M
        M -- add_region, remove_region --> A3
        A3 -- register_region, deregister_region --> H3
        B -- token for pointer and length --> H3
    end
    H3 -- register memory --> N3[(NIC)]
    B -- rbd call with the token --> O[OSD]
    O -- RDMA write or read with the key --> N3
```

The price of one key for a whole region is stated up front, because it is the main decision of
the extension: a peer that holds any token can address all of the region, and there is no
per-buffer key to retire when an I/O ends, so the owner of a buffer must not reuse it while a
late write may land (3.10.7, Risks, Q17). The alternatives, including no arena at all, are K to P
in 3.10.7.

**Alternatives considered:**

| Alternative | Why not |
|---|---|
| **A. Status quo**: transports read `base()` and `size()` | The problems above; adding regions would change every transport. |
| **B. The arena registers, with a built-in list of transports** | `src/common` would depend on cuObject, libfabric and verbs; the library builds are optional (`WITH_OOB_OFI`, `WITH_RADOSGW_CUOBJ`). |
| **C. A process-wide registry as in SPDK** (`spdk_mem_register()` tells every map) | SPDK has one memory pool for the whole process, and memory comes from anywhere (`malloc`, hugepages). Ours has one arena per daemon, owned by one object. A global would add a lifetime problem and no function. |
| **D. `std::function` callbacks instead of a class** | Two functions that must be paired and must share state, plus a name for diagnostics, are a class. A class also gives `Subscription` a pointer to unsubscribe. |
| **E. SPDK's translation table** (`spdk_mem_map_set_translation`, `translate`) | SPDK needs it because its hot path turns any virtual address into a key. Ours has one or a few regions; each transport finds its handle with a lookup in its own small map. |

### User Experience

For an operator nothing changes in normal use: `oob_memory` and the transport options
stay as they are. What changes is what they see when something is wrong, and what a
support engineer can ask for.

- **Normal start of an OSD:** the log at level 1 gets one line per transport:
  `out-of-band memory: <size> bytes`, then, for each hook,
  `out-of-band memory registered for <name>: <n> region(s), <size> bytes, <ms> ms`.
- **Refused registration:** `WARNING: <name>: cannot register <size> bytes of
  out-of-band memory: <reason> (<name> transfers disabled on this osd)`. The reason is
  the transport's own; for the locked-memory limit it names `LimitMEMLOCK` and
  `oob_memory`, as the option's description does.
- **Admin socket:** the transports' existing dump gets the extra `arena_*` fields of 2.1.
- **(Extension 2) Attaching a CMB:** the log at level 1 has
  `out-of-band memory (<name>): <size> bytes (<trimmed> trimmed), <kind>, blocks <min> to <max>`,
  and when the drive goes, `out-of-band memory (<name>): revoked (<why>)`. There is no option
  to set: nothing creates a CMB arena in a daemon yet (Q12), so an operator sees none of this
  until a later extension wires it in. The dump of an arena over device memory has its name,
  kind, borrowed size, block sizes, `arena_revoked` and `arena_refused` (3.9.9).
- **(Extension 3) A registration-only arena:** the log at level 1 has, for each region,
  `out-of-band memory (<name>): region <addr> + <len> added (<ms> ms)` and `... removed`; at
  level 0, the eviction of a transport (`<hook> evicted from <name>: <reason>`) and a removal
  that failed. A token is never logged. The dump has the fields of 3.10.7, and each transport's
  own dump has `tokens_made` and `tokens_refused`. There is no option to set: whether and how
  the gateway uses tokens belongs to the design of the call that carries them (Q15).

Terms the reader needs: **arena** (the daemon's RDMA memory), **region** (a contiguous range
of the arena that is registered as one unit: for the host arena 2 MiB-aligned and a whole
number of 64 MiB blocks), **hook** (the transport's object the arena calls), **subscription**
(the arena's record that a hook is attached), and for Extension 2 **provider** (the code that
owns borrowed memory and calls `attach()`, `revoke()`), **kind** (`host` or `device_mmio`),
**CMB** (controller memory buffer: a range of an NVMe drive's PCIe BAR that devices can DMA
to and from), and for Extension 3 **registration-only arena** (an arena with no allocator:
someone else allocates its memory), **token source** (a transport's object that makes a token
for part of a registered region), **access** (what a peer may do to the memory: remote write,
remote read) and **evicted** (said of a hook that the arena stopped calling after it refused a
region).

### Limitations

- **What:** one region per arena.
  **Why:** the prototype maps once and never grows; a hook per region is the interface that a
  later extension needs, but there is nothing yet that makes a second region.
  **Permanent or first-release restriction?** First-release; growth is a candidate for a
  further extension of this document. *(Extension 3: a registration-only arena has any number
  of regions, added and removed at run time; an arena with the allocator still has one.)*
- **What:** per-session RC buffers and gather-window runs are not registered through the hook.
  **Why:** they need keys and access flags of their own (a key per session that changes;
  remote write only on windows). A registration of the whole region has one key.
  **Permanent or first-release restriction?** Permanent for per-session RC buffers (key
  per buffer is a security choice). For windows: first-release; see Q2.
- **What:** a hook's `register_region()` is called with the arena's hook lock held, so
  a hook cannot subscribe or unsubscribe, nor take a lock that another thread holds while
  it does.
  **Why:** it makes the order of registrations and deregistrations a fact.
  **Permanent or first-release restriction?** Permanent.
- **What:** a transport that joins late waits while another registers.
  **Why:** the same lock; joins and leaves happen at start and stop only.
  **Permanent or first-release restriction?** Permanent.
- **What (Extension 2):** the only provider of borrowed memory is the SPDK user-space NVMe
  driver. A CMB owned by the kernel `nvme` driver is not supported.
  **Why:** the kernel exposes it as P2P pages that cannot be pinned long term, so a NIC cannot
  register them; a dma-buf is the other route, and it is not known to exist for a CMB (Q8, Q13).
  **Permanent or first-release restriction?** First-release; a follow-on epic is possible once
  Q13 is answered.
- **What (Extension 2):** a `device_mmio` arena has no shared buffers (`alloc_shared()`,
  `alloc_shared_ptr()`, `hold()`) and no `reserve()` windows.
  **Why:** the CPU must not read a BAR mapping with ordinary loads (R9, R10).
  **Permanent or first-release restriction?** Permanent, for device memory.
- **What (Extension 2):** a CMB arena takes the whole CMB. The drive cannot also keep its
  submission or completion queues there.
  **Why:** SPDK reserves the CMB for data or for queues, not both (3.9.7).
  **Permanent or first-release restriction?** First-release; sharing needs a change in SPDK's
  CMB handling, with no epic planned.
- **What (Extension 2):** the arena is not used for any transfer yet: nothing in the OSD or the
  gateway creates a CMB arena or chooses it for a transfer (Q12), and nothing makes the drive
  read or write the arena's buffers.
  **Why:** that is daemon wiring and NVMe-driver work, separate from the memory management.
  **Permanent or first-release restriction?** First-release; a follow-on epic is planned.
- **What (Extension 2):** a transport that cannot register device memory is not attached to
  the CMB arena; there is no bounce through host memory.
  **Why:** a bounce reads the BAR with the CPU and defeats the purpose.
  **Permanent or first-release restriction?** Permanent.
- **What (Extension 3):** a token from a registration-only arena carries a key for a whole region,
  and so lets a peer that holds it address all of the region, not only its window.
  **Why:** a registration for every I/O is too slow for the gateway's data path (alternative L);
  one registration of a region gives one key (3.10.7).
  **Permanent or first-release restriction?** Permanent for this mode; narrower keys need
  another design (Q17).
- **What (Extension 3):** the arena cannot tell when a buffer in a registration-only arena is
  reused, so it cannot stop a late write of a peer from landing in a buffer that holds another
  I/O's data.
  **Why:** SPDK owns the buffers; only its user knows when one is free again.
  **Permanent or first-release restriction?** Permanent; the buffer owner applies the fence rule
  of 3.10.7.
- **What (Extension 3):** a token never spans two regions; one that would is refused and the I/O
  goes inline.
  **Why:** a token has one key (R15).
  **Permanent or first-release restriction?** Permanent. How often it happens depends on the
  ranges SPDK reports (Q16).
- **What (Extension 3):** where a NIC or provider does not end a key when it deregisters, no
  hook is attached to a registration-only arena (R18).
  **Why:** the memory goes back to SPDK when the removal returns.
  **Permanent or first-release restriction?** Permanent, until Q19 shows which stacks qualify.
- **What (Extension 3):** a removal that fails cannot be undone: the provider cannot make SPDK
  keep the memory.
  **Why:** SPDK's unregistration continues whatever the notification returns (3.10.5).
  **Permanent or first-release restriction?** Permanent; the gateway is restarted.
- **What (Extension 3):** nothing yet uses the tokens: there is no call from `bdev_rbd` that
  carries one and no object in the gateway's process that owns the NIC objects (Q15, Q18).
  **Why:** those are other designs.
  **Permanent or first-release restriction?** First-release; follow-on epics.

### Delivery Target

- **Target release:** _to be confirmed with the Project Manager._
- **Risk level:** Low. The change moves existing calls behind an interface; the risks are
  in the `ofi-rma` dependency and in the shutdown order (see Risks). To be confirmed with
  the Dev and Test architects.
- **Delivery mechanism:** upstream first for `src/common`, `src/osd`, `src/rgw`, as the
  prototype branch is; the `ofi-rma` change goes through that library's repository.
  _To be confirmed._

### Milestones

- Design approved.
- `ofi-rma` hook-compatible API agreed (dependency).
- Arena hook interface and `unittest_oob_arena` merged to the team branch.
- cuObject (OSD and RGW) and libfabric transports moved to hooks.
- Code feature-complete; QA suites pass on RDMA hardware.
- Alloc/free microbenchmark baseline recorded.
- (Extension 2) Spike: a CMB range registered with one NIC and written by a remote peer on
  target hardware (Q7, Q8), or a recorded reason that it cannot be.
- (Extension 2) `Arena::attach()`, the per-arena geometry and `revoke()` merged with
  `unittest_oob_arena`; the callers of 3.9.8 migrated.
- (Extension 2) The SPDK provider merged; hardware test of Section 4 passes on one platform.
- (Extension 3) Spike on the gateway's target hardware: the ranges that `nvmf_tgt` registers
  and the time a registration takes (Q16, Q20), whether deregistration ends a key (Q19), and
  whether `window_token()` is formatting only (Q21). Security review of the region-wide key
  before design approval (Q17).
- (Extension 3) `allocator none`, `add_region()`, `remove_region()`, eviction and `TokenSource`
  merged with `unittest_oob_arena`.
- (Extension 3) The two hook classes and the SPDK provider merged; the hardware test of
  Section 4 passes on one platform.

No dates: none can be committed to until the `ofi-rma` change is scheduled.

### Standard Stories

**DST Material:** needed, small. Support must know how to read the new dump fields and
what each log line of the registration means. A story will be raised when the log lines
and the dump fields are final.

**Documentation:** `doc/radosgw/s3-rdma.rst` describes `oob_memory` and the
locked-memory limit; it needs the new log messages for a refused registration. Nothing
else is externally visible.

### Risks

- **Risk:** The `ofi-rma` library, built and released separately, has to change; the
  library also registers the arena for each initiator it opens, and again when an
  initiator is reopened after a cut-off.
  **Likelihood / Impact:** Medium / High (blocks the libfabric transport).
  **Mitigation:** agree the library API first (milestone); the library keeps the `(base, len)`
  that the hook gave it, so the registration for a new initiator, or after a reopen, does not
  need the arena (3.2.6).
- **Risk:** A hook's callback that blocks or re-enters the arena deadlocks startup or
  shutdown.
  **Likelihood / Impact:** Low / High.
  **Mitigation:** the rules of 3.2.4 are checked: a debug-build assertion detects a call to
  `subscribe()`/`unsubscribe` from inside a hook; the unit test has a hook that tries.
- **Risk:** The shutdown order of daemons changes in a way that leaves a registration open
  while the memory is unmapped.
  **Likelihood / Impact:** Medium / High (a NIC writing into reused memory).
  **Mitigation:** `Subscription` holds a reference to the arena (3.2.5), so the mapping
  cannot go while a subscription exists, whatever the order; a failed deregistration
  keeps the mapping (3.2.5).
- **Risk:** The cuObject library does not support what the design asks for (register
  and deregister more than once; deregister while another registration exists).
  **Likelihood / Impact:** Low / Medium.
  **Mitigation:** Q4, to be tested on hardware at the first milestone; the prototype
  already does one register and one deregister, which stays the case with one region.
- **Risk:** Hardware for the QA suites.
  **Likelihood / Impact:** Medium / Medium.
  **Mitigation:** the arena itself is covered by unit tests with no hardware; the transports
  are covered by the existing hardware suites.
- **Risk (Extension 2):** No NIC stack that we support can register an NVMe CMB, so the CMB arena
  has no transport to use it.
  **Likelihood / Impact:** Medium / High (the extension would deliver an arena that nothing can
  use).
  **Mitigation:** the spike of Q7 and Q8 on target hardware is the first milestone of Extension
  2, before the allocator work; the arena and the unit tests do not depend on its result, and
  the hooks refuse cleanly where registration is impossible.
- **Risk (Extension 2):** The PCIe topology of the target platforms does not allow
  peer-to-peer between the NIC and the drive.
  **Likelihood / Impact:** Medium / High.
  **Mitigation:** choose the test and reference platforms with the lab team first; document the
  topology rule (3.9.6); Q10 for a self-test.
- **Risk (Extension 2):** Making the allocator's geometry a runtime value slows or changes the
  host arena, which all of S3 over RDMA uses.
  **Likelihood / Impact:** Low / High.
  **Mitigation:** the decomposition yields the prototype's free lists for `create()` (3.9.3);
  the existing allocator tests run unchanged; the microbenchmark of Section 4 sets a limit of 2%.
- **Risk (Extension 2):** A caller that still reads `Arena::MIN`/`MAX`/`round()` is wrong for an
  arena of another geometry, silently.
  **Likelihood / Impact:** Medium / Medium.
  **Mitigation:** the eight uses are listed and migrated (3.9.8); no code path reaches a
  non-default arena until a later extension wires one in (Q12), and that extension's review
  repeats the `grep`.
- **Risk (Extension 2):** A controller reset invalidates the CMB without telling the provider,
  and the NIC then writes to a CMB that the drive no longer exposes.
  **Likelihood / Impact:** Medium / Medium.
  **Mitigation:** the provider owns the reset path and revokes first (3.9.7, Q9); a reset the
  provider does not see (a reset by another party) is a limitation until Q9 is answered.
- **Risk (Extension 2):** Long lead time for CMB-capable drives and suitable hosts.
  **Likelihood / Impact:** Medium / Medium.
  **Mitigation:** ask the lab team now (Section 4, Test hardware).
- **Risk (Extension 3):** A late write of an OSD lands in an SPDK buffer that has been reused,
  and puts the data of one I/O in another's, possibly another host's, silently.
  **Likelihood / Impact:** Medium / High (data corruption or disclosure; nothing detects it).
  **Mitigation:** the rule of `rgw_rdma_fence.h` is stated as a precondition (3.10.7); this
  extension adds no user of tokens, so the design of the call that carries them has to state
  and test the rule before any I/O goes out of band.
- **Risk (Extension 3):** The key of a whole region is a capability for all of SPDK's buffers in
  it, held by whoever sees a token.
  **Likelihood / Impact:** Low / High.
  **Mitigation:** Q17: a security review before design approval; secure mode for the messenger;
  the read path first (remote write only); separate arenas per direction if wanted.
- **Risk (Extension 3):** A stack does not end a key when it deregisters, or does it later than
  the removal returns, so SPDK reuses memory that a peer can still write.
  **Likelihood / Impact:** Medium / High.
  **Mitigation:** R18 makes the hook refuse where it cannot promise it; Q19 tests each NIC; the
  hardware test of Section 4 writes after the removal.
- **Risk (Extension 3):** Registering on SPDK's notification path (under its global mutex)
  slows start-up or stalls a thread that SPDK expects to be quick.
  **Likelihood / Impact:** Medium / Medium.
  **Mitigation:** Q20 measures it. If it matters, registering in the background is a follow-on
  (not designed here).
- **Risk (Extension 3):** The work around the arena (the call from `bdev_rbd`, the librbd API,
  an object that owns the NIC in the gateway) is much larger than the arena's change.
  **Likelihood / Impact:** High / Medium.
  **Mitigation:** Q15 and Q18 are separate designs, needed before the epic is sized; this
  document says what the arena provides and nothing more.

---

## 2. Externally-Visible Changes

### What Can Go Wrong

| Failure | How the user finds out | What they can do |
|---|---|---|
| The NIC or library refuses the memory (locked-memory limit too low, device gone, library error) | Log at level 0: `WARNING: <name>: cannot register ...: <reason> (<name> transfers disabled on this osd)`; the transport is not started; `arena_register_failed` goes up | Raise `LimitMEMLOCK` (or the `oob` section of the cephadm spec), lower `oob_memory`, or fix the device; restart the daemon |
| Registration takes very long (gigabytes of pinning) | Start of the daemon is slow; the log line shows the milliseconds; the dump has the last duration | Lower `oob_memory`, which is also the cure for the locked-memory limit |
| Deregistration fails | Log: `ERROR: <name>: cannot deregister ...`; `arena_deregister_failed` goes up; the arena keeps its mapping until the process ends (3.2.5) | Nothing needed; restart the daemon when convenient. The memory the daemon keeps is `oob_memory`. |
| Every transport of the daemon fails | The arena has no hook; `OSD::init()` frees the arena as it does today (`no out-of-band transport started`); the gateway logs `RDMA acceleration disabled` as it does today | As for the first row |
| A hook is attached twice, or leaves while a registration is in progress | Programming error: assertion in a debug build, error return in a release build (3.2.4) | Report as a bug |
| **(Extension 2)** The drive has no usable CMB: none, smaller than 4 MiB, no read/write data support, or in use for queues | The provider (the SPDK adapter) logs which of these it is at level 1; no arena is made; the daemon runs with the host arena only | Nothing, or use a drive that has one |
| **(Extension 2)** The NIC stack cannot register device memory (no dma-buf, or no registration of the BAR mapping) | `WARNING: <name>: cannot register device memory <arena>: <reason>`; that transport is not attached to the CMB arena; `arena_register_failed` goes up; the host arena is unaffected | Use a NIC and driver stack that registers device memory (Q7), or do not build the CMB arena |
| **(Extension 2)** The PCIe topology does not allow peer-to-peer between the NIC and the drive | Registration may succeed; transfers then fail with NIC errors, which the transports count as they count any failed transfer. The arena cannot tell (Q10) | Put the NIC and the drive behind the same root port or switch, or on a platform that the kernel allow-lists |
| **(Extension 2)** The drive is detached or reset while the arena is in use | The provider calls `revoke()`: log `out-of-band memory (<name>): revoked (<why>)`, `arena_revoked` is 1; transfers in flight fail; later allocations fail, so transfers fall back to the paths that run when no buffer is free (for example delivery inline) | Bring the drive back and restart the daemon, or let it run without the CMB arena |
| **(Extension 2)** A consumer asks a CMB arena for a shared buffer or a window | Refused (empty `ptr`, null), `arena_refused` goes up; a programming error in the consumer, since the CPU must not read a BAR | Report as a bug; use the host arena for that buffer |
| **(Extension 2)** `attach()` is given a bad range (null, too small after trimming, impossible geometry) | `attach()` returns null with a message that the provider logs | Provider bug |
| **(Extension 3)** A transport cannot register memory that SPDK adds later (locked-memory limit, device gone) | `WARNING: <name>: cannot register <len> bytes at <addr>: <reason> (<name> evicted from <arena>)`; `arena_hook_evicted` and `arena_register_failed` go up; SPDK's registration succeeds; that transport's tokens fail with `-ENOENT`, so the I/O goes inline | Raise `LimitMEMLOCK`; restart the gateway to attach the transport again |
| **(Extension 3)** A token is asked for a range that straddles two registered regions, or is outside them | `token()` returns `-ERANGE`; the transport's dump counts `tokens_refused`; the I/O goes inline, with the copy that RDMA was to save | None needed; if frequent, report with the dump (Q16) |
| **(Extension 3)** A removal fails: the NIC may still hold memory that SPDK gives back | `ERROR: <name>: cannot deregister <len> bytes at <addr>: <reason>` at level 0; `arena_deregister_failed` goes up; the arena reports `-EBUSY` to the provider, which cannot stop SPDK (3.10.5). A peer that holds a token may write into memory that SPDK has reused | Restart the gateway as soon as it can be done; report the NIC error |
| **(Extension 3)** An OSD writes into a buffer after the I/O that asked for it has completed, and SPDK has reused the buffer | **Nothing is reported**: wrong data may reach another host. The buffer's owner must not reuse a buffer until the delivery fence has passed (3.10.7); the arena cannot see it | Prevented by the owner's fence rule, not detected; this is the main risk of the extension (Risks) |
| **(Extension 3)** `add_region()` is given a bad range (null, zero, not page aligned) or one that overlaps a region | `-EINVAL` or `-EEXIST` with a message; the provider (SPDK adapter) returns it to SPDK, which fails the registration of that memory | Provider bug |

### Command Line Interface (CLI)

No CLI changes. No new command, no change to the `ceph` CLI, the Python bindings, the
Dashboard REST API or the Dashboard.

### Cluster Log & Health Checks

- **Cluster log:** no new entries. The conditions are local to a daemon's start and stop,
  and the OSD's existing handling of "transport could not start" writes to the daemon log
  only; this document does not change that. (Whether a transport that could not start
  should reach the cluster log is a separate decision and is not made here.)
- **Health checks:** none new. A health check for "out-of-band transfers disabled" would
  also have to cover causes unrelated to registration, and belongs to its own epic.

### Other API Interfaces

- **RADOS, RBD, NFS, SMB, S3:** no change.
- **Admin socket:** the arena's dump (in each transport's existing status command) gets
  the new fields listed in 3.5. Fields are only added, never removed or renamed, so
  existing consumers are not affected.
- **Grafana / metrics:** no new `PerfCounters`; the numbers are admin-socket-only (3.5).

---

## 3. Design

### 3.1 How SPDK does it, and what we take from it

SPDK solves the same problem, memory that several consumers (here: every NIC's protection
domain) must register, with the memory maps of `lib/env_dpdk/memory.c` (declarations in
`include/spdk/env.h`):

- A consumer creates a map with `spdk_mem_map_alloc(default_translation, ops, cb_ctx)`.
  `ops->notify_cb(cb_ctx, map, action, vaddr, size)` is the hook, and `action` is
  `SPDK_MEM_MAP_NOTIFY_REGISTER` or `SPDK_MEM_MAP_NOTIFY_UNREGISTER`.
- Memory is made known with `spdk_mem_register(vaddr, len)` (2 MiB aligned, a multiple
  of 2 MiB), and removed with `spdk_mem_unregister()`. Each call walks the list of maps
  and calls each `notify_cb`.
- A map created **after** memory was registered gets the memory **replayed**:
  `spdk_mem_map_alloc()` calls `mem_map_notify_walk()`, which calls `notify_cb(REGISTER)`
  for every contiguous registered range. If a callback fails, the ones that succeeded are
  unregistered again (`err_unregister`) and the allocation fails.
  `spdk_mem_map_free()` replays `UNREGISTER` for everything.
- The callback in `lib/nvmf/rdma.c` (`nvmf_rdma_mem_notify()`) does
  `ibv_reg_mr(pd, vaddr, size, ...)` on `REGISTER` and stores the `ibv_mr*` in the map as
  the translation of that range; on `UNREGISTER` it looks the `ibv_mr*` up and calls
  `ibv_dereg_mr()`. The failure of an `UNREGISTER` is ignored ("it can't be any worse").
- All of it runs under one global mutex (`g_spdk_mem_map_mutex`), so registrations and map
  creations are serialised.

What we take, and what we change:

| SPDK | Arena hook | Reason |
|---|---|---|
| Notify callback with an action argument | Two virtual functions, `register_region()` and `deregister_region()` | Different return types: registration may fail with a message; deregistration is `noexcept` |
| Replay of existing regions to a new map; unwind on failure | The same (3.2.4) | Lets a transport attach at any time |
| Registration order = a list; unregister walks it | Same; deregistration in reverse order (3.2.4) | A later consumer may rely on an earlier one |
| Global mutex across callbacks | A mutex of the arena, **not** the allocator's (3.2.4) | Allocation must never wait for a registration |
| Translation table, `spdk_mem_map_translate()` on the data path | None; each hook keeps its own handles | Few regions; no data-path lookup of an arbitrary address (alternative E). *Extension 3 does a lookup for every I/O, in the transport's own map (3.10.4), not in the arena* |
| `are_contiguous` callback to merge adjacent ranges | None | Regions are not merged; a buffer never spans two |
| Registration is process-global (`spdk_mem_register`) | Per arena | One arena per daemon, with an owner. *Extension 3's provider is an SPDK memory map that feeds one arena (3.10.5)* |
| An UNREGISTER failure is ignored | It is not: the arena keeps the mapping (3.2.5) | Our shutdown can run while a NIC might still write |

### 3.2 Detailed Design — Extension 1: memory registration hooks

#### 3.2.1 Structure

```mermaid
classDiagram
    class Arena {
        +create(size, err) shared_ptr~Arena~
        +alloc(len) slice_t
        +free(offset, len)
        +alloc_shared(len) slice_t
        +hold(p, n, s) bool
        +reserve(len) char*
        +subscribe(hook, err) unique_ptr~Subscription~
        +regions() vector~region_t~
        +dump(f)
        -hooks_mtx
        -subs_ : list~Subscription*~
        -regions_ : vector~region_t~
        -mtx
    }
    class Hook {
        <<interface>>
        +name() string_view
        +register_region(r, err) int
        +deregister_region(r) int
    }
    class Subscription {
        -arena_ : shared_ptr~Arena~
        -hook_ : Hook*
        -state_ : per region
        +~Subscription()
    }
    class OSDCuObj
    class RGWCuObjServer
    class OSDOfi
    Arena "1" o-- "*" Subscription : subs_
    Subscription --> Hook : calls
    Subscription ..> Arena : keeps alive
    Hook <|.. OSDCuObj
    Hook <|.. RGWCuObjServer
    Hook <|.. OSDOfi
```

Responsibilities:

- **`Arena`** owns the mapping, the buffers, the list of regions and the list of
  subscriptions. It calls hooks; it does not know what they do.
- **`Hook`** (interface, implemented by each transport's object) registers and
  deregisters one region with that transport's NIC, and keeps the NIC's handles for it.
- **`Subscription`** (RAII object returned by `subscribe()`) is the record that a hook is
  attached. Its destructor deregisters every region that the hook has registered and
  removes it from the arena. It holds a `shared_ptr<Arena>`, so the arena (and its mapping)
  outlives it.

#### 3.2.2 Interface

In `src/common/oob_arena.h` (sketch; the final spelling follows the review):

```cpp
class Arena : public std::enable_shared_from_this<Arena> {
public:
  /// a contiguous range of the arena that is registered as one unit:
  /// base 2 MiB aligned, len a multiple of MAX. No buffer spans two regions.
  /// (Amended by Extension 2, 3.9.2: kind, dmabuf_fd and dmabuf_offset are
  /// added, and the alignment of a borrowed arena's region is that of R8.)
  struct region_t {
    char* base = nullptr;
    uint64_t len = 0;
  };

  /// what a transport gives the arena to have its memory registered
  class Hook {
  public:
    virtual ~Hook() = default;
    /// for messages and the dump: "cuobj", "ofi/verbs"
    virtual std::string_view name() const = 0;
    /// Make r usable for this transport's transfers: register it with the
    /// NIC and keep the handle. Non-zero (a negative errno) refuses it, with the
    /// reason in *err; the hook has registered nothing of r then. May block for
    /// as long as the registration takes. Must not call subscribe(), nor
    /// unsubscribe through a Subscription.
    virtual int register_region(const region_t& r, std::string* err) = 0;
    /// Undo it. The transport has no transfer posted on r any more. Non-zero
    /// when the NIC may still hold the memory: the arena then never unmaps it.
    /// (Amended by Extension 2, 3.9.2: a second argument, bool revoked.)
    virtual int deregister_region(const region_t& r) noexcept = 0;
  };

  class Subscription {          // move-only; destructor deregisters and detaches
  public:
    ~Subscription();
  private:
    friend class Arena;
    std::shared_ptr<Arena> arena_;
    Hook* hook_;
    std::vector<region_t> registered_;   // in the order registered
  };

  /// Attach hook: register_region() is called for every region now, in
  /// order, and for each later one as it appears. On the first refusal the
  /// ones done are deregistered in reverse order, *err says which
  /// hook and why, and null is returned. hook must outlive the Subscription.
  std::unique_ptr<Subscription> subscribe(Hook* hook, std::string* err);

  /// the regions, for diagnostics and tests
  std::vector<region_t> regions() const;
  ...
```

`base()` and `size()` stay (the tests, `dump()`, and the debug output need them), but a
transport's registration code does not call them (success criterion).

#### 3.2.3 Data flow

Start of a daemon, and a failed start of one transport:

```mermaid
sequenceDiagram
    participant O as OSD::init
    participant A as Arena
    participant C as OSDCuObj (Hook)
    participant F as OSDOfi (Hook)
    participant N as NIC libraries

    O->>A: create(oob_memory)
    O->>C: construct(arena)
    C->>A: subscribe(this)
    A->>C: register_region(R0)
    C->>N: registerBuffer(R0)
    N-->>C: handle
    C-->>A: 0
    A-->>C: Subscription
    O->>F: init(arena)
    F->>A: subscribe(this)
    A->>F: register_region(R0)
    F->>N: fi_mr_reg(R0)
    N-->>F: error (MEMLOCK)
    F-->>A: -ENOMEM, "fi_mr_reg: ..."
    Note over A: nothing of F registered, nothing to unwind
    A-->>F: null, err
    F-->>O: -ENOMEM; OSD logs the warning, keeps cuObject
```

Stop of the daemon:

```mermaid
sequenceDiagram
    participant O as OSDService::shutdown_oob
    participant C as OSDCuObj
    participant A as Arena
    O->>C: quiesce(): no transfer posted
    O->>C: destroy executor
    C->>A: ~Subscription: deregister_region(R0)
    A->>C: deregister_region(R0)
    C-->>A: 0
    Note over A: last Subscription gone, last reference may go
    O->>A: reset() — unmaps when nothing else refers to it
```

Allocation never appears in these diagrams: `alloc()`/`free()` take the allocator's mutex
`mtx` only (3.2.4).

#### 3.2.4 Rules, and an argument that they are right

State per (hook, region):

```mermaid
stateDiagram-v2
    [*] --> Unregistered
    Unregistered --> Registered : register_region() == 0
    Unregistered --> Unregistered : register_region() != 0 (refused)
    Registered --> Unregistered : deregister_region() == 0
    Registered --> Leaked : deregister_region() != 0
    Unregistered --> [*]
    Leaked --> [*] : the arena keeps the mapping
```

Rules of the arena:

- **R1: replay.** `subscribe()` calls `register_region()` for every region, in the order
  of `regions_`, and records each success in the `Subscription`'s `registered_`.
- **R2: unwind.** On the first refusal, `subscribe()` calls `deregister_region()` for the
  registered ones in reverse order, discards the `Subscription`, and returns null with
  `*err` = `"<name>: cannot register <len> bytes: <hook's reason>"`.
- **R3: order.** Hooks are in subscription order. A region that is added later (a future
  extension; Extension 3 does it, R15) is registered with the hooks in that order, and removed
  in the reverse order. `~Subscription()` deregisters its regions in reverse order.
- **R4: one lock.** `hooks_mtx` serialises `subscribe()`, `~Subscription()` and the
  addition or removal of a region. It is held across the hook's callbacks (so a hook
  sees its calls in the order stated, and never a `deregister` that comes before the
  `register`).
- **R5: allocation is independent.** `alloc()`, `free()`, `alloc_shared()`, `hold()`,
  `reserve()`, `unreserve()` and `stats()` take only `mtx`. No code path takes `mtx` and
  then `hooks_mtx`; code that holds `hooks_mtx` may take `mtx` (to read the stats).
- **R6: no re-entry.** A hook does not call `subscribe()`, and does not destroy a
  `Subscription`. A debug build records the thread that holds `hooks_mtx` and asserts.
- **R7: a buffer never spans two regions.** The buddy allocator hands out blocks
  of at most `MAX` bytes (`max_block`, after Extension 2), aligned to their size inside the
  arena; regions are made of whole such blocks, so each block lies in exactly one region.
  `reserve()` takes a run of blocks; it is required to lie in one region too (trivial with
  one region; a constraint for a future extension).
- **R8: alignment.** For an arena that `create()` made, a region's `base` is 2 MiB aligned
  and its `len` is a multiple of `MAX` (as `create()` guarantees today); a hook may rely on
  it, for example to ask the provider for huge-page registration. This is the same contract
  as SPDK's 2 MiB. *Amended by Extension 2 (3.9.3):* for an arena over borrowed memory, `base`
  is aligned to `min_block` and `len` is a multiple of it, with `min_block` at least 4 KiB, so
  a hook may rely on page alignment only.

Why this is correct (the argument):

1. *A transport only addresses what it registered.* A transport gets a buffer from
   `alloc()` anywhere after its `subscribe()` returned a non-null `Subscription`. By R1 the
   `register_region()` of every region of the arena has returned 0 by then; by R7 the
   buffer lies in one of them. So every buffer a transport uses is in memory it
   registered. A buffer allocated *before* the transport attached is not used by it until
   it attached, as the buffer is only handed over to that transport's code after
   `subscribe()`. Registering memory that other code is using at the time does not change
   its contents; so a late join is safe.
2. *Nothing is left registered after a failure.* R2 undoes exactly what R1 did: the
   `Subscription` has a record of every success. The refused region was never registered
   (the contract of `register_region()`), so there is nothing to undo for it.
3. *A registration never outlives the mapping.* The `Subscription` holds a
   `shared_ptr<Arena>`, and `~Arena()` is the only place that unmaps. So while any
   subscription exists the mapping exists, whatever order the daemon shuts down in. This
   replaces the order that is today a comment in `OSD.cc` and the member order of
   `OSDService`: the order of destruction can no longer be wrong in a way that loses
   memory safety. (It can still be wrong for liveness: an arena that is never freed
   because a transport that never goes away is attached; the debug assertion of the
   success criteria at `~Arena()` helps to find it.) For memory that the arena does not
   own, the unmapping is the provider's, and 3.9.5 gives the argument (R11, R12).
4. *No NIC is left writing into reused memory.* `deregister_region()` is called only when
   the transport has no transfer posted (the transport's contract; today the OSD's
   `quiesce()` followed by destroying the executor, which is unchanged). If it returns an
   error the NIC may still hold the memory, so the arena marks the region *Leaked* and
   `~Arena()` skips the `munmap` for it (for borrowed memory it skips `release()`, R11).
   This preserves the safety property that
   `OSDService::fast_shutdown()` already states ("the arena stays mapped, so nothing
   posted can reach other memory").
5. *Hooks cannot slow buffers down.* By R5 no hot-path function takes `hooks_mtx`. A
   registration that takes seconds blocks only another `subscribe()` or `~Subscription()`,
   which happen at daemon start and stop.
6. *No deadlock.* The lock order is `hooks_mtx` then `mtx`, and never the reverse (R5).
   Hooks do not take `hooks_mtx` (R6). A hook can take its own locks; its caller must not
   hold a lock that the hook takes while it calls `subscribe()`, which is a rule of the
   transport's own start, not of the arena.

Is there a simpler solution? The simplest is the status quo, which fails the requirements
(no replay, no unwind, no diagnostics, no tests). The next simplest is a single
`std::function<int(char*, size_t)>` set at `create()`: it takes one transport only,
whereas an OSD has two (cuObject and libfabric) today. The interface here is the smallest
that takes several consumers and a late join.

#### 3.2.5 Failure handling and shutdown

- **Registration refused:** R2. The transport's `init` returns the error; `OSD::init()` and
  `rgw_appmain.cc` keep their existing "WARNING … disabled" handling. The OSD, as today,
  frees the arena when no executor remains. The gateway keeps its arena, as today, because
  the RC service may still use it.
- **Deregistration fails:** the hook's `deregister_region()` logs the NIC's error itself
  (it knows it); the arena sets the region *Leaked*, counts `arena_deregister_failed`, and
  keeps the mapping. The cost is `oob_memory` of address space and pinned memory for the
  rest of the process; the process is stopping.
- **Arena owner resets its pointer before a transport:** harmless; the `Subscription`'s
  reference keeps the arena. (`OSD.cc` still destroys executors first, which is what
  releases the memory promptly.)
- **`fast_shutdown()`:** unchanged: no `shutdown_oob()`, nothing deregisters, process
  exit ends every registration. The arena is not unmapped (as today).
- **`fork()`:** unchanged: `MADV_DONTFORK` on the whole mapping, so a child (for example
  `smartctl`) neither shares the registered pages nor causes copy-on-write of them.

#### 3.2.6 The transports

Each transport implements `Arena::Hook`, keeps its handles in a small map keyed by region
base, and holds the `Subscription` as a member declared **after** whatever the hook
needs (so it is destroyed first).

| Transport | `register_region()` | `deregister_region()` | Other change |
|---|---|---|---|
| `OSDCuObj` (`osd_cuobj.cc`) | `m_server->registerBuffer(r.base, r.len)`; store the `rdma_buffer*` by `r.base` | `m_server->deRegisterBuffer(handle)` | `do_init()` calls `subscribe()` where it called `registerBuffer`; `do_shutdown()` resets `m_sub` before `m_server`; `entry->handle` is looked up from the buffer's region (one region: the same value as today) |
| `RGWCuObjServer` (`rgw_cuobj.cc`) | as above | as above | as above |
| `OSDOfi` (`osd_ofi.cc`) | `ep->register_staging(r.base, r.len)` | `ep->deregister_staging(...)` | `cfg.stage_mem`/`stage_mem_len` are no longer set. Requires the `ofi-rma` change (Dependencies): the library registers what a hook gives it after `open()`, once for each initiator, and keeps `(base, len)` so that it registers it again for an initiator that it reopens after a cut-off; `stage_alloc` and `stage_free` stay the arena's `alloc()`/`free()` |

The unchanged parts, for completeness: the gather-window runs (`reserve()` in
`osd_cuobj.cc`, `osd_ofi.cc`), and the RC session's per-session buffers, as in "Not in
Scope".

**One hook call, many registrations.** The component design gives each thread its own
initiator endpoint (`rdma-component-design.md` 2.5, 3.4.4.9). Under `FI_MR_ENDPOINT` the
whole-arena registration is made once for each initiator and bound to it, so a hook that is
called once registers the arena several times, and again whenever an initiator is reset.
`Hook::register_region()` has no notion of an initiator and is not changed: the library
keeps the `(base, len)` from the one call, and registers the arena for each new initiator
itself (OI-30 of the component design). `hooks_mtx` is therefore not held when an
initiator is created later. That is safe, since the library does not call the arena. The
remote registration of a region for peers, which the component design makes per region and
re-keys, belongs to the `RegionProvider` of the component design (`memory-pool.md` 7.6) and
not to this hook.

For libfabric the cut-off reopen is the case to design with care. A cut-off resets **one
initiator** and not the target (`rdma-component-design.md` 3.4.4.11), so tokens, which name
the target, are not affected. The initiator's own registration of the arena is registered
again, with a new descriptor, as the staging buffer's region is today. The library keeps
`(base, len)` of every region it has been given, and does not depend on the arena for it.

#### 3.2.7 Interaction with `reserve()` windows

The hook registers the whole region, which includes the run that `reserve()` took for
gather windows. (Under the component design there are no windows: the overlap is between
this local registration and each region's remote registration, and under `FI_MR_ENDPOINT`
the local one is repeated for each initiator; `rdma-rma-component-design.md` is not the name:
see `rdma-component-design.md` OI-25.) The transport that lends windows then registers the run **again**, as
today, with the access flags and per-window keys it needs, which is an overlapping
registration of the same pages with different keys. This is what the prototype already
does (the staging registration covers the whole arena, and the window registration of the
run comes on top). Whether the kernel's locked-memory accounting counts those pages once or
twice is not established by this document; it is open question Q3, and the answer changes
only the advice on sizing `LimitMEMLOCK`. Alternatives are in Q2.

#### 3.2.8 Memory, CPU and scalability

- **Memory:** persistent: a `region_t` (16 bytes) per region, a `Subscription` (about
  64 bytes) per hook, plus each transport's own handles, which are the same as today. The
  arena's size and `oob_memory` do not change. Runtime: none.
- **CPU:** `alloc()`/`free()` unchanged (R5). `subscribe()` and `~Subscription()` are
  executed once per transport and daemon; their cost is the NIC's registration, which is
  unchanged.
- **Scalability:** with `H` hooks and `R` regions, subscribe costs `O(R)` callbacks and
  attaching a region costs `O(H)`. In practice `H <= 3` and `R = 1`. A host with many OSDs
  has one arena per OSD, as today (each OSD sizes `oob_memory` for itself).

#### 3.2.9 Code size (estimate)

Roughly: `oob_arena.{h,cc}` +130 lines, `osd_cuobj.{h,cc}` and `rgw_cuobj.{h,cc}` about
±40 each, `osd_ofi.{h,cc}` about ±30, a new `src/test/common/test_oob_arena.cc` about 300,
adjustments to `test_osd_ofi.cc` and `test_rgw_cuobj*.cc`, plus the `ofi-rma` change. The
estimate is from reading the call sites; it is not measured.

#### 3.2.10 Is the design secure?

- The hook receives the region's address; the arena does not give it to anyone else, and
  the dump does not print it. (The RC transport takes care that "a client must not learn
  where the arena is in the gateway's memory"; nothing here changes what clients see.)
- The **access rights** of the registration (local write, remote read, remote write) are
  chosen by the transport in its hook, as today; the arena does not set or widen them.
  A review of each hook's flags is part of its code review.
- **Keys** (rkeys, `fi_mr_key`) stay in the transport. They are not passed to the arena,
  and not written to the dump or the logs.
- Deregistration failure keeps the mapping (3.2.5), so a NIC that is left with a
  registration cannot reach memory that another part of the process reuses.
- `MADV_DONTFORK` is unchanged.

### 3.3 External Changes / Interfaces

None outside the process: no message, command, option, on-disk format or API of RADOS,
RBD, S3 or CephFS changes. In-process:

- `ceph::oob::Arena` gains `region_t`, `Hook`, `Subscription`, `subscribe()`, `regions()`
  and new stats fields (3.5).
- `ofi_rma::Endpoint`'s configuration and API change (Dependencies).
- `cuObjServer` is used as before.
- (Extension 3) `ceph::oob::Arena` gains `allocator_t`, `access`, `add_region()`,
  `remove_region()` and `TokenSource` (3.10.2); `ceph::rdma::dc_target::open()` gains an access
  argument; two hook classes are added to `src/common` (3.10.6).

Compatibility: all callers are in this tree. The prototype's `base()`/`size()` remain, so
an out-of-tree caller keeps compiling, but it would then be responsible for the
registration as before.

### 3.4 Upgrade & Backwards Compatibility

- **Messages & APIs:** none; the interface is inside one process.
- **Daemon dependencies:** none; daemons do not talk about the arena. A mixed-version
  cluster behaves as before.
- **On-disk metadata:** none.
- **Build:** `ofi-rma` of a version with the new endpoint calls is required with
  `WITH_OOB_OFI`; the version check in `src/CMakeLists.txt` is raised with it.

### 3.5 Limits and Config Settings

- **No new configuration options.** `oob_memory` (type `size`, default 2 GiB, startup)
  keeps its meaning; its description in `src/common/options/global.yaml.in` says that "its
  transports register it", which stays true.
- **Limits:** the alignment and size of a region (R8) are the arena's existing hard limits,
  now a documented contract. A hook may rely on them. Extension 2 adds the geometry limits of
  3.9.2 and says that the 2 MiB rule holds for arenas that `create()` makes only.
- **Dump fields** (additions to the arena's section; names as in the existing `arena_*`):

  | Field | Meaning |
  |---|---|
  | `arena_regions` | number of regions |
  | `arena_hooks` | number of hooks attached |
  | `arena_register_failed` | refused `register_region()` calls |
  | `arena_deregister_failed` | failed `deregister_region()` calls (regions leaked) |
  | `arena_hook_<name>` (object) | for each hook: `regions` registered, `register_ms` of the last registration |

  Extension 2 adds `arena_name`, `arena_kind`, `arena_min_block`, `arena_max_block`,
  `arena_trimmed`, `arena_revoked` and `arena_refused` (3.9.9). Extension 3 adds
  `arena_allocator`, `arena_access`, `arena_regions_added`, `arena_regions_removed`,
  `arena_hook_evicted` and, for each hook, `evicted` (3.10.7).

### 3.6 Security & Packaging

- **New open-source / third-party components?** No. A new version of the in-tree
  `ofi-rma` submodule (same licence and source as now).
- **New deliverable / container / package?** No. `unittest_oob_arena` is added to the
  existing `ceph-test` package list that carries the other unit tests.
- **Cryptographic changes?** None.
- **Security risk from setting or interface changes?** No new setting. The interface is in
  process. See 3.2.10 for rights, keys and addresses.

### 3.7 Debug Strategy & Performance Counters

- **In the field:** the dump of 3.5 through the admin socket of the OSD or gateway (the
  existing `dump` of the transports that print `arena_*`); the log lines of
  User Experience at `debug_osd`/`debug_rgw` 1 for the outcomes and 10 for each call of a
  hook, with its duration.
- **In test:** the fake hook of the unit test records every call and can be told to fail
  at the *n*th call, which reproduces R2 and the leak of 3.2.5 deterministically.
- **Data collection:** nothing new for `ceph-crash` or must-gather; the daemon log has
  the lines above.
- **Performance counters:** none new. The arena's numbers are not `PerfCounters` today
  and stay in the dump.
- **Callhome / telemetry:** none; whether a daemon runs out-of-band transports is not
  in telemetry today and this change does not add it.
- **Dashboards:** no update.

### 3.8 Open Questions

| # | Question | Leaning |
|---|---|---|
| Q1 | Should `Hook` return the NIC's handle to the arena (as SPDK's translation) so a transport can ask `arena->handle(hook, ptr)`? | No (alternative E); revisit if the number of regions grows beyond a few. *Revisited by Extension 3 (3.10.4), which has many regions and a lookup for every I/O: still no; the transport's own map serves.* |
| Q2 | Should `reserve()` tell the hooks, so that a lending transport registers its window run through the same mechanism (a different `kind` argument)? That would remove the overlapping registration of 3.2.7. | Not in this extension; ask when an extension adds regions. *Extension 3 adds regions, and the `access` of R16 is a kind of "different kind argument", but for the arena's own regions only: `reserve()` windows are still registered by the lending transport.* |
| Q3 | Does an overlapping registration of the same pages (3.2.7) count once or twice against `RLIMIT_MEMLOCK` for verbs and for cuObject? | Measure on hardware; the prototype already does it, so the answer changes only the documentation of how to size `LimitMEMLOCK`. |
| Q4 | Does `cuObjServer` accept `registerBuffer` for more than one range, and `deRegisterBuffer` of one while another is registered? | Test at the first milestone; needed only for later extensions. |
| Q5 | What is the `ofi-rma` API: `register_staging()`/`deregister_staging()` on `Endpoint`, or a registration object? | Agree with the library's maintainers before the arena change is merged. |
| Q6 | Should `Subscription` hold `shared_ptr<Arena>`, or should the owner be required to outlive it (as today)? | `shared_ptr`: it turns a rule into a guarantee (3.2.4 point 3); the cost is that the arena may outlive the owner's `reset()`. |
| Q7 | (Extension 2) Which of the NIC stacks we support can register a CMB range, and by which route: a dma-buf (`FI_MR_DMABUF` in libfabric, `ibv_reg_dmabuf_mr()` in rdma-core), or the address of the BAR mapping (`ibv_reg_mr()`, cuObject `registerBuffer()`)? | Spike on target hardware at the first milestone; the design needs only that at least one transport can (3.9.6), and refuses cleanly where none can. |
| Q8 | (Extension 2) With the drive owned by the user-space driver, what produces a dma-buf for the CMB range? The kernel's P2PDMA documentation says the exporting driver wraps MMIO in a dma-buf, and I have not verified that any driver does it for an NVMe CMB. | Find out in the spike; `external_t` already takes a dma-buf if one exists, and `-1` if not. |
| Q9 | (Extension 2) Does a controller reset keep the CMB's contents and mapping? What must the provider do around `spdk_nvme_ctrlr_reset()`? | Treat a reset as a `revoke()` and attach again after, until the NVMe base specification and the target drives say otherwise. |
| Q10 | (Extension 2) Should the provider or the arena run a self-test transfer after the first registration, to find a PCIe topology that blocks peer-to-peer before the first real transfer does? | A test program does it for now (Section 4); a self-test needs a peer and so belongs with the daemon wiring (Q12). |
| Q11 | (Extension 2) Defaults for a CMB's geometry: `min_block` 64 KiB, `max_block` the largest power of two that fits in the range, at most 64 MiB. Right? The sizes of a transfer decide: BlueStore's allocation unit, the stripe size, and how much of a small CMB one transfer should be able to take. | Keep as the proposal; settle with the NVMe device owner and the first measurements. |
| Q12 | (Extension 2) How does a daemon pick the arena for a transfer, and how does an OSD learn which CMB belongs to which of its drives? The executors take one `Arena*` today. | Not in this extension (Section 1, Not in Scope); the first extension that wires a CMB arena into the OSD. |
| Q13 | (Extension 2) A CMB owned by the kernel `nvme` driver (P2P `struct page` memory, not pinnable long term): is there a route to use it from user space, for example a dma-buf export? | Not supported in this extension (Limitations). |
| Q14 | (Extension 3) Which SPDK does the gateway's `nvmf_tgt` build from, `src/spdk` or the copy under `src/nvmeof/gateway/spdk`, and where does the provider of 3.10.5 live: in `bdev_rbd`, or in a library that `bdev_rbd` loads? | Ask the owner of the NVMe-oF gateway. The arena code is the same either way. |
| Q15 | (Extension 3) What does `bdev_rbd` (C) call to get a token for `iov_base`: `librbd` has no `_rdma` call yet (`librados-rdma-api-design.md`, Not in Scope), and says that librados adds no registration or key handling. Where does the C-callable `TokenSource` surface live? | A separate design, with the librbd image-level `_rdma` API. This document defines only the arena and transport side. |
| Q16 | (Extension 3) What ranges does SPDK notify in `nvmf_tgt` with its pools (`iobuf`, bdev pools): a few large ranges, or one per 2 MiB? Can an I/O buffer straddle two ranges (then `token()` is `-ERANGE` and the I/O goes inline)? Does the set of ranges grow while running, and does it shrink? | Measure on a running `nvmf_tgt` before the first milestone is closed. The design works either way; the performance does not. |
| Q17 | (Extension 3) Is a token with a key for a whole region acceptable (3.10.7)? Is secure mode of the cluster messenger required for it? Does the first release use the write path (the OSD reads the gateway's buffer: `ACCESS_REMOTE_READ`, a DC target that allows remote read) or only the read path (`ACCESS_REMOTE_WRITE`)? Are separate pools for the two directions wanted? | Security review before design approval. Leaning: read path first, remote write only, secure mode required. |
| Q18 | (Extension 3) Which object in the gateway process owns the DC target or the libfabric endpoint that the hooks register on? RGW has them inside `rgw_rdma_rc_session.cc`; there is nothing to reuse in common. | Part of the work of this extension; to be sized at the first milestone. |
| Q19 | (Extension 3) On each stack we support, does deregistering a registration end its key at once, for operations posted earlier and later (R18)? `ofi_close_revokes_key()` shows that for libfabric it depends on the provider. For verbs: `ibv_dereg_mr()` against operations in flight at the NIC? | Test on each NIC model of the test hardware; the hook refuses where it is false. |
| Q20 | (Extension 3) How long does one registration take on SPDK's notification path (under its global mutex, on the thread that registers memory), and what does a burst of them at start do? Does SPDK's own NVMe-oF RDMA transport, which registers the same memory with its own protection domain, count twice against the locked-memory limit (Q3), and can the gateway share SPDK's device context? | Measure; the second part needs the owner of the SPDK side. |
| Q21 | (Extension 3) Is `ofi_rma::Endpoint::window_token(w, offset, len)` formatting only (no NIC call), and may a token name part of a window? RGW only calls it for a whole window (`window_token(w, 0, size)`). | Ask the maintainers of `ofi-rma` (not checked out here). |
| Q22 | (Component design; the question of OI-25) Can the hook's registration of the whole arena (access 0, made for each initiator under `FI_MR_ENDPOINT`) coexist, on every transport the OSD uses, with the remote registrations of the Arena's regions inside it, which have a different access and key? Does a re-key of a region leave the whole-arena registration alone, and what does the whole-arena registration cost for each initiator? The prototype already overlaps 16 windows with the staging registration (3.2.7). | Test on libfabric (each provider the OSD uses) and on cuObject: `rdma-component-design.md` OI-25 and 3.7.6 item 1; `memory-pool.md` section 11, item 1. |
| Q23 | **Closed: moot.** It asked how the locked-memory limit counts the overlap with a cache of registered buffers. There is no cache. What remains is the overlap of the whole-arena registration with the region registrations (row 4 of 3.11.2), which is Q3. | None. |
| Q24 | (Component design) When a libfabric **initiator** closes and reopens after a cut-off (3.2.6), its own registrations (descriptors) of the arena are invalid. What registers them again? | **Answered by the initiator/target split** (`rdma-component-design.md` 3.4.4.9, 3.4.4.11): a cut-off resets one initiator and never the target, so the keys in tokens, and the buffers that are lent, are not affected. The library keeps a descriptor of the arena for each initiator (OI-25 and OI-30 of the component design), and registers it again before the initiator posts anything. |
| Q25 | **Closed as a separate question.** There is no per-buffer registration. A token for part of a region's window (`RegionProvider::token(reg, addr, len)`, `memory-pool.md` 7.6) is the same question as Q21. | Same answer as Q21. |
| Q26 | **Closed: moot.** It asked for a release callback for shared buffers, which only a cache of registered buffers needed. Every allocation of `memory-pool.md` is reference counted, and the deleter of `alloc_shared_ptr()` runs `free()` (7.5). | None. |
| Q27 | (Component design, Extension 3) Is the fence alone enough for a remote-writable region-wide key (3.10.7)? It is not where RUDI is used (UET and slingshot, for memory registered with `IDEMPOTENT_SAFE`; late duplicates, `ofi_rma.h:427-436`). cuObject has none, and neither has libfabric over tcp, shm or verbs. | Confirm with `rdma-component-design.md` 3.7.6 item 3 before Q17 is closed. If a UET or slingshot gateway is wanted, its read path needs a re-key of its own, or registration without `IDEMPOTENT_SAFE`. |
| Q28 | (Component design) Is `reserve()` removed or kept once the OSD stops calling it? Its tests use it. | Decide with the component design's implementation. |
| Q29 | (Component design, Extension 2) May a remote-writable buffer, with a region re-key, come from a device-memory arena? The component design does not address it. | Out of scope for the OSD until Q12 is answered. |
| Q30 | **Closed: moot.** It asked what registration costs per provider, to decide whether a registration per I/O (alternative L) is affordable and whether a cache is needed. The component design has neither. The cost of registering and re-keying a region is a question of its own, in `rdma-component-design.md` 3.7.6 item 5 and OI-25. | None here. |

### 3.9 Detailed Design — Extension 2: arenas over pre-allocated memory

The aim: build an arena over memory that already exists, is already mapped, and belongs to
someone else, such as the controller memory buffer (CMB) of an NVMe drive, and manage it
with the same allocator, the same hooks and the same diagnostics as the host arena. The
arena does not allocate it, pin it, map it or unmap it.

#### 3.9.1 What the prototype assumes about its memory

| Assumption in the prototype | Where | Why it does not hold for a CMB | What changes |
|---|---|---|---|
| The arena maps its own memory, from anonymous host memory, 2 MiB aligned | `create()` | The range exists already: a window of a PCIe BAR, mapped by the NVMe driver. The arena cannot choose its address, size or alignment | New factory `attach()` takes the range; the arena trims it inwards to its block size (3.9.2, 3.9.3) |
| `MADV_DONTFORK` on the mapping | `create()` | It is not the arena's mapping to advise. The hazard the flag covers (a copy-on-write of a page that the NIC writes to) does not arise for a shared device mapping, which has no anonymous page to copy (to be confirmed for each provider) | The arena does not call `madvise()` on borrowed memory; the provider decides |
| `munmap()` in `~Arena()` | destructor | It would unmap the driver's BAR | The destructor, or `revoke()`, calls the provider's `release()` instead (3.9.5) |
| One geometry: blocks of 1 MiB to 64 MiB, 7 orders, size a multiple of 64 MiB and at least one | `oob_arena.h`, `create()` | SPDK maps a CMB for data only if it is at least 4 MiB; a CMB of 16 MiB cannot hold a block of 64 MiB, and rounding down to a multiple of 64 MiB would leave nothing | Geometry per arena; the free lists are seeded by decomposing the size (3.9.3) |
| Any holder of a buffer may read and write it with the CPU | `alloc_shared_ptr()` hands bufferlists a `buffer::ptr`; `reserve()` windows are read by erasure-code decoding | A BAR mapping is MMIO. The kernel's PCI P2PDMA documentation says that "direct CPU access (e.g. memcpy) is forbidden, just like any other MMIO mapping": it is slow, and on some architectures it corrupts or crashes | A memory kind; operations that give the memory to arbitrary CPU code are refused (3.9.4) |
| The memory stays valid for as long as the arena exists | everywhere | A drive can be removed, detached or reset while the daemon runs | `revoke()` (3.9.5) |
| `region_t` is a base and a length | Extension 1 | A transport must know that the memory is device memory, and whether a dma-buf describes it, to register it | `region_t` gets `kind`, `dmabuf_fd`, `dmabuf_offset` (3.9.2, 3.9.6) |
| One arena per daemon (`OSDService::oob_arena`, `oob_arena` in `rgw_main.h`) | `OSD.cc`, `rgw_appmain.cc` | A CMB arena exists beside the host arena | Nothing for single-arena callers: the arena is already an object and a hook subscribes to each arena it uses. Choosing an arena for a transfer is not in this extension |
| Callers use `Arena::MIN`, `Arena::MAX` and `Arena::round()` as constants | 8 uses in 4 production files (3.9.8) | Wrong for an arena of another geometry | Instance accessors; the sites are migrated |

#### 3.9.2 Interface

Additions to `src/common/oob_arena.h` (sketch):

```cpp
class Arena : public std::enable_shared_from_this<Arena> {
public:
  /// what the memory is, which decides what the CPU may do with it
  enum class kind_t {
    host,         ///< ordinary RAM: the CPU reads and writes it as usual
    device_mmio,  ///< a PCIe BAR mapping such as an NVMe CMB: devices DMA to and
                  ///< from it; the CPU stores through MMIO-safe code only
  };

  /// the smallest and largest buffer: powers of two, 4 KiB <= min <= max,
  /// max / min <= 2^15. The defaults are those of create().
  struct geometry_t {
    uint64_t min_block = MIN;
    uint64_t max_block = MAX;
  };

  /// memory that someone else mapped and stays responsible for
  struct external_t {
    std::string name;            ///< "nvme0 cmb": for logs, the dump, hook messages
    void* base = nullptr;        ///< CPU address of the first byte
    uint64_t size = 0;
    kind_t kind = kind_t::host;
    int dmabuf_fd = -1;          ///< dma-buf of the range, or -1; remains the provider's
    uint64_t dmabuf_offset = 0;  ///< where base lies in that dma-buf
    geometry_t geometry;         ///< max_block is cut to fit a small range
    /// Called once, with the base and size given here, when the arena has no more
    /// use for the memory (R11). May be empty: memory that lives as long as the
    /// process. Called with no arena lock held.
    std::function<void(void* base, uint64_t size)> release;
  };

  /// An arena over ext's memory. Nothing is mapped, locked or advised.
  /// Null, with *err, when ext cannot make an arena (3.9.3).
  static std::shared_ptr<Arena> attach(external_t ext, std::string* err);

  const std::string& name() const;      ///< "host" for create()
  kind_t kind() const;
  uint64_t min_block() const;           ///< MIN for create()
  uint64_t max_block() const;           ///< MAX for create()
  /// round(len) for this arena's geometry; 0 when len is more than max_block
  uint64_t round_up(uint64_t len) const;

  /// The memory is going away, or has gone (a drive removed, reset or detached): stop using it
  /// and make every transport stop (R12). why goes to the log. May be called more than once.
  void revoke(std::string_view why);
  bool revoked() const;
  ...
```

Amendments to Extension 1's interface, which this extension needs:

```cpp
  struct region_t {
    char* base = nullptr;
    uint64_t len = 0;
    kind_t kind = kind_t::host;    // new
    int dmabuf_fd = -1;            // new: valid during register_region() only
    uint64_t dmabuf_offset = 0;    // new
  };
  ...
    // Hook::deregister_region(), with a new argument: true when it is called by
    // revoke(), which can come with transfers still posted (3.9.5)
    virtual int deregister_region(const region_t& r, bool revoked) noexcept = 0;
```

`create()`, `MIN`, `MAX` and `round()` stay, as the geometry and the name of the arenas that
`create()` makes (the host arena). No existing caller of `create()` changes its meaning.

`attach()` refuses (null, `*err` says which) when: `base` is null; `size` overflows the address
space; the geometry is not powers of two within the limits above; or less than `min_block`
bytes are left after trimming.

#### 3.9.3 The allocator over a range of any size

`attach()` first **trims** the range inwards to `min_block`: `start` is `base` rounded up,
`end` is `base + size` rounded down, `usable = end - start`. The arena works in offsets from
`start`. The bytes cut off (`arena_trimmed`) are never used. Then `max_block` is cut to the
largest power of two that is at most `usable`.

The free lists are **seeded by decomposition**: starting at offset 0, repeatedly take the
largest block that is aligned at the current offset (`offset % block == 0`) and fits in what
is left, and put it in the free list of its order. Example, a CMB of 10 MiB, blocks from
64 KiB, `max_block` 8 MiB: an 8 MiB block at 0 and a 2 MiB block at 8 MiB.

The orders become a runtime value (up to 16, so 4 KiB to 128 MiB), where the prototype has
the constant `ORDERS = 7`. `alloc()`, `free()` and `reserve()` use the instance's values;
their logic does not change.

Invariants of the allocator, which the argument needs:

- **A1.** Every free block of order `k` lies inside `[0, usable)` and starts at a multiple of
  `min_block << k`.
- **A2.** Free blocks, blocks in use and reserved blocks do not overlap and together are
  exactly `[0, usable)`.
- **A3.** `free()` merges a block only with its buddy (`offset ^ (min_block << k)`), and
  only when the buddy is itself in the free list of the same order.

Why they hold: seeding gives A1 and A2 by construction (it covers `[0, usable)` once, with
aligned blocks, and `usable` is a multiple of `min_block`, so an order-0 block always fits at
any offset that is left). `alloc()` splits a block into two aligned halves, so A1 and A2 stay.
`free()` merges two free aligned buddies into their parent, which is aligned (A1) and inside
the range, since both halves are. A buddy that would lie beyond `usable`, as for a tail block
of the decomposition, is never in a free list, so nothing merges across the end (A3).

**The host arena is unchanged.** For `create()`, `usable` is a multiple of `MAX` and offset 0
is aligned to `MAX`, so the decomposition yields exactly the prototype's free lists, one block
of `MAX` per `MAX` bytes; and the rest of the code is the same code with the order count in a
variable instead of a constant. The tests of `test_rdma_token.cc`, which exercise the
allocator through `create()`, pass unchanged (Section 4).

**Alignment of buffers.** `start` is a multiple of `min_block`, so every buffer is aligned to
`min_block` in the address space (at least 4 KiB). A larger buffer is aligned to its own size
relative to `start`, not to its address. A transport or consumer may rely on page alignment
only. This replaces the 2 MiB rule of Extension 1 for borrowed memory (R8, amended in 3.2.4).

**`reserve()`** on a `host` arena works as before, on blocks of `max_block`. It is refused on
`device_mmio` (R10).

#### 3.9.4 Memory kinds and the rules that follow

- **P1 (a property, not a rule).** The arena never reads or writes the memory it manages. Its
  bookkeeping (free lists, shared-buffer table, statistics) is in the daemon's heap. So an arena
  over a BAR makes the CPU touch the BAR only if a consumer does so.
- **R9.** On a `device_mmio` arena, `alloc_shared()`, `alloc_shared_ptr()` and `hold()` are
  refused (empty slice, empty `ptr`, `false`), and counted in `arena_refused`. Reason: they
  exist to put the memory into a bufferlist, and bufferlist contents are read by any code
  (CRCs, copies, encoders) with ordinary loads, which MMIO does not allow.
- **R10.** `reserve()` is refused (null) on a `device_mmio` arena. Reason: the windows are
  read by erasure-code decoding on the CPU.
- `alloc()` and `free()` work on every kind. Whoever holds a `device_mmio` buffer is a DMA
  engine (the NIC, the drive), and a consumer that stages data through the CPU checks `kind()`
  first and uses the host arena if it is `device_mmio`.

Why this is enough: no code path of the daemon reaches a `device_mmio` arena by accident,
because `OSD.cc` and `rgw_appmain.cc` create only host arenas, and nothing in this extension
changes that. A consumer that is handed one later (Q12) meets R9 and R10 at the first call that
is unsafe, with a counter, instead of reading the BAR slowly or wrongly. The RC service, which
registers slices with `ibv_reg_mr()` itself and reads them, additionally refuses a non-`host`
arena at `Service::init()` (3.9.8).

#### 3.9.5 Lifetime: release and revoke

An arena that owns its memory ends when the last reference goes (Extension 1, point 3 of the
argument). The memory of a provider is different: its validity depends on a device, not on a
reference count. So the arena has a third way to end.

```mermaid
stateDiagram-v2
    [*] --> Live : attach()
    Live --> Released : last reference dropped
    Live --> Revoked : revoke()
    Revoked --> Released : release() called
    Live --> Leaked : a deregistration failed
    Revoked --> Leaked : a deregistration failed
    Released --> [*]
    Leaked --> [*] : release() never called
```

(Within `revoke()`, the move to *Released* happens at its end, in the same call, so that the
provider can go on as soon as `revoke()` returns.)

Rules:

- **R11.** `release()`, if there is one, is called **exactly once**, when the arena has no more
  use for the memory: at the end of `revoke()`, or in `~Arena()`, whichever comes first, and
  after every `deregister_region()` of the arena has returned 0. If one failed, it is never
  called (the arena is *Leaked*: the provider keeps a mapping that the NIC may still use). It
  is called with no arena lock held.
- **R12.** `revoke(why)`, under `hooks_mtx`: (1) sets `revoked_` under `mtx`, so no `alloc()`
  after this point succeeds; (2) calls `deregister_region(r, true)` for every region of every
  subscription, subscriptions in reverse order and each one's regions in reverse order, and
  forgets those registrations (a later `~Subscription()` has nothing to do). Then, with
  `hooks_mtx` released, (3) calls `release()` as in R11, and (4) returns. It does not wait for
  transfers: it is called when the transports may still have some posted, and
  `deregister_region(r, true)` is where a transport makes its NIC stop using the region. It is
  idempotent: a second call finds nothing to deregister and `release()` already called.
- **R13.** After `revoke()`: `alloc()`, `alloc_shared()`, `alloc_shared_ptr()` and
  `reserve()` return empty or null (and `alloc()` counts as failed, so the callers' existing
  fall-backs, such as delivering the payload inline, run); `hold()` is `false`; `subscribe()`
  fails with `-ESHUTDOWN`; `free()` is accepted and only updates the bookkeeping; `ptr()` still
  returns an address, which nobody dereferences.

Why this is correct:

1. *No registration outlives the memory.* A registration exists between a
   `register_region()` that returned 0 and the matching `deregister_region()`. The provider is
   told it may go (R11) only after every `deregister_region()` returned 0, in `revoke()` or in
   `~Arena()`. For the host arena the same follows from the `unmap` in the destructor.
2. *The arena itself cannot fault on removal.* By P1 it never touches the memory, so what it
   does in `revoke()` (bookkeeping, calls into hooks, one call into the provider) is the same
   whether the device is there or not.
3. *Nothing new starts after the flag.* `revoked_` is set under `mtx` before any
   deregistration, and `alloc()` reads it under `mtx`. A buffer handed out before the flag is
   in a region that is registered until step (2); one handed out after the flag does not
   exist. A transport that has a buffer and posts after its region is deregistered gets an
   error from the NIC, which is the failure it already handles.
4. *`subscribe()` and `revoke()` do not interleave:* both hold `hooks_mtx`, and `subscribe()`
   looks at `revoked_`. So a transport that joins late either is registered and then
   deregistered by the revoke, or is refused.
5. *No deadlock:* the lock order is the one of R5 (`hooks_mtx` then `mtx`), `revoke()` is not
   called from a hook (R6), and `release()` runs with neither held, so that provider code may
   call back into the daemon.
6. *A transport with transfers in flight:* the precondition of Extension 1 ("no transfer
   posted") is met by quiescing, in a planned stop. For a removal it cannot be, and the design
   does not pretend it can: `deregister_region(r, true)` tells the hook, which must leave the
   NIC with no mapping of the region before it returns. What the NIC does with the work posted
   against it (complete it with errors) is already how a transfer to a failed peer ends.

Who calls `revoke()`: the provider, for the cases it knows: before it detaches or resets the
drive; when the kernel invalidates a dma-buf it exported (the kernel's P2PDMA documentation
makes this the importer's duty: "Lifecycle is controlled by DMABUF revocation"). A planned
shutdown of the daemon calls it after the executors quiesce, before the provider detaches. A
daemon that exits without it is as safe as today's `fast_shutdown()`: the process end releases
every registration.

```mermaid
sequenceDiagram
    participant P as Provider (drive owner)
    participant A as CMB arena
    participant T as Transport hook
    participant N as NIC

    Note over P,N: a drive is about to be detached or reset
    P->>A: revoke("detaching nvme0")
    A->>A: revoked_ = true (alloc now fails)
    A->>T: deregister_region(R0, revoked=true)
    T->>N: deregister the memory region
    N-->>T: done, posted operations complete with errors
    T-->>A: 0
    A->>P: release(base, size)
    P->>P: spdk_nvme_ctrlr_unmap_cmb()
    A-->>P: return
    P->>P: detach the drive
```

#### 3.9.6 Registering device memory

The hook of Extension 1 gets a `region_t` that says `device_mmio` and, when the provider has
one, a dma-buf. It chooses the registration path, or refuses.

| Transport | Registration of a `device_mmio` region | Status |
|---|---|---|
| libfabric (`ofi-rma`) | `fi_mr_regattr()` with `FI_MR_DMABUF` when `dmabuf_fd >= 0` (libfabric 1.20, the version `ofi-rma` already requires "for dma-buf registration", see `CMakeLists.txt`); refuse without one | needs the `ofi-rma` API of Q5 to take a dma-buf (Q5, Q7) |
| cuObject | `registerBuffer(ptr, size)` takes an address only; whether it accepts a BAR mapping is not known | Q7 |
| RC (verbs), RGW | per-session `ibv_reg_mr()` of slices; not a hook | refuses a non-`host` arena (3.9.8) |

- A hook that cannot register the region returns `-EOPNOTSUPP` with a message that says why
  (`"<name>: cannot register device memory <arena name>: no dma-buf for it"`); R2 of Extension
  1 unwinds, and that transport is simply not attached to this arena. **There is no
  silent fall-back through host memory**: a bounce would defeat the purpose and would read
  the BAR with the CPU.
- `dmabuf_fd` is valid for the duration of `register_region()` only. A hook that needs it later
  duplicates it. The provider keeps ownership, so that it can close it when it revokes.
- The registration needs the PCIe path between NIC and drive to allow peer-to-peer. That is
  the kernel's and the hardware's policy (the root-port and allow-list rules of the P2PDMA
  documentation) and is not something the arena can check; see "What Can Go Wrong" and Q10.

#### 3.9.7 Providers, and the first one: the SPDK user-space NVMe driver

A provider is the code that owns the memory. Its contract:

1. The range handed to `attach()` is mapped and stays mapped until `release()` has been called
   or `revoke()` has returned.
2. It is **only** memory that devices may DMA to and from as data: never doorbells, registers,
   or queue memory of the drive. A remote peer that holds a key can write anywhere in a
   registered range, so a range that included a register would let a remote peer write to the
   drive's control registers.
3. It calls `revoke()` before the memory goes away, and does not unmap the memory itself
   once it has passed a `release()`.
4. If it was given a dma-buf, it passes it in `dmabuf_fd` and keeps it open until `release()`.

The first provider is a small adapter beside `NVMEDevice` (`src/blk/spdk/`, built with it),
which owns the SPDK controller handles. For a controller it:

```
rc = spdk_nvme_ctrlr_reserve_cmb(ctrlr)        // < 0: no CMB, or queues are in it
p  = spdk_nvme_ctrlr_map_cmb(ctrlr, &size)     // null: not available
return Arena::attach({ .name = "<traddr> cmb", .base = p, .size = size,
                       .kind = device_mmio, .geometry = {64 KiB, ...},
                       .release = [ctrlr] { spdk_nvme_ctrlr_unmap_cmb(ctrlr); } })
```

and the controller's reset and detach paths call `arena->revoke()` first. What the SPDK code of
this tree (`lib/nvme/nvme_pcie.c`) does, which the adapter relies on:

- `spdk_nvme_ctrlr_map_cmb()` returns a range **rounded inwards to 2 MiB** within the CMB,
  declines a CMB smaller than 4 MiB and one that supports neither read nor write data
  (`CMBSZ.RDS`/`WDS`), and refuses when the CMB is already used for submission queues
  (`use_cmb_sqs`). Conversely, once the CMB is mapped for data, SPDK's own queue placement
  refuses it ("BAR is mapped for data"). So a drive's CMB is either for queues or for the
  arena, as a whole.
- It registers the range with SPDK's own memory map (`spdk_mem_register()`), which serves
  SPDK's own DMA address translation. That is separate from our hooks and does not conflict.
- SPDK's own CMB allocator, `nvme_pcie_ctrlr_alloc_cmb()`, is a bump allocator with no free
  (`current_offset` only grows). It cannot serve per-transfer buffers; that is why this extension
  puts the arena's allocator over the range.

A CMB owned by the kernel `nvme` driver is **not** a provider here: the kernel exposes it as
P2P `struct page` memory, for which "the use of FOLL_LONGTERM is prevented", so user space
cannot pin it for a NIC; the usable form there is a dma-buf, and which driver would export one
for an NVMe CMB I have not verified (Q8, Q13).

#### 3.9.8 Changes to existing code

All existing sites get the host arena (the only arena a daemon creates), so behaviour is
identical. The change is that they ask the arena instead of reading a constant.

| Site | Today | After |
|---|---|---|
| `rgw_rdma_rc_session.cc:219` | `buf_size = Arena::MAX` | `arena->max_block()` |
| `rgw_rdma_rc_session.cc:237` | `static_assert(Arena::MAX <= MAX_TRANSFER_SIZE)` | a check of `arena->max_block()` in `Service::init()`, which also refuses a non-`host` arena |
| `rgw_rdma_rc_session.cc:744` | `arena->alloc(Arena::MIN)` | `arena->min_block()` |
| `rgw_rdma_rc_session.cc:833` | `Arena::round(req.size)` | `arena->round_up(req.size)` |
| `osd_ofi.cc:81` | `cfg.stage_size = Arena::MAX` | `arena->max_block()` |
| `osd_ofi.cc:524` | `total > Arena::MAX` | `total > arena->max_block()` |
| `PrimaryLogPG.cc:9775`, `ECBackend.cc:837` | pass `Arena::round` as a function | pass a lambda that calls the service's arena's `round_up()` |
| `PrimaryLogPG.cc:9777`, `osd_cuobj.cc:254`, `rgw_cuobj.cc:243`, `oob_direct_read.h` | comments naming `Arena::MIN`/`MAX` | reworded |
| `osd_cuobj.cc`, `rgw_cuobj.cc`, `osd_ofi.cc` | register `region_t` from a `Hook` (Extension 1) | the `Hook`s take `region_t`'s new fields into account and refuse `device_mmio` they cannot register |
| `osd_ofi.cc:618`, `osd_cuobj.cc:823` | `arena->dump(f)` into the open section | one section per arena, named by `arena->name()` |

#### 3.9.9 Resources, security, debugging

- **Memory:** the free lists and the table of shared buffers live in the heap: at most
  `usable / min_block` entries, so for a 256 MiB CMB with 64 KiB blocks at most 4096 set nodes
  (some hundreds of KiB), in practice far fewer, because blocks merge. `oob_memory` does not
  apply to borrowed memory and is unchanged for the host arena.
- **CPU:** unchanged for `alloc()`/`free()` (the orders are in a variable, not a constant: the
  benchmark of Section 4 checks it costs less than 2%). `attach()` seeds in
  `O(usable / max_block + orders)` steps.
- **Security.**
  - *What a remote peer can reach.* Registration gives remote peers that hold a key access to
    the registered range, exactly as for the host arena. For a CMB, the provider's contract
    (3.9.7, item 2) keeps that range to the data area of the CMB, and the review of each
    provider checks it. SPDK's `map_cmb` returns a range inside the CMB.
  - *Stale contents.* A freed buffer keeps its previous contents until reused, in the CMB as in
    host memory today; the same trust domain, no change.
  - *P2P policy* (ACS, allow-lists) is the kernel's and the platform's; this design neither
    changes nor bypasses it.
  - Keys and the dma-buf are not shown in the dump or the logs.
- **Debug.** The dump of an arena gains: `arena_name`, `arena_kind` (`host` or
  `device_mmio`), `arena_min_block`, `arena_max_block`, `arena_trimmed` (bytes cut off by
  `attach()`), `arena_revoked`, `arena_refused` (R9, R10 refusals). Log lines at level 1:
  `out-of-band memory (<name>): <size> bytes (<trimmed> trimmed), <kind>, blocks <min> to <max>`;
  `out-of-band memory (<name>): revoked (<why>)`. The `Hook` messages of Extension 1 name the
  arena through `region_t`'s kind and the hook's own text.
- **Config settings:** none. The geometry comes from the provider; the proposed defaults for a
  CMB are `min_block` 64 KiB and `max_block` the largest power of two that fits, at most 64 MiB
  (Q11). No new limit other than the geometry limits of 3.9.2 (4 KiB to 128 MiB blocks, at
  most 16 orders).
- **Upgrade and compatibility:** none: in-process, no wire, disk or option change. The
  prototype's `MIN`, `MAX`, `round()` and `create()` stay, so out-of-tree callers compile.

**Is there a simpler solution?** The simplest alternative is to hand the range to a transport
as a second staging region with its own small allocator. It repeats the buddy allocator for
each kind of memory, leaves the lifetime question (R11, R12) to every transport, and gives the
dump and the tests nothing. The design above adds, to the code that exists, a way to be
created, a way to end, and two refusals.

**Alternatives considered:**

| Alternative | Why not |
|---|---|
| **F. A subclass for each kind of memory** (`HostArena`, `ExternalArena`) | Everything but creation, ending and two refusals is shared, and every caller holds an `Arena*` already; a virtual layer would add a cost to `alloc()` and a place for the two to differ |
| **G. SPDK's own CMB allocator** (`nvme_pcie_ctrlr_alloc_cmb()`, a bump allocator) | It never frees; a transfer buffer must be freed |
| **H. The kernel's p2pmem allocator** (`pci_alloc_p2pmem()`) | A kernel API; user space gets the memory as P2P pages that cannot be pinned long term ("FOLL_LONGTERM is prevented"), so a NIC cannot register it that way |
| **I. The CMB as a second region of the host arena** | The allocator would give CMB blocks to any request, including one for a bufferlist; the kind must be a property of the whole arena for R9 and R10 to be checkable |
| **J. Registration of the CMB by the provider, not through hooks** | Puts back what Extension 1 removes: each provider would know each transport |

### 3.10 Detailed Design — Extension 3: registration-only arenas, and tokens for memory that another allocator owns

The aim: a process that already has an allocator (the NVMe-oF gateway, where SPDK allocates)
can have its memory registered with the NIC through the hooks of Extension 1, so that its
transports can name any part of that memory to a peer in an RDMA token. The arena does not
allocate that memory, and the arena does not make the tokens.

#### 3.10.1 The use case, and what it needs from the arena

What the tree shows (the points that need confirming are Q14 to Q21):

- The NVMe-oF gateway (`src/nvmeof/gateway`) runs SPDK's `nvmf_tgt` as a subprocess
  (`AGENTS.md`). Its `bdev_rbd` module (`src/spdk/module/bdev/rbd/bdev_rbd.c`; a second copy
  of SPDK is under `src/nvmeof/gateway/spdk`, Q14) calls `rbd_aio_read()` and
  `rbd_aio_write()` with `iov_base`, a pointer into a buffer that SPDK got from its own pools
  (`spdk_bdev_io_get_buf()`), one segment at a time.
- SPDK takes that memory from pinned huge pages. `spdk_mem_register()` says "the memory region
  must map to pinned huge pages (2MB or greater)", 2 MiB aligned, and tells every memory map of
  the process: one `REGISTER` notification for each `spdk_mem_register()` call, with that
  call's range. `spdk_mem_unregister()` must name whole registered regions (a part of one is
  `-ERANGE`) and says that "the caller must ensure all in-flight DMA operations to this memory
  region are completed or cancelled" (`env.h`, `lib/env_dpdk/memory.c`).
- A token (`common/rdma_token.h`) names a window of the caller's memory by address, size and
  key. The library never registers memory or makes keys (`librados-rdma-api-design.md`
  3.6.6). Tokens are made in two places today, both over memory registered with remote access:
  the gateway's relay buffers (`rgw_rdma_rc_session.cc`: `ibv_reg_mr()` on the DC target's
  protection domain, then `dc_target::token(ptr, size, rkey)`, or `Endpoint::register_window()`
  and `window_token()`), and the OSD's gather pool (`osd_dc_target.cc`: one registration of
  the whole pool with `IBV_ACCESS_REMOTE_WRITE`, each token a slice of it with the pool's
  key). Neither goes through the arena.

What the use case needs, and what the arena does about it:

| Needed | The arena today | Change |
|---|---|---|
| Buffers to allocate | A buddy allocator, which must **not** be used here: SPDK allocates | The allocator is optional: a registration-only arena (R14) |
| SPDK's memory registered with each Ceph transport | Hooks: replay, unwind, order (Extension 1), for one fixed set of regions | Regions come and go while the arena lives (R15, R17) |
| Registered so that a **peer** can write or read it | Hooks register for the transport's own use; the access is not stated | The arena states the access, the hook registers for it (R16) |
| To be told when SPDK gives memory back, and the keys gone before it does | `revoke()`, for the whole arena (Extension 2) | `remove_region()`, for one region (R15, R18) |
| A token for a part of a buffer, for each I/O | Nothing: it is the transport's own code | **None to the arena.** A small `TokenSource` interface that the transports implement (3.10.4) |
| A buffer not reused while a late write of a peer may land | Nothing | **None.** It is the buffer owner's duty (3.10.7) |

So the answer to "does the arena have to be extended?" is yes, in three small ways (an optional
allocator, regions that come and go, a stated access), and no in two (the arena does not make
tokens, and does not fence buffer reuse).

#### 3.10.2 Interface

Additions to `src/common/oob_arena.h` (sketch):

```cpp
class Arena {
public:
  /// who allocates buffers in the memory (amends external_t, 3.9.2)
  enum class allocator_t {
    buddy,  ///< this arena's allocator (3.9.3): the default, and all that create() makes
    none,   ///< registration only: someone else allocates; alloc() and the like are refused (R14)
  };

  /// what a peer may do to a region through the key a transport gets for it; 0 is the
  /// transport's own use only, as in Extensions 1 and 2
  static constexpr uint8_t ACCESS_REMOTE_WRITE = 1;
  static constexpr uint8_t ACCESS_REMOTE_READ = 2;

  struct external_t {
    ...                                   // as in 3.9.2
    allocator_t allocator = allocator_t::buddy;
    uint8_t access = 0;                   // new; one value for every region of the arena (R16)
    // With allocator none, base must be null and size 0: the regions come with add_region().
  };

  struct region_t { ...; uint8_t access = 0; };   // new

  /// Registration-only arenas only. base and len are page aligned, len > 0, and the range
  /// overlaps no region. Registers it with every hook, in subscription order (R3). A hook
  /// that refuses is evicted (R17); the call still returns 0.
  /// -EINVAL (range), -EEXIST (overlap), -ENOTSUP (not registration-only), -ESHUTDOWN (revoked).
  int add_region(void* base, uint64_t len, std::string* err);

  /// Names a region that add_region() added, exactly. Deregisters it with every hook, in
  /// reverse order, with revoked = true (R18). 0; -ENOENT; or -EBUSY when a deregistration
  /// failed: the NIC may still reach the memory, which the caller must then not reuse.
  int remove_region(void* base, uint64_t len, std::string* err);

  class Subscription {
  public:
    bool evicted() const;               // new: R17
  ...
};

/// Implemented by a transport that registered an arena's regions with remote access. It is not
/// part of Arena: the arena never sees tokens, keys or handles (alternative E, Q1).
class TokenSource {
public:
  virtual ~TokenSource() = default;
  /// The token that names [p, p+len) to a peer, in the form that the transport's peers parse
  /// (common/rdma_token.h). 0; -ERANGE when the range is not inside one region that this
  /// transport has registered; -ENOENT when it has no region (it was evicted, or the arena
  /// was revoked); -EINVAL when len is 0 or more than the token can carry (the cuObject
  /// descriptor has a 32 bit size). Thread safe, no NIC call, safe to call for every I/O.
  virtual int token(const void* p, uint64_t len, std::string* tok) const = 0;
};
```

With `allocator none`, `base()` returns null, `size()` the sum of the regions' lengths, and
`min_block()`, `max_block()`, `round_up()` and the allocator's statistics are 0. No transport
reads `base()` to register (success criterion of Extension 1), so nothing depends on it.

#### 3.10.3 Rules, and an argument that they are right

Amendments: R3 said that a later region is registered "in that order"; it is, by R15. R4's lock
also serialises `add_region()` and `remove_region()`. R7 (a buffer never spans two regions)
holds for arenas with the allocator; for `none` the corresponding rule is that a *token* never
spans two regions (R15 and `TokenSource`).

- **R14: registration only.** On an arena with `allocator none`, `alloc()`, `alloc_shared()`,
  `alloc_shared_ptr()`, `hold()` and `reserve()` are refused as R9 and R10 refuse them, and
  count in `arena_refused`. The arena reads and writes none of the memory (P1 of 3.9.4, for
  every kind).
- **R15: regions come and go.** `add_region()` and `remove_region()` exist only on a
  registration-only arena (the buddy allocator cannot take a region; that stays out of scope).
  Both take `hooks_mtx` (R4). `add_region()` registers with the hooks in subscription order.
  `remove_region()` must name a region exactly as it was added, which is what SPDK's
  `UNREGISTER` does, and deregisters in reverse order. A region is never merged with, or
  split from, another.
- **R16: access.** `access` is a property of the arena and does not change. A hook registers
  every region so that a peer can do at least that much, or refuses it. With `access` 0 the
  hook registers as it does today, so no existing hook changes behaviour. The arena does not
  check what the hook did.
- **R17: a late refusal evicts the hook, not the region.** When a hook refuses a region at
  `add_region()`, the hook's earlier regions of this arena are deregistered in reverse order
  (R2's unwinding, for this hook only), the `Subscription` becomes *evicted* (no calls but
  the destructor), `arena_hook_evicted` and `arena_register_failed` go up, and a warning names
  the hook. The other hooks keep the region, and `add_region()` returns 0. `subscribe()` is
  as before: it fails (R2) when a hook refuses a region that exists then. An evicted hook's
  `TokenSource` has no region, so it returns `-ENOENT`.
- **R18: a key ends with its deregistration.** When `deregister_region(r, true)` returns 0, no
  operation that carries a key of `r` can any longer read or write the memory, whether it was
  posted before or after. A hook that cannot promise that on its stack refuses
  `register_region()` of an arena with `allocator none` and an access bit (`*err` says that
  deregistration does not retire the key). For libfabric the RGW already probes it
  (`ofi_close_revokes_key()` in `rgw_rdma_rc_session.cc`); a provider for which it is false
  keeps the key alive for a quarantine (`key_quarantine()`), which memory that is about to be
  given back cannot wait out.

Why this is correct (the argument):

1. *A token names only registered memory.* A `TokenSource` finds `[p, p+len)` in its own map of
   the regions it registered, and answers `-ERANGE` unless one region holds all of it. It puts
   that region's key in the token. By R15 and R17 a region is in a transport's map exactly when
   that transport's `register_region()` returned 0 and its `deregister_region()` has not run.
   So a peer that stays inside the token's window addresses registered memory under a
   valid key. (A peer that goes outside the window is not stopped by the key: see Limitations
   and Q17.)
2. *Memory given back has no live key.* `remove_region()` returns 0 only after every hook's
   `deregister_region(r, true)` returned 0, and by R18 no key of `r` works after that. SPDK
   frees or reuses the memory only after `UNREGISTER` returned, so no operation of a peer, with
   any token made before, reaches it. This holds only where R18 holds, which is why the hook
   refuses where it does not (Q19). If one deregistration failed, `-EBUSY` says that the NIC
   may still hold the memory, `arena_deregister_failed` counts it, and the region is not
   reused by the arena (it has no allocator). What SPDK does with the memory then is not in
   the arena's hands (3.10.5).
3. *A transport that cannot cope does not take SPDK down.* SPDK fails `spdk_mem_register()`
   when a notify callback fails, so a Ceph transport that refused a region (R17) must not make
   `add_region()` fail: the transport is an accelerator, and the NVMe-oF data path works
   without it, so the callers that hold a `TokenSource` get `-ENOENT` and send the data in
   the message, as the librados design makes every `_rdma` call do.
4. *Tokens are made with no lock of the arena, and add or remove never waits for an I/O.*
   `token()` takes the transport's own read lock for a lookup, and no lock of the arena
   (R5 is unchanged: `alloc()` and the like do not exist here, and `token()` is not an arena
   call). A slow registration holds `hooks_mtx`, and so delays another `add_region()`,
   `remove_region()` or `subscribe()`; it does not delay `token()` of the regions already
   there. The transport's map changes under its write lock for the time of an insert or an
   erase, never across the NIC call. The ordering `hooks_mtx`, then the transport's lock,
   is the only one (a hook never calls the arena, R6).
5. *The end of the process, and of the arena, are covered by what exists.* `revoke()` (R12)
   deregisters every region, in reverse order, with `revoked`; `~Subscription()` (R3) does it
   for one hook; SPDK's own `spdk_mem_map_free()` sends `UNREGISTER` for everything, which
   is `remove_region()` for each. Whichever comes first leaves the transports with no region and
   the arena with none.
6. *What the argument does not give.* It does not say that a *buffer* is not reused while a
   late write of a peer may still land in it (3.10.7), and it does not narrow the window
   of a key: a token is a capability for the whole region (3.10.7).

#### 3.10.4 Tokens: the transport side

A transport for this use implements `Hook` and `TokenSource` in one object. It keeps its handles
in an ordered map keyed by region base, as 3.2.6 says. Two things change from what 3.2.6 and
alternative E assumed: the lookup is made for every I/O, and there can be many regions (SPDK
reports a range for each `spdk_mem_register()` call, Q16), which is the "grows beyond a few"
that Q1 said would make it worth revisiting. The decision stays "no": the arena does not hold
the handles. The transport's map is an immutable snapshot, published with an atomic pointer
swap (or a shared mutex if the platform has no atomic `shared_ptr`), so `token()` is a binary
search and a string format.

| Transport | `register_region()` with remote access | `token(p, len)` | `deregister_region(r, true)` |
|---|---|---|---|
| cuObject descriptor over a DC target (mlx5) | `ibv_reg_mr(pd, r.base, r.len, flags)`, with `LOCAL_WRITE` and the remote flags that `r.access` says, on **the protection domain of the DC target** that the token names (`rgw_rdma_dc_target.h`) | `dc_target::token(p, len, mr->rkey)`: formatting only (`common/rdma_dc_target.h`); `-EINVAL` above 4 GiB − 1 | `ibv_dereg_mr(mr)` |
| libfabric window (`ofi1` token) | `Endpoint::register_window(base, len, &w)` | `Endpoint::window_token(w, p - r.base, len)` (to be confirmed to be formatting only, with the `ofi-rma` maintainers, Q21) | `Endpoint::deregister_window(w.id)`; refuses at registration where `ofi_close_revokes_key()` would be false (R18) |

These are **new** hook classes, in `src/common`. They are not `OSDCuObj`, `RGWCuObjServer` or
`OSDOfi`: those register the arena for the transport's own transfers (`registerBuffer()`,
`stage_mem`), not for a peer to initiate (a cuObject server library call is not a DC target
window). The relay buffers of RGW keep their own code (Not in Scope); nothing there changes.
The NVMe-oF gateway's process has neither a DC target nor a libfabric endpoint today, so the
object that owns one (and that the provider of 3.10.5 gives to `subscribe()`) is part of the work
(Q18).
`dc_target::open()` creates its target with `IBV_ACCESS_REMOTE_WRITE` only, "peers only write
into the windows". A token that an OSD *reads* through (a pulled write, `FLAG_PULL`) needs a
target that allows remote read too: a new argument of `dc_target::open()`, and a decision
that the gateway wants it (Q17).

#### 3.10.5 The provider: an SPDK memory map

A function pair next to the code that links SPDK with librados (where, Q14, Q15). It is the
same shape as `nvmf_rdma_mem_notify()` in SPDK itself (3.1):

```cpp
static int mem_notify(void* ctx, spdk_mem_map*, spdk_mem_map_notify_action act,
                      void* va, size_t len)
{
  auto* arena = static_cast<Arena*>(ctx);
  std::string err;
  if (act == SPDK_MEM_MAP_NOTIFY_REGISTER) {
    return arena->add_region(va, len, &err);          // errors: a provider bug
  }
  int r = arena->remove_region(va, len, &err);
  if (r == -EBUSY) {
    log_error(err);   // the NIC may still hold the memory; nothing more can be done here
  }
  return 0;           // as nvmf_rdma_mem_notify() does for a failed ibv_dereg_mr
}
static const spdk_mem_map_ops ops = { .notify_cb = mem_notify, .are_contiguous = nullptr };
// map = spdk_mem_map_alloc(0, &ops, arena.get());  // replays every range registered so far
// spdk_mem_map_free(&map);                         // UNREGISTER for every range
```

Why the notification returns 0 after a failed removal: `spdk_mem_unregister()` returns at the
first non-zero return and does not notify the maps after this one, which would leave them
holding memory that SPDK's own table says is gone. SPDK's RDMA transport does the same for a
failed `ibv_dereg_mr()`. The cost is a process that may later write into memory that SPDK
reused, which is why the failure is logged at level 0 and counted; the gateway has to be
restarted (Section 2).

`spdk_mem_map_alloc()` replays the ranges already registered, so the arena can be built at any
time after SPDK's memory exists, and a map that is not freed leaves the arena registered until
the process ends. The notification runs on the thread that called `spdk_mem_register()`, under
SPDK's global map mutex, so a registration that takes long delays SPDK's own registrations
(Q20).

#### 3.10.6 Changes to existing code

| File | Change |
|---|---|
| `src/common/oob_arena.{h,cc}` | `allocator_t`, `access`, `add_region()`, `remove_region()`, `Subscription::evicted()`, `TokenSource`; the dump fields below |
| `src/common/rdma_window_hook.{h,cc}` (new) | The two hook classes of 3.10.4, with their `TokenSource` |
| `src/common/rdma_dc_target.h` | `dc_target::open()` takes the access the target allows, defaulting to today's remote write only |
| `src/test/common/test_oob_arena.cc` | Section 4 |
| the code that links SPDK to librados (Q14, Q15) | The provider of 3.10.5 |

Nothing in `src/osd` or `src/rgw` changes. The host arena and the CMB arena are unaffected: the
new members are not reached unless `allocator none` is asked for.

#### 3.10.7 Resources, security, debugging

- **Security. A token from a registration-only arena is a capability for the whole region.**
  The key covers every byte registered by one `add_region()`, which for SPDK may be all of
  the buffers of all I/Os, of every host that is connected to the gateway. The window in
  the token (address and size) is kept by the OSD's software, not by the NIC. A token in the
  clear is as sensitive as `librados-rdma-api-design.md` 3.6.6 says (log a prefix only); here it
  is worse by the size of the region. The cluster messenger's secure mode protects it on the
  way to the OSD; whether that is required is Q17. Options for a narrower exposure, none
  designed here: one arena per pool of buffers (a read-sink pool with `ACCESS_REMOTE_WRITE`
  only, a write-source pool with `ACCESS_REMOTE_READ` only), or a registration per I/O as RGW
  does (alternative L).
- **Reuse of a buffer.** A late write of an OSD (a retransmission, a resent op, a cut-off
  transport) may land after the I/O that asked for it has completed. RGW keeps a window out of
  use for the pool's delivery lease and drain, plus the cut-off tolerance, unless every read of
  the request came back `LANDED` or `DECLINED` and none was resent (`rgw_rdma_fence.h`,
  `fence_needed()`); `delivery_t` says the same ("the window must stay valid, and unchanged, until
  the op's reply arrives, or, for an abandoned request, until the lease and the drain
  passed"). With one key for a region there is no per-buffer re-keying to end the question, so
  **the owner of a buffer, here SPDK's pool user, has to apply the same rule before the buffer is
  used for another I/O**, or a late write lands in another host's data. The arena cannot know
  when SPDK reuses a buffer, so the rule is not enforced here. It is a precondition of the
  gateway's use of tokens, and of the follow-on design (Not in Scope).
- **Resources:** one `region_t` per region, plus each transport's handle. Registration
  pins pages that SPDK has pinned already; whether that counts twice against the locked-memory
  limit is Q3, and with SPDK's own RDMA transport registering the same memory a second time,
  Q20.
- **Debug and dump** (additions to 3.5): `arena_allocator` (`buddy` or `none`), `arena_access`,
  `arena_regions_added`, `arena_regions_removed`, `arena_hook_evicted`, and for each hook
  `evicted`. A hook's own dump has `tokens_made` and `tokens_refused` (with `-ERANGE` and
  `-ENOENT` counted apart) since the arena does not see them. Log at level 1 for each
  `add_region()` and `remove_region()` (address, length, milliseconds), at level 0 for an
  eviction and for `-EBUSY`. The log line never contains a token.
- **Upgrade and compatibility:** none: in-process, no wire, disk or option change.

**Is there a simpler solution?** Yes, and the choice is close. The simplest is **no arena at
all** (alternative P): the gateway's code registers each range that SPDK notifies, with one
transport, and makes tokens with that transport's own calls, as RGW does for its relay buffers.
It is a smaller change if the gateway only ever has one transport, and it has no new arena
code to review. The arena earns its place by what it already specifies and tests, which a
second registration path would repeat: replay to a transport that joins late (R1), isolation of
a transport that fails (R17), the order and the lock (R3, R4), the dump, and a fake-hook unit
test that needs no NIC and no hugepages. It also keeps the transports' interface the same for
every use of RDMA memory.

**Alternatives considered:**

| Alternative | Why not |
|---|---|
| **K. Split the registration part of `Arena` into a class of its own** (hooks, subscriptions, regions) and let `Arena` own one beside its allocator | Cleaner, and transports depend only on `subscribe()`, so it can be done later without changing them: `Arena` can become a user of the new class in a later change. It moves Extension 1's code before that code exists, and gives every caller a second type. Revisit if a third registration-only user arrives |
| **L. A registration, and a key, for every I/O** (as the RGW relay buffers) | The cost of `ibv_reg_mr()` and of pinning for each I/O; the point of the gateway's data path is a short one. It is the right choice for a low rate, or where one key per buffer is a requirement (Not in Scope) |
| **M. The arena makes tokens** (`Arena::token(hook, p, len)`) | The arena would need each transport's handle (Q1) and its token format; the transports have both, and the arena never has to know a NIC |
| **N. SPDK's own map as the lookup** (`spdk_mem_map_translate()` returning the transport's handle, in O(1)) | Ties the transport to SPDK and cannot be unit tested without it; the transport's own map is the same cost class for a few hundred regions. Revisit if the measurement of Q16 or Q20 says the lookup matters |
| **O. Make SPDK allocate from a buddy arena** | SPDK allocates from its own heap and registers it; redirecting that is a change to SPDK, and the arena maps ordinary pages, not the huge pages that SPDK needs |
| **P. No arena** (the simplest solution above) | A second registration path with its own replay, unwinding, order and tests, for the same transports; kept as the fallback if review finds the extension too large |

### 3.11 Conflicts with the RDMA component design

This section is a review note, not a design. `rdma-component-design.md` sections 13 and 14 and `memory-pool.md` replace the buddy `Arena` of `src/common/oob_arena.{h,cc}` with a regional pool allocator. They were written on the assumption that **the changes in this document are not implemented**: no hooks, no registration regions, no `access`, no registration-only arenas. Registration is done by the transport backends (the pool-wide local registration) and by a `RegionProvider` (the remote registration of each region). This section lists where that assumption and the proposal built on it disagree with what this document says, what would have to change here if the two documents were both adopted, and what is still unknown. Nothing in Extensions 1 to 3 has been changed because of it.

#### 3.11.1 What the component design asks of the arena

| Item | What the component design proposes | Where (`memory-pool.md`, unless stated) |
|---|---|---|
| Gather windows removed | The 16 windows of 8 MiB are replaced by buffers allocated from the Arena with the `remote_rdma` flag; `reserve()` and `unreserve()` are removed | 7.1, 10; component design 14 |
| One flag, not per-buffer access | `alloc(len, remote_rdma)`; a local buffer needs no registration of its own | 7.1, 7.3 |
| Remote registration of each region | Each region is registered once for peers through a `RegionProvider` (remote write and remote read). A background thread replaces its key once every peer RDMA into it is over and the region is marked. There is no per-buffer registration, no revoke call, no cache of registered buffers and no buffer quarantine | 1.3, 7.4, 7.6, 7.8 |
| Local registration | One registration of the whole pool for each backend, made by the backend (once for each initiator under `FI_MR_ENDPOINT`), and never re-keyed | 1.3, 7.6; component design 3.7.4 |
| Reference-counted allocations | Every allocation is reference counted; `alloc_shared()` is removed, `alloc_shared_ptr()` and `hold()` stay | 7.5, 10 |
| Admission control | `remote_bytes_max` (`rdma_lent_bytes_max`), a cap on bytes lent for remote access | 2, 7.3 |
| Unified write job | The client-read and EC-gather writes share one job and sink; no arena change | component design 13 |

These are changes to the `Arena` itself: `memory-pool.md` replaces the buddy allocator and keeps the class name and most of the method names.

#### 3.11.2 Where this document disagrees

| # | This document | Component design | Kind |
|---|---|---|---|
| 1 | Section 1, Problem Statement table, row "Gather windows (OSD)": a `reserve()` run registered by the lending transport | There are no windows and no run. Remote-writable memory is ordinary arena buffers, registered once for each region, for peers | Out of date if adopted |
| 2 | Not in Scope, "Per-buffer registration": it "stays as it is", and a key per buffer is a security property of the RGW transport only | The OSD does not register per buffer. It registers each region of the Arena for peers (EC gather now, inter-OSD pull staging later), and one key covers every buffer of the region. This is accepted because only trusted OSD processes read and write remotely (`memory-pool.md` 1.3) | Scope statement stays true for the RGW transport; the OSD's case is to be added |
| 3 | Not in Scope, "Gather-window runs": `reserve()` and `unreserve()` are unchanged. 3.2.6 repeats it ("The unchanged parts") | `reserve()` and `unreserve()` are removed from the Arena (`memory-pool.md` 7.1, 10), and the tests that use them (`src/test/common/test_rdma_token.cc`) change with it | Out of date if adopted |
| 4 | 3.2.7: the hook registers the whole region, including the `reserve()` run, and the lending transport registers the run again with its own keys (overlap, Q3) | No run, and no per-buffer registration: the component design (via `memory-pool.md`) registers each **region** once for peers (a remote registration, re-keyed as a whole) on top of the hook's whole-arena registration, which under `FI_MR_ENDPOINT` is made once for each initiator. The overlap remains, between the whole-arena registration (repeated for each initiator) and a few region registrations, not 16 fixed ones | Changes the size of Q3 (see OI-25 of the component design) |
| 5 | Q2: should `reserve()` tell the hooks? | Moot: `reserve()` is not used, and the component design registers each region, not each buffer, so no hook has to register per buffer | Question closed |
| 6 | R16: `access` is a property of the arena and does not change; a hook registers every region for at least that access | Whether a buffer is for peers is chosen at allocation (`remote_rdma`) and differs between buffers of one arena. The remote registration of a region (remote write and remote read, through the `RegionProvider`) covers every buffer in the region, and the pool-wide local registration is made by the backend from `base()` and `size()` (`memory-pool.md` 1.3, 7.6) | Real conflict (model) |
| 7 | R18 and Q19: deregistering a region ends its key at once (for allocator-none arenas) | The same property is needed for the **re-key of a region**, on the transport the OSD uses: on return from `rekey_region()` the old key fails (`OfiRekey.OldTokenStopsWorking`, `src/ofi-rma/test/test_ofi_rma.cc`), and the re-key can be in place, a re-registration, refused (`-EOPNOTSUPP`) or deferred (`-EINPROGRESS`) | Same question, wider |
| 8 | 3.10.7 "Reuse of a buffer": with one key for a region there is no per-buffer re-keying, so the **owner of the buffer applies the lease-and-fence rule** (`rgw_rdma_fence.h`), and the arena does not enforce it | For a remote-writable buffer the fence alone is not enough. A late duplicate of a completed write can land after a clean completion on a libfabric UET provider, because it retransmits without connection state (`src/ofi-rma/include/ofi_rma/ofi_rma.h:427-436`), and the fence does not bound that. The component design therefore re-keys the buffer's **region** (lazily, once every buffer of it is declared over; for read tokens as well as write tokens) before the memory is reused, **only where RUDI can be used** (and after a failed or cut-off RDMA on any provider): cuObject has no late duplicates, and neither has libfabric over tcp, shm or verbs (memory is registered without `IDEMPOTENT_SAFE` there), so for them the component design uses the fence alone, as this document does. UET and slingshot, and any provider not on its list, take the re-key | Conflict only where a transport has late duplicates (UET) |
| 9 | Q17 and 3.10.7: a token with a key for a whole region is acceptable if reviewed; the leaning is "read path first, remote write only" (`ACCESS_REMOTE_WRITE`) | That is the direction that 8 is about: the gateway's read-sink pool is remote-writable, with a key for the whole region and no re-key. The gateway's transport is cuObject or libfabric verbs, neither of which has the late-duplicate risk, so the region-wide key without a re-key is consistent with the component design. A region-wide registration with `IDEMPOTENT_SAFE` on UET or slingshot would not be | Settled for cuObject and verbs; Q17's leaning stands unless a UET or slingshot gateway is wanted |
| 10 | Not in Scope (Extension 3): a registration for every I/O is out. Alternative L: "the cost of `ibv_reg_mr()` and of pinning for each I/O" is why it is rejected for the gateway | The OSD registers no buffer for an I/O. It registers each region once, and a background thread re-keys it once the peers' RDMA into it is over (`memory-pool.md` 1.3, 7.8). The cost of registering and of re-keying a region is **not measured** (`rdma-component-design.md` 3.7.6, item 5; OI-25), so neither document has data for the size of the cost | Same position; the cost is open |
| 11 | R10: `reserve()` is refused on a `device_mmio` arena | If `reserve()` goes, R10 has nothing to refuse. Whether a remote-writable buffer may come from a device-memory arena (Extension 2) is not addressed in the component design | Moot, plus an open question (Q29) |
| 12 | R7: `reserve()` must take a run that lies in one region. R5 lists `reserve()` and `unreserve()` among the calls that take only `mtx` | `reserve()` and `unreserve()` are removed from the Arena (`memory-pool.md` 7.1, 10), so R5 and R7 lose those calls | Wording |
| 13 | 3.2.6 (OSD, libfabric): the library keeps `(base, len)` of every region it has been given and registers them again for an initiator that it reopens after a cut-off | A reopen is now one initiator's (`rdma-component-design.md` 3.4.4.9, 3.4.4.11). Only that initiator's descriptors of the arena are invalid. The keys in tokens belong to the target and are not touched, so the lent buffers are not affected | Resolved by the initiator/target split (Q24) |
| 14 | Section 5, related future epics: "hook-driven registration of gather windows (Q2)" | Replaced by the registration of each region through the `RegionProvider` (`memory-pool.md` 7.6); there is no registration of a window or of a buffer | Out of date if adopted |

Row 6 is the one that needs a decision; rows 8 and 9 conflict only for a UET transport. The rest are wording or follow from them.

Rows 4, 8 and 13 were updated for the per-initiator registrations of the component design, and the other rows for region-level registration (`memory-pool.md`).

#### 3.11.3 What each document would have to do

If the two are to be adopted together:

1. **This document, wording only:** rows 1, 2, 3, 4, 5, 10, 12 and 14 above. The Not in Scope bullets say that the OSD registers each region of the Arena for peers through the `RegionProvider` (a key for a whole region, not for a buffer), and that `reserve()` is retained only if something else calls it.
2. **This document, Extension 3:** record that a registration-only arena with `ACCESS_REMOTE_WRITE` and no re-key depends on the fence alone, which is enough on cuObject and libfabric over tcp, shm and verbs but not where RUDI is used, UET and slingshot (row 8). Q17's "remote write only, first" leaning stands for those transports (row 9).
3. **The component design:** whether the hook-registered whole-arena region and the remote registrations of the Arena's regions can coexist on every transport the OSD uses, and what the whole-arena registration costs for each initiator (Q22; OI-25 of the component design; `memory-pool.md` section 11, item 1). Row 13 is resolved by the initiator/target split.
4. **`Arena`:** `memory-pool.md` replaces the buddy Arena, and Extensions 1 to 3 are written against the buddy Arena. If both are adopted, the hooks, regions and `access` of this document have to be put on the new Arena, and a region of this document (the unit of a hook's registration) has to be related to a region of `memory-pool.md` (the unit of a re-key). Neither document settles this.

#### 3.11.4 Open questions raised by the component design

These are in the table of 3.8 as Q22 to Q30.

| Question | Why it matters here |
|---|---|
| Q22 | The whole-arena registration against the region registrations (row 4; OI-25 of the component design) |
| Q23, Q25, Q26, Q30 | Closed as moot: they were about a per-buffer registration and a cache of registered buffers, which section 14 of the component design dropped |
| Q24 | The initiator reopen (row 13); answered |
| Q27 | The security question for Extension 3 (rows 8 and 9) |
| Q28 to Q29 | `reserve()` and device-memory arenas (row 11) |

### 3.12 Extensions 4 to n

_To be added: the remaining extensions to the prototype design. For each: the problem it
solves (Section 1), what it changes in the interface (a 3.2-style subsection), and any change
to the rules R1 to R18, which later extensions must keep or amend explicitly._

---

## 4. Test/Validation Strategy

Ceph's tests depend mostly on unit tests and CI, so the aim is to cover as much as possible
without an RDMA NIC.

- **Unit tests.** New `src/test/common/test_oob_arena.cc` (`unittest_oob_arena`), with
  a `FakeHook` that records its calls, can refuse the *n*th, and can fail a deregister:
  - R1: a hook that subscribes to an arena gets one `register_region()` per region, in
    order; with two hooks, each gets the same sequence.
  - R2: a refusal at call *k* leaves no registration (`deregister_region()` called for
    those done, in reverse); the error names the hook; other hooks are unaffected.
  - R3: destruction of subscriptions deregisters in reverse order.
  - Late join: buffers allocated before `subscribe()` stay valid; a hook that joins
    during a stream of `alloc()`/`free()` from other threads sees the region once.
  - R5: a hook whose `register_region()` blocks on a condition variable does not
    block `alloc()`/`free()` on other threads (the test releases it afterwards).
  - R6: a hook that calls `subscribe()` (death test in a debug build).
  - 3.2.5: a failed deregistration keeps the mapping (checked with a probe on the
    arena's `base()` after `~Arena()`: a test-only hook to observe `munmap`, or by
    `/proc/self/maps` on Linux), and `arena_deregister_failed` is 1.
  - Subscription outlives the owner's `shared_ptr` reset: the arena is still valid.
  - Existing allocator behaviour: `alloc()` rounding, split and join, `alloc_shared()`
    with `hold()`, `reserve()` limits (not tested today; added because the file is
    touched).
  - Run under ThreadSanitizer and AddressSanitizer in the existing sanitizer jobs.
- **Existing tests updated.** `test_osd_ofi.cc` and `test_rgw_cuobj*.cc`, which pass the
  arena to the transport, are changed to match the new constructor and to check that the
  transport subscribes (a fake `cuObjServer`/endpoint, as they use now).
- **CI / Automation.** The S3-over-RDMA QA workunits and suites of `rdma.md` section 10
  re-run unchanged, for cuObject and for libfabric (verbs and `tcp` for tests), in the
  nightly pipeline. A standalone test adds the failure mode of a refused registration with
  a low `ulimit -l`, which `qa/standalone/osd/` can run on one host.
- **Configurations.** One OSD with each of cuObject only, libfabric only, and both; an RGW
  with cuObject; `oob_memory` at the default and at the smallest (64 MiB); `ulimit -l` too
  low.
- **Functional test coverage.** Story 1 and 5: unit tests (late join, order, a second
  region by the test entry point). Story 2: unit test (refusal) and the standalone test
  (low `ulimit -l`). Story 3: the unit test itself. Story 4: a test that parses the dump
  fields after subscribe/refuse/leave.
- **I/O path stress and data integrity.** The existing OOB read/write suites (data
  integrity is checked end to end by comparing payload CRCs) run while the OSD
  is stopped and restarted in a loop, to cover registration and deregistration
  under load. Error injection: a hook that refuses at start (unit); a deregistration
  that fails at stop (unit, with the arena kept mapped).
- **Upgrade testing.** None: no persistent or wire change. A rolling restart of a
  mixed-version cluster is covered by the normal upgrade suites; this feature has no
  cross-daemon behaviour.
- **Error recovery / RAS.** For each row of "What Can Go Wrong": refusal (unit and
  standalone), slow registration (unit, with a delayed fake), deregistration failure (unit),
  all transports failed (existing OSD test of "no out-of-band transport started"),
  programming errors (death tests in debug builds).
- **Performance.** Microbenchmark of `alloc()`+`free()` with *N* = 1, 8, 32 threads, with
  zero and with two hooks attached: within 2% of the prototype (Success Criteria). The
  S3-over-RDMA throughput suite runs once before and after, with no regression beyond
  noise. Startup time of an OSD with 2 GiB `oob_memory` is recorded (the registration
  cost) to have a baseline for the dump's `register_ms`.
- **Interoperability.** cuObject library and libfabric provider versions that the
  prototype supports (verbs, and `tcp` for tests); `ofi-rma` at its new minimum
  version.
- **UI testing.** None: no GUI change.
- **Test hardware.** RDMA NICs with cuObject (mlx5) and with libfabric verbs, as the
  prototype's QA already uses; nothing new in kind. The unit tests need none.

**Extension 2 additions to this section** (arenas over pre-allocated memory, 3.9):

- **Unit tests** (`unittest_oob_arena`, same file; the "borrowed" memory is an anonymous
  `mmap` that the test hands over as if it were a BAR, with a `release` callback that
  counts its calls and records its arguments, so no NVMe drive is needed):
  - Geometry: sizes that are not a multiple of `max_block` (for example 10 MiB with
    64 KiB to 8 MiB blocks: an 8 MiB and a 2 MiB block are seeded); a `base` that is not
    aligned to `min_block` (trimmed at the front, `arena_trimmed` reports it); a size
    smaller than `max_block` (clamped); a size smaller than `min_block` (refused).
  - Allocator invariants A1 to A3 (3.9.3): allocate every `min_block` until the arena is
    full, free in random order, and check that the free lists are the seeded ones again
    (merge is complete), and that no two buffers overlap (a randomised test with a
    shadow bitmap).
  - Behaviour preserved: an arena from `create()` has the free lists it had before (checked
    against the existing tests in `test_rdma_token.cc`, which run unchanged).
  - R9, R10: `alloc_shared()`, `alloc_shared_ptr()`, `hold()` and `reserve()` on a
    `device_mmio` arena return empty/false/null, `arena_refused` counts them, and
    `alloc()`/`free()` still work; on a `host` borrowed arena they work.
  - R11: `release` is called exactly once, after the last `Subscription` and the last
    `shared_ptr` are gone, with the original `base` and `size`; not called when a
    deregistration failed (the leak case); not called twice after `revoke()`.
  - R12, R13: `revoke()` with two fake hooks: each gets `deregister_region(r, true)` in
    reverse subscription order; `alloc()` afterwards returns empty; `free()` of buffers
    handed out before still works; a second `revoke()` does nothing; `subscribe()` after
    `revoke()` fails; a `Subscription` destroyed after `revoke()` calls nothing.
  - `region_t` carries `kind` and `dmabuf_fd`; the fake hook refuses a `device_mmio`
    region and the unwinding of Extension 1 (R2) runs.
  - Under ThreadSanitizer: `revoke()` concurrent with `alloc()`/`free()`/`hold()` threads.
- **Existing tests updated.** The callers of 3.9.8 (`rgw_rdma_rc_session`, `osd_ofi`,
  `PrimaryLogPG`, `ECBackend`) use the arena's instance geometry; the existing tests of
  those files, which use the default geometry, pass unchanged and show it.
- **Hardware tests** (the success criteria of Extension 2), on a host with an NVMe drive
  that has a CMB with read/write data support of at least 4 MiB, a NIC, and a PCIe
  topology that allows peer-to-peer (same root port or switch, or an allow-listed bridge):
  1. a small test program (not a daemon) binds the drive to the user-space driver, builds
     the CMB arena (3.9.7), subscribes one transport, and a remote peer RDMA-writes a known
     pattern into a buffer of it; the program reads it back through the BAR mapping with
     MMIO-safe reads and compares;
  2. the same with an RDMA read of the buffer by the peer;
  3. `revoke()` while the peer keeps posting: the peer's operations fail, the program does
     not crash, no registration is left (checked from the NIC library's own counters or
     `rdma resource show mr`), and the drive can be detached afterwards.
  This also answers Q7 to Q9 and Q10 for each NIC and drive model tried.
- **Configurations.** Each of: no CMB (the provider declines, daemon unaffected), a CMB
  smaller than 4 MiB (declined by SPDK), a CMB with queues in it (SPDK refuses), a CMB
  arena with one transport and with two, with a host arena alongside.
- **Error recovery / RAS.** Rows of the Extension 2 additions to "What Can Go Wrong":
  declined CMB (hardware, the three configurations above), registration refused (unit, fake
  hook), P2P blocked by topology (hardware: a NIC and drive in different root ports on a
  host that is not allow-listed; the failure shows up as transfer errors), revoke (unit and
  hardware), refused operations (unit).
- **Performance.** The microbenchmark of `alloc()`+`free()` runs on a host arena with the
  runtime geometry and must stay within 2% of the prototype (the orders are no longer
  compile-time constants); on a CMB arena, the same benchmark is recorded as a baseline,
  since `alloc()` touches no CMB memory. The transfer throughput of a CMB arena against a
  host arena is the measurement that justifies the whole extension; it is made once the
  daemon wiring exists (Q12) and is not a criterion of this extension.
- **Interoperability.** NIC models and rdma-core/libfabric/cuObject versions for which Q7
  is answered "yes"; SPDK at the in-tree version; NVMe drives with a CMB (models to be
  chosen with the lab team).
- **Test hardware.** Non-standard: NVMe drives with a CMB that supports read/write data (not
  common in the lab inventory), NICs on the same PCIe switch or root port. Quantity: one
  host with two drives and one NIC is enough for the first milestone. Long lead time: raise
  it as a risk now (Risks, Extension 2).

**Extension 3 additions to this section** (registration-only arenas and tokens, 3.10):

- **Unit tests** (`unittest_oob_arena`; a `FakeHook` that is also a `TokenSource`, with a map of
  the regions it was given; a fake of SPDK's notification that calls the provider function of
  3.10.5; ranges are pieces of one anonymous `mmap`, so no huge pages, NIC or root are needed):
  - R14: `allocator none` arena: `alloc()`, `alloc_shared()`, `alloc_shared_ptr()`, `hold()` and
    `reserve()` are refused and counted; `attach()` with a non-null `base` or a size is refused;
    the arena does not read or write the range (a pattern is checked at the end).
  - R15: `add_region()` with two hooks registers in subscription order; a late `subscribe()`
    gets every region (R1); `remove_region()` deregisters in reverse order with `revoked`;
    overlap (`-EEXIST`), a range that is not page aligned, zero length (`-EINVAL`), a partial
    removal and an unknown one (`-ENOENT`); `add_region()` on a buddy arena (`-ENOTSUP`).
  - R16: the hook sees `access` in `region_t`; a hook that cannot grant it refuses and R2 runs
    for `subscribe()`; with `access` 0 nothing changes for an existing hook.
  - R17: a hook that refuses the *n*th region is evicted: its earlier regions are deregistered
    in reverse order, `add_region()` returns 0, the other hook keeps everything,
    `arena_hook_evicted` is 1, its `TokenSource` returns `-ENOENT`, and a later `add_region()`
    does not call it.
  - R18: a hook that reports that deregistration does not retire the key refuses
    `register_region()` for an arena with `allocator none` and an access bit.
  - `TokenSource`: a range inside a region (0), across two regions (`-ERANGE`), outside
    (`-ERANGE`), length 0 and above the token's size limit (`-EINVAL`), after `remove_region()`
    (`-ENOENT`); the token carries the key of the right region.
  - The provider function: `REGISTER` calls `add_region()`; `UNREGISTER` calls `remove_region()`
    and returns 0 even when it returned `-EBUSY`; the replay on map creation gives each
    existing range.
  - `revoke()` on a registration-only arena deregisters every region (R12); the end of the
    process leaves no region (`~Subscription()`, R3).
  - Under ThreadSanitizer: `add_region()` and `remove_region()` concurrent with threads that call
    `token()`; the lookup never sees a half-registered region.
- **Existing tests updated.** None: the host arena and the CMB arena do not change, and their
  tests pass as they are.
- **Hardware tests** (the success criteria of Extension 3), on a host with an RDMA NIC (an mlx5
  for the DC target) and a test peer that writes and reads with a token, in a small program that
  initialises SPDK's environment (huge pages, root), allocates with `spdk_dma_malloc()`, and
  builds the arena with the provider of 3.10.5:
  1. the peer writes a known pattern with a token for the middle of a buffer; the program checks
     the buffer, and that the bytes around the window are unchanged;
  2. the same with a read by the peer (`ACCESS_REMOTE_READ`);
  3. SPDK frees the memory, which unregisters it: the peer then writes with the old token and
     the write fails; the program checks nothing landed, and that no registration is left;
  4. the memory is freed while the peer keeps posting writes in a loop (R18): the peer's
     operations fail, no write lands after `remove_region()` returned, and the process does not
     crash;
  5. a transport that cannot register (a low `ulimit -l`) is evicted when a later range appears,
     and the other transport goes on.
  This also answers Q16, Q19, Q20 and Q21 for each NIC and provider tried.
- **Configurations.** The DC target hook alone, the libfabric window hook alone and both; one
  large range and many small ones; a range that grows by SPDK registering the next one.
- **Functional test coverage.** Story 10: R14 and R15 tests. Story 11: R16 and `TokenSource`
  tests. Story 12: R15, R18 and the provider tests, and hardware 3 and 4. Story 13: R17 test.
- **Error recovery / RAS.** Rows of the Extension 3 additions to "What Can Go Wrong": a transport
  that cannot register later memory (unit, hardware 5), a token that straddles regions (unit),
  a removal that fails (unit, with a hook that fails a deregistration), a bad range (unit). The
  late write into a reused buffer is not detectable by the arena and has no test here; the test
  belongs to the design of the call that carries tokens (Risks).
- **Performance.** The `token()` microbenchmark of the success criteria (1, 8 and 32 threads,
  1000 regions); the time of `add_region()` and `remove_region()` as the dump reports it,
  recorded on hardware as the baseline for Q20.
- **Interoperability.** NICs and providers for which Q19 is answered "yes"; the SPDK in the
  tree (Q14) at its in-tree version; `ofi-rma` at the version that has window calls with an
  offset (Q21).
- **Test hardware.** Nothing beyond the Extension 2 needs for the unit tests; the hardware tests
  need one host with huge pages, an mlx5 NIC and a peer host (or a second NIC port in loopback,
  to be confirmed).

---

## 5. Maintenance (on Epic closure)

To be completed when MVP is reached:

- Update `doc/radosgw/s3-rdma.rst` (log lines of a refused registration, sizing of
  `LimitMEMLOCK`, Q3's answer); release notes: none needed beyond that.
- Link the DST material (to be written, small).
- Link the debug guide: the dump fields of 3.5 and the log lines of User Experience.
- Related future epics: growth of the arena that has the buddy allocator (Extensions 4 to n of
  this document, when they are listed); hook-driven registration of gather windows (Q2; superseded if `rdma-component-design.md` 14 is adopted, see 3.11);
  the call from `bdev_rbd` that carries a token, the `librbd` image-level `_rdma` API and the
  gateway object that owns the NIC (Q15, Q18), with the buffer-reuse rule and its tests;
  narrower keys than a region (Q17);
  a health check for "out-of-band transfers disabled" (Section 2); wiring a CMB arena into
  the OSD and choosing, per transfer, between the host arena and a CMB arena (Q12); NVMe
  drive access to the CMB arena (the drive reading and writing arena buffers), which
  belongs to the NVMe device code; a CMB owned by the kernel `nvme` driver (Q13).
