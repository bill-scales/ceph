# RDMA Subsystem Redesign: Unified `RDMAExecutor` Architecture

## 1. Executive Summary & Objectives

This design document specifies the refactoring and unification of the prototype Out-of-Band (OOB) RDMA architecture in Ceph. 

### Key Goals
1. **Merge the cuObject Executors, Keep the Backends Apart**: Merge the OSD's `OSDCuObj` and RGW's `RGWCuObjServer` into one `CuObjBackend`, behind a single `RDMAExecutor` façade. The cuObject and libfabric backends stay separate classes behind a common `RDMABackend` interface (`OSDOfi` becomes `OfiBackend`). Nothing is merged across the two transports.
2. **One Asynchronous Executor, Two Ways to Call It**: The executor has an asynchronous core and a synchronous wrapper. `rdma_push_async()` and `rdma_pull_async()` queue a request on the calling thread and return. `rdma_poll()`, called by the same thread, posts the RDMA, reaps completions and runs the request's callback. `rdma_push()` and `rdma_pull()` queue one request and poll until it has ended; RGW and an inline OSD job use them. A `Transfers` worker keeps several transfers in flight, and a Crimson reactor polls from a seastar poller and gets each completion as a future (2.3). There is one push and one pull for every caller. It has to serve both callers (3.5):
   - **Plans**: the OSD's multi-triple plans and RGW's single linear range are both a `placement_plan`.
   - **Deadlines**: an initialisation option. OSD executors enforce a budget. RGW executors have none.
   - **Outcome**: the OSD needs started and landed. RGW needs only completed or failed. Every backend promises delivery-complete writes, so a successful push has landed (3.4.2).
   - **Timed-out writes**: handled only in executors that have a deadline. The code is passive in RGW.
   - **Data ownership**: both callers pass and receive a `ceph::buffer::list`. A caller that wants its data sent in place, with no copy, builds the list from a buffer of `allocate_buffer()`. `rdma_pull_async()` and `rdma_pull()` return data in a new arena buffer (3.5.3).
3. **Multi-Backend Transport Transparency**: Fully encapsulate transport-specific details (`cuObject` Dynamically Connected Transport and `libfabric` OFI) behind a common backend abstraction (`RDMABackend`). RGW and other clients gain immediate access to libfabric providers (`verbs;rxm`, `uet`, `efa`, `tcp`, `shm`), while OSDs and clients remain completely agnostic to transport internals.
4. **Unified Initialization & Token Routing**: Introduce a single static `RDMAExecutor::init()` method handling configuration parsing, RDMA NIC resolution, memory Arena allocation, and backend instantiation for both OSDs and clients. Replace ad-hoc OSD dispatch loops with static token-based routing methods in `RDMAExecutor`.
5. **Centralized Arena Memory Management**: Encapsulate buffer allocation through one `RDMAExecutor` call, `allocate_buffer(size, token)`. It returns a shared arena buffer (`ceph::buffer::ptr`) that frees itself when the last reference goes, so there is no `free_buffer()`. Because it takes the token, it also tells the caller whether this thread can perform RDMA (3.2, OI-8).
6. **Consistent Naming & Component Encapsulation**: Establish a dedicated top-level component directory `src/rdma/` with backend isolation (`src/rdma/cuobj/`, `src/rdma/ofi/`), replacing legacy `oob` naming with `rdma`.
7. **Scope Boundary**: The RGW `rc::Service` class implementing Reliable Connected (RC) RDMA for `hipObject` is preserved as-is and excluded from this redesign.
8. **One Push Job for Client Reads and Inter-OSD Pushes** *(proposed, section 13)*: Replace `push_job` and `sub_read_push_job` with one `rdma_push_job` and a per-caller completion sink, so that client reads and the EC gather (`ECSubRead`) share one definition of *started*, *declined* and *landed*. The matching work for `pull_job` (needed for `ECSubWrite`, `MOSDRepOp` and `MOSDPGPush`) is not done yet (13.5).
9. **Arena Buffers Instead of Gather Windows** *(proposed, section 14)*: Allocate every remotely accessible buffer from the Arena with an access mode, revoke its key when it is freed, and cache registered buffers so that registration is not paid on every allocation. This replaces the fixed pool of gather windows. The registration cost of this approach is **not yet measured** and is the main open risk (14.6, 14.8).

---

## 2. High-Level Architecture & Class Diagram

### 2.1. Execution Model: Who Calls the Executor

The executor does not choose a thread. `rdma_push_async()` and `rdma_pull_async()` queue a request on the calling thread, and that thread's `rdma_poll()` does the work and runs the callback (2.4). Two rules say who calls it and how a caller learns that a transfer is done:

1. **In the OSD, every RDMA data transfer is submitted as a push or pull job, and only a job calls the executor.** A job (`rdma_push_job`, `rdma_pull_job`; `push_job`, `sub_read_push_job`, `pull_job` in the prototype) is the unit that has timing bounds (`post_by`, `land_by`) and delivers its outcome to a sink. `Transfers` runs it on the submitting thread (inline: `run()`, which calls the synchronous `rdma_push()` and `rdma_pull()` forms) or hands it to a worker (`start()`, which calls `rdma_push_async()` or `rdma_pull_async()` to queue the transfer with a callback and returns; the worker's loop polls) (11.3, 11.4). In Crimson the job is a small class whose `run()` returns a future, and a seastar poller on each reactor polls (11.5, 11.6). Op code, planners and the EC path build and submit jobs; none of them calls the executor.
2. **In RGW and other clients, the request thread calls the synchronous `rdma_push()` and `rdma_pull()` forms directly and waits.** There is no job, no `Transfers` and no deadline. This is all RGW needs, since its transfers are synchronous point-to-point operations (3.5).

The first rule is a design rule, not something the compiler enforces. The prototype follows it for data transfers, with some control-plane exceptions (window registration and revoke, planning queries, shutdown). Section 15 records the check and the open issues.

```mermaid
flowchart LR
  subgraph OSD
    P[PrimaryLogPG / ECBackend] -->|submit| J[push / pull job]
    J -->|inline: run, sync| E1[RDMAExecutor]
    J -->|worker: start, queue_async + callback| E1
  end
  subgraph Crimson
    CJ[Crimson job, co_await] -->|queue_async + promise| E3[RDMAExecutor]
  end
  subgraph RGW
    R[request thread] -->|sync, blocks| E2[RDMAExecutor]
  end
  E1 --> B[CuObjBackend / OfiBackend<br/>Deadlines::Enforced]
  E3 --> B
  E2 --> C[CuObjBackend / OfiBackend<br/>Deadlines::None]
```


### 2.2. Architectural Overview

```
 +-----------------------------------------------------------------------------------+
 |                                   Callers                                         |
 |  +--------------------+  +--------------------+  +--------------+  +-----------+  |
 |  |     OSD / PG       |  |     RGW Op / S3    |  |    NVMeGW    |  |  CephFS   |  |
 |  | (PrimaryLogPG, EC) |  |   (rgw_op, rest)   |  |  (Future)    |  | (Future)  |  |
 |  +---------+----------+  +---------+----------+  +-------+------+  +-----+-----+  |
 +------------|-----------------------|---------------------|---------------|--------+
              |                       |                     |               |
              +-----------------------+----------+----------+---------------+
                                                 |
                                                 v
 +-----------------------------------------------------------------------------------+
 |                              RDMA Subsystem (src/rdma/)                           |
 |                                                                                   |
 |  +-----------------------------------------------------------------------------+  |
 |  |                         RDMAExecutor (Public Façade)                        |  |
 |  |  +-----------------------------------------------------------------------+  |  |
 |  |  | Static Lifecycle & Routing:                                           |  |  |
 |  |  |   init(cct, opts{role, deadlines}) / shutdown() / is_available()      |  |  |
 |  |  |   rdma_push_async() / rdma_pull_async() [queue; callback from rdma_poll()]   |  |  |
 |  |  |   rdma_poll() / rdma_wait() / rdma_has_work()   [per calling thread]  |  |  |
 |  |  |   rdma_push() / rdma_pull()             [queue, then poll until done] |  |  |
 |  |  +-----------------------------------------------------------------------+  |  |
 |  |  | Memory Arena Management:                                              |  |  |
 |  |  |   allocate_buffer(size, token)  [shared buffer::ptr; empty if the     |  |  |
 |  |  |                                  thread cannot transfer or no memory] |  |  |
 |  |  +-----------------------------------------------------------------------+  |  |
 |  |  | Gather Windows (OSD EC):                                              |  |  |
 |  |  |   acquire_gather_window() / release_gather_window() / window_sync()   |  |  |
 |  |  +-----------------------------------------------------------------------+  |  |
 |  +-------------------------------------+---------------------------------------+  |
 |                                        |                                          |
 |         +------------------------------+----------------------------+             |
 |         |                                                           |             |
 |         v                                                           v             |
 |  +---------------+                                           +-------------+      |
 |  |  RDMAMemory   |                                           | Transfers   |      |
 |  |     Arena     |                                           | (OSD only)  |      |
 |  +---------------+                                           +-------------+      |
 |         ^                                                           |             |
 |         |                                                           |             |
 |         +------------------------------+----------------------------+             |
 |                                        | (dispatches to backends)                 |
 |                                        v                                          |
 |  +-----------------------------------------------------------------------------+  |
 |  |                     RDMABackend (Abstract Backend Interface)                |  |
 |  |   - start() / poll() / wait_hint() / block()   (start and poll never wait)  |  |
 |  |   - acquire_window() / release_window() / window_sync()                     |  |
 |  |   - handles(token) / thread_can_transfer() / quiesce()                      |  |
 |  +-------------------------------------+---------------------------------------+  |
 |                                        |                                          |
 |                    +-------------------+-------------------+                      |
 |                    |                                       |                      |
 |                    v                                       v                      |
 |  +-----------------------------------+   +-------------------------------------+  |
 |  |    CuObjBackend (src/rdma/cuobj/) |   |     OfiBackend (src/rdma/ofi/)      |  |
 |  |  - cuObjServer (DC Initiator)     |   |  - ofi::Endpoint (Verbs, UET, EFA)  |  |
 |  |  - CuObjDcTarget (DC Target/DCT)  |   |  - ofi::WindowPool (Gather Windows) |  |
 |  |  - Per-thread DCI channel pool    |   |  - ofi-rma read/write engine        |  |
 |  |  - AbandonedWrites (Enforced)     |   |  - Cut-off / tolerance guards       |  |
 |  +-----------------------------------+   +-------------------------------------+  |
 +-----------------------------------------------------------------------------------+
```

---

### 2.3. Why the Executor Is Asynchronous

A blocking executor, which returns only when the plan has landed or failed, is what both prototype executors are. It suits RGW, and it suits an OSD `Transfers` worker, whose job is to wait. It does not suit Crimson:

- Crimson runs one seastar reactor per shard. A reactor thread that waits for a completion stalls every other request on that shard. Crimson needs to **start** a transfer, go on, and **be told** when it is over, as a `seastar::future`.
- Seastar drives such work with a *poller*: a function that the reactor calls on each loop iteration (`seastar::pollfn`, `src/seastar/include/seastar/core/internal/poll.hh:26`). Crimson already has one for SPDK (`src/crimson/os/seastore/spdk_nvme_io.cc:248`).
- The blocking loop in the prototype is a poll loop in disguise: `OSDCuObj::run_plan()` posts up to `POLL_BATCH` (16) writes, calls `m_server->poll()` once per iteration, and yields or sleeps between iterations (`src/osd/osd_cuobj.cc:642-792`). The poll step and the wait step are already separate. This design pulls them apart and moves the wait out of the backend (3.6).

Splitting the work this way also helps the classic OSD. A `Transfers` worker today runs one job at a time, so a worker with a slow transfer cannot start the next one (`Transfers::worker()`, `src/osd/oob_xfer.cc:238-287`). With a poll step, one worker can keep several transfers in flight.

#### Summary

| | Blocking design | Asynchronous design |
|---|---|---|
| Executor core | `rdma_push()` / `rdma_pull()` block until delivered | `rdma_push_async()` / `rdma_pull_async()` queue the request on a thread-local structure and return nothing. The outcome arrives in a callback |
| Who starts and polls the RDMA | The calling thread, inside the call | The calling thread, inside the new `rdma_poll()`. The thread that queued the request must be the one that polls |
| `started` | An output argument | A field of the completion |
| Blocking form | The only form | `rdma_push()` / `rdma_pull()`: same arguments and result as the blocking `rdma_push()` / `rdma_pull()` they replace. They queue, then loop on `rdma_poll()`, and own the sleep and yield policy |
| RGW | Calls `rdma_push()` / `rdma_pull()` | Calls `rdma_push()` / `rdma_pull()`. Nothing else changes |
| OSD inline job | `run()` calls `rdma_push()` / `rdma_pull()` | `run()` calls the synchronous form (`rdma_push()` / `rdma_pull()`) |
| OSD worker job | `run()` blocks one `Transfers` worker for the whole transfer | The worker queues the job's transfer with `rdma_push_async()` / `rdma_pull_async()` and goes on. A loop on the worker calls `rdma_poll()` |
| Crimson | Declines every delivery (OI-4) | A Crimson `rdma_push_job` / `rdma_pull_job` queues from the reactor and returns a `seastar::future`. A poller on each reactor calls `rdma_poll()` |
| `push_job` / `pull_job` interface seen by the PG and the sinks | (13.2) | Unchanged for the classic OSD. Crimson has its own classes |

### 2.4. The Model

Seven rules. Sections 3.2 to 11.6 follow from them.

1. **`rdma_push_async()` and `rdma_pull_async()` only queue.** They validate nothing that needs the transport, take no arena buffer, post no RDMA, and do not poll. They put a request on a structure that belongs to the calling thread and return.
2. **`rdma_poll()` does all the work, on the same thread.** One call makes one pass: it reaps completions that are ready, posts further operations of requests that are in flight, starts queued requests while the backend has room, and runs the callbacks of requests that finished. It never loops, sleeps or waits.
3. **A request is polled by the thread that queued it.** The queue and the in-flight state are `thread_local`. For cuObject this is also a transport rule: a DC channel belongs to one thread, and `poll()` takes the channel (`m_server->poll(events, POLL_BATCH, channel)`, `osd_cuobj.cc:686`). The libfabric backend has no such rule today (3.4.4), but takes the same one, so that callers have one contract.
4. **The callback runs exactly once, from `rdma_poll()`, on the thread that queued the request.** It never runs inside `rdma_push_async()` or `rdma_pull_async()`, even when the request is refused at once (3.2). A caller can therefore hold a lock across `rdma_push_async()` and be sure that the callback does not run under it.
5. **`rdma_poll()` returns true while the thread has work:** a queued request, a request in flight, or a completed request whose callback has not run. It returns false when there is none. A caller that gets false has nothing to wait for and may sleep.
6. **The blocking interface is a wrapper.** `rdma_push()` and `rdma_pull()` queue one request and call `rdma_poll()` in a loop until its callback has run. The decision to sleep or yield between polls lives in these wrappers and in the loops of the OSD worker, never in the backend (3.6).
7. **A caller never polls for a thread other than its own.** There is no shared queue, no cross-thread completion and no lock on the request path. A thread that queues work and then stops polling leaves its work stuck. The classic OSD workers and the Crimson reactors are the two places where this is arranged (11.3 and 11.4, 11.5 and 11.6).

---

## 3. Class Definitions & Core Method Signatures

### 3.1. Public Data Types (`src/rdma/rdma_types.h`)

```cpp
namespace ceph::rdma {

enum class Role {
  OSD,     ///< creates Transfers (unless InitOptions::transfers is false) and lends gather memory; every transfer is a job (2.1)
  Client,  ///< no Transfers; request threads call the synchronous forms and block
};

/// A cluster-log error, as text. Replaces LogChannelRef in the executor's API: the
/// classic and Crimson types differ (3.2.4). Called on the thread that polls.
using rdma_alert_t = std::function<void(const std::string&)>;

/// Whether a transfer has a deadline. Fixed at init() for the whole process
/// (3.5.4). The OSD uses Enforced and RGW uses None.
enum class Deadlines {
  Enforced,  ///< a finite budget bounds every transfer; the timed-out-write machinery exists
  None,      ///< no budget; a transfer ends when it completes or the library reports an error
};

struct InitOptions {
  Role role = Role::Client;
  Deadlines deadlines = Deadlines::None;
  std::string_view fallback_ip = {};  ///< public IP to use if no RDMA network is configured
  /// Role::OSD only: create the Transfers job queue and its worker threads. Crimson
  /// sets this to false: it does not build Transfers (oob_xfer.h:183), and its jobs
  /// run on the reactors (11.5 and 11.6). Ignored for Role::Client, which never has Transfers.
  bool transfers = true;
};

/// The executor's record of a buffer that has a registration of its own. Callers
/// never see it: they hold a ceph::buffer::ptr from allocate_buffer(), and the
/// executor finds the record from the ptr (section 14.3). A buffer with
/// ACCESS_LOCAL has none: the arena registration covers it.
/// Replaces RGWCuObjServer::RDMABufEntry and OSDCuObj::BufEntry, which callers
/// held and released by hand.
struct RDMABufferEntry {
  void* ptr = nullptr;
  size_t size = 0;
  uint64_t offset = 0;
  void* transport_handle = nullptr;  ///< Opaque transport handle (e.g. rdma_buffer*)
};

/// A memory window lent out to peer OSDs for incoming RDMA pushes (e.g. EC shard gather)
/// NOTE: proposed to be replaced by a buffer of allocate_buffer() with ACCESS_REMOTE_WRITE (section 14.3).
struct RDMAWindow {
  uint64_t id = 0;
  char* ptr = nullptr;
  size_t size = 0;
  std::string token;
};

/// Statistics structure for reporting and telemetry
struct RDMAStats {
  uint64_t bytes_written = 0;
  uint64_t bytes_read = 0;
  uint64_t writes_completed = 0;
  uint64_t reads_completed = 0;
  uint64_t operations_failed = 0;
  uint64_t timed_out = 0;          ///< always 0 with Deadlines::None (3.5.5)

  // Arena. Changed from the prototype's Arena::stats_t / Arena::dump(), which
  // has size, in_use, reserved, allocs and failed. This struct carries no
  // "free bytes" field: it is not size - in_use (reserve() takes whole blocks
  // for the arena's life), and with a buddy allocator the total free says
  // little about whether the next alloc() will succeed. arena_alloc_failures
  // is the pressure signal.
  uint64_t arena_size_bytes = 0;
  uint64_t arena_in_use_bytes = 0;     ///< in buffers that alloc() handed out
  uint64_t arena_reserved_bytes = 0;   ///< taken by reserve(), held for the arena's life
  uint64_t arena_alloc_failures = 0;   ///< alloc() calls that found nothing free
};

/// What one transfer did. Delivered to the callback exactly once (3.2.1).
struct rdma_completion {
  ssize_t r = -ECANCELED;      ///< plan_bytes(plan), or a negative errno (3.5.2, OI-10)
  bool started = false;        ///< any write or read was handed to the transport
  ceph::buffer::list out;      ///< a pull: one shared arena buffer (3.5.3). Empty on a push, and on failure
};

/// Move-only, because a completion usually owns a job or a promise.
/// fu2::unique_function: src/include/function2.hpp
using rdma_callback_t = fu2::unique_function<void(rdma_completion&&)>;

/// Moved here from src/osd/oob_xfer.h:85 (bounds_t), so that the executor can
/// see them. With Deadlines::None both are ignored.
struct rdma_bounds {
  ceph::mono_clock::time_point post_by = ceph::mono_clock::time_point::max();  ///< nothing is handed to the transport after this
  ceph::mono_clock::time_point land_by = ceph::mono_clock::time_point::max();  ///< every operation lands or is cut off by this
};

/// How to wait before the next poll (3.6.2)
enum class wait_kind {
  spin,    ///< poll again at once, after a yield
  sleep,   ///< sleep `max`, then poll
  block,   ///< RDMABackend::block(max): wait for the transport, at most `max`, then poll
};

struct wait_advice {
  wait_kind kind = wait_kind::spin;
  std::chrono::nanoseconds max{0};
};

struct wait_limits {
  mono_clock::time_point until;     ///< a wait must not end after this: the earliest post_by or land_by of the thread's requests
  std::chrono::nanoseconds cap;     ///< the most the caller can allow
};

} // namespace ceph::rdma
```

`rdma_completion::r` and `started` are the return value and the `started` output of the prototype's calls. `out` replaces the `ceph::buffer::list* out` argument of `rdma_pull()`: a pointer into the caller's frame cannot outlive the call, since the transfer is asynchronous (16.3, risk 5).

**Why `rdma_bounds` and not a budget.** The blocking executor of the prototype took a duration, `budget_left(bounds)`, computed just before the call, and `Transfers::dispatch()` checked `post_by` just before `run()` (`oob_xfer.cc:222`). With a queue, time passes between those two moments and the first write. If the executor is given only a duration, a request that waited in the queue would start after its `post_by`, and `post_by` is a fencing rule: *nothing is handed to the transport after this* (`oob_xfer.h:86`, `rdma-lease-and-fencing.md`). So the executor takes the two time points and checks `post_by` where it starts the first operation (3.3.1) and `land_by` as its deadline. The synchronous wrappers (`rdma_push()` and `rdma_pull()`) keep the `budget` argument (3.2.2).

---

### 3.2. Public Façade: `RDMAExecutor` (`src/rdma/rdma_executor.h`)

`RDMAExecutor` is the primary interface for all daemons and clients. It provides static dispatching methods that inspect the RDMA token, identify the matching transport backend, and route the operation accordingly.

```cpp
namespace ceph::rdma {

class RDMABackend;
class Arena;
class Transfers;

class RDMAExecutor {
public:
  // --------------------------------------------------------------------------
  // Lifecycle & Global Management
  // --------------------------------------------------------------------------

  /**
   * Initializes the RDMA subsystem for either an OSD or a Client daemon.
   *
   * Responsibilities:
   * 1. Reads configuration options (`oob_client_transports`, `oob_cluster_transport`, `oob_memory`, etc.).
   * 2. Resolves local RDMA network interface, IP, and RoCE/IB GID.
   * 3. Creates and maps the RDMAMemoryArena.
   * 4. Instantiates configured transport backends (CuObjBackend, OfiBackend)
   *    with `opts.deadlines`, and registers the Arena.
   * 5. If opts.role == Role::OSD:
   *    - Configures gather window lending for the designated cluster transport.
   *    - Creates the `Transfers` job queue and its worker threads if configured
   *      and if `opts.transfers` is true (Crimson passes false).
   *
   * @param cct Ceph context
   * @param opts role, deadlines and fallback_ip (3.1). Role::OSD with
   *             Deadlines::None is refused with -EINVAL (4.1)
   * @param alert Called with the text of a cluster-log error (`rdma_alert_t`, 3.1), on the
   *              polling thread. Optional. The classic OSD passes a lambda that calls
   *              `clog->error()`; Crimson passes an adapter that hops to the shard that
   *              owns its `LogChannel`, a different type (3.2.4)
   * @return 0 on success, or negative errno on failure
   */
  static int init(CephContext* cct, const InitOptions& opts,
                  rdma_alert_t alert = nullptr);

  /// Quiesces pending transfers and tears down all backends, workers, and the memory arena.
  static void shutdown();

  /// Returns true if at least one RDMA backend is active and available.
  static bool is_available();

  /// Returns true if an active backend can handle the provided RDMA token,
  /// for both RDMA Write (push) and RDMA Read (pull). Every backend does
  /// both: there is no separate pull query (see 3.4.2).
  static bool handles(const std::string& token);

  // --------------------------------------------------------------------------
  // Transfers: the asynchronous core (2.4)
  //
  // rdma_push_async() and rdma_pull_async() only queue a request on the calling thread and
  // return. rdma_poll(), on the same thread, does the work and runs the callback
  // (3.2.1). Whether a caller sees an asynchronous completion depends on how it
  // drives its thread:
  //
  //  - In the OSD, only a job calls these (2.1). An inline job calls the synchronous
  //    forms below. A job on a Transfers worker calls rdma_push_async() / rdma_pull_async()
  //    from start(), and the worker loop polls (11.3, 11.4).
  //  - In Crimson, a job calls them from the reactor, and a seastar poller
  //    polls (11.5, 11.6).
  //  - In RGW and other clients, the request thread calls the synchronous forms.
  //
  // A non-negative result is plan_bytes(plan). `rdma_bounds` says when a
  // transfer may start (post_by) and when it must be over (land_by): both are
  // finite with Deadlines::Enforced, and ignored with Deadlines::None (3.5.4).
  // --------------------------------------------------------------------------

  /**
   * Queue a push of `data` according to `plan`. Returns at once: nothing is
   * posted and nothing is polled. `done` runs exactly once, from a later
   * rdma_poll() on this thread, with the outcome (2.4, rules 1 to 4).
   *
   * plan.local_ofs is an offset into `data`. Data that lies in a shared arena
   * buffer (one from allocate_buffer(), or a BlueStore read into the arena)
   * is sent where it is. Any other data is copied into an arena buffer that
   * the backend takes for the call, when the transfer starts (3.3.1).
   *
   * The request owns copies of key, token and plan, and a reference to
   * `data` (which keeps the arena buffer alive while writes are posted). The
   * caller can let go of all of them at once.
   *
   * Refusals that the blocking executor returned before it started are also
   * delivered to `done`, from the next rdma_poll(), with started == false:
   * -EINVAL for a triple outside data.length() (3.5.2), -ENOMEM when there is
   * no arena buffer to stage in (3.5.3), -EIO for a thread without a channel,
   * and -ETIMEDOUT for bounds that are already past.
   *
   * RGW's GET: `data` is a list of the buffer it filled, and the plan is
   * linear_plan(remote_offset, size) (7.1).
   *
   * Formerly: OSDOobExecutor::execute_plan(), and
   * RGWCuObjServer::rdma_write_to_client()
   */
  static void rdma_push_async(const std::string& key,
                              const std::string& token,
                              const placement_plan& plan,
                              ceph::buffer::list data,
                              const rdma_bounds& bounds,
                              rdma_callback_t done);

  /**
   * As rdma_push_async(), for a pull. The arena buffer that the read lands in is
   * taken when the transfer starts (3.3.1), not here: a shared arena buffer
   * of plan_bytes(plan) bytes. On success `done` gets a list of that one
   * buffer in rdma_completion::out; plan.local_ofs is an offset into it. The
   * caller owns the result, and the buffer returns to the arena when the last
   * reference to it goes. On failure `out` is empty. Refuses with -ENOMEM,
   * before any read starts, when the arena has no such buffer, and with
   * -EINVAL, before any read starts, when a triple does not lie within
   * plan_bytes(plan) (3.5.2).
   *
   * Formerly: OSDOobExecutor::execute_pull(), which also took the length as
   * `total`, and RGWCuObjServer::rdma_read_from_client()
   */
  static void rdma_pull_async(const std::string& key,
                              const std::string& token,
                              const placement_plan& plan,
                              const rdma_bounds& bounds,
                              rdma_callback_t done);

  /**
   * One pass over this thread's requests (2.4, rule 2). Never loops, sleeps
   * or waits. Must be called by the thread that called rdma_push_async() or
   * rdma_pull_async(), and not from inside a callback.
   *
   * @return true if the thread still has work: a queued request, a request
   *         in flight, or a callback not yet run. False if there is none.
   */
  static bool rdma_poll();

  /// The same answer as rdma_poll(), without doing any work. Cheap: it reads
  /// a thread-local counter. For a poller that must say whether the thread
  /// may sleep (11.5), which rdma_poll() cannot answer after the fact.
  static bool rdma_has_work();

  /**
   * Wait before the next rdma_poll(), as the backends that have work on this
   * thread advise (3.6): yield, sleep, or block on the transport. Returns at
   * once if the thread has no work. Never waits past the earliest post_by or
   * land_by of the thread's requests, or longer than `cap`. For a caller that
   * has its own loop: the synchronous wrappers and the OSD worker (11.4).
   */
  static void rdma_wait(std::chrono::nanoseconds cap = std::chrono::nanoseconds::max());

  /**
   * Called by the owner of a thread that has used rdma_push_async() or rdma_pull_async(),
   * before the thread exits and after it has stopped queueing: polls and waits
   * (rdma_poll() and rdma_wait()) until the thread has no work, so every
   * callback has run. Every request ends by its land_by at the latest (with
   * Deadlines::None, when the library answers), so this is bounded. After
   * RDMAExecutor::shutdown() the requests that are left end with -ESHUTDOWN.
   * The worker, the Crimson shard (11.5) and any other owner call it. The
   * synchronous calls need no drain: they return only when their request ended.
   */
  static void drain_thread();

  /**
   * Optional. Called by the owner of a thread, once, before its first
   * rdma_push_async() or rdma_pull_async(), with the CephContext that is valid *on that
   * thread*. Options that can change at run time are read through it, on this
   * thread, when a request starts (3.2.4). A thread that does not call it uses
   * the context given to init(), which is right for the classic OSD and RGW,
   * whose config is shared and thread-safe. A Crimson shard must call it with
   * its own `ShardServices::get_cct()`: the context given to init() belongs to
   * the shard that ran init().
   */
  static void attach_thread(CephContext* thread_cct);

  // --------------------------------------------------------------------------
  // Transfers: the blocking wrappers (3.2.2)
  //
  // Each queues one request and polls until it has ended (3.6.2). They are what
  // RGW and an inline OSD job call. `started`, when not null, is set when any
  // write was handed to the transport. `budget` is required and finite with
  // Deadlines::Enforced, and ignored with Deadlines::None (3.5.4).
  // --------------------------------------------------------------------------

  /// A budget that never ends. Not accepted with Deadlines::Enforced.
  static constexpr std::chrono::milliseconds NO_BUDGET =
    std::chrono::milliseconds::max();

  // The two calls take the same arguments in the same order: key, token, plan,
  // the data, budget, started. This is a change from the prototype, where
  // execute_plan() took the data before the plan and execute_pull() took the
  // plan, a length and then the output. `budget` defaults to NO_BUDGET so
  // that RGW can leave it out; the OSD always passes one.

  static ssize_t rdma_push(const std::string& key,
                           const std::string& token,
                           const placement_plan& plan,
                           const ceph::buffer::list& data,
                           std::chrono::milliseconds budget = NO_BUDGET,
                           bool* started = nullptr);

  static ssize_t rdma_pull(const std::string& key,
                           const std::string& token,
                           const placement_plan& plan,
                           ceph::buffer::list* out,
                           std::chrono::milliseconds budget = NO_BUDGET,
                           bool* started = nullptr);

  // --------------------------------------------------------------------------
  // Memory Management Façade (Arena Allocation)
  // --------------------------------------------------------------------------

  /**
   * Allocates a shared arena buffer of `size` bytes: refcounted, so that a
   * bufferlist can hold it and a transport can write from it where it is
   * (Arena::hold()), with no copy. Its last reference gives it back to the
   * arena, so there is no free call. The caller fills it through the ptr, and
   * builds the `data` of rdma_push() from it; a pull's result is a buffer of
   * the same kind.
   *
   * Returns an empty ptr (length() == 0) when:
   *  - `token` is not empty and no backend handles it, or
   *  - `token` is not empty and the backend says that the calling thread
   *    cannot perform RDMA (RDMABackend::thread_can_transfer(): for
   *    cuObject, the thread has no DC channel), or
   *  - the arena has no free buffer of that size, or `size` is more than
   *    Arena::MAX.
   * The caller then serves the request without RDMA. This is the per-thread
   * availability check of OI-8: RDMAExecutor::is_available() is
   * process-wide.
   *
   * An empty `token` names no backend and skips the thread check: the
   * buffer is for memory that no transfer is chosen for yet, such as a
   * BlueStore read target (14.3 adds `access`, where an empty token means
   * the lending backend).
   *
   * Formerly: RGWCuObjServer::acquire_buffer() (with release_buffer()), and
   * Arena::alloc_shared_ptr().
   */
  static ceph::buffer::ptr allocate_buffer(size_t size, const std::string& token);

  /**
   * Direct read-only inspection access to the underlying Arena (for stats, layout queries).
   */
  static const Arena* get_arena();

  // --------------------------------------------------------------------------
  // Gather Window Management (OSD EC Shard Transfers)
  // NOTE: proposed to be replaced by allocate_buffer(size, token, ACCESS_REMOTE_WRITE),
  // revoke_buffer(), buffer_sync() and quarantine_buffer() (section 14.3). The
  // window calls below describe the prototype and are kept until that is decided.
  // --------------------------------------------------------------------------

  static constexpr size_t GATHER_WINDOW_SIZE = 8 << 20;   // 8 MB
  static constexpr size_t GATHER_WINDOW_COUNT = 16;

  static std::optional<RDMAWindow> acquire_gather_window(size_t size);
  static void release_gather_window(uint64_t id, uint64_t quarantine_ms);
  static void window_sync();

  // --------------------------------------------------------------------------
  // Token & Transfer Helper Utilities
  // --------------------------------------------------------------------------

  static size_t parse_token_size(const std::string& token);
  static uint64_t parse_token_addr(const std::string& token);
  static bool is_rdma_token(const std::string& token);

  // --------------------------------------------------------------------------
  // Diagnostics & Status
  // --------------------------------------------------------------------------

  static void dump_stats(ceph::Formatter* f);
  static void get_alerts(std::map<std::string, std::string>& alerts);
  static Transfers* get_transfers();

private:
  static RDMABackend* backend_for(const std::string& token);

  static std::mutex s_lock;
  static std::unique_ptr<Arena> s_arena;
  static std::vector<std::unique_ptr<RDMABackend>> s_backends;
  static RDMABackend* s_lender_backend;
  static std::unique_ptr<Transfers> s_transfers;   // null unless Role::OSD
  static CephContext* s_cct;
  static Role s_role;
  static Deadlines s_deadlines;
  static std::atomic<bool> s_initialized;
};

} // namespace ceph::rdma
```

#### 3.2.1. Contract for the callback

| Rule | Reason |
|---|---|
| Runs once, always, including on refusal, expiry, shutdown (`-ESHUTDOWN`) and a dropped request (`-ECANCELED`) | Every owner of a request, a job, a promise or an op, needs one place to let go |
| Runs on the polling thread, inside `rdma_poll()`, after the backends have finished their pass and with no executor lock held | It may call `rdma_push_async()` or `rdma_pull_async()` to queue more work. That work starts in a later poll |
| Must not call `rdma_poll()` or a synchronous function | The poll is not re-entrant. A debug assert fires (`in_poll`) |
| May be long; not a limit | It runs between two polls, so a long callback delays every other request on the thread. The CRC work of a pull sink is the example (16.3, risk 3). This is accepted and not measured or bounded by the executor |

**Ordering.** Requests of one thread, for one backend, start in the order they were queued. They may complete in any order. There is no ordering between threads.

#### 3.2.2. Synchronous calls

`rdma_push()` and `rdma_pull()` have the arguments, the result and the meaning of the prototype's blocking calls, with `budget` relative to the call (RGW: 7.1; OSD inline job: 11.3). The names `rdma_push_async()` and `rdma_pull_async()` mean the asynchronous forms. The change from the prototype is deliberate, so that code that still calls the old name with the old arguments fails to compile and is not left to block by accident.

A synchronous call polls the **whole thread**: the callbacks of any other request queued on it run inside the call, and the call returns when its own request has finished (3.6.2). That is allowed, and there is no debug assert for it. It matters only on a thread that mixes the two forms, and the classic OSD does not: the synchronous form is called from op threads (the inline job) and RGW threads, which queue nothing else, and an OSD worker uses only the asynchronous calls.

#### 3.2.3. Thread-local state

| Per thread | Holds | Created |
|---|---|---|
| Pending queue, one per backend | Requests queued by `rdma_push_async()` / `rdma_pull_async()` and not yet started | On the first queue call on the thread |
| In-flight list | Started requests. The thread state owns them; the backends hold non-owning pointers | By `rdma_poll()` |
| Finished list | Requests whose callback has not run yet | By `rdma_poll()` |
| `in_poll`, work counter | Re-entrancy guard; what `rdma_has_work()` reads | With the thread state |
| Destructor | `ceph_assert(!has_work())`: a thread that exits with a request queued or in flight is a bug in its owner, who should have called `drain_thread()`. It runs no callbacks | At thread exit |
| `CephContext*` | The context for options read on this thread (3.2.4) | By `attach_thread()`; else `s_cct` |
| Backend per-thread state | cuObject: the channel, `AbandonedWrites`, delayed releases (all already `thread_local` today, `osd_cuobj.cc:85-89`). libfabric: nothing yet (3.4.4) | By the backend |

#### 3.2.4. Options, logging and threads

The executor's code runs on three kinds of thread: **the polling thread** (a classic worker, an RGW request thread, a Crimson reactor), **library threads** (the `ofi-rma` progress and insert threads, which call hooks that the backend gave the library), and the thread that calls `init()`. Under Crimson, `CephContext::_conf` is a reference to one shard's config (`local_conf()`), and `dout` reads `local_conf()` too (`dout.h:137-150`), so **neither may be used on a thread that is not that shard's reactor** (11.5). The rules:

1. **A library thread never touches a `CephContext`, `dout`, or a log channel.** No hook or lambda given to a library captures `cct`. A hook reads plain data and atomics that the backend owns.
2. **An option that can change at run time is read on the polling thread, when the request starts, and is held for that RDMA.** It is never cached from `init()`. The backend copies it into plain state that the hooks read (an atomic, or a field of `rdma_request`). A change takes effect at the next RDMA to start, and an RDMA already in flight keeps the value it started with.
3. **An option flagged `startup` may be read once in `init()`.** Ceph refuses to change such an option at run time (`config.cc:1415`: "may not be modified at runtime", unless an observer tracks it, and none does here), so the copy is exact. A new option must say which kind it is, in the table below.
4. **Each polling thread reads through its own context** (`attach_thread()`, 3.2). Under Crimson that is the shard's `get_cct()`. The code uses only what both classes of `CephContext` have, `cct->_conf.get_val<T>()`, as `ECCommon` does (`ECCommon.h:828`); anything else (`get_set_uid()`, the heartbeat map) stays under `#ifndef WITH_CRIMSON` (the caps helpers `osd_keeps_net_raw()` and `rgw_keeps_net_raw()` in `oob_config.cc`, which only `global_init()` calls).
5. **Alerts go out through `rdma_alert_t`** (3.1), called on the polling thread. The executor uses the cluster log for `error()` only (`osd_ofi.cc:61,255,280`; `osd_cuobj.cc` has none), so a text callback is enough. The Crimson adapter must hop to the shard that owns the `LogChannel`, which is `lw_shared_ptr` and not thread-safe.

Every option that the executor reads (from `oob_config.cc`, `osd_ofi.cc`, `osd_cuobj.cc`; flags read in `src/common/options/*.yaml.in`):

| Option | Flag | Read | By |
|---|---|---|---|
| `oob_network`, `oob_network_interface`, `oob_addr`, `public_addr` | startup | `init()` | `resolve()`, `public_ip()` |
| `oob_client_transports`, `oob_cluster_transport`, `oob_memory`, `oob_keep_net_raw`, `cuobj_dc_key` | startup | `init()` | `read_transports()`, `memory()`, `dc_key()` |
| `osd_oob_cutoff_late_tolerance`, `osd_oob_cutoff_policy` | startup | `init()` | `OfiBackend::init()`: copied into the endpoint's config and into `abort_on_unsafe` |
| `osd_ofi_force_idempotent_safe` (14.5) | startup | `init()` | `OfiBackend::init()` |
| `osd_ofi_inject_cutoff_delay`, `osd_ofi_inject_cutoff_failure` | **runtime** | **`OfiBackend::start()`**, on the polling thread | Stored in two atomics of the backend. The cut-off hook, which `ofi-rma` can call on a library thread (`progress_thread`), reads the atomics. Today it reads `cct->_conf` (`osd_ofi.cc:125-134`), which breaks rule 1 under Crimson |
| `osd_debug_oob_delay_post_ms`, `osd_debug_oob_delay_done_ms` | runtime | Classic `Transfers` only (`md_config_cacher_t`, `oob_xfer.cc:91-92`) | Not the executor; Crimson has no `Transfers` |

`oob_arena.cc` reads no option, and `osd_cuobj.cc` reads only `cuobj_dc_key` (in its constructor), so neither has a library-thread read. The one change that this rule makes to the prototype code is the cut-off hook. What is **not verified**: that every `get_val<T>` type used (`Option::size_t`, `entity_addr_t`, `std::chrono::milliseconds`) is available on Crimson's `ConfigProxy` (`config_proxy.h:176` forwards to the same `md_config_t::get_val<T>`, so it is likely), and that `oob_config.cc` and `oob_arena.cc` build for Crimson. Both are checked by building `src/rdma/` as a Crimson target (16.1, step 4).

---

### 3.3. Abstract Backend Interface: `RDMABackend` (`src/rdma/rdma_backend.h`)

`RDMABackend` provides the internal polymorphic interface implemented by all transport plugins (`CuObjBackend`, `OfiBackend`). A backend is created with a `Deadlines` value (4.1) and keeps it. A backend never blocks and never runs a callback. It has `start()` and `poll()`, which the façade's `rdma_poll()` calls on the thread that owns a request (3.3.1), and `wait_hint()` and `block()`, which say how to wait between passes (3.6.2). The OSD's `execute_plan()` and `execute_pull()` become the push and the pull case of one `start()` / `poll()` state machine, and so do RGW's `rdma_write_to_client()` and `rdma_read_from_client()`, with a one-triple plan. The façade's calls take their arguments in the same order: key, token, plan, data, bounds. This is a change from the prototype.

```cpp
namespace ceph::rdma {


/// A queued transfer, as the backend sees it. The façade owns it.
struct rdma_request {
  enum class kind { push, pull } kind;
  std::string key, token;
  placement_plan plan;
  /// push: the payload. plan.local_ofs is an offset into it, and the façade
  /// checks every triple against data.length() when the request starts
  /// (3.5.2). Data that lies in a shared arena buffer is sent where it is
  /// (3.4.3). Other data is copied into an arena buffer that the backend takes
  /// at start() and gives back at the end; -ENOMEM if there is none.
  /// pull: filled in by the backend. start() takes a shared arena buffer of
  /// plan_bytes(plan) bytes (Arena::alloc_shared_ptr()), the read lands in it,
  /// and on success `data` is a list of that one buffer. -ENOMEM if there is
  /// none. A pull that fails is discarded: `data` is left empty (3.5.3).
  ceph::buffer::list data;
  rdma_bounds bounds;                 ///< absolute times (3.1)
  rdma_completion result;             ///< set by the backend when the request finishes
  std::unique_ptr<backend_state> st;  ///< the backend's own state for this request (ops posted, handles, staging buffer)
  rdma_callback_t done;               ///< the façade runs it, never the backend
};

enum class start_result {
  STARTED,   ///< accepted: the request is in flight, and may have posted its first operations
  FULL,      ///< no room on this thread now. Leave it queued; try again at the next poll
  FAILED,    ///< refused: request.result is set, nothing is in flight
};

class RDMABackend {
public:
  virtual ~RDMABackend() = default;

  // Transport Identification & Capabilities
  virtual std::string_view name() const = 0;
  virtual bool is_available() const = 0;
  /// True when this backend serves the token's transport. A backend that
  /// serves a token does both push and pull for it.
  virtual bool handles(const std::string& token) const = 0;
  /// Whether the calling thread can start a transfer now. cuObject keeps one
  /// DC channel for each thread and has a fixed number of them, so a thread
  /// that cannot get one has to serve its request without RDMA (3.5.7).
  /// Libfabric has no per-thread state: true. This may take the channel for
  /// the thread, as the first transfer would, and so does not move the cost
  /// of taking it. RDMAExecutor::allocate_buffer() calls it (3.2, OI-8).
  virtual bool thread_can_transfer() { return true; }

  // Transfers. Neither call blocks. The façade queues a request on the thread
  // that made it, and only that thread calls start() and poll() for it (2.4,
  // rule 3). A non-negative result is plan_bytes(plan). `started` is a field of
  // the request's result: it is set when any write was handed to the transport.

  /// Called only by rdma_poll(), on the request's thread. Does what the front
  /// of the prototype's run_plan() did, in this order: the checks that return
  /// an errno before anything is posted (the thread's channel, abandoned
  /// writes, post_by and land_by against now and the retry budget, the
  /// triples against the buffer), the arena buffer (-ENOMEM), then posts as
  /// many operations as there is room for.
  virtual start_result start(rdma_request& r) = 0;

  /// Called only by rdma_poll(), on this thread, before start(). One pass, no
  /// waiting: take the completions that are ready, post further operations of
  /// the requests in flight while there is room, enforce each request's
  /// land_by, and append every request that finished (r.result set) to
  /// `finished`.
  virtual void poll(std::vector<rdma_request*>& finished) = 0;

  /// How to wait before the next pass, and the wait itself (3.6.2). The
  /// backend owns the policy: it knows whether its transport has a wait
  /// object and what counts as a sign of work.
  virtual wait_advice wait_hint(const wait_limits& limits) = 0;
  virtual void block(std::chrono::nanoseconds max);   // for wait_kind::block only

  // Gather Windows (proposed to become register_buffer / rekey_buffer /
  // deregister_buffer / sync_buffer, section 14.3)
  virtual std::optional<RDMAWindow> acquire_window(size_t size) { return std::nullopt; }
  virtual void release_window(uint64_t id, uint64_t quarantine_ms) {}
  virtual void window_sync() {}

  // Worker Thread Lifecycle & Maintenance. Both do nothing when
  // Deadlines::None (3.5.5).
  virtual void idle() {}
  virtual void quiesce(ceph::mono_clock::time_point until) {}

  // Telemetry & Alerts
  virtual void dump_stats(ceph::Formatter* f) const = 0;
  virtual void get_alerts(std::map<std::string, std::string>& alerts) const {}
};

} // namespace ceph::rdma
```

#### 3.3.1. `start()`, `poll()` and the Façade's `rdma_poll()`

The prototype's `push()` and `pull()` become two functions that never block. The façade owns the request and runs its callback; the backend owns the transport.

**What the façade does in `rdma_poll()`:**

```cpp
bool RDMAExecutor::rdma_poll() {
  auto* ts = thread_state();             // null: this thread never queued anything
  if (!ts) return false;
  ceph_assert(!std::exchange(ts->in_poll, true));
  for (auto& b : ts->backends) {
    b.backend->poll(ts->finished);       // 1. reap, post more, enforce deadlines
    while (!b.pending.empty()) {         // 2. start queued work while there is room
      auto& r = *b.pending.front();
      auto s = b.backend->start(r);
      if (s == start_result::FULL) break;          // keeps the order
      (s == start_result::STARTED ? b.in_flight : ts->finished).push_back(pop(b.pending));
    }
  }
  ts->in_poll = false;
  run_callbacks(std::exchange(ts->finished, {}));   // 3. after the backends, no lock held
  return ts->has_work();
}
```

Two points follow from the order:

- **`start()` comes after `poll()`**, so that a slot freed by a completion is used in the same pass.
- **An arena buffer is taken at `start()`, not at the queue call.** A pull's destination (`plan_bytes(plan)`) and a push's staging copy (3.5.3) are held for as long as the transfer is in flight, and not for as long as it waits. The number of buffers held is bounded by what the backend lets start, not by the queue length.
- **A request that finds the arena full fails at once.** `start()` returns `FAILED` with `-ENOMEM` and `started = false`, as the synchronous calls did. It is not left queued: the caller's fallback (the inline path of a push, the client's resend for a pull) is cheap, and a retry would need a bound that nothing yet asks for. Both backends do the same. `FULL` is for a limit that is on the thread or the endpoint, and not on memory.

**What "full" means.** The backend decides, per thread:

| Backend | Full when | Source |
|---|---|---|
| `CuObjBackend` | the thread's channel has `POLL_BATCH` (16) writes outstanding, counting every request on it | `osd_cuobj.cc:54-56`: the library caps `poll()` at 16 events and documents no larger per-channel bound |
| `OfiBackend` | the legs in flight on the endpoint, over all threads, are at the backend's parallel limit (the endpoint's transmit capacity, counted in legs: a number for the first implementation to set, with the arena sized to hold the staging of that many). Nothing else is `FULL`. The arena having no staging buffer (`-ENOBUFS`) is `FAILED` with `-ENOMEM`. A first contact refused for a peer limit (`-EBUSY`: `max_pending_inserts`, `max_peers`) is `FAILED` with `-EBUSY`: it would hold up the requests behind it, which are for peers that may be known, and `max_peers` clears only when a peer goes away. `-EAGAIN` (a peer's insert not done, the endpoint lock not got) is not `FULL` either: the request is `STARTED` and its leg is offered again at the next pass (3.4.4.6) | the `-EBUSY`, `-ENOBUFS` and `-EAGAIN` answers of 3.4.4.2 |

The 16 outstanding writes were per plan in the prototype. They are per channel now, shared by every request on the thread. That is what lets one worker keep several transfers moving, and it bounds what one thread asks of the NIC.

**`FULL` is a wait, never a failure.** A request that the backend cannot start stays in the thread's queue, in order, until a later `poll()` finds room. The caller is not refused and the request is not failed because the backend is busy: the limit on parallel RDMAs is the backend's, and the thread's queue is where the excess waits. Only its `post_by` can end the wait, with `-ETIMEDOUT` and `started = false` (16.3, risk 4). The arena is sized for the parallelism the backends allow, that is, for the buffers of every request that can be started at once on every transferring thread, so a request that starts finds its buffer. **A pull's buffer is held for longer than its transfer:** it is the payload of a write, and stays until the write has finished (3.4.4.7, issue 5). The arena must cover that too: the payloads of every write request in flight, which the client message throttle bounds, as well as the parallel limit. The `-ENOMEM` of the previous point is for an arena that is short for another reason (`allocate_buffer()` and the other users of the arena).

**Known issue: FIFO lets one request take the whole channel.** Requests start in the order they were queued, and `poll()` posts while the channel has room. A request with many triples (a 64 MiB sparse plan) can hold all 16 slots, and a small push queued behind it posts its first write only as slots free. Its latency then depends on the large request's drain time and not on its own size. The same holds for the transmit queue of an `ofi-rma` endpoint. This is accepted in the first version: there is no per-request share of the slots. If the latency of small pushes behind large ones shows up in measurements, `start()` and `poll()` can limit a request to part of the slots (say 8 of 16) while others are queued, at the cost of one field in the request state.

---

### 3.4. Transport Backend Implementations

#### 3.4.1. `CuObjBackend` (`src/rdma/cuobj/rdma_cuobj.h`)

Encapsulates all cuObject (Dynamically Connected Transport) functionality, merging `OSDCuObj` and `RGWCuObjServer`. The two share the per-thread channel (`get_channel_id()`), the arena registration, and the split of a range into operations of at most 1 GiB (`MAX_RDMA_OP_SIZE`), which each class implements today. What the OSD adds (deadlines, timed-out writes, gather windows and the DC target) is kept apart in `AbandonedWrites`, which exists only when the backend was created with `Deadlines::Enforced` (3.5).

```cpp
namespace ceph::rdma::cuobj {

class CuObjBackend : public RDMABackend {
public:
  CuObjBackend(CephContext* cct,
               Deadlines deadlines,
               const std::string& rdma_ip,
               bool lend_windows,
               int num_dcis,
               Arena* arena);
  ~CuObjBackend() override;

  std::string_view name() const override { return "cuobj"; }
  bool is_available() const override;
  bool handles(const std::string& token) const override;

  /// Whether this thread has a DC channel, taking one if it has none yet
  /// (RGWCuObjServer::is_available() today, rgw_cuobj.cc:164)
  bool thread_can_transfer() override;

  // Transfers: neither blocks (3.3.1)
  start_result start(rdma_request& r) override;
  void poll(std::vector<rdma_request*>& finished) override;
  wait_advice wait_hint(const wait_limits& limits) override;

  // Gather Windows & Target
  std::optional<RDMAWindow> acquire_window(size_t size) override;
  void release_window(uint64_t id, uint64_t quarantine_ms) override;

  // Quiesce & Idle: no-ops when Deadlines::None (3.5.5)
  void idle() override;
  void quiesce(ceph::mono_clock::time_point until) override;
  void dump_stats(ceph::Formatter* f) const override;

private:
  /// What run_plan() kept in local variables, for one request: next,
  /// outstanding, completed, posted, err, submit_failed, reset, and the arena
  /// buffer that the transfer reads or writes (the shared buffer that `data`
  /// lies in, or the one that start() staged it in, or the one that it took
  /// for a pull). Held in rdma_request::st.
  struct request_state;

  uint16_t get_channel_id();
  void release_channel_id();

  CephContext* m_cct;
  std::unique_ptr<cuObjServer> m_server;
  std::unique_ptr<CuObjDcTarget> m_dct;   // null unless lend_windows
  Arena* m_arena;
  struct rdma_buffer* m_arena_handle = nullptr;

  /// Timed-out writes: the held buffers, the delayed releases, and the
  /// retry-until time (3.5.5). Null when Deadlines::None, so a client
  /// never touches any of it.
  std::unique_ptr<AbandonedWrites> m_timed_out;

  // Per-thread DCI channel tracking
  static thread_local uint16_t tls_channel_id;
  static thread_local bool tls_channel_valid;
  /// This thread's requests in flight, by the first handle of each, so that a
  /// completion's handle names its request (std::map::upper_bound)
  static thread_local std::map<uint64_t, rdma_request*> tls_by_handle;
};

} // namespace ceph::rdma::cuobj
```

The state machine of `run_plan()` (`osd_cuobj.cc:477-800`) moves into `rdma_request::st`, and the loop at `:642-792` becomes `poll()`. What changes:

| Prototype `run_plan()` (one plan, blocking) | `start()` / `poll()` (many requests, one channel) |
|---|---|
| Local variables `next`, `outstanding`, `completed`, `posted`, `err`, `submit_failed`, `reset` | Fields of the request's state |
| `first = m_next_handle.fetch_add(items.size())`: this plan's handles are `first .. first+n-1` | The same. The thread also keeps an ordered map from `first` to the request, so a completion's handle names its request (`upper_bound`). Handles are already unique in the process (`osd_cuobj.cc:67-77`), which is the property this needs |
| `mine(handle)` / `credit_mine()`: is this completion this plan's? Otherwise `credit_abandoned()` | A lookup in the map: a request in flight is credited. A handle that no request in flight owns goes to `credit_abandoned()`, as now |
| `while (completed < items.size())`: post up to `POLL_BATCH`, `poll()`, yield or sleep | One pass: `poll()` once (`n == 0` is not an error: return), post while the channel has room, return |
| The spin and sleep after `n == 0` (`POLL_SPIN`, `POLL_SLEEP`, `:687-694`), and the spin window reset by a completion (`:751`) | Out of the loop and into `wait_hint()` (3.6.2). The backend keeps the time of its last post and last non-empty poll, and answers `spin` for `POLL_SPIN` after it, then `sleep` for `POLL_SLEEP`. `poll()` itself never waits |
| `deadline` checked before each post and after each poll; on timeout, `tls_abandoned.abandon()` and `return -ETIMEDOUT` | The same checks, for each request in flight, in `poll()`. A request that times out is abandoned and finished with `-ETIMEDOUT`. The others on the channel go on |
| `-EIO` from `poll()`: the library reset the QP and flushed everything posted | The flush fails **every** request in flight on the channel with `-EIO`, since none of them can complete |
| Another failure of `poll()` (`n < 0`, not `-EIO`): the plan fails and abandons what is posted | The event array says which handles completed but not which write failed. Fail every request in flight and abandon all that is posted |
| `reap_abandoned()` at the start of a plan, `-EBUSY` while any is held | In `start()`, as now: a request is refused with `-EBUSY` while this thread holds abandoned writes. Requests already in flight are not affected |
| `release_delayed()`, `note_retry_until()`, `quiesce()`, `idle()` | Unchanged. They are already thread-local and need only that the thread keeps polling |

`CUOBJ_RETRY_BUDGET` is unchanged: `start()` refuses a request whose `land_by` less now is not more than it (3.5.4), and `poll()` stops posting at `land_by` less the retry budget.

With `Deadlines::None` nothing above that concerns timeouts and abandoned writes is created (3.5.5). A request in `None` mode that has no `land_by` waits for the library, as it does today.

#### 3.4.2. `OfiBackend` (`src/rdma/ofi/rdma_ofi.h`)

Encapsulates all Libfabric (OFI) transport functionality, supporting both OSDs and clients. The library's synchronous `ofi_rma_write()` and `ofi_rma_read()` block until the writes completed or the budget ran out, so the prototype's backend has no polling loop of its own. A backend that starts a transfer and is polled needs a library that can do the same, so `ofi-rma` gains `ofi_rma_write_start()`, `ofi_rma_write_staged_start()`, `ofi_rma_read_staged_start()`, `ofi_rma_ep_advance()` and `ofi_rma_xfer_result()` (3.4.4), and `OfiBackend` calls them from `start()` and `poll()` (3.4.4.6). There is no timed-out-write bookkeeping to make passive: with `Deadlines::None` the backend passes `land_by_ns = 0`, which means no bound, so no cut-off can happen (3.4.4.7, issue 10; OI-9). The cut-off code stays in `ofi-rma`, which does not know about `Deadlines`; it just never runs.

Every libfabric provider that offers RMA writes also offers RMA reads, and the reverse, so the backend has no separate pull query: `handles(token)` covers both directions. `init()` opens the endpoint with `config_t::reads` set and then asserts `ofi_rma_ep_reads()` (`ep->reads()`), so a provider that opens write-only stops the daemon at start-up instead of failing a pull later. This is a change from the prototype, where `OSDOfi::pulls()` returned `ep && ep->reads() && handles(token)` and the planner declined pull descriptors when it was false. `ofi-rma` itself keeps its fallback to a write-only endpoint; the backend does not accept it.

**Delivery-complete writes are required.** `init()` also checks `ofi_rma_ep_delivery_complete()` (`ep->delivery_complete()`), whether the provider promises `FI_DELIVERY_COMPLETE`, and fails with `-EOPNOTSUPP` if it does not. `RDMAExecutor::init()` then does not register the backend, as it already does for any backend whose `init()` fails, and logs why; if it was the only backend, `is_available()` is false and callers use their non-RDMA path. This applies to every role. Without the promise a reply can come before its bytes are in the window, so RGW had to wait out the whole fence (`delivery_fence()`, 12 seconds at the largest lease, drain and tolerance) before every response, and `landing_reports` declined passthrough for 600 seconds and then probed again. Neither the wait nor the back-off is worth having: a transport that cannot promise this is not used. This is a change from the prototype, where `OSDOfi::init()` logged a warning (`osd_ofi.cc:230`) and went on.

With the check at start-up, a push that returns `plan_bytes(plan)` has landed, and `RDMABackend` has no `delivery_complete()` query. `CuObjBackend` has always reported true. The prototype's `RDMABackend::delivery_complete()`, `RDMAExecutor::delivery_complete(token)` and `rdma_push_result::delivery_complete` are removed, and the sink sets `LANDED` for every fully placed op (13.2). The lease and fencing design takes the same position as its R12 (`rdma-lease-and-fencing.md`).

```cpp
namespace ceph::rdma::ofi {

class OfiBackend : public RDMABackend {
public:
  OfiBackend(CephContext* cct, Deadlines deadlines, rdma_alert_t alert);
  ~OfiBackend() override;

  int init(const std::string& provider,
           const location_t& loc,
           bool lend_windows,
           Arena* arena);

  std::string_view name() const override { return "ofi"; }
  bool is_available() const override;
  bool handles(const std::string& token) const override;

  // Transfers: neither blocks (3.3.1). thread_can_transfer() is the default, true.
  start_result start(rdma_request& r) override;
  void poll(std::vector<rdma_request*>& finished) override;
  wait_advice wait_hint(const wait_limits& limits) override;   // ofi_rma_wait_hint()
  void block(std::chrono::nanoseconds max) override;           // ofi_rma_ep_wait()

  // Gather Windows & Sync
  std::optional<RDMAWindow> acquire_window(size_t size) override;
  void release_window(uint64_t id, uint64_t quarantine_ms) override;
  void window_sync() override;

  void dump_stats(ceph::Formatter* f) const override;
  void get_alerts(std::map<std::string, std::string>& alerts) const override;

private:
  CephContext* cct;
  rdma_alert_t alert;
  Arena* arena = nullptr;
  std::unique_ptr<ceph::ofi::Endpoint> ep;
  std::unique_ptr<ceph::ofi::WindowPool> windows;
  std::atomic<bool> stopped{false};
};

} // namespace ceph::rdma::ofi
```

---

#### 3.4.3. Every backend sends from arena buffers

The prototype's `OSDOobExecutor::stages_from_arena()` said whether `execute_plan()` writes data that lies in one shared arena buffer (`Arena::alloc_shared()`) from where it is, with no copy. The PG used it to decide whether to read an op's data straight into such a buffer (`osd_oob_direct_read`). Only `OSDOfi` said yes (`arena && is_available()`); `OSDCuObj` kept the default `false`, so with cuObject the data was read into an ordinary `bufferlist`.

There is no reason for a backend not to support it, so the query is removed from `RDMAExecutor`, `RDMABackend` and both backends, and the callers act as if it returned true: `PrimaryLogPG.cc:9756` and `:9845` and `ECBackend.cc:808` drop the check and keep the others (direct reads allowed, an arena, a token a backend `handles()`). This is a change from the prototype.

What it requires of each backend: `rdma_push_async()` must write data that lies in a shared arena buffer from where it is, with no copy into a staging buffer. The arena is already registered with the transport as a whole (`RDMAExecutor::init()`, 4.1).

- **`OfiBackend`** does this today: it finds the shared buffer with `Arena::hold()` and writes from it (`osd_ofi.cc:351`).
- **`CuObjBackend`** does not. `OSDCuObj::execute_plan()` takes a staging buffer from the arena (`acquire_buffer()`) and copies the data into it (`osd_cuobj.cc:584-593`), then posts the writes with the handle of the whole arena (`m_arena_handle`). A shared buffer is a slice of the same arena, so the same handle and the same kind of address should apply, and I have not run it. What changes is ownership. A staging buffer is the backend's own, so a timed-out write keeps it (`held_t`, `settle()`, 3.5.5). A shared buffer belongs to the bufferlist that holds it, so on a timeout the backend must take its own reference with `Arena::hold()` and release it when the posted writes can no longer land. See OI-12.

#### 3.4.4. The `ofi-rma` Changes

This is the largest dependency of the asynchronous executor, and it is outside this repository's design documents. `src/ofi-rma` is a separate library (its own repository, C, MIT) that this tree builds as a submodule, so we can change it: its present API is not a limit. Everything below was read in source, in `src/ofi-rma/src/endpoint.c` and `include/ofi_rma/ofi_rma.h`, and in libfabric's manual pages. None of it was run.

**Which source.** The line numbers below (`endpoint.c:N`, `ofi_rma.h`) are those of commit `729f8c5` (project version 0.4.0, "write from a staging buffer the caller filled"), the commit the submodule is at, and were checked against it while this design was merged into this document. `src/CMakeLists.txt` asks for `ofi_rma 0.4` (`find_package(ofi_rma 0.4 QUIET)`), and `src/osd/osd_ofi.cc` is written against that. A release **0.4.2** has been named as the one to build on, but no tag or branch of the upstream repository that could be read carried 0.4.1 or 0.4.2. *Not verified:* what those releases changed; if the build moves to 0.4.2, check the line numbers first (OI-17). The difference to v0.3 matters. From v0.4 the **staging memory is the OSD's arena**, not slots of the library's own: each transfer takes a buffer from `stage_alloc` (`osd_ofi.cc:85-97`, `Arena::alloc()`), and `ofi_rma_write_staged()` posts from an arena buffer the caller filled, with no copy.

##### 3.4.4.1. Verdict: it can be made asynchronous

`ofi_rma_write()`, `ofi_rma_write_staged()` and `ofi_rma_read()` are one function, `transfer()` (`endpoint.c:2481-2836`). It validates, finds the peer's address, takes the endpoint lock, takes a staging buffer, gathers the payload, posts the operations and then waits in a loop until they complete, are cut off, or the deadline passes. Nothing in it needs a thread of its own **except the wait**. What it needs between calls is already in a heap object:

- `struct plan` (`:138-171`): the operations (`ops`, allocated up front and never moved, because the provider holds their contexts), `outstanding`, `err`, `deadline`, `budget_end`, the staging buffer (`stage_off`, `stage_len`), the peer, and the cut-off flags.
- `poll_locked()` (`:1105`) completes the operations of **every** plan on the endpoint, through the `op` pointer that each completion carries. It does not care which thread polls.
- `cut_due_locked()` (`:1652`) already cuts off every plan past its deadline "on its writer's behalf", and a plan whose writer has left is retired by whoever polls next (`abandoned`, `complete_locked()` `:1080`).
- The libfabric calls do not wait: `fi_write()` and `fi_read()` return `-FI_EAGAIN` when the transmit queue is full, `fi_cq_read()` returns at once, and `fi_cancel()` is a request whose completion arrives later.

What blocks today, and what it becomes:

| # | Where | What blocks | In the asynchronous form |
|---|---|---|---|
| 1 | `get_peer()` (`:749-833`, called at `:2555`) | The address insert of a first contact: `peer_cv` until the peer is ready. Milliseconds, and up to a second for the UET reference provider (`ofi_rma.h` says so). On a `FI_THREAD_DOMAIN` domain, at most `insert_wait_ms`, then `-EBUSY` | Split. The lookup, the queued insert and the capacity refusals (`:753-793`) do not wait. The wait (`:794-832`) stays in the synchronous wrapper. A peer that is not ready makes `start` return `-EAGAIN` with **nothing taken**: no plan, no reference, no staging. The insert goes on (the comment at `:798` already says so), so a later `start` finds the peer ready. The library gets no waiting state for this |
| 2 | `lock_for_write()` (`:969-1005`) | The endpoint lock up to the deadline; on a `FI_THREAD_DOMAIN` domain also a 1 ms sleep loop while an insert holds the endpoint quiet | `lock_async()`: try the lock for at most `ASYNC_LOCK_WAIT_NS` (a new constant, 100 us). A quiet endpoint or a lock not got is `-EAGAIN`. The sleep loop stays in the wrapper |
| 3 | Staging: `stage_get_locked()` (`:1040`) and the gather (`:2626-2632`) | Not a wait. `stage_alloc` takes the arena's mutex under the endpoint lock and says `-EBUSY` when no buffer is free. The gather is a `memcpy` of up to `stage_size` (`Arena::MAX`) outside the lock; a staged write has none | Stays as it is, with nothing taken, but under its own code: `-ENOBUFS` from `start` (3.4.4.2), since `-EBUSY` is now only for the peer limits. The gather runs in `start`. A read has no scatter: `ofi_rma_read_staged_start()` reads into the caller's arena buffer (3.4.4.2), so `:2758-2769` is kept only for the synchronous `ofi_rma_read()`. The gather is CPU time on the polling thread (issue 5, 3.4.4.7) |
| 4 | The post loop (`:2655-2717`) | On `-FI_EAGAIN` it polls, drops the lock, calls `sched_yield()` and retries until the deadline (`:2673-2685`) | The plan keeps a cursor (range and offset) and stops at `-FI_EAGAIN`; a later pass resumes. The plan must now own what the loop reads: a copy of the ranges, the peer's `fi_addr_t`, and the token's `base` and `key` |
| 5 | The wait loop (`:2725-2836`) | Poller election (`d->poller`), `done_cv`, and `wait_cq()` (`:1162`): `ppoll()` on the completion queue's fd, a yield, or a sleep | Gone from the asynchronous path. One pass is `ofi_rma_ep_advance()`. How to wait between passes is advice from `ofi_rma_wait_hint()` (3.4.4.3), carried out by the caller (3.6) |
| 6 | Cut-off: `cut_off_locked()` (`:1601`), `reset_locked()` (`:1482`) | `fi_cancel()` of the plan's operations, or `fi_close()` and reopen of the endpoint, all under the endpoint lock. Tens to hundreds of milliseconds (`cutoff_cost_ms` starts at 100 and may reach 2000) | Not made asynchronous. Who runs it is a design question (3.4.4.4) |

Rows 1 to 4 are small changes. Row 5 is the point of the exercise, and row 6 needs a decision.


##### 3.4.4.2. The asynchronous API

Names are placeholders. Times are CLOCK_MONOTONIC nanoseconds, 0 for none, as `ofi_rma.h` already has them; `ceph::mono_clock` counts the same clock (`src/common/ceph_time.h:291`), so `rdma_bounds` converts without arithmetic.

```c
struct ofi_rma_xfer;                        /* opaque: one write or read, from start to result */

struct ofi_rma_bounds {
	int64_t post_by_ns;                 /* nothing is handed to the provider after this */
	int64_t land_by_ns;                 /* every operation lands, or is cut off, by this; 0: no bound */
};

/* As ofi_rma_write() and ofi_rma_write_staged(), with bounds in place of budget_ms. */
int ofi_rma_write_start(struct ofi_rma_ep *, const struct ofi_rma_token *dst, const struct iovec *iov, size_t iovcnt,
			const struct ofi_rma_range *, size_t nranges, const struct ofi_rma_bounds *,
			struct ofi_rma_xfer **out);
int ofi_rma_write_staged_start(struct ofi_rma_ep *, const struct ofi_rma_token *dst, uint64_t stage_off, uint64_t len,
			       const struct ofi_rma_range *, size_t nranges, const struct ofi_rma_bounds *,
			       struct ofi_rma_xfer **out);
/* As ofi_rma_read(), into the caller's arena buffer: the library reads the peer's window straight
 * into [stage_off, stage_off+len) of the arena that stage_alloc serves, with no staging slot of its own and
 * no scatter. The buffer is the one the caller took (`allocate_buffer()`, the same call as for a staged write).
 * `ranges[].local` are offsets in that buffer. The ranges must cover it exactly once, as for ofi_rma_read().
 * The caller keeps the buffer valid until the result. If the result is an error the buffer may be partly
 * written, and the caller discards it. */
int ofi_rma_read_staged_start(struct ofi_rma_ep *, const struct ofi_rma_token *src, uint64_t stage_off, uint64_t len,
			      const struct ofi_rma_range *, size_t nranges, const struct ofi_rma_bounds *,
			      struct ofi_rma_xfer **out);

/* One pass over the endpoint, by any thread. *seq: the number of transfers finished so far (3.4.4.3). */
void ofi_rma_ep_advance(struct ofi_rma_ep *, uint64_t *seq);

/* -EINPROGRESS, or what ofi_rma_write() would have returned. A final answer frees the transfer.
 * *posted: as in ofi_rma_write(). */
int ofi_rma_xfer_result(struct ofi_rma_ep *, struct ofi_rma_xfer *, bool *posted);

/* The caller will not ask again (shutdown, thread exit). The transfer goes on to its deadline, is cut off
 * if it needs to be, and is freed when it ends. */
void ofi_rma_xfer_abandon(struct ofi_rma_ep *, struct ofi_rma_xfer *);

/* How to wait between passes, and the wait itself (3.4.4.3). */
void ofi_rma_wait_hint(struct ofi_rma_ep *, int64_t until_ns, struct ofi_rma_wait *out);
void ofi_rma_ep_wait(struct ofi_rma_ep *, uint64_t seq, int64_t max_ns);
```

**`*_start()`** returns 0 and a transfer, or a negative errno **with nothing taken**. It makes every check of `transfer()` that needs no lock: `-EOPNOTSUPP`, `-EPROTONOSUPPORT`, `-EINVAL`, `-ERANGE`, `-E2BIG`, and `-ETIMEDOUT` when `land_by` leaves no more than the cut-off margin (`:2534-2550`). Three answers are about capacity. Only the last says "try again":

- **`-ENOBUFS` (new): the arena has no staging buffer.** `stage_alloc` said no (`stage_get_locked()`, `:1040-1061`, which passes its `-EBUSY` through). `OfiBackend` turns it into `-ENOMEM` at once, so the backend must be able to tell it from the peer limits. The request fails; the caller's fallback is inline.
- **`-EBUSY`: refused for a peer limit**, as today: `max_pending_inserts` or `max_peers` is reached (`:765`, `:783`). It is final for this request: `OfiBackend` fails it with `-EBUSY` and `started = false` (decided: not `FULL`). A later request to the same peer usually finds it inserted. The synchronous calls keep returning `-EBUSY` for the missing staging buffer too, as before: their wrappers map `-ENOBUFS` back.
- **`-EAGAIN` (new): momentary**, try at the next pass: the peer's insert is not done, the endpoint lock was not got, or an insert keeps a `FI_THREAD_DOMAIN` domain quiet.

Once a transfer exists, every outcome comes through `ofi_rma_xfer_result()`, including a failed first post.

**Buffer ownership of the staged form.** `ofi_rma_write_staged()` takes the arena buffer on every return except `-EOPNOTSUPP` and `-EFAULT`, including errors, and `stage_free`s it itself. A start that may be repeated cannot do that. `ofi_rma_write_staged_start()` takes the buffer **only when it returns 0**; for any negative return it stays with the caller. The synchronous `ofi_rma_write_staged()` keeps its contract by freeing the buffer when its start fails, as it does at `:2863-2870`.

**Buffer ownership of the staged read.** `ofi_rma_read_staged_start()` follows the rule of the staged write: it takes the buffer **only when it returns 0**, and for any negative return the buffer stays with the caller. The difference is who frees it. A staged write's buffer is the library's after `start` and it `stage_free`s it. A read's buffer is the **caller's**, since the data in it is the result, so the caller keeps its own reference as well. As for a staged write, the caller takes one more reference for the library (`Arena::hold()`, `arena_slices()`), and the library gives it back with `stage_free` when the plan retires. The buffer therefore cannot return to the arena under a posted read, however the transfer ends: an abandoned or cut-off read keeps it until the plan retires, whatever the caller does with its own reference. The library does not zero it, so an unwritten range of a failed read holds whatever was there; this is why the caller discards the buffer (below).

**What the caller keeps valid.** A push's `iov`, until the first post: `OfiBackend` keeps the request's `data` for its whole life anyway. A pull has no `iov`: the buffer it reads into is the arena buffer, held until the result. The ranges and the token are copied.

**`ofi_rma_ep_advance()`** is one pass and waits for nothing but the endpoint lock (`ASYNC_LOCK_WAIT_NS`). Under the lock it calls `poll_locked()`, timed as `:2822-2828` does (which keeps `poll_floor` and the spin window of 3.4.4.3), resumes each plan stopped at `-FI_EAGAIN`, and calls `cut_due_locked()`. A pass by one thread may complete and post the transfers of another; the **results** are still read, and their callbacks run, by the thread that owns the transfer. `*seq` is how many transfers have finished on the endpoint.

**`ofi_rma_xfer_result()`** is a cheap atomic read while the transfer is in flight. When it is done, the plan is retired (a staged read has no scatter to do). A transfer that was cut off goes as `:2734-2754`: poll once, and if cancellations are still outstanding mark the plan abandoned, so that whoever polls next retires it.

**`ofi_rma_xfer_abandon()`** needs a flag that does not exist. `abandoned` means "cut off, and its writer has left", and `cut_due_locked()` skips such plans (`:1662`). A plan whose caller leaves **before** its deadline must still be cut off at its deadline, so it gets a second flag, `orphaned`: `cut_due_locked()` still cuts it, and `complete_locked()` retires it as it does an abandoned one.

**The synchronous calls stay**, with their signatures, errors and tests (the gtests in `test_ofi_rma.cc`, and `test_c_api.c`). Each becomes a wrapper: wait for the peer as `get_peer()` does, call the same `start`, then loop on advance, result and the wait of 3.4.4.3. The version moves to 0.5, `ofi_rma.hpp` gains the matching calls, and `src/CMakeLists.txt` raises its minimum from 0.4.2 to 0.5 when `OfiBackend` starts to use them.


##### 3.4.4.3. Wait advice from `ofi-rma`

`transfer()` decides how to wait in `wait_cq()` and the election around it. That logic is the library's own and is what 3.6 asks of a backend, so it is exposed in two calls, so that the caller can do the waiting without knowing the policy:

```c
enum ofi_rma_wait_kind {
	OFI_RMA_WAIT_SPIN,    /* poll again at once, after a yield */
	OFI_RMA_WAIT_SLEEP,   /* sleep max_ns, then poll */
	OFI_RMA_WAIT_BLOCK,   /* ofi_rma_ep_wait(ep, seq, max_ns), then poll */
};
struct ofi_rma_wait { enum ofi_rma_wait_kind kind; int64_t max_ns; };
```

`ofi_rma_wait_hint()` reads atomics only: no lock, no provider call, so a backend can ask on every pass. It takes the first rule that applies:

| # | Condition | Advice | Taken from |
|---|---|---|---|
| 1 | `until_ns` or the endpoint's earliest plan deadline has passed, or a plan is stopped at `-FI_EAGAIN` (the transmit queue is full; polling is what frees it) | `SPIN` | `:2673-2685`. The deadline part is new, so that a due cut-off is not slept through |
| 2 | The completion queue has a wait fd (`cq_fd >= 0`, `open_ep()` `:1226-1236`) | `BLOCK`, for the least of 1 ms (`WAIT_MAX_NS`) and the time left; **100 us at most while a first contact is pending** (`PEER_WAIT_NS`, new), since the insert signals no fd | `:1170-1190`. The 1 ms is what lets a cut-off be noticed. No spin first: a wake on an fd is immediate, which is why `wait_cq()` ignores its `spin_until` here |
| 3 | `now < spin_until`. `spin_until` is `SPIN_TIME_NS` (200 us) after the last start, and after any pass that took a completion **or whose poll took longer than twice the shortest poll seen plus 2 us** (`POLL_BUSY_MARGIN_NS`) | `SPIN` | `:2822-2828`. The second part is for a provider that moves data only inside `fi_cq_read()`: it shows its progress in the poll time, long before a completion arrives |
| 4 | Otherwise: no wait fd, so the provider progresses only while it is polled | `SLEEP`, the least of 50 us (`WAIT_SLEEP_NS`) and the time left | `:1189-1197`. A sleep costs the kernel's timer slack on top (`osd_cuobj.cc:58-63`), so this is about 100 us, against cuObject's 5 us plus slack |

`spin_until` and `poll_floor` become fields of the endpoint (atomic), set by `start` and `advance`. In `transfer()` they are locals of the thread that is the poller.

**`ofi_rma_ep_wait(ep, seq, max_ns)` keeps the poller election, and `seq` is why.** Several threads, each with its own transfers, share one completion queue and one fd. If every one of them blocked on the fd, a thread whose completion another thread's pass had already read would sleep until its 1 ms ran out. `transfer()` avoids that now: one waiting write is the poller and blocks on the fd, and the others sleep on `done_cv`, which a finished plan broadcasts (`complete_locked()`, `:1100`), and take over if nothing polled for `POLLER_STALE_NS` (5 ms). `ofi_rma_ep_wait()` is that code made public. It returns at once if the endpoint's finished count is not `seq`, the value the caller read in its last `advance()`, which closes the race between the caller's last pass and its wait. Otherwise it elects itself poller and does `fi_trywait()` (which libfabric requires to return `FI_SUCCESS` before a native wait on the fd, since the provider may not signal it otherwise), then `ppoll()` without the lock; or, if there is a poller, waits on `done_cv` for at most `max_ns` or `POLLER_STALE_NS`. A `-FI_EAGAIN` from `fi_trywait()` means events are queued: the function yields and returns (`:1172-1181`). The fd can be closed by a cut-off while a thread is in `ppoll()` (`:1183`), so it is never handed to the caller; the wait stays inside the library.


##### 3.4.4.4. Cut-offs with nobody waiting

`land_by` is a fencing bound. A write still in flight at the deadline must be **cut off**, by cancelling it or closing the endpoint, so that it cannot land in the peer's window after the caller has given up. Today the cut-off is made by a waiting writer, or, when the scheduler left that writer idle, by **any other waiting writer or the progress thread, "on its behalf"**: `cut_due_locked()` is called from the wait loop (`:2818`, `:2830`) and from `progress_loop()` (`:1825`), and a waiting writer wakes at its own deadline (`:2813`).

With the asynchronous API **no thread waits inside the library**: the cut-off is made by whichever thread calls `ofi_rma_ep_advance()` first after the deadline. A reactor that runs a long task, or a worker busy in a callback, polls late, and the cut-off starts late with it.

**Decided: rely on the polling thread.** No watchdog is added. The executor's callers are expected to poll often enough, and a cut-off that starts late is handled by what the library already does:

- The library measures how late a cut-off ends against the budget it protects, and how long after the writes' deadline it started (`notice_delay`), and notes in its message when nothing polled the endpoint for that time (`endpoint.c:1362-1389`). A late start and a slow close are not told apart in the result: both are "late".
- `osd_oob_cutoff_late_tolerance` (`config_t::late_tolerance`) bounds it. A cut-off that ends within the tolerance is `LATE`, counted and reported. One that ends beyond it is `PAST_TOLERANCE` and raises `OOB_CUTOFF_PAST_TOLERANCE` with delivery going on, which is what the default policy `warn` does; with `disable` it is `UNSAFE` and stops the libfabric executor, and with `abort` the OSD exits (`late_fail_closed = policy != "warn"`, `osd_ofi.cc:115-116,258-260`). A cut-off whose close or cancel itself exceeds the tolerance is `UNSAFE` under every policy. `check_unsafe()` and the cluster log already report it. **That tolerance now also covers the time before the cut-off starts**, as the library already counts it; the option's description should say so.
- A poll that is later than the tolerance is therefore a violation of the tolerance, dealt with by the existing policy, and not a new failure mode. Callers keep their callbacks short in practice, but this is not enforced.

The wait advice of 3.4.4.3 helps: `ofi_rma_wait_hint()` never advises a wait that ends after the earliest plan deadline less the cut-off cost, so an idle thread wakes in time. The `progress_thread` of today is not needed for this; it stays as the library's option (`cfg.progress_thread`, set for the gather windows, `osd_ofi.cc:106`), and when it runs it also cuts off on behalf of late callers, as it does now.


##### 3.4.4.5. What changes, by function

| In `endpoint.c` | Change |
|---|---|
| `struct plan` (`:138`) | Add `state` (`POSTING`, `WAITING`, `DONE`), the post cursor, a copy of the ranges, `addr`, remote `base` and `key`, `post_by`, `orphaned`, and a pointer to the transfer's result record. A plan for `n` ranges costs `24 * n` bytes more |
| `transfer()` (`:2481`) | Split into `plan_prepare()` (the checks and the margin, `:2489-2550`, unchanged), `plan_begin()` (peer, lock, `stage_get_locked()`, plan, gather), `post_more_locked()` (the post loop without its `-FI_EAGAIN` spin), and `plan_settle_locked()` (the exits at `:2734-2836`: statistics and `plan_rate`). The synchronous calls use all four and keep the wait loop |
| `get_peer()` (`:749`) | Separate the lookup, queued insert and reference from the wait, as row 1 says |
| `lock_for_write()` (`:969`) | Add `lock_async()` beside it |
| `complete_locked()`, `retire_locked()` (`:1080`, `:1072`) | **A write's plan is retired when its last operation completes**, as an abandoned one is today (`:1096`). The transfer keeps only a small result record (`err`, a `done` flag, a `posted` flag). This frees the arena buffer at the completion, not whenever the owner next polls, and keeps a finished write from holding up a `FI_THREAD_DOMAIN` insert, which waits while `d->plans` is not empty (`insert_busy_locked()`, `:863`). A read's plan stays until its scatter |
| `cut_due_locked()` (`:1652`) | Honour `orphaned`; keep the earliest deadline in an atomic that `ofi_rma_wait_hint()` reads |
| `reset_locked()` (`:1482`) | Nothing for plans with no operation outstanding: a reset leaves them alone and they go on in the reopened endpoint (`:1501-1525`), which a plan stopped at `-FI_EAGAIN` needs. But a provider with `FI_MR_ENDPOINT` registers the staging memory again (`:1534-1570`), so `stage_mr.desc` changes: the post step reads it under the lock at each post, and the plan does not keep it |
| `wait_cq()` (`:1162`), `call_wait_hook()` (`:2460`) | The decisions move into `ofi_rma_wait_hint()` and `ofi_rma_ep_wait()`. The test hook `hooks.wait` stays in the synchronous loop |
| `progress_loop()` (`:1819`) | Calls `ofi_rma_ep_advance()` |
| `ofi_rma.h`, `ofi_rma.hpp` | The types and calls of 3.4.4.2 and 3.4.4.3. Version 0.5 |

The size is a guess: most of `transfer()` (about 350 lines) moves into the helpers, and the new code is the plan states, the entry points and the wait advice.


##### 3.4.4.6. `OfiBackend`

`OSDOfi::execute_plan()` and `execute_pull()` (`osd_ofi.cc:405-562`) become `start()` and `poll()`. The shape of a request follows what they do now:

- **A push** is one or more *legs*. Data that lies in shared buffers of the arena is written from where it is: one `ofi_rma_write_staged_start()` per buffer (`arena_slices()`, `:434-462`). Anything else is one `ofi_rma_write_start()` that copies. `start()` offers the legs in order and keeps what is accepted. A leg that gets `-EAGAIN` stays offered, and `poll()` offers it again at the next pass, so a request that waits for a peer's first contact is `STARTED` and does not hold up the requests behind it. A leg that gets `-EBUSY` fails like any other error. All the legs of a request go to one peer, so a peer limit is met by the first leg and nothing of the request is accepted.
- **A pull** is one `ofi_rma_read_staged_start()` into the arena buffer that `start()` took for it (`allocate_buffer()`, `plan_bytes(plan)` bytes, shared, `ACCESS_LOCAL`). It replaces the page-aligned destination of `osd_ofi.cc:536-539`, and so the library's own staging slot and the copy between them. The result is the same buffer, handed to the caller in `out` as cuObject does (3.4.1). **If the pull fails, the buffer is discarded:** `out` is left empty and the buffer goes back to the arena with the request. The partly written bytes are never read, so the prototype's rule that a failed pull leaves its destination untouched (`osd_ofi.cc:534`) is dropped. The buffer is held from `start()` until the write request that asked for the pull is finished, not only until the pull completes (3.4.4.7, issue 5).
- **`start()` returns `FULL` only when the endpoint is at its parallel limit of legs (3.3.1).** The limit is checked first, before any arena buffer is taken. `-ENOBUFS` is `FAILED` with `-ENOMEM`, `started = false`, and nothing taken. `-EBUSY` (a first contact refused for `max_pending_inserts` or `max_peers`) is `FAILED` with `-EBUSY`, `started = false`, and nothing taken: the push is delivered inline, or the client resends the pull inline, as today, and it does not hold up the requests behind it. Anything else that is negative and not `-EAGAIN` is `FAILED` with `started = false`.
- **`poll()`** calls `ofi_rma_ep_advance()` **once** per pass, whatever the number of requests, offers legs that are waiting, and calls `ofi_rma_xfer_result()` for each leg in flight. A request **finishes when every leg it started has ended**, each of which ends by `land_by` at the latest. The first failure is its result; legs not yet started are dropped and their arena buffers freed by the backend, which still owns them. `started` is true if any leg reports `posted`. On success `r` is `plan_bytes(plan)`.
- **`wait_hint()`** is `ofi_rma_wait_hint(ep, limits.until)`, and **`block(max)`** is `ofi_rma_ep_wait(ep, seq, max)`, where `seq` is what the last `ofi_rma_ep_advance()` of this thread returned. It is thread-local backend state.
- **Thread exit and `shutdown()`:** `ofi_rma_xfer_abandon()` for each leg in flight.

Compared with `CuObjBackend`:

- A push's data is copied before its first post, so a leg in copy mode need not keep `data` once posted; a staged leg is owned by the library after `start`. cuObject needs both until the write completes.
- A pull's destination is written by `ofi_rma_xfer_result()` on the polling thread, never by the provider. A pull that timed out can drop its destination at once; with cuObject the library reads into it, so an abandoned read pins it (3.4.1). The staging buffer of an abandoned libfabric transfer is held by the library and freed with the plan (`stage_free`).
- There is no `AbandonedWrites` for libfabric and no `-EBUSY` for "this thread holds abandoned writes".
- A cut-off that resets the endpoint fails every plan with an operation outstanding with `-ECANCELED` (`reset_locked()`, `:1512-1525`), or `-ETIMEDOUT` for the one it is for. That is the same rule as for a cuObject channel (3.4.1): every request in flight fails.

libfabric has no per-thread state, so `thread_can_transfer()` stays true.


##### 3.4.4.7. Issues found

None stops the change. Each needs a decision or a test.

| # | Issue | Effect | Handling |
|---|---|---|---|
| 1 | Nobody waits to cut a plan off (3.4.4.4) | A cut-off starts when the owner next polls, so `land_by` is weaker than in the synchronous call | **Accepted.** The polling thread is relied on; a late start is counted against `osd_oob_cutoff_late_tolerance`, and the existing policy handles a violation |
| 2 | A cut-off holds the endpoint lock for the whole `fi_cancel()`, or the `fi_close()` and reopen. Without a provider that says cancel discards (`OPT_CANCEL_DISCARDS`, `:1283`) **every** cut-off is an endpoint reset that fails every plan in flight | A reactor that needs the lock waits for it | `lock_async()`: a pass that cannot get the lock reports `-EAGAIN` and goes on. Every plan in flight fails (3.4.1), and each gets `-ECANCELED` |
| 3 | One endpoint, one lock: every thread's pass, start and result take `mtx`, and `stage_alloc` takes the arena's mutex under it | Contention grows with the number of reactors and workers | **Accepted for now: one endpoint.** Measure; if it matters, one endpoint per thread, as cuObject has one channel per thread, which needs its own design |
| 4 | One completion queue and fd for all threads | A thread blocked on the fd can miss a completion that another thread read | The election and `seq` of 3.4.4.3. Every finished plan wakes every waiter (a thundering herd of cheap passes). **Accepted with one endpoint**; one fd per thread is the other benefit of a design with an endpoint per thread |
| 5 | **A pull holds one arena buffer, for the whole write request.** A copy-mode push holds an arena buffer from `start` to its last completion. A pull reads straight into one arena buffer (3.4.4.6), which goes to the caller as the payload and is held until the write that carries it has finished (`OpRequest::oob_pulled` and the ops' `indata` keep it, and the client message throttle is charged for it until then, `oob_pull.cc:482`, `OpRequest.h:55`). Pulled data is therefore held for far longer than the transfer, by as long as the OSD takes to log, replicate and commit the write | The arena also serves `allocate_buffer()`, the gathers and the pushes. The bytes held by pulls are bounded by the client message throttle, not by the backend's parallel limit | **The arena must be large enough** for the pulled payloads of every write request in flight, as well as for the buffers of the transfers in flight (3.3.1). The pulled bytes are bounded by the client message throttle (the same limit as for inline payloads) plus the bytes of reads and gathers held at once. `oob_memory` (default 2 GiB, a startup option) must be set with that in mind, and its description should say so (not yet changed). A pull that finds the arena full fails with `-ENOMEM` and `started = false`, so the client sends the payload inline. The `memcpy` and the second buffer are gone |
| 6 | A finished plan that the owner has not collected holds its arena buffer and blocks `FI_THREAD_DOMAIN` inserts (`insert_busy_locked()`) | A busy worker starves a first contact | A write's plan is retired at completion (3.4.4.5). A read waits for its scatter, within the owner's next pass |
| 7 | `ofi_rma_ep_last_error()` is one string per endpoint | With several transfers in flight the text may belong to another | A copy in the transfer's result record at the point of failure |
| 8 | `-EBUSY` for a refused first contact is a prompt refusal today. As `FULL` it would hold up every request behind it on the thread, including those for known peers, and `max_peers` clears only when a peer goes away | None: the prompt refusal is kept | **Decided:** `FAILED` with `-EBUSY`, not `FULL` (3.3.1). Only the parallel limit is `FULL` |
| 9 | `post_by` is a fencing bound, and `start()` may be repeated many times before the first post | The check in `OfiBackend::start()` is not enough | `ofi_rma_bounds.post_by_ns` is checked by the library at each `start` and at the first post: `-ETIMEDOUT`, nothing sent |
| 10 | `NO_BUDGET` is a very long budget today (OI-9): the margin is taken off `INT64_MAX`, so no unbounded wait is seen | A deadline 292 years away and a timed lock | `land_by_ns = 0` is "none": the plan's deadline and `budget_end` are `INT64_MAX`, which `mutex_lock_until()` already treats as unbounded (`util.c:19`). This resolves OI-9 |
| 11 | The test hooks (`hooks.wait`, `hooks.pre_post`, `hooks.cancel`) assume a waiting writer | The tests for cut-off on a writer's behalf need an equivalent | Keep the hooks in the synchronous loop. New tests use a caller that polls late |


##### 3.4.4.8. Order of work in `ofi-rma`, and tests

1. **Factor, no behaviour change.** Split `transfer()` and `get_peer()` as in 3.4.4.5. The existing tests pass unchanged.
2. **Add** the plan states, `lock_async()`, the three `*_start()` calls, `ofi_rma_ep_advance()`, `ofi_rma_xfer_result()`, `ofi_rma_xfer_abandon()` and the earliest-deadline atomic. They use the helpers of step 1, so the cut-off logic is one body of code.
3. **Make the synchronous calls wrappers** over them.
4. **Add** `ofi_rma_wait_hint()` and `ofi_rma_ep_wait()`, and make the synchronous loop call them in place of `wait_cq()`'s own decisions.
5. **Tests** (`test_ofi_rma.cc` already runs `tcp` and `shm`): several transfers in flight from one thread, with results in a different order; `-ENOBUFS` with the arena exhausted, `-EBUSY` with `max_pending_inserts` first contacts under way and with `max_peers` all in use, and `-EAGAIN` with the peer not ready, each with nothing taken, and a staged buffer still the caller's; and, in the `OfiBackend` test, a request refused for a peer limit that is `FAILED` with `-EBUSY` and does not delay a request for a known peer queued behind it; a transfer past its deadline whose owner polls late, cut off by the first pass and counted as late (within the tolerance: `LATE`; beyond it: `PAST_TOLERANCE` under `warn`, `UNSAFE` under `disable` and `abort`); `ofi_rma_xfer_abandon()` of one in flight; a transfer waiting for a slow peer insert (`hooks.insert` sleeps) that reaches `post_by` and sends nothing; a read whose `iov` is untouched on failure; two threads waiting, with one finishing the other's transfer, and the other woken within a poll and not after the 1 ms; `ofi_rma_wait_hint()` never advising a wait that ends after `until_ns`; a pass that cannot get the lock returning at once while a cut-off holds it.

### 3.5. Requirements of the OSD and RGW, and How the Merged Executor Meets Them

The two callers want different things from the same transfer. This section lists each difference, says how the merged executor serves both, and says what is still open. The OSD column is `OSDCuObj` / `OSDOfi` as in the prototype; the RGW column is `RGWCuObjServer`.

#### 3.5.1. An asynchronous core and a synchronous wrapper

`rdma_push_async()` and `rdma_pull_async()` queue a request on the calling thread and return; `rdma_poll()` does the work and runs the callback (2.4). `rdma_push()` and `rdma_pull()` queue one request and poll until it has ended, and return what the prototype's blocking calls returned. Neither prototype executor returned early: `OSDCuObj::run_plan()` polled until every write completed or its deadline passed, and `RGWCuObjServer` waited inside the library call. The poll loop of the first is now the executor's, and a caller either runs it (the synchronous forms) or has its thread run it (the others).

Which form a caller uses depends on how it drives its thread:

- **An inline OSD job** calls the synchronous `rdma_push()` or `rdma_pull()` form from `run()` (11.3) and delivers its outcome to a sink.
- **An OSD job on a `Transfers` worker** calls `rdma_push_async()` or `rdma_pull_async()` from `start()`, with a callback, and goes on. The worker's loop polls and waits (11.4).
- **A Crimson job** calls `rdma_push_async()` or `rdma_pull_async()` from the reactor and awaits a future. A poller on the reactor polls (11.5, 11.6).
- **RGW** calls the synchronous form (`rdma_push()` or `rdma_pull()`) on its request thread and waits.

#### 3.5.2. Plans

| | OSD | RGW |
|---|---|---|
| Shape | Any `placement_plan`: one linear range, sparse extents, or EC-direct interleaving | One linear range, `linear_plan(remote_offset, size)` |
| Result of a failure | All-or-nothing: a plan either delivers every byte or the caller delivers the data inline | A transfer either delivers `size` bytes or fails (a short return from the library is treated as a failure by the callers, `rgw_op.cc:3138`) |
| Over 1 GiB | Each triple is split into operations of at most 1 GiB (`osd_cuobj.cc:525`) | The caller's loop splits it (`rgw_cuobj.cc:292`, `:339`) |

**The pull length comes from the plan.** `rdma_pull_async()` and `rdma_pull()` have no length argument. The façade computes `total = plan_bytes(plan)`, the size of `*out`, and checks every triple against it before the backend starts the request (the check is made in `rdma_poll()`, so a refusal reaches the callback like any other result, 3.2):

```cpp
for (const auto& t : plan) {
  // written so that local_ofs + len cannot overflow
  if (t.local_ofs > total || t.len > total - t.local_ofs) {
    return -EINVAL;     // nothing started; *started is false
  }
}
```

A triple that would read past the end of the buffer is refused whole, and no read of the plan starts. This is a change from the prototype. `execute_pull()` took the length as a separate `total`, and `pull_job::pull()` passed `p.len` for it with `linear_plan(base, p.len)`, so the two were equal by construction. The one place that compared them, `OSDCuObj::run_plan()` (`osd_cuobj.cc:531`), compared the sum of the triples with the argument, and so did not find an overlap either. `OSDOfi` did not compare them at all, but `ofi-rma` refuses a read whose ranges do not cover the destination exactly once (`-ERANGE`, `ofi_rma.h:538`), so on libfabric a gap or an overlap fails the pull.

**Overlaps are not checked.** The executor does not check that the triples are disjoint or that they cover the buffer. A malformed plan, with an overlap, leaves part of `*out` unfilled on cuObject; libfabric refuses it (`-ERANGE`). What the façade guarantees is that no read writes outside the buffer. The planners build the plans (`linear_plan` today), and the check does not replace getting them right. What the unfilled part holds is OI-13.

For `rdma_push_async()` and `rdma_push()` the façade bounds the triples the same way, against `data.length()`. `OSDCuObj::run_plan()` already did this for push and pull with the length it was given.

Both calls take a `placement_plan`, so RGW is the one-triple case of the OSD's interface and there is no second interface for it. The backend splits any triple at `MAX_RDMA_OP_SIZE`, and RGW's loop goes. A non-negative return is always the plan's total byte count (`plan_bytes(plan)`). A partial transfer is an error (OI-10).

#### 3.5.3. Data ownership: one form of each call

The prototype has two paths. The OSD's `execute_plan()` and `execute_pull()` copy through a staging buffer that the executor takes and frees. RGW's `acquire_buffer()`, `rdma_write_to_client()`, `rdma_read_from_client()` and `release_buffer()` work on a buffer that RGW takes before the HTTP headers go out, fills itself and releases by hand (`rgw_op.cc:3065`, `:3125`, `:5953-6016`, `rgw_rest_s3.cc:413`). The merged executor has one form of each call and no caller-owned buffer. RGW's buffer was an arena buffer, and a shared arena buffer from `allocate_buffer()` is the same memory, filled the same way, that frees itself.

| | Who provides the memory | Who owns it | Copies |
|---|---|---|---|
| `rdma_push_async(plan, data)` / `rdma_push(plan, data)` | The caller, who builds `data` from a buffer of `allocate_buffer()`; or BlueStore, which read into one (3.4.3) | The `bufferlist`: the buffer returns to the arena with its last reference | None. If `data` does not lie in a shared arena buffer (it was read the ordinary way), the backend copies it into an arena buffer that it takes for the call and gives back at the end |
| `rdma_pull_async(plan)` / `rdma_pull(plan)` | The executor takes a shared arena buffer of `plan_bytes(plan)` bytes and reads into it | The caller, through `rdma_completion::out` (`*out` of `rdma_pull()`): the buffer returns to the arena with its last reference | None, on either backend. The read lands in the arena buffer that `*out` holds, so a pull holds one buffer and not two (3.4.4.2, `ofi_rma_read_staged_start()`). A pull that fails may leave the buffer partly written; the executor discards it and the result is left empty, so no caller sees it |

Allocation can fail, and the two calls say how: `-ENOMEM`, before anything starts, as the result of `rdma_push_async()` / `rdma_push()` when it has to stage and of `rdma_pull_async()` / `rdma_pull()` always, with `started` false. The arena buffer is taken when the transfer starts (3.3.1), not when it is queued. A caller that needs to know before it commits, as RGW's GET does before its headers go out, takes its buffer first with `allocate_buffer()`, whose empty result means no RDMA for this request (3.2, OI-8). The prototype's `OSDOfi::execute_pull()` returned `-E2BIG` for a pull larger than `Arena::MAX`; it is `-ENOMEM` now, since `Arena::alloc_shared_ptr()` returns an empty buffer for it.

**Deadlines.** With `Deadlines::Enforced` a timed-out transfer may leave writes posted that still read or write a buffer, and the executor has to keep that buffer (3.5.5). A caller-owned buffer that the executor did not control would be a limit here, since the executor could not keep it (OI-11), and so there is none. A buffer is always shared, so the backend takes a reference with `Arena::hold()` when it must keep the buffer past the call, whoever allocated it (OI-12), and the caller's own reference can go at once.

#### 3.5.4. Deadlines: an initialisation option

`RDMAExecutor::init()` takes `Deadlines::Enforced` or `Deadlines::None` (4.1). It is the same for every backend of the process and cannot change afterwards.

| | `Deadlines::Enforced` (OSD) | `Deadlines::None` (RGW) |
|---|---|---|
| Bounds | `land_by` is set. `NO_BUDGET` to a synchronous call returns `-EINVAL` | `rdma_bounds` are ignored (3.1). A synchronous caller may pass `NO_BUDGET` or leave the default |
| Before starting | A request whose `post_by` has passed, or whose `land_by` less now is no larger than the retry budget, is refused with `-ETIMEDOUT`, with nothing staged (`CUOBJ_RETRY_BUDGET`, `osd_cuobj.cc:550`); `ofi-rma` refuses one too small for a cut-off | No check |
| While waiting | Stops posting and waiting at `budget` less the retry budget (cuObject), or at the cut-off time `ofi-rma` computes (libfabric) | Waits for every write to complete or for the library to report an error |
| Possible results | Bytes, or an errno that includes `-ETIMEDOUT`, `-EBUSY` (`channel_busy`), `-ECANCELED` and `-ENOTRECOVERABLE` | Bytes, or an errno from the library. No `-ETIMEDOUT` from the executor, no `-EBUSY` from `channel_busy`, no `-ENOTRECOVERABLE` |
| libfabric | `ofi_rma_bounds` passed to `ofi_rma_*_start()` (3.4.4.2) | `land_by_ns = 0`: no bound (3.4.4.7, issue 10; OI-9) |
| Machinery created | `AbandonedWrites` (cuObject). Libfabric: `ofi-rma` always has its cut-off and tolerance code, and it runs only on a budget that ends | None created. The libfabric code is present but never reached (OI-9) |

#### 3.5.5. Timed-out writes: only where there is a deadline

Only a deadline makes a caller stop waiting for a write that is still posted. In `Deadlines::None` the executor does not stop waiting, so there is nothing to recover. The cuObject recovery code is therefore created only for `Deadlines::Enforced`, and a `Deadlines::None` executor is passive towards it:

| Machinery (from `osd_cuobj.cc`) | `Enforced` | `None` |
|---|---|---|
| `tls_abandoned`: buffers held after a plan timed out, with their handle ranges (`oob_abandoned.h`) | Created | Not created. `m_timed_out` is null |
| `credit_abandoned()`: a completion that belongs to an earlier plan | Called when a poll returns a handle that is not this plan's | Never called: there is no earlier plan whose writes are posted |
| `reap_abandoned()` at the start of a plan, and in `idle()` | Runs, and returns `-EBUSY` while any are held | Not called |
| `tls_delayed` and `release_delayed()`: a buffer kept for `CUOBJ_RETRY_BUDGET` after a failed submission | Used | See OI-7 |
| `note_retry_until()` and `quiesce()`: shutdown waits until no retry can land | Waits | Returns at once: no deadline set one |
| `drop_abandoned()` on `-EIO`: the channel was reset, everything posted was flushed | Releases what was held | Nothing was held |
| Handle numbering (`m_next_handle`) | Each write carries a unique async handle, so a late completion can name its request (several requests share a channel, 3.4.1) | Used in both modes, since the lookup of 3.4.1 needs it. Whether RGW could keep the library's blocking form instead is OI-6 |

Code in the shared backend tests `m_timed_out` once and does nothing when it is null. The `Deadlines::None` path never allocates, takes a lock, or reads a thread-local that belongs to the timed-out-write machinery.

#### 3.5.6. Outcome

| | OSD | RGW |
|---|---|---|
| What the caller needs | Whether any write was started (the window must be fenced if so), whether the data landed, and why it failed | Whether the transfer completed in full or failed |
| Return value | `rdma_completion::r` (the synchronous calls return it): `plan_bytes(plan)` or a negative errno | The same |
| `started` | `rdma_completion::started` (the `bool*` of the synchronous calls), set when any write was handed to the transport. The job uses it for `push_declined` and the `DECLINED` flag | Not read. The synchronous call is given `nullptr` |
| Landed | A push that returned `plan_bytes(plan)` has landed: every backend has promised delivery-complete writes since initialisation (3.4.2). The job's sink combines the return value and `started` into the result (13.2) | `r == plan_bytes(plan)` |

The merged executor has one result shape, `rdma_completion`. The OSD uses every field, and RGW uses the byte count. No `started` is needed for RGW because the question it answers (does the client's window need fencing) is the OSD's lease and fence rule.

#### 3.5.7. What each caller still does itself

| | OSD | RGW |
|---|---|---|
| Choosing the thread | `Transfers` and `inline_only()` (11.3) | The request thread |
| Channel unavailable | Plans are refused with `-EIO` (`osd_cuobj.cc:563`) and the data goes inline | `allocate_buffer(size, token)` returns an empty buffer, because `thread_can_transfer()` is false, and the request is served over HTTP (`rgw_cuobj.cc:239`, OI-8). The transfer calls still return `-EIO` for a thread that lost its channel since |
| Counters | `m_plans_started` and the others in `dump_stats()` | The same set, minus the timed-out counters, which stay zero |

### 3.6. Waiting: Synchronous Wrappers and the Pacing Logic

The decision to yield, sleep or block lives in one function, `RDMAExecutor::rdma_wait()`, called by the two synchronous wrappers and by the OSD worker loop. **How to wait is not the same for every backend**, so `rdma_wait()` holds no constants. It asks the backends that have work on the thread, and carries out their advice.

#### 3.6.1. The two backends wait differently

The prototype's constants are cuObject's (`osd_cuobj.cc:54-65`). `ofi-rma` has its own logic, which grew around libfabric's providers (`endpoint.c:26-69`, `:1162-1198`, `:2725-2836`):

| | cuObject (`run_plan()`, `osd_cuobj.cc:642-792`) | `ofi-rma` (`transfer()`, wait loop) |
|---|---|---|
| Who polls | Each plan polls the thread's own channel | **One waiting write, the poller, polls the completion queue for every plan on the endpoint.** The others sleep on `done_cv` and take over if nothing polled for 5 ms (`POLLER_STALE_NS`) |
| Wake source | None: polling only | The completion queue's **wait fd**, when the provider has one (`open_ep()`, `:1226`). `fi_trywait()` must say it is safe before the block; if events are queued the write polls again at once. The block is `ppoll()` on the fd for at most 1 ms (`WAIT_MAX_NS`), so that a cut-off is noticed |
| Spin, then sleep | Yield for 50 us (`POLL_SPIN`) after the start or the last poll that returned events, then sleep 5 us (`POLL_SLEEP`) | Only without a wait fd (manual progress): yield for 200 us (`SPIN_TIME_NS`), then sleep 50 us (`WAIT_SLEEP_NS`) |
| What counts as a sign of work | A poll that returned events | A completion, **or a poll that took clearly longer than an idle one** (more than twice the shortest poll seen, plus 2 us). A provider that moves data only inside `fi_cq_read()` shows its progress in the poll time, long before the write completes |
| Bound on any one wait | None needed (5 us) | The time left to the plan's deadline, and 1 ms on the fd |

Three consequences:

1. **One pair of constants is wrong for libfabric.** Which wait to use depends on the provider (does it have a wait fd? does it progress only when polled?), which only `ofi-rma` knows.
2. **A block on the completion queue's fd is a third kind of wait**, beside "yield" and "sleep", and with several threads on one endpoint it needs an election (3.4.4.3).
3. **The sign of work is measured inside the backend** (a completion, or the poll's duration against its floor). The façade sees only "a callback ran", which is too late and too coarse. `rdma_poll()` therefore no longer reports progress.

#### 3.6.2. `RDMABackend::wait_hint()` and `block()`

The types `wait_kind`, `wait_advice` and `wait_limits` are in 3.1.

```cpp
// In RDMABackend (after poll(), 3.3.1):

/// Called by rdma_wait() for a backend that has a request queued or in flight
/// on this thread. Says how to wait before the next pass. Never blocks. The
/// backend keeps its own sign of work, updated in start() and poll(), so the
/// caller does not report progress.
virtual wait_advice wait_hint(const wait_limits& limits) = 0;

/// Only for wait_kind::block. Waits for the transport to have something, for at
/// most `max`. May return early. Default: sleep for `max`.
virtual void block(std::chrono::nanoseconds max);
```

| Backend | `wait_hint()` | `block()` |
|---|---|---|
| `CuObjBackend` | `spin` while `now` is less than `POLL_SPIN` (50 us) after the last post or the last `poll()` that returned events; then `sleep` for `POLL_SLEEP` (5 us). The values and rule of `osd_cuobj.cc:58-65`, moved out of the loop | Not used |
| `OfiBackend` | `ofi_rma_wait_hint()`, the four rules of 3.4.4.3 | `ofi_rma_ep_wait()` |

Every advice is cut down to `limits.cap` and to the time left to `limits.until`: whatever a backend returns, a wait never runs past the earliest bound of the thread's requests, or past what the caller allows.

**Several backends on one thread** (rare: a process that uses cuObject and libfabric both). `rdma_wait()` asks each backend that has work and combines:

1. Any `spin` makes the answer `spin`.
2. Otherwise, if only one backend has work, its advice is followed, `block` included.
3. Otherwise the answer is a `sleep` of the shortest `max`, and a `block` counts as a `sleep` of its `max` capped at 50 us, since a thread cannot block on two things.

```cpp
// In RDMAExecutor (3.2):
static void RDMAExecutor::rdma_wait(std::chrono::nanoseconds cap = std::chrono::nanoseconds::max()) {
  auto* ts = thread_state();
  if (!ts || !ts->has_work()) return;
  const wait_limits lim{ts->earliest_bound(), cap};   // the façade holds every request's bounds
  switch (const auto a = combine(ts, lim); a.kind) {  // limited to lim, as above
  case wait_kind::spin:  std::this_thread::yield(); break;
  case wait_kind::sleep: std::this_thread::sleep_for(a.max); break;
  case wait_kind::block: a.backend->block(a.max); break;
  }
}
```

**What a caller's `cap` is for.** The OSD worker loop of 11.4 also has to notice a new job in its queue, and no fd of the completion queue says so. It passes a small `cap` (`JOB_POLL_CAP`, 50 us as a start) while it is not stopping, and `nanoseconds::max()` when it is, since a worker takes every job that is waiting and has nothing else to look for then. A synchronous caller has nothing else to watch and passes none. A Crimson poller does not wait: the reactor decides (11.5). How a worker could be woken for a job while it blocks on a completion fd, without that cap, is not done: the cap is the decision for now (waking the worker by an `eventfd` that `block()` waits on with the completion fd is the alternative, if measurement asks for it).

```cpp
ssize_t RDMAExecutor::rdma_push(const std::string& key, const std::string& token,
                                const placement_plan& plan, const ceph::buffer::list& data,
                                std::chrono::milliseconds budget, bool* started) {
  rdma_completion res;
  bool finished = false;
  rdma_push_async(key, token, plan, data, bounds_from(budget),
                  [&](rdma_completion&& c) { res = std::move(c); finished = true; });
  while (!finished) {
    const bool busy = rdma_poll();
    if (finished) break;
    ceph_assert(busy);               // a request that is lost would hang here forever
    rdma_wait();                     // the backends say how
  }
  if (started) *started = res.started;
  return res.r;
}
// rdma_pull(): the same with rdma_pull_async() and `*out = std::move(res.out)`.
```

- The callback captures the stack by reference. That is safe because the callback can run only inside `rdma_poll()` on this thread (2.4, rule 4), and the loop does not leave until it has run.
- The wrapper waits for **its own** request, not for `rdma_poll()` to return false. If the thread has other requests queued, their callbacks run too, and the wrapper does not wait for them.
- `bounds_from(budget)` is `{post_by = max, land_by = now + budget}`, or both `max` for `NO_BUDGET`. The façade's `-EINVAL` rule for `NO_BUDGET` with `Deadlines::Enforced` (3.5.4) is applied here, in the wrapper, and delivered as the result.
- The `ceph_assert(busy)` is a check on the backends: every request ends by an error or its deadline, so `rdma_poll()` cannot return false before the callback has run.

`rdma_wait()` is a function of the executor, not of a backend, so a caller with its own loop can use it. The OSD worker does (11.4). The three decisions of 3.6.1 stay in the backend: the executor never learns what a "sign of work" is, whether there is a wait fd, or why a provider needs polling.

---

## 4. Unified Initialization Flow

### 4.1. Static Initialization Workflow

The initialization logic previously duplicated across `OSD::init()`, `OSDService`, and `rgw_appmain.cc` / `RGWCuObjServer::init()` is unified into `RDMAExecutor::init()`. Three options decide what is built, and they are independent:

| Option | Values | Decides |
|---|---|---|
| `role` | `Role::OSD`, `Role::Client` | Whether `Transfers` (the job queue and workers) and the gather memory lending are created |
| `transfers` | `true` (default), `false` | For `Role::OSD`: whether `Transfers` is created. Crimson passes `false`: it does not build `Transfers` |
| `deadlines` | `Deadlines::Enforced`, `Deadlines::None` | Whether the backends enforce a budget on a transfer, and so whether the timed-out-write machinery exists (3.5) |

`Deadlines` is fixed at `init()` and is not changed afterwards. The OSD passes `Enforced`, because its budget comes from the pool lease and drain. RGW passes `None`. `init()` returns `-EINVAL` for `Role::OSD` with `Deadlines::None`, since the OSD's fencing rules (`rdma-lease-and-fencing.md`) rely on the budget being enforced.

```
                          RDMAExecutor::init(cct, options{role, deadlines, ...}, alert)
                                                 │
                                                 ▼
                                   Read Config & Transport Options
                             (oob_cluster_transport, oob_client_transports)
                                                 │
                                                 ▼
                                   Resolve RDMA Network Location
                                 (IP, Interface, RDMA Device, GID)
                                                 │
                                                 ▼
                                Allocate & Map RDMAMemoryArena
                                 (buddy allocator for buffers)
                                                 │
                         ┌───────────────────────┴───────────────────────┐
                         ▼                                               ▼
               Initialize CuObjBackend                        Initialize OfiBackend
              (Register Arena with NIC;                      (Open OFI Endpoint/Domain;
               pass Deadlines)                                pass Deadlines)
                         │                                               │
                         └───────────────────────┬───────────────────────┘
                                                 │
                                                 ▼
                                        Role == Role::OSD ?
                                                 │
                                ┌────────────────┴────────────────┐
                             Yes│                                 │No (Client/RGW)
                                ▼                                 ▼
                     Setup Gather Windows Pool              Skip Window Pool; create
                     Start Transfers (job queue,            no Transfers: callers use synchronous forms
                     only if opts.transfers)
                                │                                 │
                                └────────────────┬────────────────┘
                                                 │
                                                 ▼
                                   Mark RDMAExecutor Available
```

### 4.2. Caller Initialization Examples

#### In OSD Initialization (`src/osd/OSD.cc`):
```cpp
// Replaces lines 4310-4440 of OSD.cc. Executors have a deadline, and
// transfers run as jobs (2.1):
int r = ceph::rdma::RDMAExecutor::init(
    cct,
    {.role = ceph::rdma::Role::OSD,
     .deadlines = ceph::rdma::Deadlines::Enforced,
     .fallback_ip = client_messenger->get_myaddrs().front().ip_only_to_str()},
    [this](const std::string& m) { if (clog) clog->error() << m; });
if (r < 0) {
  dout(1) << "RDMA execution subsystem not available: " << cpp_strerror(r) << dendl;
}
```

#### In RGW Main Initialization (`src/rgw/rgw_appmain.cc`):
```cpp
// Replaces lines 629, 753-760 of rgw_appmain.cc. No deadline, and no jobs:
// request threads call the synchronous forms and block (2.1):
int r = ceph::rdma::RDMAExecutor::init(
    dpp->get_cct(),
    {.role = ceph::rdma::Role::Client,
     .deadlines = ceph::rdma::Deadlines::None});
if (r < 0) {
  dout(1) << "RDMA client acceleration not active: " << cpp_strerror(r) << dendl;
}
```

#### In New Clients (NVMeGW, CephFS / Ganesha):
```cpp
// Single-line initialization in any new client daemon (a client has no
// deadline unless it asks for one):
ceph::rdma::RDMAExecutor::init(
    cct, {.role = ceph::rdma::Role::Client,
          .deadlines = ceph::rdma::Deadlines::None});
```

---

## 5. Token Routing & Method Mapping

### 5.1. Target Naming Adjustments

The core `RDMAExecutor` API names have been adjusted to ensure that public synchronous interfaces called by external clients like RGW are as clean and concise as possible, while the asynchronous internal-only execution functions are clearly identified as such. When implementing this design, perform the following API renaming:

1. **Asynchronous APIs (Internal)**: Rename the originally proposed asynchronous functions `rdma_push()` and `rdma_pull()` to `rdma_push_async()` and `rdma_pull_async()`. These are internal APIs used primarily by the RDMA component and background job executors.
2. **Synchronous APIs (External)**: Rename the originally proposed synchronous wrapper functions `rdma_push_sync()` and `rdma_pull_sync()` to `rdma_push()` and `rdma_pull()`. These are the primary clean external APIs called by clients like RGW.

During implementation, references to the existing prototype functions (`OSDOobExecutor::execute_plan` / `OSDOobExecutor::execute_pull` and `RGWCuObjServer::rdma_write_to_client` / `RGWCuObjServer::rdma_read_from_client`) must be mapped to these final name structures, ensuring the prototype's original names are referenced cleanly for baseline comparison.

### 5.2. Naming & Method Consolidation

| Existing Method / Identifier | New Method / Identifier | Class Owner | Notes |
|---|---|---|---|
| `OSDOobExecutor::execute_plan(key, token, data, plan, ...)` | `RDMAExecutor::rdma_push_async(key, token, plan, data, ...)` / `RDMAExecutor::rdma_push(key, token, plan, data, ...)` | `RDMAExecutor` / `RDMABackend` | Write of a `bufferlist` by placement plan. `rdma_push_async()` queues it and delivers the outcome to a callback; `rdma_push()` has the blocking form. **Argument order changed:** `plan` now comes before `data`, to match `rdma_pull_async()`. In the OSD it is called only from a job (2.1) |
| `OSDOobExecutor::execute_pull(key, token, plan, total, out, ...)` | `RDMAExecutor::rdma_pull_async(key, token, plan, bounds, done)` / `RDMAExecutor::rdma_pull(key, token, plan, out, ...)` | `RDMAExecutor` / `RDMABackend` | Read by placement plan; the result is a new shared arena buffer, in `rdma_completion::out` or `*out`. The `total` argument is gone: the length is `plan_bytes(plan)`, and the façade checks each triple against it (3.5.2). In the OSD it is called only from a job (2.1) |
| `RGWCuObjServer::rdma_read_from_client(key, buf, remote_offset, size, descr)` | `RDMAExecutor::rdma_pull(key, descr, linear_plan(remote_offset, size), &out)` | `RDMAExecutor` / `RDMABackend` | Same call as the OSD's: one linear range. RGW no longer supplies the buffer, and gets it in `out` |
| `RGWCuObjServer::rdma_write_to_client(key, buf, remote_offset, size, descr)` | `RDMAExecutor::rdma_push(key, descr, linear_plan(remote_offset, size), data)` | `RDMAExecutor` / `RDMABackend` | Same call as the OSD's: one linear range. `data` is a list of the buffer RGW filled |
| `RGWCuObjServer::acquire_buffer(size)` | `RDMAExecutor::allocate_buffer(size, token)` | `RDMAExecutor` | Arena allocation. Returns a `buffer::ptr`, empty when the thread cannot do RDMA (`RDMABackend::thread_can_transfer()`, OI-8) or the arena has no buffer of that size |
| `RGWCuObjServer::release_buffer(...)` | None | | The last reference to the `buffer::ptr` frees the buffer. RGW's six release calls and the `~RGWGetObj_ObjStore_S3()` cast go |
| `RGWCuObjServer::is_available()` (per thread) | `RDMABackend::thread_can_transfer()`, through `allocate_buffer()` | `RDMABackend` | The per-thread check of OI-8 |
| `Arena::alloc_shared_ptr(...)` | `RDMAExecutor::allocate_buffer(size, token)` | `RDMAExecutor` | The same call as RGW's buffer. BlueStore reads into it, with an empty token (3.2) |
| `OSDOobExecutor::acquire_window(...)` | `RDMAExecutor::acquire_gather_window(...)` | `RDMAExecutor` | EC shard push gather window allocation |
| `OSDOobExecutor::release_window(...)` | `RDMAExecutor::release_gather_window(...)` | `RDMAExecutor` | EC shard push gather window return |
| `OSDService::oob_executor_for(token)` | `RDMAExecutor::backend_for(token)` | Internal `RDMAExecutor` | Static backend routing by token |
| `OSDService::oob_puller_for(token)` | `RDMAExecutor::handles(token)` | `RDMAExecutor` | No separate pull routing: the backend that handles a token does both push and pull |
| `RGWCuObjServer::parse_rdma_descriptor_size()` | `RDMAExecutor::parse_token_size()` | `RDMAExecutor` | Generic token size parser |
| `RGWCuObjServer::RDMABufEntry`, `OSDCuObj::BufEntry` | `ceph::rdma::RDMABufferEntry` | `src/rdma/rdma_types.h` | Descriptor of a buffer that has its own registration. Internal to the executor and the backends: callers hold a `buffer::ptr` |
| `OSDOobExecutor::window_t` | `ceph::rdma::RDMAWindow` | `src/rdma/rdma_types.h` | Unified gather window descriptor |
| `oob` naming everywhere | `rdma` | Whole subsystem | Subsystem naming consistency |

### 5.3. Execution Data Structures & Scheduler Kick Renamings

To establish consistent, unambiguous naming between the RDMA Write (Read Delivery / Push) and RDMA Read (Write Payload / Pull) pipelines, the following renamings will be performed in the implementation:

| Prototype Entity | Target Redesign Name | Scope / Header | Purpose & Function |
|---|---|---|---|
| `placement_plan` | `rdma_placement_plan` | `src/rdma/rdma_placement.h` | Direction-agnostic vector of `<local_ofs, client_ofs, len>` triples. |
| `read_push` | `rdma_push_plan` | `src/rdma/rdma_read_delivery.h` | Per-op plan container for RDMA Write push (data, token, bounds, layout). |
| `push_job` | `rdma_push_job` | `src/rdma/rdma_read_delivery.h` | Transfer worker job unit executing an RDMA Write push for one op. |
| `xfer_job` | `rdma_job` | `src/rdma/rdma_xfer.h` | Base abstract job interface for transfer thread pool queue items. |
| `oob_reply` | `rdma_push_results` | `src/rdma/rdma_read_delivery.h` | Atomic join tracker collecting completions of all write push jobs in a request. |
| `PGOobReadKick` | `PGRdmaPushKick` | `src/osd/scheduler/OpSchedulerItem.h` | Scheduler queue item kicked when RDMA Write pushes complete to dissolve read fence. |
| `pull_op` | `rdma_pull_plan` | `src/rdma/rdma_pull.h` | Per-op plan descriptor for RDMA Read pull (token, base offset, length). |
| `pull_job` | `rdma_pull_job` | `src/rdma/rdma_pull.h` | Transfer worker job unit executing RDMA Read pulls for a write request. |
| `pull_set` | `rdma_pull_results` | `src/rdma/rdma_pull.h` | Stateful tracker holding fetched buffers, parking state, and waiter kicks. |
| `PGOobPullKick` | `PGRdmaPullKick` | `src/osd/scheduler/OpSchedulerItem.h` | Scheduler queue item kicked when RDMA Read pulls complete to unpark write op. |

---

## 6. Source File Hierarchy & Mapping

All files listed in the OOB section of `rdma.md` and RGW cuobj files are relocated into the new `src/rdma/` hierarchy:

```
src/rdma/
├── CMakeLists.txt                         # Subsystem build definitions
├── rdma_executor.h / rdma_executor.cc     # Unified RDMAExecutor façade
├── rdma_backend.h                         # Pure virtual RDMABackend base interface
├── rdma_types.h                           # Common types (RDMABufferEntry, RDMAWindow, Role, rdma_completion, rdma_bounds)
├── rdma_request.h                         # rdma_request, start_result, per-thread state (3.3.1, 3.2.3)
├── rdma_arena.h / rdma_arena.cc           # Memory Arena & buddy allocator
├── rdma_config.h / rdma_config.cc         # Transport options & GID/NIC resolution
├── rdma_token.h / rdma_token.cc           # Token serialization and format parsing
├── rdma_placement.h / rdma_placement.cc   # Placement plans & triples
├── rdma_xfer.h / rdma_xfer.cc             # Transfers: per-worker inboxes and thread pool (Role::OSD, classic only)
├── rdma_pull.h / rdma_pull.cc             # Pulled write orchestration & parking
├── rdma_read_delivery.h / .cc             # Read push planning & delivery logic
├── rdma_direct_read.h                     # Bluestore direct-to-arena read integration
├── rdma_direct_read_cacher.h              # Page cache bypass & pinning helpers
├── cuobj/                                 # cuObject Backend Implementation
│   ├── rdma_cuobj.h / rdma_cuobj.cc       # CuObjBackend class (merged OSD & RGW)
│   ├── rdma_dc_target.h / .cc             # CuObjDcTarget (DCT endpoint management)
│   └── rdma_abandoned.h                   # CuObjAbandoned (timed-out plan tracking; Deadlines::Enforced only)
└── ofi/                                   # Libfabric Backend Implementation
    ├── rdma_ofi.h / rdma_ofi.cc           # OfiBackend class (OSD & RGW)
    ├── ofi_rma.h                          # OFI endpoint & RMA engine
    └── ofi_rma_fwd.h                      # OFI forward declarations
```

### 6.1. File Migration Table

| Existing Source File | New Source File | Component / Scope |
|---|---|---|
| `src/osd/oob_executor.h` | `src/rdma/rdma_executor.h`<br>`src/rdma/rdma_backend.h` | Common RDMA Subsystem |
| `src/rgw/rgw_cuobj.h`<br>`src/rgw/rgw_cuobj.cc` | *Eliminated* (Merged into `RDMAExecutor` and `CuObjBackend`) | RGW / RDMA Subsystem |
| `src/osd/osd_cuobj.h`<br>`src/osd/osd_cuobj.cc` | `src/rdma/cuobj/rdma_cuobj.h`<br>`src/rdma/cuobj/rdma_cuobj.cc` | cuObject Backend |
| `src/osd/osd_dc_target.h`<br>`src/osd/osd_dc_target.cc` | `src/rdma/cuobj/rdma_dc_target.h`<br>`src/rdma/cuobj/rdma_dc_target.cc` | cuObject Backend |
| `src/osd/oob_abandoned.h` | `src/rdma/cuobj/rdma_abandoned.h` | cuObject Backend |
| `src/osd/osd_ofi.h`<br>`src/osd/osd_ofi.cc` | `src/rdma/ofi/rdma_ofi.h`<br>`src/rdma/ofi/rdma_ofi.cc` | OFI Backend |
| `src/common/ofi_rma.h` | `src/rdma/ofi/ofi_rma.h` | OFI Backend |
| `src/common/ofi_rma_fwd.h` | `src/rdma/ofi/ofi_rma_fwd.h` | OFI Backend |
| `src/common/oob_arena.h`<br>`src/common/oob_arena.cc` | `src/rdma/rdma_arena.h`<br>`src/rdma/rdma_arena.cc` | Common RDMA Subsystem |
| `src/common/oob_config.h`<br>`src/common/oob_config.cc` | `src/rdma/rdma_config.h`<br>`src/rdma/rdma_config.cc` | Common RDMA Subsystem |
| `src/common/rdma_token.h`<br>`src/common/rdma_token.cc` | `src/rdma/rdma_token.h`<br>`src/rdma/rdma_token.cc` | Common RDMA Subsystem |
| `src/osd/oob_placement.h`<br>`src/osd/oob_placement.cc` | `src/rdma/rdma_placement.h`<br>`src/rdma/rdma_placement.cc` | Common RDMA Subsystem |
| `src/osd/oob_xfer.h`<br>`src/osd/oob_xfer.cc` | `src/rdma/rdma_xfer.h`<br>`src/rdma/rdma_xfer.cc` | Common RDMA Subsystem |
| `src/osd/oob_pull.h`<br>`src/osd/oob_pull.cc` | `src/rdma/rdma_pull.h`<br>`src/rdma/rdma_pull.cc` | Common RDMA Subsystem |
| `src/osd/oob_read_delivery.h`<br>`src/osd/oob_read_delivery.cc` | `src/rdma/rdma_read_delivery.h`<br>`src/rdma/rdma_read_delivery.cc` | Common RDMA Subsystem |
| `src/osd/oob_direct_read.h` | `src/rdma/rdma_direct_read.h` | Common RDMA Subsystem |
| `src/osd/oob_direct_read_cacher.h` | `src/rdma/rdma_direct_read_cacher.h` | Common RDMA Subsystem |

---

## 7. Migration & Integration Strategy

### 7.1. RGW Integration (Before vs. After)

RGW calls the synchronous forms directly, on its own request thread, and blocks until the transfer is done (2.1). It uses no jobs, no `Transfers`, and no budget. The calls are the prototype's blocking calls under new names; nothing else about RGW's use changes.

#### Before (RGW Staged PUT / GET with `RGWCuObjServer`):
```cpp
// Old RGW PUT operation (rgw_op.cc:5953-6016):
auto* cuobj = RGWCuObjServer::get_instance();
auto* buf = cuobj->acquire_buffer(content_length);   // null: no channel, or no memory
ssize_t r = cuobj->rdma_read_from_client(key, buf, remote_offset, size, rdma_descr);
// ... every error path, and the end, calls:
cuobj->release_buffer(buf);

// Old RGW GET operation (rgw_op.cc:3065-3125): the buffer is taken before the
// headers go out, filled piece by piece, written once, and released by hand
// (a void* member, cast back in rgw_rest_s3.cc:413).
rdma_buf = cuobj->acquire_buffer(total_len);
// ... rdma_stage(): bl.begin(ofs).copy(len, buf->ptr + rdma_buf_offset)
ssize_t r = cuobj->rdma_write_to_client(key, entry, 0, rdma_buf_offset, rdma_token);
cuobj->release_buffer(entry);
```

#### After (RGW Staged PUT / GET with `RDMAExecutor`):

The calls need no buffer handle and no release, and the same two calls serve both transports. `allocate_buffer()` is the check that this thread can do RDMA (OI-8).

```cpp
// New RGW PUT operation (Transport Agnostic: Works with both cuObject and Libfabric!).
// Where the PUT is decided to be staged (rgw_op.cc:5923, "is_available()" today):
// ask whether this thread can do RDMA for this token, and whether the arena has
// room. The probe's buffer goes back at once.
if (!ceph::rdma::RDMAExecutor::handles(rdma_descr) ||
    !ceph::rdma::RDMAExecutor::allocate_buffer(window_size, rdma_descr).length()) {
  return -ENOTSUP; // fallback to inline HTTP, or 503 (rgw_op.cc:5954)
}
// one linear range: the buffer from its start, the window from remote_offset.
// No budget: the executor was created with Deadlines::None (3.5).
ceph::buffer::list in;
ssize_t r = ceph::rdma::RDMAExecutor::rdma_pull(
    key, rdma_descr, ceph::rdma::linear_plan(remote_offset, size), &in);
if (r != static_cast<ssize_t>(size)) {
  // -ENOMEM: the arena filled since the probe (503). Otherwise delivered in
  // full or failed; there is no timeout outcome (3.5).
  // Whether a failed call can leave a write posted is OI-6 and OI-7.
}
// The existing chunk loop copies from `in` into one bufferlist for each chunk
// (rgw_op.cc:5997), as it does from the buffer today, and `in` frees the
// buffer when it goes out of scope, on every path.
```

```cpp
// New RGW GET operation. Before the headers go out (rgw_op.cc:3065): the one
// place where RGW must know that a buffer exists. `rdma_buf` becomes a
// ceph::buffer::ptr member, in place of the void*.
rdma_buf = ceph::rdma::RDMAExecutor::allocate_buffer(total_len, rdma_token);
if (!rdma_buf.length()) {
  // this thread cannot do RDMA, or the arena is full: serve the body over HTTP
}
// rdma_stage() copies into it, as before: bl.begin(ofs).copy(len, rdma_buf.c_str() + off)
// At the end (rgw_op.cc:3122):
ceph::buffer::list out;
out.append(rdma_buf);                      // shares the memory, no copy
ssize_t r = ceph::rdma::RDMAExecutor::rdma_push(
    key, rdma_token, ceph::rdma::linear_plan(0, rdma_buf_offset), out);
rdma_buf = {};                             // the destructor in rgw_rest_s3.cc:407 goes
```

The PUT's probe costs one arena allocation and free for each PUT (OI-8). It cannot be left out: whether the PUT is staged or declined is decided at `rgw_op.cc:5923-5934`, before the PUT archives a Swift version or reserves a notification, and a PUT without a body that is declined must be declined there, while the client's window is still untouched. The probe is the question "can this thread do RDMA for this token, and is there room" that `is_available()` answers there today; `rdma_pull()` takes its own buffer later, and returns `-ENOMEM` if the arena filled in between (503, as `rgw_op.cc:5957` does now).

### 7.2. OSD Integration (Before vs. After)

The OSD never calls the executor from an op thread. A job does (2.1, 15.2).

#### Before (OSD Push Execution via `OSDService`):
```cpp
// in push_job::run(), on a Transfers worker or, for an inline job, the submitting thread:
ssize_t r = push.exec->execute_plan(key, push.token, push.payload, push.plan,
                                    budget_left(push.bounds), &started);
```
where `push.exec` was found by `osd->oob_executor_for(delivery.token)` when the push was planned.

#### After (OSD Push Execution via `RDMAExecutor`):
```cpp
// in rdma_push_job::run(), an inline job; RDMAExecutor routes internally based on the token:
ssize_t r = ceph::rdma::RDMAExecutor::rdma_push(
    key, token, plan, data, budget_left(bounds), &started);
```
The arguments and the result are the same, but `plan` and `data` have swapped places, so that the push and pull calls take their arguments in the same order (key, token, plan, data or out, budget, started). The executor is now found from the token inside `RDMAExecutor`, not through a pointer that every planner carries (OI-2). A job that a `Transfers` worker runs does not call the synchronous form. Its `start()` calls `rdma_push_async()` with the job's bounds and a callback, and the worker's loop polls (11.3, 11.4).

---

## 8. Summary of Benefits

1. **Elimination of Duplicate Code**: Merges ~2,000 lines of redundant initialization, buffer management, and descriptor parsing between OSD and RGW. `OSDCuObj` and `RGWCuObjServer` become one `CuObjBackend`; `RDMABufEntry` and `BufEntry` become one `RDMABufferEntry`.
2. **Transparent Multi-Client Libfabric Support**: RGW, NVMeGW, and CephFS immediately gain multi-provider RDMA capabilities (`verbs`, `uet`, `efa`, `tcp`) without custom transport code.
3. **Decoupled Architecture**: Callers in OSD and Client domains interact solely with `RDMAExecutor` using one operation for each direction (`rdma_push` and `rdma_pull`, with synchronous forms), completely insulated from driver and transport changes.
4. **Clean Codebase Organization**: All RDMA-related code is cleanly contained in `src/rdma/` with strict separation between common logic and backend plugins (`src/rdma/cuobj/`, `src/rdma/ofi/`).
5. **One Core, Three Drivers**: The executor has one asynchronous core. The classic OSD drives it from a `Transfers` worker, which keeps several transfers in flight and takes no cap that makes a job fail because the backend is busy (11.4); Crimson drives it from a seastar poller and gets a future (11.5); RGW and an inline OSD job drive it through the synchronous wrappers and need no jobs and no worker threads. The backends own the wait policy, so a wait suits the transport (3.6).
6. **Deadline Code Only Where There Is a Deadline**: The abandoned-plan, delayed-release and retry-budget machinery runs only in executors created with `Deadlines::Enforced` (3.5). An RGW process pays for none of it.
7. **Crimson Can Start Transfers**: The executor needs nothing from `Transfers` or from a thread of its own, so a Crimson reactor starts a transfer, goes on with other requests, and is told when it ends (11.5, 11.6). Crimson no longer has to decline every delivery (OI-4).

---

## 9. Rework Analysis for CORE and Daemon Files (`rdma.md:928-950`)

To ensure that the Ceph core daemons, monitors, messages, and OSD scheduling/op pipelines remain strictly decoupled from RDMA transport backends, the prototype changes across the 23 CORE files must be reworked.

### Key Principles for CORE Rework:
1. **Zero Backend Specifics in CORE**: No file outside `src/rdma/` may reference `cuobj`, `ofi`, `OSDCuObj`, `OSDOfi`, `WITH_RADOSGW_CUOBJ`, `WITH_OOB_OFI`, or specific libfabric providers.
2. **Move Subsystem Logic into `src/rdma/`**:
   - Move `MOSDOp::peek_pulled_len()` wire iteration (~75 lines) into `src/rdma/rdma_token.cc`.
   - Move Direct Read buffer acquisition & geometry alignment (~150 lines) from `PrimaryLogPG.cc` into `src/rdma/rdma_read_delivery.cc`.
   - Move Pulled Write Hold State Machine (~150 lines) from `PrimaryLogPG.cc` into `src/rdma/rdma_pull.cc`.
   - Move `CAP_NET_RAW` / OS capability checks into `src/rdma/rdma_config.cc`.
3. **Consolidate Subsystem Initialization & Lifecycle**: Replace ~130 lines of backend instantiation in `OSD::init()` with a single call to `RDMAExecutor::init()`.

---

## 10. Required Larger Changes (10+ Lines) in CORE Files

The table below details all modifications of 10 or more changed lines across the CORE files, explaining why the changes are needed, how backend-specific logic is stripped, and where functionality is migrated into `src/rdma/`.

| File | Prototype Lines (+/-) | Nature of Prototype Code | Required Rework & Redesign Strategy | Target Destination / Encapsulation in `src/rdma/` |
|---|---|---|---|---|
| `src/ceph_osd.cc` | +26 / -0 | Hardcodes `#ifdef WITH_OOB_OFI` and inspects `ofi_provider == "uet"` to decide whether to retain `CAP_NET_RAW` across daemon `--setuser`. | **Remove transport-specific checks.** Replace with a generic query `ceph::rdma::needs_net_raw(g_ceph_context)`. `ceph_osd.cc` no longer knows about OFI, UET, or verbs providers. | `src/rdma/rdma_config.h`<br>`src/rdma/rdma_config.cc` |
| `src/crimson/osd/osd_operations/client_request.cc` | +46 / -0 | Calls `ceph::osd::oob::decline_all` across op dispatch handlers to reject RDMA deliveries with `oob_results`. | **Streamline and update naming.** Replace `#include "osd/oob_xfer.h"` with `#include "rdma/rdma_executor.h"`. Call `ceph::rdma::decline_all(deliveries, &rdma_results)` and invoke `reply.set_rdma_results()`. Remains cleanly transport-agnostic. | `src/rdma/rdma_read_delivery.h`<br>`src/rdma/rdma_types.h` |
| `src/messages/MOSDOp.h` | +206 / -0 | Implements `peek_pulled_len()`: ~75 lines of low-level buffer iterator decoding to calculate scheduling cost for pulled writes prior to message decode. Defines `rdma_deliveries` encode/decode and helpers. | **Encapsulate wire decode.** Extract `peek_pulled_len()` buffer scanning into `ceph::rdma::decode_pulled_extents_len()` in `src/rdma/rdma_token.cc`. `MOSDOp.h` becomes a 1-line wrapper. Keep `rdma_deliveries` vector and cost calculation. | `src/rdma/rdma_token.h`<br>`src/rdma/rdma_token.cc` |
| `src/messages/MOSDOpReply.h` | +22 / -0 | Adds `oob_results` vector, getter/setter, and wire encode/decode for op outcomes. | **Update naming.** Rename `oob_results` $\rightarrow$ `rdma_results` / `ceph::rdma::rdma_result_t`. Fully generic result descriptor containing CRC32C, CRC64-NVME checksums, and status flags. | `src/rdma/rdma_types.h` |
| `src/mon/OSDMonitor.cc` | +38 / -1 | Mon command handler for `rdma_delivery_lease` and `rdma_delivery_drain` pool properties, range validation, and warning messages. | **Keep clean and transport-agnostic.** Ensure timing comments reference generic RDMA bounds rather than provider-specific cut-offs. Retain pool lease/drain option validation. | *N/A (Mon core)* |
| `src/mon/PGMap.cc` | +14 / -1 | Translates OSD health check alerts (`OOB_DELIVERY_UNSAFE`, `OOB_DELIVERY_DOWN`, `OOB_CUTOFF_LATE`, `OOB_CUTOFF_PAST_TOLERANCE`) into cluster health reports. | **Update naming.** Rename health checks `OOB_*` $\rightarrow$ `RDMA_*`. Fully generic cluster health reporting for RDMA session safety and cut-off failures. | *N/A (Mon core)* |
| `src/osd/CMakeLists.txt` | +22 / -0 | Directly compiles `oob_placement.cc`, `oob_read_delivery.cc`, `oob_xfer.cc`, `osd_cuobj.cc`, `osd_dc_target.cc`, `osd_ofi.cc`, `oob_pull.cc`, and links `ofi_rma`. | **Decouple OSD build from RDMA backends.** Remove all OOB/RDMA backend source files and transport libraries (`ofi_rma`). Add single target dependency: `target_link_libraries(osd PRIVATE rdma)`. | `src/rdma/CMakeLists.txt` |
| `src/osd/OSD.h` | +106 / -1 | Declares `OSDCuObj* cuobj`, `bool oob_cuobj_transfer_threads`, `vector<unique_ptr<OSDOobExecutor>> oob_executors`, `OSDOobExecutor* oob_lender`, `Arena oob_arena`, `Transfers oob_xfer`, and routing methods (`oob_executor_for`, `oob_puller_for`, `oob_gather_executor`, `oob_runs_inline`). | **Remove all executor and backend members.** `OSDService` drops all transport pointers and routing containers. Forward gather window and executor queries to `RDMAExecutor` static methods. | `src/rdma/rdma_executor.h` |
| `src/osd/OSD.cc` | +436 / -10 | 1. `OSD::init()` (~130 lines): parses config, resolves RDMA IP/GID, creates `Arena`, instantiates `OSDCuObj` / `OSDOfi`, configures gather windows, and starts `Transfers` threads.<br>2. `OSD::shutdown()`: drains and stops transfers and quiesces executors.<br>3. `OSDService`: implements routing lookup loops and admin socket hooks. | **Replace with single static calls.**<br>1. Replace lines 4310–4440 in `OSD::init()` with single call `RDMAExecutor::init(cct, Role::OSD, fallback_ip, alert)`.<br>2. Replace `OSD::shutdown()` teardown with `RDMAExecutor::shutdown()`.<br>3. Remove all dispatch helper loops from `OSDService`. Delegate admin socket commands to `RDMAExecutor::dump_stats()`. | `src/rdma/rdma_executor.cc`<br>`src/rdma/rdma_config.cc`<br>`src/rdma/rdma_xfer.cc` |
| `src/osd/OSDMap.cc` | +23 / -0 | Validates pool delivery lease and drain bounds (`DEFAULT_RDMA_DELIVERY_LEASE`, `MAX_RDMA_DELIVERY_LEASE`, etc.) during map decode and health checks. | **Maintain clean transport-agnostic logic.** No changes required beyond updating comments to reference `RDMAExecutor`. | *N/A (OSD core)* |
| `src/osd/osd_types.h` / `src/osd/osd_types.cc` | +116 / -3 | Defines `pool_opts_t::RDMA_DELIVERY_LEASE` & `RDMA_DELIVERY_DRAIN` keys, constants, and helper methods. | **Maintain clean transport-agnostic definitions.** Update comments to describe generic timing bounds enforced by `RDMAExecutor`. | *N/A (OSD core)* |
| `src/osd/OpRequest.h` / `src/osd/OpRequest.cc` | +102 / -0 | Context initialization for incoming RDMA operations: stores `oob_pulled`, `std::shared_ptr<pull_set> oob_pull`, `oob_pull_waits`, `oob_throttle`, `oob_push_started`. | **Standardize naming.** Rename `oob_pulled` $\rightarrow$ `rdma_pulled`, `oob_pull` $\rightarrow$ `rdma_pull` (`std::shared_ptr<ceph::rdma::pull_set>`), `oob_throttle` $\rightarrow$ `rdma_throttle`. Tracking remains strictly transport-agnostic. | `src/rdma/rdma_pull.h`<br>`src/rdma/rdma_types.h` |
| `src/osd/PGBackend.h` | +23 / -1 | Adds `objects_read_local_into()` (direct BlueStore-to-memory read via `iovec`) and `into_arena` flag on `objects_read_async()`. | **Keep zero-copy backend interface.** Rename `into_arena` $\rightarrow$ `into_rdma_arena` / `zero_copy_read`. Completely transport-agnostic. | *N/A (PG backend interface)* |
| `src/osd/ReplicatedBackend.h` / `.cc` | +24 / -2 | Implements `objects_read_local_into()` by calling `ObjectStore::read_into()`. | **Maintain implementation.** Keep direct read method forwarder to ObjectStore. Completely transport-agnostic. | *N/A (Replicated backend)* |
| `src/osd/PrimaryLogPG.h` | +213 / -0 | Declares: `deliver_oob_prepare`, `deliver_oob`, `oob_read_declined`, `oob_direct_read_buffer`, `oob_read_into_arena`, `pull_oob_payloads`, `oob_pull_holds` map, `hold_for_oob_pull`, `park_for_oob_pull`, `rdma_push_fences`, `oob_read_kick`, `oob_pull_kick`. | **Encapsulate & streamline declarations.**<br>1. Replace manual direct read helpers with `ceph::rdma::prepare_direct_read()`.<br>2. Replace `oob_pull_holds` container with `std::unique_ptr<ceph::rdma::pull_hold_manager>`.<br>3. Rename methods `deliver_oob` $\rightarrow$ `deliver_rdma`, `pull_oob_payloads` $\rightarrow$ `pull_rdma_payloads`, `oob_read_fences` $\rightarrow$ `rdma_push_fences`, and kick hooks $\rightarrow$ `rdma_push_kick`, `rdma_pull_kick`. | `src/rdma/rdma_pull.h`<br>`src/rdma/rdma_read_delivery.h` |
| `src/osd/PrimaryLogPG.cc` | +1190 / -65 | 1. Direct read preparation & layout calculation (~150 lines).<br>2. Read push preparation, execution, and fencing (~350 lines).<br>3. Pulled write coordination, hold map management, and parking (~400 lines).<br>4. EC gather window synchronization and token passing (~150 lines). | **Major Encapsulation & Code Reduction:**<br>1. Move Direct Read layout and buffer acquisition (~150 lines) into `prepare_direct_read()` in `src/rdma/rdma_read_delivery.cc`.<br>2. Move Pulled Write Hold queue management (~150 lines) into `class pull_hold_manager` in `src/rdma/rdma_pull.cc`.<br>3. Replace all `osd->oob_executor_for()` calls. The data transfers (`execute_plan`, `execute_pull`) are made only by the job classes, which call static `RDMAExecutor::rdma_push_async()` / `RDMAExecutor::rdma_pull_async()` (2.1, 15.2). The planning query (`handles`) becomes a token-keyed query (OI-2). `stages_from_arena` is removed, and its callers act as if it returned true (3.4.3, OI-12). | `src/rdma/rdma_read_delivery.cc`<br>`src/rdma/rdma_pull.cc`<br>`src/rdma/rdma_executor.cc` |
| `src/osd/scheduler/OpSchedulerItem.h` / `.cc` | +94 / -0 | Defines `PGOobPullKick` and `PGOobReadKick` scheduler queue items to resume ops after background RDMA transfers finish. | **Standardize naming.** Rename `PGOobPullKick` $\rightarrow$ `PGRdmaPullKick` (wakes up parked write ops) and `PGOobReadKick` $\rightarrow$ `PGRdmaPushKick` (clears read fences and wakes waiting ops). Pure scheduler queue items; completely transport-agnostic. | *N/A (OSD Scheduler)* |

---

## 11. Job Dispatch & Completion Architecture

The executor has an asynchronous core (2.4) and a synchronous wrapper (3.2.2). Asynchronous completion in the OSD comes from the executor's callback, which the job's sink turns into a reply and a scheduler kick. How a job runs decides which form it calls: an inline job calls the synchronous form on the submitting thread, and a job on a `Transfers` worker queues its transfer with `rdma_push_async()` or `rdma_pull_async()`, returns, and is finished by the worker's own poll loop.

In the OSD op pipeline, RDMA transfers must not block the main op worker threads or hold PG locks while waiting for network fabric round-trips. So every transfer is a push or pull job (2.1), and a job that is handed off runs on a background `Transfers` worker, which keeps its transfer moving while it takes other jobs (11.4). Concurrency fences, request parking, and scheduler queue items (`PGRdmaPushKick`, `PGRdmaPullKick`) let the op thread go on without waiting for it.

### 11.1. RDMA Write Push Completion (`execute_plan` / `rdma_push_async`)

```
 [Op Worker Thread]          [Transfer Worker Thread]          [Transport (NIC)]          [OSD Shard Scheduler]
         │                              │                              │                            │
   PrimaryLogPG:                        │                              │                            │
   - Reads data from disk               │                              │                            │
   - Builds placement_plan              │                              │                            │
   - Submits push_job (submit_pushes) ─►│                              │                            │
   - If handed_off == true:             │                              │                            │
     * Sets rdma_push_fence on object   │                              │                            │
     * Drops PG Lock & returns          │                              │                            │
                                        │ RDMAExecutor:                │                            │
                                        │ rdma_push_async(cb)          │                            │
                                        │ (CuObj / OFI Backend) ──────►│                            │
                                        │                              │ RDMA Write to              │
                                        │                              │ Client Window              │
                                        │◄─────────────────────────────│                            │
                                        │ rdma_poll() -> callback   │                            │
                                        │                              │                            │
                                        │ oob_reply::send_reply()      │                            │
                                        │ (Sends MOSDOpReply to client)│                            │
                                        │                              │                            │
                                        │ queue_rdma_push_kick() ──────────────────────────────────►│
                                        │ (Queue PGRdmaPushKick)       │                            │
                                                                                                    │ PGRdmaPushKick::run():
                                                                                                    │ - Takes PG Lock
                                                                                                    │ - Clears rdma_push_fence
                                                                                                    │ - Wakes waiting ops
```

1. **Plan Formulation, Submission & Conditional Read Fencing**:
   - `PrimaryLogPG::complete_read_ctx()` detects that the op has an RDMA delivery descriptor.
   - It builds a `placement_plan` (a list of `<local_ofs, len, client_ofs>` triples) specifying where local buffer extents map into the remote client memory window.
   - The op's completion tracking is attached to an `oob_reply` join tracker, and `submit_pushes()` submits the `push_job` to `Transfers`.
   - **If handed off to background threads (`handed_off == true`)**: To prevent concurrent write ops from altering the object while the background RDMA push is traveling across the network, the primary installs a read fence (`rdma_push_fences`) on `hobject_t head`. Any subsequent write on that object is placed in the fence wait list. The op thread releases the PG lock via `hand_off()`.
   - **If executed inline (`handed_off == false`: no worker threads, or the job's `inline_only()` is true, see 11.3)**: The push already ran inside `submit_pushes()`, on this thread, through `rdma_push()`. No fence is added, and the reply is sent immediately without enqueuing a scheduler kick.
2. **Background Transport Execution**:
   - A `Transfers` worker thread takes the `push_job` from its inbox, and the job's `start()` calls `RDMAExecutor::rdma_push_async(...)` (formerly `OSDOobExecutor::execute_plan`) with its bounds and a callback, and returns. The call queues the transfer and does not wait. The worker's loop polls (11.4), and the callback runs from `rdma_poll()`, on the worker, when the plan has been delivered, has failed, or `land_by` has passed.
   - The active backend (`CuObjBackend` or `OfiBackend`) initiates RDMA Write operations from `start()` and `poll()`:
     - **cuObject**: Posts write work requests over the thread's Dynamically Connected Initiator (DCI) channel to the target DCT, up to the channel's limit for all the requests on it, and polls completion queue entries (`ibv_poll_cq`).
     - **OfiBackend**: Starts each write with `ofi_rma_write_start()` or `ofi_rma_write_staged_start()`, which submits libfabric RMA write requests, and collects delivery-complete completion queue events or the lease/drain cut-off with `ofi_rma_ep_advance()` and `ofi_rma_xfer_result()` (3.4.4).
3. **Completion & Scheduling Kick (`PGRdmaPushKick`)**:
   - The callback tells the job's sink (13.2). When all pushes associated with the `oob_reply` join tracker complete, `oob_reply::send_reply()` sends the `MOSDOpReply` with RDMA result metadata to the client messenger.
   - Immediately upon dispatching the reply, the completion handler calls `OSDService::queue_rdma_push_kick()`, placing a `PGRdmaPushKick` (formerly `PGOobReadKick`) onto the OSD shard's immediate scheduler queue.
   - When the OSD shard thread executes `PGRdmaPushKick::run()`, it re-acquires the PG lock, dissolves the object's `rdma_push_fences`, and wakes up/reschedules any client operations that were queued waiting for the read push to land.

---

### 11.2. RDMA Read Pull Completion (`execute_pull` / `rdma_pull_async`)

```
 [Op Worker Thread]          [Transfer Worker Thread]          [Transport (NIC)]          [OSD Shard Scheduler]
         │                              │                              │                            │
   PrimaryLogPG:                        │                              │                            │
   - Detects delivery_t::FLAG_PULL      │                              │                            │
   - Creates pull_set & park in hold    │                              │                            │
   - Submits pull_job ─────────────────►│                              │                            │
   - Drops PG Lock & returns            │                              │                            │
     (PULLS_PARKED)                     │ RDMAExecutor:                │                            │
                                        │ rdma_pull_async(cb)          │                            │
                                        │ (CuObj / OFI Backend) ──────►│                            │
                                        │                              │ RDMA Read from             │
                                        │                              │ Client Window              │
                                        │◄─────────────────────────────│                            │
                                        │ Pull Extents into Arena &    │                            │
                                        │ Compute CRC32C / CRC64       │                            │
                                        │                              │                            │
                                        │ pull_job::settle()           │                            │
                                        │ (Mark pull_set settled)      │                            │
                                        │                              │                            │
                                        │ queue_rdma_pull_kick() ──────────────────────────────────►│
                                        │ (Queue PGRdmaPullKick)       │                            │
                                                                                                    │ PGRdmaPullKick::run():
                                                                                                    │ - Takes PG Lock
                                                                                                    │ - pull_set::consume()
                                                                                                    │   (moves buffers to indata)
                                                                                                    │ - Executes Write Op
                                                                                                    │ - Wakes waiting hold ops
```

1. **Request Detection & Parking**:
   - In `PrimaryLogPG::do_op()`, an incoming write request (`CEPH_OSD_OP_WRITE` / `WRITEFULL`) is identified as carrying a pull descriptor (`delivery_t::FLAG_PULL`). The message payload (`indata`) is empty.
   - `PrimaryLogPG::pull_oob_payloads()` creates a `pull_set` representing the in-flight fetch operation and adds the request to the PG's `oob_pull_holds` map for the target object.
   - The op returns `PULLS_PARKED`. The PG lock is released, and the worker thread immediately moves on to serve other requests. Any concurrent client ops on the same object are enqueued in the pull hold list.
2. **Background Pull Execution**:
    - A `pull_job` is submitted to `Transfers` and picked up by a transfer worker thread.
    - The job's `start()` calls `RDMAExecutor::rdma_pull_async(...)` (formerly `OSDOobExecutor::execute_pull`) with its bounds and a callback, and returns. The callback runs from `rdma_poll()`, on the worker, when the plan has been read, has failed, or `land_by` has passed. The job queues its ops one after the other: the callback of one either queues the next or, on the first failure, settles the request (12.3).
   - The transport backend reads client memory into one local arena buffer for the op, which it takes when the read starts:
     - **cuObject**: Issues RDMA Read operations via `handlePutObject` across the thread's DCI channel, and `poll()` collects the completions.
     - **OfiBackend**: Starts the read with `ofi_rma_read_staged_start()` straight into that buffer and collects it with `ofi_rma_ep_advance()` and `ofi_rma_xfer_result()`.
   - When an op ends, its callback runs on the worker, which validates extent lengths and computes checksums (Castagnoli CRC32C and CRC64-NVME).
3. **Settlement & Pull Kick (`PGRdmaPullKick`)**:
   - When all extents of the pull job complete (or fail), `pull_job::settle()` transitions the `pull_set` from `in_flight` to `settled` and retrieves all waiting targets.
   - It invokes `OSDService::queue_rdma_pull_kick()`, enqueuing a `PGRdmaPullKick` (formerly `PGOobPullKick`) onto the PG's OSD shard queue.
   - When the OSD shard thread executes `PGRdmaPullKick::run()`:
     - It acquires the PG lock.
     - It unparks the parked write op and calls `pull_set::consume()`, moving the fetched staging buffers directly into `OSDOp.indata`.
     - The write request now possesses its full payload and proceeds down the standard OSD write pipeline (transaction generation, replication, BlueStore commit).
     - Upon write completion, all dependent ops waiting in the object's pull hold are unblocked and processed in order.

### 11.3. Inline and Handed-Off Jobs

Both ways of running a job use the same executor and the same backends. The executor does not know which one it is in. What differs is the function the job calls, the thread that polls, and where the sink's `done()` runs.

`rdma_job` (`xfer_job` today, `oob_xfer.h:136`) gains one function, and `run()` keeps its name and meaning. The two ways to dispatch a job (11.3) now call different functions:

| | Inline (`nthreads == 0`, or `inline_only()`) | Handed off to a `Transfers` worker |
|---|---|---|
| Thread | The submitting thread | A worker |
| Job function | `run()`: blocking, calls `rdma_push()` / `rdma_pull()` | `start(finished)`: non-blocking, calls `rdma_push_async()` / `rdma_pull_async()` with a callback and returns |
| Where the sink's `done()` runs | In `run()`, on the submitting thread, as now | In the callback, inside the worker's `rdma_poll()` |
| Poll loop | Inside the synchronous call | The worker's loop (11.4) |
| Fence / parking, kicks, caps | As in 11.3 | As in 11.3 |

```cpp
class rdma_job {
public:
  virtual void run() = 0;   // inline: blocks the caller, through the synchronous functions
  /// Worker: queue the transfer and return. `finished` is called, on this thread,
  /// from rdma_poll(), after the job has told its sink (or its pull_set), and
  /// is the last thing the job does. It only reports the end: it does not
  /// destroy the job, which the worker does after rdma_poll() returns.
  virtual void start(std::function<void()> finished) = 0;
  virtual void expire(int r) = 0;
};
```

**`rdma_push_job`** (one op):

```cpp
void rdma_push_job::run() {                       // inline
  bool started = true;
  const ssize_t r = RDMAExecutor::rdma_push(key, token, plan, data, budget_left(bounds), &started);
  sink->done({r, started});
}
void rdma_push_job::start(std::function<void()> finished) {     // worker
  RDMAExecutor::rdma_push_async(key, token, plan, data, bounds,
      [this, finished = std::move(finished)](rdma_completion&& c) {
        sink->done({c.r, c.started});             // the job is alive until the worker destroys it
        finished();                               // hands the job to the worker's retired list
      });
}
```

**`rdma_pull_job`** (one request, several ops) keeps its all-or-nothing rule (12.3): `start()` queues the first op, and the callback of each op either queues the next or, on the first failure, fills the rest of the results as failed and settles the `pull_set`. Both functions share one `next_op()` that holds what `pull_job::pull()` does after the executor returns (`oob_pull.cc:327-360`: CRC, `-EIO` or `-EOPNOTSUPP` by `started`). Pulls stay serial inside a request. Whether ops of one request should go out together is left for measurement: they stay serial.

`post_by` is checked **in the executor** (3.1) for a worker, and by `Transfers::dispatch()` as now for an inline job. The check in the pull loop (`oob_pull.cc:309`) goes, since each op carries the bounds.

`inline_only()` is a constraint of the thread, not a choice of the caller's. cuObject keeps one channel for each thread, so an executor that keeps its transfers on the op threads makes its jobs inline (`runs_inline(exec)`); a pull also runs inline when the request is run by a coroutine (`env.here`, `oob_pull.h:341-343`, `oob_pull.cc:494-497`). The caps of the prototype did not bound inline jobs (the comment at `oob_xfer.cc:167`), because an inline job takes no queue slot, and the design removes the caps (11.4).

### 11.4. The Worker Loop

`Transfers::worker()` (`oob_xfer.cc:238-287`) takes one job, runs it to the end, and goes back to the queue. The new loop takes every job in its inbox, polls, and waits only when it has nothing in flight and nothing to start.

**The queue is split: one inbox for each worker.** Today all workers take from one `queue`, and a worker holds one job, so a free worker takes the next job and the work spreads by itself. That stops being true here. A worker now takes *every* waiting job and puts it in its own thread-local executor queue (3.2.3), from which no other thread can take it (2.4, rule 7). With the shared queue, the worker that wakes first would take the whole backlog and the other workers would find it empty. So `Transfers` keeps one inbox for each worker, and `submit()` chooses the inbox:

```cpp
// in submit(), under `lock`, for a job that is not inline
const unsigned w = next_worker++ % nthreads;           // round-robin
workers[w].inbox.push_back({std::move(job), now});
workers[w].cond.notify_one();
```

An inline job (`nthreads == 0` or `inline_only()`) takes no turn. The rule does not look at load: a job can wait in a busy worker's inbox while another worker is idle. This is accepted. The usual setting of `osd_oob_transfer_threads` is 0 or 1, where there is nothing to distribute, and a better rule (the shortest inbox, or an idle worker taking from another's inbox) can replace `next_worker` later without a change to the jobs or the executor (16.3, risk 13). The inboxes share the one `lock`: it is held for a push or a pop, and that is all.

**There are no caps.** `max_jobs` and `max_bytes` (`osd_oob_transfer_queue_max`, `osd_oob_transfer_queue_bytes`) are removed, and `submit()` no longer returns `-EBUSY`. They bounded how much work waited for a worker that ran one blocking transfer at a time, and a long queue of jobs behind it would reach its `post_by` unserved. That worker no longer exists: a worker takes a job as soon as it arrives and starts it as soon as the backend has room. What is left to bound is the backend's parallel limit, which is the only limit on how many RDMAs run at once (3.3.1, "What full means"), and the executor's queue holds no memory, because the arena is sized for that limit (3.3.1). A job that the backend cannot start yet is not refused: it waits in the worker's executor queue, and `rdma_poll()` starts it when the backend has room. Nothing fails because the backend is busy, and a job that waits too long ends with `-ETIMEDOUT` at its `post_by` (3.1), which is the same answer as a refusal gave (a push is delivered inline, a pull fails its write with `EOPNOTSUPP`).

The caps never applied to inline jobs (`submit()` runs them before it checks them, `oob_xfer.cc:166-196`), so what changes is only the handed-off jobs. A handed-off job holds its payload until it ends, as an inline one does. A pull's payload is already bounded by the client message throttle, which `reserve_pulled()` takes before the job is made (`oob_pull.cc:482`). A push's payload is the data of a read that the op has already done. `max_bytes` was the only limit that `Transfers` put on the payloads of pushes that wait, and it goes. Pushes now wait in the executor's queue only while the backend is full, and each ends by its `post_by` at the latest, so the memory held is bounded by the read rate times the lease. **Not verified:** whether the OSD's own read throttles bound this well enough in practice. A test that holds the backend full with `FakeBackend` and reads the memory held is listed in 16.2. Crimson has no `Transfers`, so it needs no equivalent (11.6).

```cpp
void Transfers::worker(unsigned i) {
  auto hb = ...add_worker(...);
  auto& w = workers[i];                                // this worker's inbox and condition variable
  unsigned in_flight = 0;                              // jobs taken by this thread and not yet retired
  std::vector<retired_t> retired;                      // job and its `running` entry; filled by finished(), on this thread: no lock
  std::unique_lock l(lock);
  while (!stop_threads || in_flight) {
    // 1. take every job in this worker's inbox
    while (!stop_threads && !w.inbox.empty()) {
      auto q = take_front(w);                          // running list, queue_lat
      l.unlock();
      reset_heartbeat(hb);
      in_flight++;
      if (past_post_by(*q.job)) { q.job->expire(-ETIMEDOUT); retire(std::move(q), retired); }  // as Transfers::dispatch() does
      else start_job(std::move(q), retired);                     // job->start(finished): queues, posts nothing
      l.lock();
    }
    l.unlock();
    // 2. one pass; the callbacks run here. finished() only moves the job to `retired`
    const bool busy = RDMAExecutor::rdma_poll();
    reset_heartbeat(hb);
    // 3. outside the executor's callback frame and outside `lock`
    auto done = std::exchange(retired, {});
    l.lock();
    for (auto& s : done) { running.erase(s.r); in_flight--; }
    logger->set(l_oob_xfer_running, running.size());
    l.unlock();
    done.clear();                                      // the jobs let go of their payloads and ops here
    l.lock();
    if (!busy && in_flight == 0 && w.inbox.empty() && !stop_threads) {
      // 4. nothing to do: wait for a job, and run idle() on a timeout, as today
      w.cond.wait_for(l, IDLE_INTERVAL) ... idle() ...;
    } else if (busy) {
      // 5. work in flight: wait as the backends advise (3.6). Nothing the transport can
      //    signal says a job has arrived, so a worker that is not stopping caps the wait.
      l.unlock();
      RDMAExecutor::rdma_wait(stop_threads ? std::chrono::nanoseconds::max() : JOB_POLL_CAP);
      l.lock();
    }
  }
  RDMAExecutor::drain_thread();                        // nothing is left; asserts if it is not
  ...
}
```

**Where a job is destroyed.** `finished()` runs inside the executor's callback frame, and the job owns what that frame is still using (the sink, the plan, the payload). It therefore does not destroy the job. It moves the job to the worker's `retired` list, a plain local with no lock, since the callback runs on the worker's own thread. The worker clears the list in step 3, after `rdma_poll()` has returned and without `lock`, as `q.job.reset()` is done today (`oob_xfer.cc:279-281`). The accounting (`running`) is done in the same step, under `lock`.

What changes in `Transfers`:

| Item | Today | New |
|---|---|---|
| Queue | One `queue` that every worker takes from | One inbox for each worker. `submit()` fills them in turn (`next_worker`). `l_oob_xfer_queued` is the sum of the inboxes, and `dump()` reports each |
| Jobs a worker holds | 1 | As many as are in its inbox. They wait in the worker's own executor queue until the backend can start them. No new option |
| `max_jobs`, `max_bytes` and their options | `submit()` returns `-EBUSY` over `queue.size() + threads_running >= max_jobs` or `bytes > max_bytes - pinned` (`oob_xfer.cc:202-209`) | **Removed**, with `osd_oob_transfer_queue_max`, `osd_oob_transfer_queue_bytes`, the constructor arguments, `threads_running`, `pinned`, the `max_jobs`, `max_bytes` and `pinned_bytes` keys of `dump()`, and their text in `doc/radosgw/s3-rdma.rst`. `submit()` returns only 0 or `-ESHUTDOWN` |
| `pinned_bytes()` of `xfer_job` | Read by `submit()` for the cap | Kept for `dump_oob_transfers`, which shows the bytes each job holds. Nothing else reads it |
| `l_oob_xfer_refused` | Refusals over a cap, and while stopping | Refusals while stopping only. The counter and its description (`oob_xfer.cc:119-123`) lose "over a cap" |
| `running` list, `dump_oob_transfers` | One entry per worker | One entry per job taken, removed when the job is retired. A job that waits for the backend to start it shows as running, with its time in the executor's queue (16.3, risk 4) |
| Heartbeat | `thread_grace` covers one whole transfer (`oob_xfer.cc:268-271`) | The worker resets it every loop iteration. `rdma_poll()` never blocks, and `rdma_wait()` is bounded by the earliest `land_by` and by `JOB_POLL_CAP`, so the grace has to cover one pass, the callbacks in it, and one wait. A stopping worker with a `land_by` far off waits as long as a backend advises, which is at most 1 ms for libfabric and 5 us for cuObject |
| `push_lat`, `pull_lat` | `run()` start to end | `start()` to `finished()`. Queue time inside the executor is now part of it |
| `stop()` | A worker finishes the job it has | A worker polls until every job it took has finished, then calls `drain_thread()`. Each ends by its `land_by` at the latest (3.5.4). Jobs still in the `Transfers` queue are shed, as now |
| `idle()` | When the queue stayed empty for `IDLE_INTERVAL` | When the worker has nothing in flight and its inbox stayed empty for that long, as now |
| `debug_sleep()` hooks (`osd_debug_oob_delay_*`, `oob_xfer.cc:43-56`) | Sleep in `dispatch()` and after `run()` | **Kept as they are.** A sleep in a worker that has jobs in flight stops their polling, and those jobs may reach their deadline. These are test options, so this is accepted: a test that sets a delay expects other jobs on that worker to be held up |

```mermaid
sequenceDiagram
    participant Op as Op thread (PG)
    participant T as Transfers (inbox of W)
    participant W as Worker thread
    participant E as RDMAExecutor (W's thread-local)
    participant B as CuObjBackend / OfiBackend
    Op->>T: submit(job)  [next_worker, round-robin; PG lock released, read fence set]
    W->>T: take job
    W->>E: job.start(): rdma_push_async(..., callback)
    Note over E: queued on W only, nothing posted
    loop worker loop
        W->>E: rdma_poll()
        E->>B: poll(): reap, post more
        E->>B: start(queued): post first ops
        B-->>E: completions
        E-->>W: run callbacks: sink.done(), finished()
        W->>T: take every job in its inbox
        W->>E: rdma_wait(cap)
        E->>B: wait_hint(): spin, sleep or block
    end
    W->>Op: (sink) reply sent, PGRdmaPushKick queued
```

### 11.5. Crimson OSD: Poller and Initialisation

Crimson never starts a transfer today: every reply declines its deliveries (`decline_rdma_deliveries()`, `src/crimson/osd/osd_operations/client_request.cc:30-40`; OI-4). With the asynchronous executor it can start them, and the executor needs nothing from `Transfers`, which Crimson does not build (`oob_xfer.h:18`, `:183`).

The core `src/rdma/` library must not link seastar, because the classic OSD and RGW do not. The seastar part is a small adapter in `src/crimson/osd/`:

```cpp
// src/crimson/osd/rdma_poller.{h,cc}
namespace crimson::osd::rdma {

/// What seastar calls on each iteration of a reactor, on that reactor's thread.
class shard_pollfn final : public seastar::pollfn {
public:
  bool poll() override       { return ceph::rdma::RDMAExecutor::rdma_poll(); }
  bool pure_poll() override  { return ceph::rdma::RDMAExecutor::rdma_has_work(); }
  /// The reactor may sleep only when this shard has no RDMA in flight. Only code on
  /// this shard queues work for it, and that code runs on the reactor, so nothing
  /// needs to wake a sleeping reactor.
  bool try_enter_interrupt_mode() override { return !ceph::rdma::RDMAExecutor::rdma_has_work(); }
  void exit_interrupt_mode() override {}
};

/// One per shard; created and destroyed on its shard.
static thread_local std::optional<seastar::reactor::poller> shard_poller;

seastar::future<> start();   // init() once, then invoke_on_all(register the poller)
seastar::future<> stop();    // invoke_on_all(drain, then drop the poller), then shutdown()
}
```

- `seastar::reactor::poller::simple()` is not used. It builds a `simple_pollfn<false>`, whose `try_enter_interrupt_mode()` is always false (`poll.hh:47-57,65`), so a reactor with the poller registered would never sleep, even with nothing in flight. That is what the SPDK poller does (`spdk_nvme_io.cc:248`). A custom `pollfn` lets an idle shard sleep. This is why `rdma_poll()` reports "work in flight" and why `rdma_has_work()` exists.
- **What `poll()` returns (read in `reactor.cc:3446-3569`, not run).** Seastar documents the return value as "work was done". The reactor ORs every poller's `poll()` (`poll_once()`), and:
  - If it is true, the pass is not idle: `_total_idle` is not advanced, and the reactor goes round again without asking `try_enter_interrupt_mode()`.
  - If it is false, the pass counts as idle. After `max_poll_time` of such passes (`crimson_reactor_idle_poll_time_us`, 200 us by default) the reactor asks every poller `try_enter_interrupt_mode()` and sleeps only if all say yes. If one says no, the sleep is abandoned and the loop goes on.
  - The value feeds only the `reactor_utilization` metric (`reactor.cc:2652`), which `ShardServices::report_stats()` reads and `OSD::report_osd_stats()` logs. No scheduling decision in `src/crimson` uses it.
  - Nothing can wake a seastar poller from the NIC (`ofi_rma_ep_wait()` hides the completion fd, 3.6.1), so a shard with a transfer in flight must keep spinning whichever value `poll()` returns. Returning `rdma_poll()`'s "work in flight" shows that shard as 100% utilised for the life of the transfer. Returning "progressed" would count it idle between completions, but `try_enter_interrupt_mode()` still answers no, so the reactor still does not sleep. The two differ in the metric only.
  - **Decided: `poll()` returns `rdma_poll()`'s answer, "work in flight"**, with no new flag. The inflated utilisation is documented (16.3, risk 7). If it proves misleading, the pollfn can compare a per-thread count of starts and callbacks before and after the call and return that, which needs one more read-only function on the executor; it is not added now.
- `start()` calls `RDMAExecutor::init()` once, from one shard, with `Role::OSD`, `Deadlines::Enforced` and **no `Transfers`** (`InitOptions::transfers = false`), and then runs `invoke_on_all()` to call `attach_thread(shard_services.get_cct())`, take the thread state and register the poller on each shard. A shard whose thread cannot get a cuObject channel (`thread_can_transfer()` is false) does not register one, and its jobs decline as today. cuObject has a fixed number of channels (`num_dcis`), so the count must be at least the number of reactors plus any other thread that transfers (16.3, risk 6).
- `stop()` calls `drain_thread()` on each shard, which waits until `rdma_has_work()` is false, before it drops the poller. Transfers in flight end by their `land_by`, so this is bounded.

**`CephContext` under Crimson (read from source, not built).** The executor takes a `CephContext*` in `init()`, and its backends keep it (`s_cct`, `CuObjBackend::m_cct`, `OfiBackend::cct`). Under `WITH_CRIMSON` that name is a different class:

- `common_fwd.h` maps `CephContext` to `crimson::common::CephContext`, a shim (`ceph_context.h:74-102`) with `_conf` (the shard's `ConfigProxy`), the perf counters collection, `random()` and `get_module_type()`. It has no `_log`, no `get_set_uid()`, no heartbeat map and no admin socket. Its `ConfigProxy` is a per-shard `sharded<>` service: `local_conf()` is valid only on a reactor, so a library thread (an `ofi-rma` progress thread, a cuObject callback) must not use it. `cutoff_close_hook` in `osd_ofi.cc` does exactly that: it captures `cct` and reads `_conf` from whichever thread cuts a write off, which can be the library's `progress_thread`.
- `dout` under Crimson ignores `cct` and writes to the seastar logger (`dout.h:137-150`), so `dout_context cct` code compiles unchanged and logs elsewhere.
- `LogChannelRef` is `std::shared_ptr<::LogChannel>` in classic and a different type, `crimson::LogChannel` (a `seastar::lw_shared_ptr`, `crimson/common/logclient.h`), in Crimson. The `clog` argument of `init()` cannot be passed as it is.
- `g_ceph_context` is not set in `crimson-osd`. Only `AlienStore::start()` sets it (`alien_store.cc:97`), to a real classic context made for BlueStore's threads, and only when BlueStore is built. It must not be relied on.
- `oob_config.cc` and `oob_arena.cc` are in `src/common/CMakeLists.txt` but not in `crimson-common`, and `oob_config.h:175` already says that Crimson builds the options without `oob_config.cc`. No `rdma`, `oob`, `osd_ofi` or `osd_cuobj` source is in any Crimson CMake list. `src/rdma/` needs its own Crimson target whatever is chosen.
- The shared EC code copes by injection: `ECCommon` takes `CephContext* cct` as a constructor argument (`ec_backend.cc:51-52` passes `shard_services.get_cct()`), reads options with `cct->_conf.get_val<T>()`, which both classes have, and puts everything else in `#ifndef WITH_CRIMSON`.

**Decided: a hybrid.** Each polling thread reads options through its own context, which is the shard's `get_cct()` under Crimson and uses only the API that both classes share (option (a)). Library threads never see a `CephContext`: what a hook needs is read on the polling thread when the request starts and handed over as plain data, and alerts go through a callback instead of `LogChannelRef` (the useful part of option (b)). Options that the config cannot change at run time are read once in `init()`. The rules and the table of every option the executor reads are in 3.2.4.

### 11.6. Crimson `rdma_push_job` and `rdma_pull_job`

The classic jobs derive from `rdma_job` and are scheduled by `Transfers`. Crimson has no `Transfers`, no worker threads, no `inline_only()` and no scheduler kick. Its jobs are small classes that **return a future** and are awaited by the op's coroutine. They reuse `rdma_push_sink`'s idea of separating the transfer from what is done with the outcome (13.2): here the "sink" is the awaiting op.

```cpp
// src/crimson/osd/rdma_jobs.h
namespace crimson::osd {

struct rdma_push_outcome { ssize_t r; bool started; };

class rdma_push_job {
public:
  rdma_push_job(std::string key, std::string token, ceph::buffer::list data,
                ceph::rdma::rdma_placement_plan plan, ceph::rdma::rdma_bounds bounds);
  /// Queues the transfer on this shard's reactor and returns at once. The
  /// future resolves from the shard's poller, on the same shard.
  seastar::future<rdma_push_outcome> run();
  ...
};

seastar::future<rdma_push_outcome> rdma_push_job::run() {
  ceph_assert(seastar::this_shard_id() == shard);
  seastar::promise<rdma_push_outcome> p;
  auto f = p.get_future();
  ceph::rdma::RDMAExecutor::rdma_push_async(
      key, token, plan, std::move(data), bounds,
      [p = std::move(p)](ceph::rdma::rdma_completion&& c) mutable {
        p.set_value({c.r, c.started});            // runs inside rdma_poll() on this shard
      });
  return f;
}

// rdma_pull_job::run(): seastar::future<rdma_pull_outcome>, outcome {r, started, bufferlist out}
}
```

A Crimson read then does `auto res = co_await job.run();` and builds the reply from `res`, with the same meaning of `r` and `started` as `push_result` (13.2, 13.4 (1), (2)). A write that carries a pull descriptor does `co_await` the pull before it builds its transaction: there is no `pull_set`, no parking, no `PGRdmaPullKick` and no `pulls_out`, because the coroutine *is* the parked request. The reactor serves other requests during the wait, which is the purpose.

Properties that make this safe:

- **The request owns what the transfer uses.** The data, plan and arena buffers belong to the `rdma_request`, not to the coroutine, so the posted writes never see freed memory whatever happens to the op. `promise::set_value()` on a promise whose future was dropped is harmless.
- **An interval change does not stop the transfer, and does not wake the coroutine.** `PG::on_change()` aborts only the *waiters* of the object lock (`obc.interrupt()`, `tri_mutex.h:96`); the coroutine that holds it is left suspended in `co_await job.run()`. It learns of the interruption only when it resumes (`awaiter::await_resume()` calls `may_interrupt()`, `coroutine.h:219`), which is when the transfer ends, and then it throws `actingset_changed` and sends no reply. Meanwhile, if the OSD is still primary, `PG::on_change()` requeues the request (`Orderer::requeue()` starts a second instance of the same `ClientRequest`, `client_request.cc:44`), `obc_registry.invalidate_on_interval_change()` has given it a new object context, and the old lock guards nothing. The new instance can therefore run while the first instance's write is still in flight, and the rules below are what keep the client's window safe.
- **No cross-shard completion.** The request, the poll and the promise are on one shard. No `smp::submit_to` and no atomic is needed, and the `ceph_assert` above guards the one way to get it wrong.
- **No admission control.** `Transfers` has no caps after 11.4, so Crimson needs no equivalent. The number of transfers in flight on a shard is bounded by the backend's parallel limit (3.3.1), and the rest wait in the executor's queue until their `post_by`.
- **The reply path is the existing one.** `decline_rdma_deliveries()` stays for the paths that do not transfer (refused at admission, no channel, `!RDMAExecutor::handles(token)`).
- **A requeued request with a transfer still in flight (client window).** The `ClientRequest`, which both instances share, holds an `rdma_inflight` record: a count of its started transfers, the latest `land_by` among them, and a `seastar::shared_promise<>` that resolves when the count is zero. `rdma_push_job::run()` takes the record, increments it before it calls `rdma_push_async()`, and the executor's callback decrements it, so it falls on the poll that ends the transfer, whether or not the coroutine is still alive. A new instance does this, in order:
  1. It starts **no transfer of its own** for a descriptor that an earlier instance has pushed to, so that at most one attempt writes (`rdma-lease-and-fencing.md` B.2). It reads the data and builds the reply with the data inline.
  2. Before it sends the reply it awaits the record's promise. Every transfer ends by its `land_by` at the latest (3.5.4), and a cut-off ends within `Tol` of it, so the wait is bounded by `land_by + Tol` of the earlier transfer, and is short when the transfer simply completes.
  3. It then replies with **neither `DECLINED` nor `LANDED`**. This is the existing case of B.2 ("the OSD started a push, wrote some bytes, and answered inline"), so the client fences `D` after the reply, and no change to the lease document is needed. **The wait of step 2 is what makes `D` enough:** a reply sent while the write was still in flight could be followed by a cut-off that ends `Tol` later, and `p + D` would fall short of `s + A`. After the wait, every cut-off has ended, which is why `D` omits `Tol` (`rdma-lease-and-fencing.md` B.3).
  The cost is a reply delayed, only in this rare case, until the earlier transfer ends. If the OSD is no longer primary, `PG::on_change()` drops the request with no reply and the client fences `A` from its send (B.4), as for any attempt that got none. **Pulls need none of this:** a pull only reads the window, carries no flag and needs no fence; the earlier instance's result is discarded when it resumes, and the new instance pulls again if its bounds allow.
- **Inter-OSD gather windows are owned by the `ReadOp`, not by the op** (14.4). The Crimson primary lends a window (`allocate_buffer(…, ACCESS_REMOTE_WRITE)`) from `ReadPipeline::do_read_op()`, which is shared code. An interval change does not free it unless the `ReadOp` is destroyed, and `ECBackend::on_actingset_changed()` is empty in Crimson today (`ec_backend.h:44`). It must call `read_pipeline.on_change()`, for `same_primary` true and false, and `PG::stop()` already reaches it with `false`. That destroys each `ReadOp`, and the destructor of `gather_windows_t` quarantines every window still held to `sent_at + A` (14.4). A retried read allocates a new window, and the first RDMA ends by its own `land_by` or is cut off. Two things are **not verified**: what the coroutine that awaits the read sees when its `ReadOp` is destroyed (the completion holds a `seastar::promise`, `ec_backend.cc:69`, and a promise destroyed unfulfilled gives `broken_promise`; whether that is turned into an interruption or reaches the op as an error has not been read), and the order of destruction at PG stop. A test of each is in 16.2. Crimson also cannot lend a window until the OSD lease and heartbeat-stamp work of `rdma-lease-and-fencing.md` (3.13, Crimson note) exists, because an OSD with no usable clock sample for a peer sends that peer no descriptor.

```mermaid
sequenceDiagram
    participant C as Crimson op (coroutine, shard N)
    participant J as crimson rdma_push_job
    participant E as RDMAExecutor (shard N)
    participant R as Reactor N
    participant B as Backend
    C->>J: co_await job.run()
    J->>E: rdma_push_async(..., callback{promise})
    Note over C,E: coroutine suspended, reactor free
    loop each reactor iteration
        R->>E: poller: rdma_poll()
        E->>B: poll() / start()
    end
    B-->>E: completion
    E->>J: callback: promise.set_value({r, started})
    R->>C: coroutine resumes, builds the reply
```

---

## 12. Execution Model & Concept Reference (RDMA Write Push vs. RDMA Read Pull)

### 12.1. Summary Comparison Table

| Architectural Concept | RDMA Write Push (Read Delivery Path) | RDMA Read Pull (Write Payload Path) |
|---|---|---|
| **Placement Geometry** | `rdma_placement_plan` (list of triples) | `rdma_placement_plan` (`linear_plan` per op) |
| **Op Descriptor** | `rdma_push_plan` (`read_push` in prototype) | `rdma_pull_plan` (`pull_op` in prototype) |
| **Transfer Work Unit** | `rdma_push_job` (`push_job` in prototype) | `rdma_pull_job` (`pull_job` in prototype) |
| **Execution Job Granularity** | **Per-Op** (1 `rdma_push_job` per op) | **Per-Request** (1 `rdma_pull_job` per `MOSDOp`) |
| **Multi-Op Execution Flow** | **Concurrent**: across worker threads, and within one worker, as far as the backend can run them in parallel | **Sequential / Serialized**: one op after another, on one worker |
| **Partial Failure Handling** | **Independent Fallback** (failed op goes inline) | **Strict All-or-Nothing** (aborts remaining pulls) |
| **Coordination / Join Tracker** | `rdma_push_results` (`oob_reply` in prototype) | `rdma_pull_results` (`pull_set` in prototype) |
| **Object Concurrency Guard** | `rdma_push_fences` (blocks later writes) | `oob_pull_holds` (holds ops behind parked write) |
| **Scheduler Kick** | `PGRdmaPushKick` (clears read fence) | `PGRdmaPullKick` (unparks write & consumes data) |

---

### 12.2. RDMA Write Push Concepts (Read Path)

> Section 13 proposes that `rdma_push_job` also serves inter-OSD pushes (the EC gather), with the completion path split out into a sink. The description below is of the client read path.

1. **`rdma_placement_plan` (`placement_plan`)**:
   - A direction-agnostic geometric layout mapping local OSD buffer extents to remote client memory window offsets via `placement_triple`s ($\langle\text{local\_ofs}, \text{client\_ofs}, \text{len}\rangle$).
   - Can contain multiple disjoint ranges (e.g. `sparse_plan` for sparse file extents, `ec_direct_plan` for interleaving EC stripe chunks).
2. **`rdma_push_plan` (`read_push`)**:
   - Encapsulates the complete execution context for one read op: the placement plan, local buffer payload, target window token, timing bounds, and backend executor pointer.
3. **`rdma_push_job` (`push_job`)**:
   - A worker queue item inheriting `rdma_job` (`xfer_job`).
   - Represents the RDMA Write push of **a single op**.
   - Submitting a multi-op read request spawns multiple independent `rdma_push_job` instances that execute concurrently. Each goes to the inbox of a worker (11.4), and a worker keeps several in flight, so the jobs of one request can overlap on one worker as well as spread across workers.
4. **`rdma_push_results` (`oob_reply`)**:
   - An atomic join tracker shared across all `rdma_push_job`s in a request.
   - Allows independent fallback: if $op_0$ succeeds over RDMA but $op_1$ fails, $op_0$ data is cleared while $op_1$ falls back to inline delivery in `MOSDOpReply`.
   - The final `rdma_push_job` to complete triggers `rdma_push_results::send_reply()` and enqueues `PGRdmaPushKick` to dissolve the object's read fence.

---

### 12.3. RDMA Read Pull Concepts (Write Path)

1. **`rdma_pull_plan` (`pull_op`)**:
   - Describes the read parameters for a single pulled write op (length, remote window base offset, delivery token, checksum requirements).
2. **`rdma_pull_results` (`pull_set`)**:
   - A stateful tracker attached to the `OpRequest` that records the pull lifecycle (`in_flight` $\rightarrow$ `settled` $\rightarrow$ `consumed`).
   - Stores the parked `kick_target` (`pgid`, `head`, `epoch`) and holds the fetched `bufferlist` memory until the PG resumes and consumes it into `OSDOp.indata`.
   - Safely handles interval changes and resends via `pulls_out`.
3. **`rdma_pull_job` (`pull_job`)**:
   - A worker queue item inheriting `rdma_job` (`xfer_job`).
   - Represents the RDMA Read fetch for **the entire request** (contains a vector of `rdma_pull_plan`s).
   - **Serialized Execution & Fail-Fast**: Executes each `rdma_pull_plan` sequentially: the callback of one op queues the next (11.3). Whether the ops of one request should go out together is left for measurement. If any op fails or times out past its lease deadline, the job immediately aborts remaining pulls to conserve network bandwidth and NIC resources.
   - **Transactional Atomicity**: All write payloads in a compound request must be present in local memory before the PG can log and replicate the transaction.
   - Upon completing all pulls, `rdma_pull_job::settle()` settles `rdma_pull_results` and triggers `PGRdmaPullKick` to unpark the write.


---

## 13. Unified RDMA Push Job (Client Read Push and Inter-OSD Push)

> **Status: proposed.** Section 12 describes today's `push_job` as the per-op RDMA Write job for client reads. This section extends it to inter-OSD transfers, starting with the EC gather (`ECSubRead`). Names follow section 5.2 (`push_job` → `rdma_push_job`, `oob_reply` → `rdma_push_results`); the prototype name is given in parentheses where it helps.

### 13.1. Motivation

The prototype has two classes that do the same transfer for different callers (`src/osd/oob_read_delivery.h`):

| | `push_job` (client read) | `sub_read_push_job` (EC shard → primary's gather window) |
|---|---|---|
| RDMA call | `exec->execute_plan(key, token, payload, plan, budget_left(bounds), &started)` | The same call, with `key = "ec gather"` |
| `xfer_job` hooks | `pinned_bytes`, `post_by`, `inline_only` (= `here`), `run`, `expire`, `dump` | The same six. The merged job adds `start()` (11.3) |
| Job never runs (refused, expired, shed, dropped) | Result `{r, started=false}`; the op is declined | `decline()`, then the reply is sent with the data inline |
| Short or failed push | Data stays inline in the `MOSDOpReply` | Data stays in `buffers_read` of the `MOSDECSubOpReadReply` |
| Completion sink | `std::shared_ptr<oob_reply>`: N jobs per reply, reference-counted, with a guard held by the op thread | A raw `MOSDECSubOpReadReply*`: one job per reply |
| Result encoding | `finish_op()`: strips `outdata`, sets `res.bytes`, `attempt_flags(placed, started)`: a placed op is `LANDED`, optional crc64nvme/crc32c over placed ranges | Sets `push_declined = !started`; on success sets `pushed` and `pushed_crc` (crc32c of `all`) and clears `buffers_read` |
| Plan | linear, sparse or EC-direct, built under the PG lock | Always `linear_plan(0, len)` |
| Bounds | include `readable_until` | `nullopt` |

Everything in the first four rows is the same, and everything in the last four is a caller-specific way of reporting the outcome. Two classes that share the transfer but not the reporting will drift: the meaning of *started*, *declined* and *landed* is defined twice, and a fix to one is easily missed in the other.

`message-rdma-design.md` already plans to carry `rdma_delivery_t` in `ECSubRead` and `rdma_result_t` in `ECSubReadReply`, in place of the ad-hoc `push_token`, `pushed_crc` and `push_declined`. A common job removes the last place where the two paths differ in how they report the outcome of a transfer.

The goal is **one write job for every RDMA Write push, whoever asked for it**, so that the job, its timing rules (`post_by`, `land_by`, lease and fence), its counters and its tests are shared by client reads and by inter-OSD pushes.

### 13.2. Design

The job owns the transfer. A *sink* owns what happens when it ends.

```cpp
namespace ceph::rdma {

/// What one push did. Already exists as push_result in the prototype.
struct rdma_push_result {
  ssize_t r = -ECANCELED;       ///< bytes placed, or a negative errno
  bool started = false;         ///< a write was handed to the transport
};

/// Where the outcome of a push goes. done() is called exactly once.
class rdma_push_sink {
public:
  virtual ~rdma_push_sink() = default;
  virtual void done(const rdma_push_result& res) = 0;
  virtual void dump(ceph::Formatter* f) const {}
};

class rdma_push_job final : public rdma_job {          // push_job / sub_read_push_job
public:
  rdma_push_job(CephContext* cct, std::string key, std::string token,
                ceph::buffer::list data, rdma_placement_plan plan,
                bounds_t bounds, bool here,
                std::unique_ptr<rdma_push_sink> sink);
  ~rdma_push_job() override;                           // done({-ECANCELED}) if not finished

  uint64_t pinned_bytes() const override { return data.length(); }
  mono_clock::time_point post_by() const override { return bounds.post_by; }
  bool inline_only() const override { return here; }
  void run() override;       // inline: rdma_push(...), then sink->done(...)
  void start(std::function<void()> finished) override;  // worker: rdma_push_async(...) with a callback that calls sink->done(...) (11.3)
  void expire(int r) override; // sink->done({r, false})
  void dump(ceph::Formatter* f) const override;
  ...
};

}
```

The job holds a `bufferlist` reference to the data and does not interpret it. Nothing in it knows about `MOSDOpReply`, `MOSDECSubOpReadReply`, object names, checksums or sparse extents.

**Two sinks** replace the two completion paths:

| Sink | Replaces | `done()` does |
|---|---|---|
| `client_read_sink` | The tail of `push_job::finish()` | `join->finish(p, result)`, with `p` the `read_push` minus its payload (op index, sparse extents, requested checksums), which runs `finish_op()` for that op and drops a reference on `rdma_push_results` (`oob_reply`). The last reference sends the `MOSDOpReply`. |
| `ec_sub_read_sink` | The tail of `sub_read_push_job::run()` and `decline()` | Sets `push_declined` (or `FLAG_DECLINED` in the `rdma_result_t` of `message-rdma-design.md`). If every byte was placed, fills `pushed` and `pushed_crc`, clears `buffers_read`, and sets `FLAG_LANDED`. Then calls `send(reply)`. |

Both sinks already run on the thread that completed the push (a `Transfers` thread, or the submitting thread when `inline_only()`), so no thread hand-off is added.

**Submission.** `submit_pushes()` loops over several jobs for one reply and returns `handed_off`. The EC path submits one job from `_handle_message` and calls `job->expire(r)` itself when `submit()` refuses it. A small `submit_one(job)` helper, used by both, keeps the refusal handling in one place; `submit_pushes()` calls it in its loop.

### 13.3. What stays outside the job

| Concern | Where it lives | Why |
|---|---|---|
| Plan construction (`plan_read_push`: linear, sparse, EC-direct) | The client read path, under the PG lock | Only client reads have sparse and EC-direct plans |
| Checksums | The sink's `done()` | The job does not need to know whether the result carries crc32c over the whole payload (EC) or per-range crc64nvme/crc32c (client). Both are computed on the completing thread, as today |
| Join over several ops, the read fence, `hand_off()` | `rdma_push_results` and `PrimaryLogPG` | The EC path has no work left after submitting, so it needs none of it |
| The reply object and its reference | The sink | `oob_reply` is tied to `MOSDOpReply` (`claim_ops`, `set_oob_results`) |

**RGW is not a sink.** The job exists to carry timing bounds, to hand the transfer to a worker thread, and to deliver the outcome to a sink. RGW needs none of these: it has no deadline, it blocks on its own request thread, and it has nothing to report to except its caller. RGW therefore calls `RDMAExecutor::rdma_push()` and `RDMAExecutor::rdma_pull()` directly (2.1). Crimson has its own job classes, which await a future (11.6). `Transfers` and the classic job classes are created and used only when `Role::OSD` is given to `init()` with `transfers` true (4.1).

### 13.4. Challenges

1. **One result, two wire shapes.** `oob_result_t` flags and `push_declined`/`pushed` both reduce to *none placed / partly placed / all placed*, plus *started*. The sinks map this; the mapping is a few lines each. Once `ECSubReadReply` carries `rdma_result_t`, the two shapes are the same type, and `ec_sub_read_sink` shrinks.
2. **`LANDED` is set on both paths.** The prototype set it for client reads only, from `delivery_complete()`; the EC path did not read it and relied on `window_sync()` plus the crc check. Since every backend promises delivery-complete writes (3.4.2), the common job reports every placed op as landed to both sinks. Section 14 uses it to decide whether the primary may use a gathered buffer in place.
3. **Extent layout in the EC reply.** `rdma_result_t` has ranges in window space and a crc, but no object name or object offset. A shard can return fewer extents than requested (short read, error on one object), so the primary cannot always rebuild the layout from the ranges alone. `ec_sub_read_sink` therefore keeps the `pushed` extent map in the reply; this is a property of the sink and not of the job.
4. **Data ownership.** `sub_read_push.all` shares buffers with `reply->buffers_read`, because the reply needs them for its inline fallback. `read_push.payload` is a separate bufferlist. In the common job the job holds one reference; the sink holds whatever it must clear on success (for EC, `buffers_read`).
5. **Logging and `dump()`.** The client job logs the object name; the EC job logs `pgid` and `tid` captured when the job was created (the reply's `pgid` names the primary, not this shard). The sink provides `dump()` fields; the job prints the common ones. A partial placement is logged at level 0 in `push_job::run()` and level 10 in `sub_read_push_job::run()`; pick one.
6. **Destructor.** Both classes finish "not started" from the destructor today. With sinks, the destructor calls `done({-ECANCELED})` if the job did not finish, and for the EC sink that sends the reply from a destructor, as now. A job on a worker is destroyed by the worker after `rdma_poll()` has returned (11.4), never from inside the executor's callback.
7. **Statistics.** `Transfers` has push and pull latency counters only, so client and EC pushes already share `push_lat`. On a worker the latency is `start()` to the callback, so it includes the time the request waited in the executor's queue (11.4). If EC gather traffic should be reported separately, the job needs a `kind` tag.
8. **Tests.** `test_ec_gather.cc` constructs `sub_read_push_job` and the reply directly; it moves to constructing the job with an `ec_sub_read_sink`. Client tests change in the same way.

### 13.5. Follow-up work: `pull_job`

This section covers the Write push only. The same unification is needed for the Pull side, because `ECSubWrite`, `MOSDRepOp` and `MOSDPGPush` will use RDMA Read in the opposite direction (`message-rdma-design.md`; `rdma-lease-and-fencing.md` 3.13 lists the lender and receiver per message): the peer reads the sender's staging memory instead of the sender writing into the peer's.

`pull_job` differs from `push_job` in ways that a common interface must allow for, and that this document does not yet resolve:

| | Push | Pull |
|---|---|---|
| Granularity | One job per op | One job per request (`pull_op` vector, sequential) |
| Failure | Independent per op; failed op goes inline | All-or-nothing; remaining pulls abort |
| Fallback | Data in the reply | `-EOPNOTSUPP` means nothing was read and the sender resends inline; `-EIO` is a failed read |
| Result flags | `DECLINED`, `LANDED` | Neither: a pull only reads, so it needs no fence after a reply |
| Sink | Reply, then push fence kick | Settles the `pull_set`, then pull kick |
| Data lands in | Remote memory | Local arena buffers (`take()`), with crc computed as bytes arrive |

Open questions for that work: whether `rdma_push_job` and `rdma_pull_job` should share a base template (`rdma_transfer_job<Sink>`) or only `rdma_job`; how the receivers of `ECSubWrite`, `MOSDRepOp` and `MOSDPGPush` report a refused or failed pull so that the sender can resend inline (a client write does this with `-EOPNOTSUPP`); and how the REMOTE_READ buffers of section 14 are fenced (3.13 of `rdma-lease-and-fencing.md` gives the rule).

---

## 14. Replacing Gather Windows with Arena Buffers

> **Status: proposed. Not yet validated by measurement.** The registration-cost concern in 14.6 is the main open risk. The section assumes the `Arena` stays as it is today (no registration hooks, no registration-only regions); registration stays in the transport backends. Its one possible change to `Arena` is in 14.6 (shared buffers).

### 14.1. Motivation

Today the OSD has two kinds of memory in one arena (`src/common/oob_arena.{h,cc}`, `src/osd/osd_ofi.cc`, `src/osd/osd_cuobj.cc`):

| | Arena buffers | Gather windows |
|---|---|---|
| How allocated | Buddy allocator, 1 MiB to 64 MiB, any number | `Arena::reserve()` at startup: 16 × 8 MiB, fixed, outside the buddy allocator |
| Registration | The whole arena, once, local only (OFI `FI_WRITE`/`FI_READ`; cuObject `registerBuffer`) | Each window separately (OFI `FI_REMOTE_WRITE`; cuObject: a slot of one DC target) |
| Remote key | None a peer can use | Per window; on OFI replaced on every release (`ofi_rma_window_rekey`) |
| Lifetime | One transfer | Lent and returned |
| Can the NIC write from it zero-copy | Yes (`Arena::hold()`, `write_staged()`) | No: `hold()` fails for memory taken by `reserve()` |

Windows exist for one reason: where a transport can deliver a late duplicate of a write that already completed, a peer-writable region must be revocable before its memory is reused, and revocation works on a registration, not on a range inside one. Only libfabric over a provider that can use RUDI (reliable unordered delivery with retransmission that keeps no connection state: UET and slingshot today), and only for memory registered to allow it, can do that (14.5). cuObject cannot, and neither can libfabric over tcp, shm or verbs. That fits the table: the windows are re-keyed on every release on OFI, and have a constant token on cuObject. They cost three things:

1. **A copy.** `take_pushed()` copies every pushed byte from the window into an arena buffer, in 256 KiB slices with crc32c, so that the window can be released at once. The comment in `ec_gather.h` gives the reasons: integrity against late writes, and window scarcity.
2. **Scarcity.** Sixteen windows serve all concurrent EC reads on the OSD, and a read lends one per remote shard (3 to 5 for a typical 4+2 pool).
3. **Rigidity.** Each window is 8 MiB. A 64 KiB sub-read (the `min_bytes` threshold) occupies a whole window; a sub-read over 8 MiB cannot use one.

RGW's relay path (`src/rgw/rgw_rdma_rc_session.cc`) already uses a different model for the same problem. It takes a buffer from the same kind of arena (`Arena::alloc`), registers it per session with the remote access it needs, re-keys it afterwards (`rekey_relay()`, `release_buffer()`), and holds it out of the arena for a quarantine when a late write may still arrive. It needs no copy.

The proposal is to **make the second model the only one**: one allocator for every buffer, with the access a buffer needs chosen when it is allocated, and with revocation as an operation on a buffer.

### 14.2. Permissions

A buffer is allocated with the access that peers need. Local use needs no per-buffer registration, because the whole arena is already registered for local access.

| Access | Use | Registration |
|---|---|---|
| `LOCAL` (default) | OSD client-read staging, pull targets, `read_into()` targets, RGW cuObject staging (`RGWCuObjServer`): all buffers of `allocate_buffer()` (3.2) | None per buffer; covered by the arena registration |
| `REMOTE_WRITE` | EC gather buffer (peer writes); RGW relay GET and PUT buffers (`rc::Service`, which goal 7 excludes from this redesign: it keeps its own registration code for now, and this is the interface it would move to) | Per buffer, remote-writable |
| `REMOTE_READ` | Staging that a peer pulls (future: `ECSubWrite`, `MOSDRepOp`, `MOSDPGPush`) | Per buffer, remote-readable; needs `ofi_rma_ep_reads()` or the cuObject equivalent |
| Both remote flags | Not needed by any current path | Reserved |

The OSD's client read and write I/O need no remote access: the client owns the remote memory, and the OSD only writes from or reads into its own local staging. So the interface works for them by taking the default, and **the per-buffer cost applies only to gather and, later, to inter-OSD pull staging.**

RGW needs per-session properties that `Access` does not express: a protection domain of its own, an iova starting at 0, and zeroing before exposure (`make_buffer()` in `rgw_rdma_rc_session.cc`). They are transport options, not access flags. Section 1 (goal 7) keeps `rc::Service` out of this redesign, so the interface only has to leave room for them (an optional per-transport `options` argument, to be defined when `rc::Service` is migrated). `RGWCuObjServer`, which is in scope, uses `LOCAL` buffers and is unchanged by this section.

### 14.3. Interface

In `src/rdma/rdma_types.h`:

```cpp
/// What a peer holding the buffer's token may do with it.
enum Access : unsigned {
  ACCESS_LOCAL        = 0,   ///< no peer access; covered by the arena registration
  ACCESS_REMOTE_WRITE = 1,
  ACCESS_REMOTE_READ  = 2,
};

/// The executor's record of a buffer that has a registration of its own. A caller
/// never holds one: it holds the buffer::ptr that allocate_buffer() returned, and the
/// executor finds the record by the ptr's arena offset, in a map that has one entry
/// for each buffer of access other than ACCESS_LOCAL. (3.1 shows the fields that every
/// buffer has; this is the same struct with the fields of this section added.)
/// Replaces RDMAWindow.
struct RDMABufferEntry {
  void*    ptr = nullptr;
  size_t   size = 0;
  uint64_t offset = 0;
  unsigned access = ACCESS_LOCAL;
  bool     revoked = false;         ///< revoke_buffer() ran since the last token was issued; the release need not re-key
  ceph::mono_time quiet_at{};       ///< set by quarantine_buffer(): the buffer is not reused before this time, whenever its last reference goes. Default (the epoch): no hold
  uint64_t reg_id = 0;              ///< the backend's registration; 0 for LOCAL
  std::string token;                ///< what a peer is given; empty for LOCAL
  void*    transport_handle = nullptr;
};
```

Every buffer is a shared arena buffer (`Arena::alloc_shared_ptr()`), so there is no `shared` field and no second allocation call: `Arena::hold()` and `write_staged()` work on all of them. The last reference to the `buffer::ptr` runs the executor's release, which does what `free_buffer()` did: the re-key (where `needs_revoke()`), the quarantine, the cache of 14.6, or the deregistration and `Arena::free()`. There is therefore no `free_buffer()` for a caller to call or forget.

In `RDMAExecutor`, `allocate_buffer()` (3.2) gains an `access` argument, and the other calls are added. They take the `buffer::ptr` that `allocate_buffer()` returned. `acquire_gather_window`, `release_gather_window` and `RDMAWindow` are removed:

```cpp
/// 3.2's allocate_buffer(), with the access that peers need. For ACCESS_LOCAL, `token`
/// is as in 3.2. For another access, `token` is empty and the buffer is taken from the
/// backend that lends memory (s_lender_backend): the buffer is for a peer to write
/// into, so no token of a client chooses its backend. Empty ptr when the backend cannot
/// register it, as well as for the reasons in 3.2.
static ceph::buffer::ptr allocate_buffer(size_t size, const std::string& token,
                                         unsigned access = ACCESS_LOCAL);

/// Token naming [ofs, ofs+len) of the buffer, for a peer. Empty for ACCESS_LOCAL.
static std::string buffer_token(const ceph::buffer::ptr& b, uint64_t ofs, uint64_t len);

/// Make every token issued for the buffer stop working, now. Returns 0, or a
/// negative errno with the buffer's key unchanged (-EOPNOTSUPP: the backend
/// cannot revoke). Replaces the re-key done inside release_window(). A no-op
/// returning 0 where !needs_revoke().
static int revoke_buffer(const ceph::buffer::ptr& b);

/// Order reads of the buffer after the transport's placement of peer writes
/// (the old window_sync()). A no-op where the backend needs none.
static void buffer_sync(const ceph::buffer::ptr& b);

/// Keep the buffer out of use until `quiet_at`, as a revoke that may not stop a write
/// already in the fabric needs (see 14.5). `quiet_at` is a point on the local
/// monotonic clock (the sender's own, counted from its send: `rdma-lease-and-fencing.md`
/// 3.13), not a duration. It replaces the quarantine_ms argument of free_buffer() and of
/// release_window(), which counted from the moment of release. A duration is wrong
/// when the last reference outlives the abandon (a bufferlist that still holds the
/// buffer): the hold would start late. An absolute time cannot be shortened by a late
/// release, and it can be set from any state of the read. A later call keeps the later
/// time; a time already past is a no-op. It takes effect at the release, so a caller
/// that holds the only reference can call it and then let go.
static void quarantine_buffer(const ceph::buffer::ptr& b, ceph::mono_time quiet_at);

/// Whether the buffer was registered so that its transport may deliver a late
/// duplicate of a write that already completed (libfabric with IDEMPOTENT_SAFE,
/// where RUDI can be used; 14.5). Where false (cuObject; libfabric tcp, shm and
/// verbs), a LANDED reply means no more writes will come, so the buffer is used in
/// place with no revoke, and the release does not re-key.
static bool needs_revoke(const ceph::buffer::ptr& b);

/// Where needs_revoke(): whether revoke_buffer() ends the old key at once for this
/// buffer's backend and configuration (for OFI: rekey_window() works, see 14.5).
static bool revokes_keys(const ceph::buffer::ptr& b);
```

The executor finds the record from the `ptr` and calls the backend. Passing a `ptr` that did not come from `allocate_buffer()` with a remote access (no record) makes `buffer_token()` return an empty string, `revoke_buffer()` and `buffer_sync()` do nothing, and `needs_revoke()` return false.

In `RDMABackend`, replacing `acquire_window`, `release_window` and `window_sync`:

```cpp
virtual int  register_buffer(const Arena::slice_t&, unsigned access, RDMABufferEntry*) { return -EOPNOTSUPP; }
virtual int  rekey_buffer(RDMABufferEntry*)          { return -EOPNOTSUPP; }
virtual void deregister_buffer(RDMABufferEntry*)     {}
virtual void sync_buffer(const RDMABufferEntry&)     {}
virtual bool needs_revoke() const                    { return true; }   // fail safe: a backend opts out
virtual bool revokes_keys() const                    { return false; }
```

`OfiBackend` implements these over `ofi_rma_window_register`, `ofi_rma_window_rekey`, `ofi_rma_window_deregister` and `ofi_rma_ep_sync`, which it already uses for windows. Whether a buffer is registered with `IDEMPOTENT_SAFE`, and so whether `needs_revoke()` is true, is decided once at initialisation from the provider (14.5). `CuObjBackend` overrides `needs_revoke()` to return false: cuObject does not deliver late duplicates, so it never re-keys a gather buffer. What it must still do is register a buffer for remote write, per gather or from a cache (14.6); whether `OSDCuObj`'s DC target can take a registration per arena buffer has not been checked (14.8). RGW's relay path already registers per buffer with `ibv_reg_mr` and a DC target token (`rgw_rdma_rc_session.cc:600-616`).

### 14.4. EC gather with arena buffers

```mermaid
sequenceDiagram
    participant P as Primary (ReadPipeline)
    participant A as Arena
    participant S as Shard (rdma_push_job)
    P->>A: allocate_buffer(bytes, "", REMOTE_WRITE)
    P->>S: ECSubRead(rdma_delivery_t: buffer_token)
    S->>S: rdma_push into the buffer
    S->>P: ECSubReadReply(rdma_result_t: LANDED, crc32c)
    P->>P: buffer_sync(), then revoke_buffer() (only where needs_revoke)
    P->>P: verify crc32c in place
    P->>P: hand the buffer to the bufferlist
    Note over P,A: last bufferlist reference: the executor's release
    P->>A: release: re-key if needed, cache it (14.6)
```

What happens after the reply depends on the backend (14.3):

| Backend | Registered `IDEMPOTENT_SAFE` | `needs_revoke()` | `revokes_keys()` | After a `LANDED` reply |
|---|---|---|---|---|
| cuObject | not applicable | false | not asked | `buffer_sync()`, check the crc32c in place, use in place. No revoke, no copy, no re-key on free |
| libfabric `tcp`, `shm`, `verbs` | no | false | not asked | As cuObject |
| libfabric UET, slingshot, and any other or unrecognised provider | yes | true | true (in place on UET; elsewhere by registering again) | `buffer_sync()`, `revoke_buffer()`, check in place, use in place |
| Any libfabric provider, with the test option (14.5) | yes | true | true (by registering again) | As the row above |
| A provider that needs a revoke and cannot (`-EOPNOTSUPP`) | yes | true | false | As today: the buffer is a landing zone, `take_pushed()` copies out of it, and `quarantine_buffer(b, quiet_at)` holds it out until the fence has run |

Where the data is used in place:

1. `do_read_op()` calls `allocate_buffer(len, "", ACCESS_REMOTE_WRITE)` for each remote shard that qualifies, in place of `acquire_gather_window()`, and puts `buffer_token()` in the sub-read.
2. When a reply says the data was pushed, `handle_sub_read_reply()` calls `buffer_sync()`, and then `revoke_buffer()` where `needs_revoke()`. After revoke the old token stops working, so no later write, duplicate or stray, can change the bytes.
3. The crc32c is verified in place. This is the check that `take_pushed()` does during its copy, now done after the buffer can no longer change.
4. The buffer goes into `buffers_read` as the `buffer::ptr` that `allocate_buffer()` returned, whose last reference runs the executor's release. There is no copy. Because every buffer of `allocate_buffer()` is a shared arena buffer, `Arena::hold()` works on it, so the client-read push can send it with `write_staged()` as for any other arena data.

Where `needs_revoke()`, the order *revoke, then check, then use* matters. Checking first and revoking later leaves a window in which a peer can still write between the check and the send.

Where `!needs_revoke()`, nothing needs to stop a write after the reply, because none can follow a `LANDED` reply: the shard's push completed, the transport does not repeat it, and a sub-read that is resent or delayed past its lease is declined by the shard's lease check, with the primary's fence behind it (`rdma-lease-and-fencing.md` 3.13). The primary relies on those rules as it does for the client windows; revoking would add nothing. This also removes the re-key, and on providers that re-register, the registration, from every gather.

If a reply is not a clean push (inline reply after an attempted push, crc or length mismatch, no reply), the buffer is released with a quarantine as `release_window()` does today, on every backend. `rdma-lease-and-fencing.md` 3.13 sets the time: `quiet_at = min(p + Dr, sent_at + A)` after a reply (`p` is the primary's time of the reply), `sent_at + A` (with the 1% skew margin) with none, where `sent_at` is the primary's own monotonic time when it sent the sub-read. Where `needs_revoke()`, `revoke_buffer()` is still called first, so that the old key stops working at once; the quarantine covers a write that was already in the fabric.

**Who owns a window, and when it is freed.** A first RDMA that outlives its request (the gather was abandoned, an interval change cleared it, the shard never replied) is never stopped by the primary. The shard's push runs to its end or is cut off at its own `land_by`. What the primary must guarantee is that **the window is freed eventually, and never before the fence has run**:

1. **The `ReadOp` owns its windows** (`gather_windows_t`), together with `sent_at` for each. Nothing else can free one. A window is released in exactly three ways: a reply that makes it clean (`release(shard, true)`: matching push, declined push, zero bytes), a reply that does not (`quiet_at` from 3.13, after a reply), or the destruction of the `ReadOp` with the window still held (cancel, interval change, PG stop), which is `quiet_at = sent_at + A`.
2. **The retry gets a new window.** A resent or restarted read has a new tid and a new `ReadOp`, and allocates a new buffer. The old buffer is not on `free_` until `quiet_at`, so the two cannot alias. The first RDMA lands in the old buffer or is cut off, and the shard's late reply finds no `ReadOp` (its tid is gone), so it cannot shorten the hold.
3. **A window whose descriptor was never sent** (the local shard, or a message that was not queued) has no fence: it is released at once.
4. **The hold is absolute.** `quiet_at` does not depend on when the last reference goes (see `quarantine_buffer()`), so a bufferlist that keeps the buffer, or a destructor that runs late, can delay the free but never make it early.
5. **Memory is held for up to `A`** (9 s at the defaults, 12 s at the caps) per abandoned window. After an interval change with many gathers outstanding, `allocate_buffer()` may fail; the next read then goes inline, as when no window is free today (16.3, risk 11).
6. **Whoever clears `tid_to_read_map` must do so on every interval change and on stop.** The classic OSD does it in `ECBackend::on_change()` → `ReadPipeline::on_change()`. A read whose shard never replies, and where no interval change comes, stays until the PG is reset, as today.

**Crimson** needs two things before it lends a window (11.6): `ECBackend::on_actingset_changed()` (empty today, `ec_backend.h:44`) must call `read_pipeline.on_change()`, and the OSD lease and heartbeat-stamp code of `rdma-lease-and-fencing.md` (3.13, item 4 of the Crimson note) must exist, since without a usable sample for a peer the primary sends it no descriptor and so lends it no window.

### 14.5. Revoke and deregister

This section applies where `needs_revoke()` is true. `ofi_rma_window_rekey()` has four outcomes that the interface must keep:

| Outcome | Meaning | The release of the buffer does |
|---|---|---|
| `0`, in place (UET `FI_UET_MR_REKEY`) | New key, same registration, old key quarantined by the provider | Buffer is reusable at once |
| `0`, re-registered (tcp, shm, and others that cannot re-key in place) | New registration under a key not in `retired`; old region closed, old key in `key_quarantine_ms` quarantine | Buffer is reusable at once |
| `-EOPNOTSUPP` | The provider's registration cache handed back the old key; closing a region does not revoke it either | Buffer is held for `key_quarantine_ms`, as RGW does (`rgw_rdma_rc_session.cc:689`); `revokes_keys()` is false for this configuration |
| `-EINPROGRESS` | An insert held a `FI_THREAD_DOMAIN` endpoint past `insert_wait_ms` | The buffer stays in the cache marked `needs_rekey`; the re-key is retried before it is handed out again, and if that fails too it is deregistered (14.6). Nothing is lent meanwhile, as `OSDOfi::release_window()` does today |

A provider that needs `FI_MR_CACHE_MONITOR=disabled` to re-key (`ofi_rma.h` names verbs and efa) keeps that requirement wherever a gather buffer is re-keyed: efa, which is not on the list of 14.5, and any provider under the test option. Without it the re-key returns `-EOPNOTSUPP` and the buffer takes the copy path above, which is safe. A `verbs;ofi_rxm` gather in normal operation is not re-keyed and does not need it; RGW's relay path, which does re-key, is unchanged.

**Which transports need it.** A late duplicate of a completed write comes from RUDI, which retransmits without connection state (`ofi_rma.h:411-416`), and the lease and fence cannot bound it. Revocation is the safety mechanism where it can happen, and only there. What was established by the owner of this design (it is not covered by a test in the repository):

- cuObject does not produce late duplicates.
- libfabric over `tcp`, `shm` and `verbs` does not.
- Only UET and slingshot support RUDI today.
- RUDI is used only for memory registered with `IDEMPOTENT_SAFE`. Memory registered without it is never sent to over RUDI, so it gets no late duplicates.

There is no query that tells whether a libfabric provider can use RUDI. The decision is therefore made by name, and made to fail safe.

**The rule, in `OfiBackend`.** At initialisation, after the endpoint is open, the backend reads the provider that libfabric chose (`ofi_rma_ep_provider()`, the name in `fabric_attr->prov_name`, which for a layered provider is `"verbs;ofi_rxm"`), and takes the part before the first `;`. One boolean, `idempotent_safe`, is computed once:

```
idempotent_safe = !( core == "tcp" || core == "shm" || core == "verbs" ) || force_idempotent_safe
```

It is a list of the providers that are **known** not to need it. Anything else is treated as needing it: UET, slingshot (`cxi`, name not checked here), `efa`, a provider that is not on the list, a layered name that does not start with one of the three, and an empty name. `"verbs_x"` does not match `"verbs"`; the comparison is of the whole part before the `;`. The function sits with `is_verbs_provider()` and `needs_net_raw()` (`src/common/oob_config.cc` today), so that it can be tested without an endpoint, as `needs_net_raw()` is in `src/test/common/test_oob_caps.cc`.

The boolean has two uses, and they are one decision:

| Where `idempotent_safe` | Registration of a remote-writable buffer | `needs_revoke()` | A free |
|---|---|---|---|
| true | with `IDEMPOTENT_SAFE` | true | re-keys (`revoke_buffer()` / `rekey_buffer()`) |
| false | without it | false | does not re-key |

`needs_revoke()` reads the same value that the registration used, and is never computed from the provider name again. The two cannot disagree. The dangerous combination is a buffer registered with the flag and not re-keyed, which allows a late write into reused memory; the other, a re-key of a buffer registered without the flag, only costs time. Every case that is in doubt (a name that is not recognised, the option below, a failure to read the provider name) falls on the first row.

**The flag lives in `ofi-rma`.** `IDEMPOTENT_SAFE` is **bit 63 of the `requested_key` argument** of the registration calls (`fi_mr_reg()`, and `fi_mr_attr::requested_key` for `fi_mr_regattr()`). The library owns registration (`reg()` in `endpoint.c`), so the change is there, and the prototype **never sets the bit, so RUDI cannot be used with it today**. That also means that, until the change is made, the late-duplicate risk does not arise in the prototype on any provider, and the re-key that the window pool does on release is a defence for a case that cannot yet happen.

What `ofi-rma` has to change:

1. **A new access bit.** `ofi_rma_window_register()` accepts only `OFI_RMA_REMOTE_WRITE` and `OFI_RMA_REMOTE_READ` and returns `-EINVAL` for another bit. Add one, say `OFI_RMA_IDEMPOTENT_SAFE`, kept with the window's access across re-keys and cut-offs, as `struct region::access` already is. It is not a libfabric access flag and is not passed in the `access` argument of `fi_mr_reg()`; `reg()` turns it into bit 63 of `requested_key`.
2. **The key interacts with `FI_MR_PROV_KEY`.** `ofi-rma` asks for `FI_MR_PROV_KEY` in its hints (`endpoint.c:1869`), and where the provider returns that mode, `reg()` passes `requested_key = 0` and the provider chooses the key (`endpoint.c:513`); libfabric's documentation says `requested_key` is ignored under `FI_MR_PROV_KEY` (stated from memory of `fi_mr(3)`; the headers and man pages are not available here to check). So bit 63 has an effect only if (a) the provider that supports RUDI reads it even with `FI_MR_PROV_KEY`, or (b) `ofi-rma` stops asking for `FI_MR_PROV_KEY` for those providers and supplies the keys itself (it already does for a provider that does not return the mode: `next_key`, and the `retired` quarantine map). **Not verified for either**, and (b) changes how keys are allocated, quarantined and compared. Which of the two the UET and slingshot providers expect is the first thing to find out.
3. **The key that comes back.** Whether `fi_mr_key()` returns the key with bit 63 set, cleared, or something else is not known. It matters because `ofi-rma` compares keys (`key != cur->key`, `u64map_get(&d->retired, key, NULL)`), puts the key in the token (`ofi_rma.h` "the key is the region's `fi_mr_key()`"), and refuses keys longer than 8 bytes. A key whose bit 63 is the flag must be treated the same way by all three. **Not verified.**
4. **Re-keying.** A re-key in place (`FI_UET_MR_REKEY`, `endpoint.c:2253`) keeps the registration, and so presumably the flag. A re-key by registering again must pass the bit again (`reg_window_locked()` registers with `cur->access`, which would carry it). Not verified for the in-place case.
5. **Which windows get it.** Only a window that peers write into and that is re-keyed on release, which is the gather buffer. A window for another use, with no re-key, would be registered without it, which is the same as today.

The names and behaviour of the providers (whether `tcp`, `shm` and `verbs` ignore bit 63, refuse it, or take it as part of the key) are not verified either. The test option below needs them to ignore it, or `ofi-rma` to leave the bit off for them and say so; the provider-name rule that decides `idempotent_safe` already leaves it off for these three in normal operation, but the test option sets it on them.

**Provider refuses the flag.** No silent fallback. Where `idempotent_safe` is true and the provider refuses the registration, the registration fails, the gather goes inline (as with no buffer free), and a counter and one log line say why. A fallback without the flag would be safe (no RUDI, no duplicates) but would hide a configuration that is slower than it should be. Whether to add that fallback is an open question. A provider that ignores bit 63 is not a refusal: its buffers are registered, and re-keyed, as intended.

**Test option.** `osd_ofi_force_idempotent_safe` (bool, dev level, default false, takes effect at startup; the name follows `osd_ofi_inject_cutoff_failure`, and the name for other daemons is open). When true, `idempotent_safe` is true for every libfabric provider, so remote-writable buffers are registered with `IDEMPOTENT_SAFE` and are re-keyed on free and after a reply. It exists so that the flag path and the re-key path can be run on `tcp` and `shm` in a test environment that has no UET or slingshot hardware. It never turns the safe path off: there is no option to force `idempotent_safe` false. The OSD logs at level 0 when it is set.

**Another option, not taken.** Never set `IDEMPOTENT_SAFE` on any provider, which is what the prototype does today. Then no provider can have a late duplicate and no provider needs a revoke, which is simpler than everything above and needs no change to `ofi-rma`. It gives up RUDI on UET and slingshot, which the decision above wants to keep; the cost of giving it up has not been measured. The test option and the revoke path would then not be needed, and the gather could be zero-copy on every provider.

### 14.6. The registration cost and the registered-buffer cache

**Concern.** Windows avoid per-buffer registration: the 16 windows are registered once, and a release is a re-key, which is cheap in place and a re-registration otherwise. RGW registers per buffer and does so on a worker thread, because "registering up to 64 MiB takes a while" (`rgw_rdma_rc_session.cc`). An EC gather needs a `REMOTE_WRITE` buffer for each remote shard of each large read, so allocating and registering a fresh buffer for each would put a pin-and-register call on the read path. **No measurement of this cost exists in the repository**, and the numbers will differ by provider (`ibv_reg_mr`, `fi_mr_reg` over verbs, UET, tcp). It must be measured before this design is committed to (14.8).

**Where the cache lives.** The `Arena` (`src/common/oob_arena.{h,cc}`) stays as it is: a buddy allocator that registers nothing. Registration is done by the transport backends (`OfiBackend`, `CuObjBackend`), as it is today. The cache is a new class in the RDMA layer, `RegisteredBufferCache`, one per arena, owned by the OSD's backend. It calls `Arena::alloc()` and `Arena::free()`, and `RDMABackend::register_buffer()` and its siblings (14.3). Nothing in it needs the arena to know about registration.

**Proposal: keep registered buffers and reuse them.** When a remote buffer is freed, the cache re-keys it and keeps it, still registered and **still allocated from the arena**. A later allocation of the same size and access takes it from the cache and pays no registration. Registration is paid only when no cached buffer fits, and deregistration only when the memory must return to the arena.

State, in `RegisteredBufferCache`, with its own mutex (the arena's lock is never held across a registration):

```
free_[access][order]   ordered list of {slice, reg_id, cached_at, needs_rekey}
held_                  time-ordered list of {slice, reg_id, until}, for quarantine
cached_bytes           total in free_ and held_
```

Because a cached buffer is still allocated from the arena's point of view, the arena never splits it, joins it, or hands it to another allocation. That is the property the cache needs, and it follows from the design and not from a change to the arena: **a registration names one range**. A cached 8 MiB buffer cannot become two registered 4 MiB buffers, and two adjacent cached 4 MiB buffers cannot become one registered 8 MiB buffer, without deregistering and registering again.

`allocate_buffer(len, token, access)`:

1. `ACCESS_LOCAL`: `Arena::alloc_shared_ptr()` (3.2); no registration, no cache. The `ptr`'s own deleter gives the buffer back to the arena.
2. Otherwise take an entry from `free_[access][order_of(len)]` (an entry marked `needs_rekey` is re-keyed first; if that fails it is deregistered and skipped). **Hit:** return it. Where `needs_revoke()`, its key was replaced when it was freed, so it has a key that no peer holds; where not, it has the key it had, and no peer has a write outstanding for it (a quarantined buffer is not in `free_` until its time has passed).
3. **Miss:** `Arena::alloc(len)`, then `backend->register_buffer()`, with no lock held, as RGW does. If registration fails, the slice goes back with `Arena::free()`.
4. If `Arena::alloc()` returns an empty slice, **evict** cached buffers (below) and retry once. If that fails too, the allocation fails and the caller goes inline, as it does today when no window is free.

The release of a remote buffer, run by the deleter of its `ptr` when the last reference goes (with the `quiet_at` that `quarantine_buffer()` set, none if it was not called):

1. Where `needs_revoke()`: `rekey_buffer()`, unless `b->revoked` is already set: the gather revoked the buffer when the reply arrived (14.4), and a second re-key would cost a second registration on providers that cannot re-key in place. This ends the old key at once, so a stale token stops working as soon as the buffer is freed and not when it is next used. Where `!needs_revoke()` there is no re-key: the buffer keeps its registration and its key, and goes to the cache as it is.
2. If it succeeded (or was already done) and `quiet_at` is not in the future, and `cached_bytes` is under the cap, put the entry on `free_`. Otherwise deregister it and `Arena::free()` it.
3. If it succeeded but `quiet_at` is in the future, put it on `held_` with `until = quiet_at` and move it to `free_` when the time passes.
4. If `rekey_buffer()` failed with `-EINPROGRESS`, cache it marked `needs_rekey` (14.5). For any other failure, deregister it and put the memory on `held_` for `key_quarantine_ms` before `Arena::free()`.

A buffer leaves the cache for one of these reasons only:

| Reason | Action |
|---|---|
| Reused by an allocation of the same order and access | Hit; no registration |
| `Arena::alloc()` of any order fails | Evict, below |
| Cache over its cap, or idle longer than the trim interval | Deregister the oldest; `Arena::free()` |
| `rekey_buffer()` failed | Deregister; held for the key quarantine |
| Shutdown | Deregister all |

**Eviction.** Victims are chosen oldest first under the cache's lock, deregistered outside it, and returned with `Arena::free()`; the arena coalesces them with free buddies as usual. Eviction repeats, one victim at a time, until `Arena::alloc()` succeeds or the cache is empty. Choosing a victim whose buddy is free (so that one deregistration frees a block of the next order) would need the arena to say which blocks are free. The arena has no such query, so this refinement is left open; oldest-first is the baseline.

**Shared buffers.** Every buffer of `allocate_buffer()` is entered in the arena's `shared_` map by `Arena::alloc_shared()`, and the last `Arena::free()` of a shared buffer returns it to the buddy lists, not to the cache. A cached buffer therefore needs **one change to `Arena` itself**, small and independent of any registration: a way to give a shared buffer a release callback, which `Arena::free()` calls with the slice on the last reference *instead of* freeing it. The cache sets the callback to put the buffer back on `free_` (through the re-key of the release above). Without that change the options are: do not cache remote buffers (every gather registers, and the zero-copy hand-off to the client read is lost), or keep one extra arena reference for the cache and learn when others have gone by polling a reference count that the arena does not expose today. This is a point to settle before implementation.

**Costs of the cache.**

- *Capacity.* Cached buffers are unavailable to `LOCAL` allocations. A cap on `cached_bytes` (a fraction of the arena, to be set after measurement) bounds this, and eviction returns memory on demand.
- *Fragmentation.* Cached buffers pin blocks and can stop larger blocks from forming. A 64 MiB allocation can fail while many smaller buffers sit in the cache; eviction exists for that case.
- *Hit rate.* It depends on how many distinct sizes gathers use. Rounding to powers of two helps, and a gather's size is the sum of its extents for one shard, which varies. A request could use a cached buffer one order larger (at most 2× waste) before registering a new one; this is left as an open question.
- *Admission control.* The 16-window limit also capped concurrent gathers. With buffers the limit is the arena. A cap on bytes lent for remote access (`rdma_lent_bytes_max`) should be added so that gathers cannot starve client-read staging; over the cap, the shard replies inline, as it does today with no window free.

### 14.7. What changes, and what does not

| Item | Change |
|---|---|
| `Arena::reserve()` / `unreserve()` | No longer used by the OSD. They can stay in `Arena` (the tests in `src/test/common/test_rdma_token.cc` use them) or be removed once nothing else calls them |
| `GATHER_WINDOW_SIZE`, `GATHER_WINDOW_COUNT`, `RDMAWindow`, `acquire_gather_window`, `release_gather_window`, `window_sync` | Removed; replaced by `allocate_buffer(…, ACCESS_REMOTE_WRITE)`, `quarantine_buffer`, `buffer_sync`, `revoke_buffer` |
| `ofi::WindowPool` | Replaced by `RegisteredBufferCache` (14.6) and `OfiBackend::register_buffer()` and friends |
| `gather_windows_t` in `ReadOp` | Holds a `buffer::ptr` for each remote shard, with the time its descriptor was sent (`sent_at`). Its destructor calls `quarantine_buffer(b, quiet_at)` on each window that has not been released clean, and lets go, for a read that was cancelled (14.4, "Who owns a window") |
| `take_pushed()` | Not called when the reply is `LANDED` and either `!needs_revoke()` or `revokes_keys()`; still used otherwise |
| `ECSubRead::push_token`, `ECSubReadReply::pushed_crc`, `push_declined` | Replaced by `rdma_delivery_t` / `rdma_result_t` (section 13 and `message-rdma-design.md`) |
| New option `osd_ofi_force_idempotent_safe`; new function that decides `idempotent_safe` from the provider name; new `ofi-rma` access bit for `IDEMPOTENT_SAFE` | Added (14.5) |
| Lease and fence | Unchanged. It applies to the buffer as it did to the window (`rdma-lease-and-fencing.md` 3.13) |
| `ACCESS_LOCAL` buffers, `alloc_shared_ptr()`, `hold()`, `write_staged()` | Unchanged |

### 14.8. Validation before adopting this design

1. **Measure registration cost** on each provider and on cuObject: `register`, `deregister`, in-place `rekey` and re-registering `rekey`, for 1, 8 and 64 MiB, with the OSD's registration cache setting (`FI_MR_CACHE_MONITOR`). Compare with the cost of the 256 KiB-slice copy in `take_pushed()` for the same sizes.
2. **Measure the cache** under an EC read workload at several object sizes and stripe widths: hit rate, time in `register_buffer()` on the read path, `cached_bytes` against the cap, and the number of evictions that were forced by a failed `alloc()`.
3. **Confirm the basis of 14.5, and what is not yet known.** The no-duplicate behaviour of cuObject, `tcp`, `shm` and `verbs`, and that RUDI is used only with `IDEMPOTENT_SAFE`, are the findings of the owner of this design and are not covered by a test here. To do: (a) `IDEMPOTENT_SAFE` is bit 63 of `requested_key`. Find out whether UET and slingshot read it under `FI_MR_PROV_KEY` or need `ofi-rma` to supply the key, what `fi_mr_key()` returns for such a region, whether an in-place re-key keeps the flag, and how `tcp`, `shm` and `verbs` treat the bit (the test option needs them to ignore it, or the option has to skip it for them and say so; see 14.5, items 2 and 3); (b) on UET or slingshot hardware, check that memory registered without it takes no late duplicate (the case for the "never set it" alternative) and with it is revoked by a re-key; (c) the name that `ofi_rma_ep_provider()` returns for each provider the OSD can be given, since the match is on it (`"verbs;ofi_rxm"`, `"tcp"`, `"shm"`, and the names of UET and slingshot); (d) for cuObject, whether `OSDCuObj`'s DC target can take a registration for each arena buffer. Since cuObject needs no revoke, a per-buffer key there is a security choice and not a safety need, so registering the whole arena for remote write is an alternative to ask about; it is the region-wide key of `rdma-arena.md` 3.10.7.
4. **Check that `rekey_buffer()` is synchronous** for each provider where `needs_revoke()`: on return, a write carrying the old key fails (`OfiRekey.OldTokenStopsWorking` in `src/ofi-rma/test/test_ofi_rma.cc` is parameterised by provider; today it covers `tcp` and `shm`, which is what the test option of 14.5 relies on, and has to pass for UET and slingshot on the NICs used in production). Add a test that runs it with the `IDEMPOTENT_SAFE` access bit set, once (a) above is answered.
5. **Counters** to add to `dump_stats`: `regcache_hits`, `regcache_misses`, `regcache_evictions`, `regcache_cached_bytes`, `regcache_rekey_failed`, and a latency histogram for `register_buffer()`.

### 14.9. Risks

| Risk | Mitigation |
|---|---|
| Registration on the read path is slower than the copy it replaces | 14.8 (1) and (2) before adoption; the cache; fall back to a hybrid of a small fixed pool plus buffers |
| Memory held by the cache starves `LOCAL` allocations | Cap, trim interval, eviction on a failed `alloc()` |
| A late write lands in a buffer in use because revoke did not take effect, or because a provider outside the list of 14.5 does deliver late duplicates | The list names the providers that do not need it, and everything else needs it; one `idempotent_safe` value drives the flag and the re-key (14.5); `revokes_keys()` gates the zero-copy path where it is true, and otherwise the copy and the quarantine remain |
| The provider name does not match what 14.5 expects (a layered name, an unexpected spelling) | The match fails to the revoke path, which is slower and not unsafe; 14.8 item 3(c) lists the names |
| Bit 63 of `requested_key` has no effect under `FI_MR_PROV_KEY`, or changes the key that comes back, so keys compare wrongly or are refused | Not verified (14.5, items 2 and 3). If the bit has no effect, RUDI is not used and there is no late duplicate, which is safe; the revoke path is then unneeded. If the key comes back changed, the comparisons in `ofi-rma` are wrong and the test of 14.8 item 4 with the flag set is the check |
| Buffers are not bounded as windows were | `rdma_lent_bytes_max`; inline fallback |
| `revoke_buffer()` in the free path costs a registration on providers that need it and cannot re-key in place (not cuObject, `tcp`, `shm` or `verbs` in normal operation) | Count it (`regcache_rekey_reregistered`); revoke lazily at the next allocation as an alternative, which gives up prompt revocation |
| A cached shared buffer needs a release callback in `Arena` (14.6) | Decide before implementation; fallback is no caching of shared buffers |
| An abandoned gather holds its windows for up to `A` (14.4), and a read whose `ReadOp` is never cleared holds them for ever | `quiet_at` is absolute, so the hold ends on time; `ReadPipeline::on_change()` runs on every interval change and stop (Crimson: `on_actingset_changed()`); an allocation that fails goes inline |


---

## 15. Validation of the Job Rule, and Open Issues

### 15.1. The rule being validated

Section 2.1 states the rule: in the OSD, **every RDMA data transfer is submitted as a push or pull job, and only jobs call the executor**. RGW calls the synchronous forms directly and uses no jobs. This section checks the first half against the prototype and lists what does not fit.

Method: static reading. The callers of `execute_plan()` and `execute_pull()` were found by search, each was followed up to the thread that runs it, and `src/osd` was searched for direct calls to the cuObject and libfabric libraries. Nothing was run, and nothing enforces the rule, by decision (OI-3). Line numbers are those of this branch.

### 15.2. Result for data transfers: the rule holds today

Every call to the executor that moves data is inside `xfer_job::run()`. This table lists the prototype's blocking calls, which the design replaces by `rdma_push()` / `rdma_pull()` in `run()` and `rdma_push_async()` / `rdma_pull_async()` in `start()` (11.3); the rule is the same for both:

| Executor call | Where | Runs inside |
|---|---|---|
| `execute_plan()` | `src/osd/oob_read_delivery.cc:202` | `push_job::run()` (client read push) |
| `execute_plan()` | `src/osd/oob_read_delivery.cc:333` | `sub_read_push_job::run()` (EC shard push into the primary's window) |
| `execute_pull()` | `src/osd/oob_pull.cc:333` | `pull_job::pull()`, called from `pull_job::run()` (`oob_pull.cc:320`) |

- `run()` is called from `Transfers::dispatch()` (`src/osd/oob_xfer.cc:233`) and nowhere else. `dispatch()` is called from the inline path of `Transfers::submit()` (`oob_xfer.cc:181`) and from `Transfers::worker()` (`oob_xfer.cc:272`). A job that runs on the caller's thread because `inline_only()` is true, or because there are no transfer threads, is still a job.
- Jobs are submitted from `submit_pushes()` (`oob_read_delivery.cc:254`), from the pull path (`oob_pull.cc:514`), and for EC sub-reads from `ECBackend.cc:311`, which creates the job, to the `ECListener` hook at `PrimaryLogPG.cc:17757`, which calls `Transfers::submit()`.
- The only OSD files that call the cuObject library (`handlePutObject`, `handleGetObject`, `osd_cuobj.cc:659` and `:663`) or the libfabric endpoint are `osd_cuobj.cc` and `osd_ofi.cc`, the executors themselves.
- Tests call executors directly (`test_osd_ofi.cc`, and fakes in `test_oob_read_delivery.cc`, `test_oob_pull.cc`, `test_ec_gather.cc`, `TestBackendBasics.cc`). These are backend unit tests or stand-ins, and are exempt (OI-5).

### 15.3. Executor calls and RDMA operations outside jobs

These are not data transfers. They are the exceptions to a broad reading of the rule ("all RDMA requests"), and each is an open issue below.

| Call | Where | What it is |
|---|---|---|
| `oob_executor_for()` | `PrimaryLogPG.cc:9755`, `:9844`, `:9894`; `ECBackend.cc:807`, `:860` | Planning query, made before a job exists (becomes `handles(token)`). The `stages_from_arena()` checks beside it at `PrimaryLogPG.cc:9756`, `:9845` and `ECBackend.cc:808` are removed (3.4.3) |
| `oob_puller_for()` | `PrimaryLogPG.cc:10146` | Planning query for pulls (becomes `handles(token)`) |
| `delivery_complete()` | `oob_read_delivery.cc:215` | Removed: a backend that cannot promise it does not initialise (3.4.2) |
| `oob_gather_executor()`, `acquire_window()` | `ECCommon.cc:582`, `:612` | EC gather window registration, on the op thread |
| `release_window()` | `ECCommon.h:336`, `:348` | Window deregistration or re-key, on the op thread |
| `window_sync()` | `ECBackend.cc:1001` | Synchronises the window with the NIC, on the op thread |
| `note_gather_crc_mismatch()` | `ECBackend.cc:1022` | Counter |
| `quiesce()` | `OSD.cc:657` | Shutdown |
| `idle()` | `Transfers::worker()`, `oob_xfer.cc:251` | Maintenance on an idle transfer thread |

### 15.4. Open issues

| ID | Issue | Detail | Decision / decision needed |
|---|---|---|---|
| OI-1 | **Registration and revoke of gather memory run outside jobs.** | `acquire_window`, `release_window` and `window_sync` run on op threads. For libfabric they call `ofi_rma_window_register`, `ofi_rma_window_rekey` and `ofi_rma_window_deregister`, which go to the provider and can block. Section 14 replaces them with `allocate_buffer(ACCESS_REMOTE_WRITE)`, `revoke_buffer`, `buffer_sync` and the buffer's release (last `ptr` reference), still outside jobs, now on the read path (14.6). | **Decided: the rule is "no data transfer outside a job".** Registration, revoke and window sync are control plane and stay on the op thread. The registration measurements of 14.8 decide later whether revoke has to move to a job or another dispatch. |
| OI-2 | **Planners query the executor through a pointer.** | `read_push.exec` and `pull_op.exec` are `OSDOobExecutor*`; planners call `handles()` on them, to find out whether a token can be served at all. The static `RDMAExecutor` has no such pointer. (`stages_from_arena()` is removed, 3.4.3.) | Use the token-keyed `RDMAExecutor::handles(token)` (3.2), or keep passing a backend handle in the plans. |
| OI-3 | **Nothing enforces the rule.** | It is convention. Two ways to enforce it: (a) in `Enforced` mode, assert in `rdma_push`/`rdma_pull` that the thread is inside `Transfers::dispatch()` (a thread-local flag set there); (b) make the OSD's calls reachable only from the job classes. (b) does not work while RGW needs the same entry points public. | **Decided: convention only.** Nothing enforces the rule: no thread-local assert in `rdma_push`/`rdma_pull`, and no attempt to restrict the entry points. Code review and the check in 15.2 keep it true. Tests need no flag. |
| OI-4 | **Crimson declines every delivery.** | `src/crimson/osd/osd_operations/client_request.cc:30-40` calls `decline_all()` (through `decline_rdma_deliveries()`), so Crimson never starts a transfer and does not break the rule. `Transfers` is classic-OSD code (heartbeat map, `osd_*` options). | **Decided: Crimson uses its own job classes and the executor's poller** (11.5, 11.6), not `Transfers`. The executor was made asynchronous for this (2.3). Still to do: the Crimson target for `src/rdma/`, the reply paths in `client_request.cc`, and the lease and heartbeat-stamp work that a Crimson OSD needs before it lends a window (11.6). |
| OI-5 | **Tests call executors directly.** | See 15.2. After the merge these call `CuObjBackend` and `OfiBackend`. | **Decided: exempt.** Backend unit tests and fakes may call `CuObjBackend`, `OfiBackend` and the façade directly, outside a job. |
| OI-6 | **One library call path or two in `CuObjBackend` (merge).** | `OSDCuObj` calls `handleGetObject`/`handlePutObject` with an async handle and polls the channel itself (`osd_cuobj.cc:659-663`), so that it can stop waiting at its deadline. `RGWCuObjServer` calls the same functions without a handle and without polling (`rgw_cuobj.cc:294`, `:340`). The cuObject SDK is not in the tree, so what the blocking form does on a failure is **not verified**. | In `None` mode: use the OSD's path with an unbounded wait (one code path, but it changes what RGW calls), or keep the blocking call (two paths, RGW unchanged). The asynchronous executor makes the first the natural one, since `start()` / `poll()` is the only transfer code (3.4.1), but it still needs the SDK documentation. |
| OI-7 | **A failed submission in `None` mode (merge).** | In the OSD, a submission that fails may have posted part of a write, so the buffer is held for `CUOBJ_RETRY_BUDGET` before reuse (`settle()`, `tls_delayed`). This is about posted writes, not deadlines, so it is not covered by "passive when there is no deadline" (3.5). RGW frees the buffer at once after an error (`rgw_op.cc:3125`). Whether a failed call can leave a write posted is the question of OI-6. | Keep the delayed release in both modes: the backend takes its own reference to the buffer with `Arena::hold()` and gives it back after `CUOBJ_RETRY_BUDGET`, as OI-12 does for a timed-out write, so the caller's reference can go at once; or show from the SDK that it cannot happen on the blocking path. |
| OI-8 | **Availability is per thread for RGW (merge).** | `RGWCuObjServer::is_available()` is false for a frontend thread that has no DC channel, and RGW then serves the request over HTTP (`rgw_cuobj.cc:164-171`). `RDMAExecutor::is_available()` is process-wide. | **Decided: `allocate_buffer(size, token)` asks the backend.** `RDMAExecutor::allocate_buffer()` finds the backend that handles the token and calls `RDMABackend::thread_can_transfer()`. It returns an empty buffer when the thread cannot transfer, or when the arena has too little memory (3.2, 3.5.7). RGW's GET calls it before its headers go out, as it does for its staging buffer today, and its PUT calls it as a probe and drops the buffer (7.1). `RDMAExecutor::is_available()` stays process-wide. Still to measure: the PUT probe costs one arena allocation and free for each PUT. |
| OI-9 | **`NO_BUDGET` on libfabric is long, not absent.** | `ofi_rma_write()` saturates a budget that is too large to convert to nanoseconds to `INT64_MAX` (`src/ofi-rma/src/endpoint.c:2548-2549`), but then takes the cut-off margin off it (`:2550`), so the deadline it uses is a little less than `INT64_MAX`, about 292 years away. Only a deadline of exactly `INT64_MAX` is treated as unbounded in `mutex_lock_until()` (`src/ofi-rma/src/util.c:19`), so the lock waits use a timed lock. There is no `Deadlines` concept in `ofi-rma`: the cut-off cost and slack still exist, and a call that is given a budget no longer than that margin is refused with `-ETIMEDOUT` (`:2438-2443`). Read, not run. | **Resolved by the design of 3.4.4.7 (issue 10):** `OfiBackend` passes `land_by_ns = 0` for `Deadlines::None`, which the asynchronous API treats as no bound, so the library's own plan deadline and `budget_end` are `INT64_MAX`, which `mutex_lock_until()` treats as unbounded (`util.c:17`). The finding about the synchronous `NO_BUDGET` stays true for `ofi_rma_write()` and `ofi_rma_read()`, which the wrappers keep. Test the unbounded path before RGW uses it. |
| OI-10 | **A short transfer.** | The cuObject library can return fewer bytes than asked for. `RGWCuObjServer` stops its loop at a short chunk and returns the total so far (`rgw_cuobj.cc:306`, `:351`), and RGW then fails the request itself (`rgw_op.cc:3138`). The OSD plan loop treats any failed write as failure of the whole plan. 3.5.2 says a non-negative return is always `plan_bytes(plan)`. | **Decided: a short chunk is an error in `CuObjBackend`.** The backend returns a negative errno, never a partial count, so a non-negative return is always `plan_bytes(plan)` (3.5.2). RGW's length check (`rgw_op.cc:3138`) becomes dead code and can go. Still to check: the SDK's meaning of a short return, to choose the errno (for example `-EIO`). |
| OI-11 | **Caller-owned buffers with deadlines.** | *Closed.* A call that took a buffer the caller owns (as RGW's `rdma_write_to_client()` does) could not be used with `Deadlines::Enforced`, because after a timeout the executor could not keep a buffer it did not own. There is no such call (3.5.3). Every buffer is a shared arena buffer, and a backend takes its own reference with `Arena::hold()` when posted writes outlive the call (OI-12), whoever allocated the buffer. | **Decided: no `_buffer` forms.** RGW passes a `bufferlist` to `rdma_push()` and gets one back from `rdma_pull()` (7.1). |
| OI-12 | **cuObject sending from shared arena buffers (3.4.3).** | `stages_from_arena()` is removed and its callers act as if it were true, so `CuObjBackend::push()` must write from an `Arena::alloc_shared()` buffer in place, where `OSDCuObj::execute_plan()` copies into a staging buffer today. Two points: that the cuObject library accepts a write from the middle of the registered arena at the offset and length of such a buffer (it does so from staging buffers today, with the same arena handle); and who keeps the buffer after a timed-out write (3.5.5). | Test an in-place cuObject write from a shared buffer on a real DC target. For `Deadlines::Enforced`, have `AbandonedWrites` hold a reference taken with `Arena::hold()` in place of the staging buffer. If cuObject cannot do it, the fallback is the staging copy inside `CuObjBackend`, not a flag the planners see. |
| OI-13 | **A malformed pull plan can leave stale bytes in `*out`.** | The façade checks that no triple leaves the buffer but not that the triples are disjoint (3.5.2). On libfabric, `ofi-rma` refuses a plan that does not cover the buffer exactly once (`-ERANGE`). On cuObject, a plan with an overlap reads fewer than `plan_bytes(plan)` distinct bytes, and the rest of the staging buffer holds what an earlier use of that arena memory left there, possibly another client's data, which the job hands to the write. The prototype's sum check (`osd_cuobj.cc:531`) was written to stop this and did not find overlaps either. No planner builds an overlapping plan today: the only pull plan is `linear_plan`. | Accept it while there is one planner, or zero the cuObject staging buffer before the reads (a cost on every pull), or add a disjointness check in the façade when a second kind of pull plan is added (13.5). |
| OI-14 | **A cut-off is made by whoever polls next.** | With the asynchronous API no thread waits inside `ofi-rma`, so a cut-off starts when the owner of the transfer, or the progress thread, next calls `ofi_rma_ep_advance()` (3.4.4.4). A reactor held in a long callback, or a worker in a debug sleep (`osd_debug_oob_delay_*`), starts it late. The library counts the delay against `osd_oob_cutoff_late_tolerance` (`notice_delay`, `endpoint.c:1587`), and the existing policy (`warn`, `disable`, `abort`) handles a violation, but how often it happens under real load is not known. | **More investigation needed.** Measure the delay of a cut-off with a busy worker and a busy reactor. Decide then whether a watchdog is needed. The tolerance option's description must say that it also covers the time before the cut-off starts (3.4.4.4). |
| OI-15 | **One `ofi-rma` endpoint for the process.** | Every thread's pass, start and result takes one endpoint lock, and `stage_alloc` takes the arena's mutex under it. One completion queue and fd serve every thread, so every finished plan wakes every waiter (3.4.4.7, issues 3 and 4; 16.3, risk 9). Contention grows with the number of reactors and workers. | **More investigation needed.** Measure the lock and the herd of waiters with two and with many threads (3.4.4.8). An endpoint per thread is a separate design, and would also change the wait election of 3.4.4.3. |
| OI-16 | **FIFO start order lets one large request hold a whole channel.** | Requests start in the order they were queued, and a request with many triples can hold every slot of a cuObject channel (16) or of the endpoint's transmit capacity, so a small push behind it waits for it to drain (3.3.1; 16.3, risk 8). Round-robin over the workers does not look at load either (11.4; 16.3, risk 13). | **More investigation needed.** Measure the latency of small pushes behind large ones, with one and with two workers. The remedies are named: a per-request share of the slots, and a shortest-inbox rule for `submit()`. |
| OI-17 | **The `ofi-rma` line numbers and version.** | The citations of 3.4.4 are those of commit `729f8c5` (project version 0.4.0), the commit the submodule is at. `src/CMakeLists.txt` asks for `0.4`. A release 0.4.2 has been named as the one to build on, and no readable tag or branch carries 0.4.1 or 0.4.2 (3.4.4). | **More investigation needed.** Find what 0.4.1 and 0.4.2 changed, and check each citation of 3.4.4 against the version that is built, before the work of 3.4.4.8 starts. The new minimum version when `OfiBackend` uses the asynchronous calls is 0.5 (3.4.4.2). |
| OI-18 | **Memory held by waiting pushes and by pulled payloads.** | With no caps on `Transfers` (11.4), a push waits in the executor's queue only while the backend is full, and ends by its `post_by`, so what it holds is bounded by the read rate times the lease. Not verified: whether the OSD's own read throttles bound this well enough. A pull's arena buffer is held for the whole write request that carries it (3.4.4.7, issue 5), bounded by the client message throttle. The arena (`oob_memory`, 2 GiB by default, a startup option) must cover that and the transfers in flight, and its description does not say so yet. | **More investigation needed.** Run the test of 16.2 that holds the backend full with `FakeBackend` and reads the memory held, and size `oob_memory` and its description from the result. |
| OI-19 | **Callbacks run inside `rdma_poll()` and delay every other request on the thread.** | A pull sink computes CRC32C and CRC64 over MiB of data in `done()`, on the polling thread. On a Crimson reactor this holds the shard up (3.2.1; 16.3, risk 3). | **More investigation needed.** Measure the time of the longest callback on a worker and on a reactor. Decide whether a callback may hand its checksum work to another thread, or yield, before Crimson transfers data. |
| OI-20 | **`rdma_poll()` returns "work in flight", which shows a Crimson shard as fully used.** | The reactor's `reactor_utilization` metric (`reactor.cc:2652`, logged by `OSD::report_osd_stats()`) reads 100% on a shard while a transfer is outstanding, since the poller must keep spinning (11.5; 16.3, risk 7). No scheduling decision in `src/crimson` uses the value. | **More investigation needed.** Decided for now: `poll()` returns `rdma_poll()`'s answer. If the metric misleads, compare per-thread counts of starts and callbacks before and after the call. |
| OI-21 | **cuObject channels for every thread that transfers.** | cuObject has a fixed number of channels (`num_dcis`), and each Crimson reactor and each `Transfers` worker needs one (16.3, risk 6). A shard that cannot get one registers no poller and its jobs decline. | **More investigation needed.** Size `num_dcis` for the number of threads that transfer, and report a shard that has none at start-up (11.5). |
| OI-22 | **A requeued Crimson request with an earlier instance's transfer in flight.** | `PG::on_change()` requeues the request while the first instance's write is still posted. The design makes the new instance reply inline, after the earlier transfer ends, with neither `DECLINED` nor `LANDED` (11.6; 16.3, risk 12). What the coroutine of an `ECBackend` read sees when its `ReadOp` is destroyed (a `seastar::promise` destroyed unfulfilled gives `broken_promise`, `ec_backend.cc:69`), and the order of destruction at PG stop, have not been read. | **More investigation needed.** Run the interruption tests of 16.2, (a) to (e), with `FakeBackend` holding a transfer open. `ECBackend::on_actingset_changed()` (empty in Crimson, `ec_backend.h:44`) must call `read_pipeline.on_change()` before Crimson lends a window. |
| OI-23 | **cuObject sources and the cuObject library on Crimson.** | Whether `src/rdma/`, `oob_config.cc` and `oob_arena.cc` build as a Crimson target, and whether every `get_val<T>` type the executor uses (`Option::size_t`, `entity_addr_t`, `std::chrono::milliseconds`) is available on Crimson's `ConfigProxy` (`config_proxy.h:176` forwards to the same `md_config_t::get_val<T>`, so it is likely), are not verified (3.2.4). | **More investigation needed.** Build `src/rdma/` as a Crimson target (16.1, step 4) and check. |


---

## 16. Implementation Order, Tests and Risks

The asynchronous executor of sections 2.3 to 3.6 and 11.3 to 11.6 is built in the steps below. Nothing in it is implemented yet.

### 16.1. Order

Each step keeps the tree working.

1. **Executor and `CuObjBackend`.** Add `rdma_request`, the thread state, `rdma_poll()`, `rdma_wait()` with `wait_hint()` and the synchronous wrappers (`rdma_push` and `rdma_pull`); port `OSDCuObj::run_plan()` into `start()` / `poll()`, with `POLL_SPIN` and `POLL_SLEEP` in its `wait_hint()`. Switch RGW and the inline OSD jobs to these synchronous wrappers. Behaviour is the same as today: one request per thread at a time, since only synchronous callers exist.
2. **OSD worker loop.** `rdma_job::start()` and the new `Transfers::worker()` (11.4), with an inbox for each worker and round-robin in `submit()`, and without the `max_jobs` and `max_bytes` caps (the options `osd_oob_transfer_queue_max` and `osd_oob_transfer_queue_bytes` go, with their text in `doc/radosgw/s3-rdma.rst`). A worker takes every job in its inbox, and the jobs of one worker now overlap, as far as the backend can run them in parallel. There is no option for the overlap. `osd_oob_transfer_threads` still sets the number of workers, and so of inboxes.
3. **`ofi-rma` asynchronous API**, in the steps of 3.4.4.8, and then `OfiBackend::start()` / `poll()` / `wait_hint()`. The `ofi-rma` work and steps 1 and 2 are independent and can go in parallel; step 3 needs both. A cut-off depends on some thread polling the endpoint when a deadline passes: the request's owner, which `rdma_wait()` wakes at the deadline, or `progress_thread`. A reactor or worker held in a long callback starts it late, which `osd_oob_cutoff_late_tolerance` covers (3.4.4.4).
4. **Crimson:** poller, `start()` / `stop()`, jobs, and the reply paths in `client_request.cc`.

### 16.2. Tests

- A `FakeBackend` whose operations complete only when the test says so. It exercises the façade without a NIC: queue order, `FULL`, the callback running once and only from `rdma_poll()`, refusal reported from the next poll, `rdma_poll()` returning false only when there is no work, and the debug assert for a callback that calls `rdma_poll()`.
- A `CuObjBackend` test on a fake `cuObjServer`: several requests on one channel, completions in a different order, a timeout of one request while another completes, a channel reset with several in flight.
- An options test: every option the executor reads is flagged `startup`, or is in the per-request list of 3.2.4 (the test reads the flags from `Option`); and, with `FakeBackend`, the cut-off hook runs on a thread that has no `CephContext` and reads only the backend's atomics.
- A worker test: jobs beyond what the backend can start wait in the worker's executor queue and none fails because the backend is busy; `submit()` refuses nothing but `-ESHUTDOWN` (there are no caps); a job is destroyed after `rdma_poll()` returns and outside `lock`; `stop()` drains and `drain_thread()` finds nothing left. With 2 workers: `submit()` gives jobs to the inboxes in turn (the 1st, 3rd, 5th to worker 0, and the others to worker 1), an inline job takes no turn, and a worker never takes a job from the other's inbox.
- A seastar test: the poller resolves a future; a shard with no work sleeps (`try_enter_interrupt_mode()` is true).
- Crimson interruption tests, with `FakeBackend` holding a transfer open: (a) an interval change while a push is in flight, the OSD still primary: the second instance starts no transfer, does not reply until the first ends, and replies inline with neither flag; (b) the same, no longer primary: no reply, no transfer; (c) a gather is abandoned by an interval change: the windows are not on `free_` before `sent_at + A`, are afterwards, and a late reply changes nothing; (d) `ReadPipeline::on_change()` leaves the coroutine awaiting the read with an interruption and not `broken_promise`; (e) PG stop with windows held.
- `rdma_push()` and `rdma_pull()` stay under the existing backend tests, which become a test of the synchronous wrapper over `FakeBackend`.

### 16.3. Risks

| # | Risk | Mitigation |
|---|---|---|
| 1 | Many requests on one cuObject channel make the abandoned-write bookkeeping, written for one plan at a time, wrong. A late completion is credited to the wrong request, or a buffer is freed with a write posted | Handles are unique, and the lookup by handle is the only way a completion is credited. Test 16.2 "timeout of one request while another completes". Step 1 keeps one request per thread, so the existing behaviour is the baseline |
| 2 | A request is queued on a thread that never polls again: a stuck RGW or OSD request, a Crimson shard that stopped its poller | The wrappers, the worker loop and the poller are the only pollers. `rdma_has_work()` is true until the work ends. A thread-exit check |
| 3 | Callbacks run in `rdma_poll()` and delay every other request on the thread. The pull sink computes CRC32C and CRC64 over MiB of data in `done()` | Accepted; no limit is placed on a callback. A request held up past its `land_by` ends as late, as for any other delay on the thread |
| 4 | The classic worker takes every job in its inbox, so a job that the backend cannot start waits in the executor queue and not in the inbox. This is by design. Its `post_by` can pass there | The executor checks `post_by` before it starts the first operation (3.1). The job's sink gets the same `-ETIMEDOUT` with `started == false` that `expire()` gives |
| 5 | `rdma_completion::out` changes the ownership of a pull's result from a pointer to a value | Only the synchronous wrapper copies it into the caller's `*out`. `std::move` of a `bufferlist` is cheap |
| 6 | cuObject has a fixed number of channels (`num_dcis`). Crimson's reactors, and the workers of the classic OSD, each need one | Size `num_dcis` for threads that transfer. `start()` of the Crimson adapter reports a shard that has none. `thread_can_transfer()` already exists for this |
| 7 | A busy reactor with a transfer in flight is polled every iteration, which costs CPU, and `poll()` returning "work in flight" makes the shard read 100% in `reactor_utilization` while a transfer is outstanding (11.5; the metric is only logged) | Intended. The reactor sleeps again when `rdma_has_work()` is false |
| 8 | **FIFO start order lets one large request hold every slot of a channel**, and small requests behind it wait (3.3.1) | Accepted in the first version. Measure the latency of small pushes behind large ones; the remedy is a per-request share of the slots |
| 9 | **One `ofi-rma` endpoint for the process**: one lock, one completion queue and fd, one arena registration (3.4.4.7 issues 3 and 4). Contention grows with the number of reactors and workers | Accepted for now. Measure the lock and the herd of waiters with two and with many threads (3.4.4.8). An endpoint per thread is a separate design |
| 10 | **A read of the config or a `dout` on a library thread** is invalid under Crimson (per-shard `local_conf()`), and compiles without a warning (3.2.4) | The rules of 3.2.4, the options test of this section, and a code check: no lambda given to `ofi-rma` captures `cct` |
| 11 | **An abandoned gather holds its windows for up to `A`** and a `ReadOp` that is never cleared holds them for ever (14.4, 11.6) | `quiet_at` is absolute, so the hold ends on time. `on_actingset_changed()` calls `ReadPipeline::on_change()`. A failed allocation goes inline |
| 12 | **A requeued Crimson request, with an earlier instance's push in flight**, replies late (11.6) | Only in this case, and only until the earlier transfer ends, bounded by its `land_by + Tol` |
| 13 | **Round-robin does not look at load.** With more than one worker, a job goes to the next worker's inbox whether or not that worker is busy, so a job can wait behind a large transfer while another worker is idle. The shared queue of today did not do this: an idle worker took the next job (11.4) | Accepted. The usual setting is 0 or 1 workers, where there is nothing to distribute. A better rule (the shortest inbox, or an idle worker taking a job from another's inbox) can replace `next_worker` later without a change to the jobs or the executor. Measure the latency of a small push behind a large one with 2 workers before changing it |

### 16.4. What the Asynchronous Executor Does Not Change

The plans and placement triples, the arena and shared buffers, `allocate_buffer()`, tokens and routing, deadlines and the lease and fence rules, section 14 (buffers for peers to write into), the reply and sink structure of section 13, and the message formats. `Deadlines::None` is unchanged: no timeouts, no abandoned writes.
