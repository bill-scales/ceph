# RDMA Subsystem Redesign: Unified `RDMAExecutor` Architecture

## 1. Executive Summary & Objectives

This design document specifies the refactoring and unification of the prototype Out-of-Band (OOB) RDMA architecture in Ceph. 

### Key Goals
1. **Merge the cuObject Executors, Keep the Backends Apart**: Merge the OSD's `OSDCuObj` and RGW's `RGWCuObjServer` into one `CuObjBackend`, behind a single `RDMAExecutor` façade. The cuObject and libfabric backends stay separate classes behind a common `RDMABackend` interface (`OSDOfi` becomes `OfiBackend`). Nothing is merged across the two transports.
2. **One Asynchronous Executor, Two Ways to Call It**: The executor has an asynchronous core and a synchronous wrapper. `rdma_push_async()` and `rdma_pull_async()` queue a request on the calling thread and return. `rdma_poll()`, called by the same thread, posts the RDMA, reaps completions and runs the request's callback. `rdma_push()` and `rdma_pull()` queue one request and poll until it has ended; RGW and an inline OSD job use them. A `Transfers` worker keeps several transfers in flight, and a Crimson shard sleeps in the reactor on the thread's wait fds, polls when it wakes, and gets each completion as a future (2.3, 11.5). There is one push and one pull for every caller. It has to serve both callers (3.5):
   - **Plans**: the OSD's multi-triple plans and RGW's single linear range are both a `placement_plan`.
   - **Deadlines**: every transfer has one. The OSD's budget comes from the lease and drain of its request, and RGW's from the same cluster values, counted from the start of the call (3.5.4).
   - **Outcome**: the OSD needs started and landed. RGW needs only completed or failed. Every backend promises delivery-complete writes, so a successful push has landed (3.4.2).
   - **Timed-out writes**: handled by every executor, since every transfer has a deadline (3.5.5). RGW fences the client's window after one before it answers (3.5.8).
   - **Data ownership**: both callers pass and receive a `ceph::buffer::list`. A caller that wants its data sent in place, with no copy, builds the list from a buffer of `allocate_buffer()`. `rdma_pull_async()` and `rdma_pull()` return data in a new arena buffer (3.5.3).
3. **Multi-Backend Transport Transparency**: Fully encapsulate transport-specific details (`cuObject` Dynamically Connected Transport and `libfabric` OFI) behind a common backend abstraction (`RDMABackend`). RGW and other clients gain immediate access to libfabric providers (`verbs;rxm`, `uet`, `efa`, `tcp`, `shm`), while OSDs and clients remain completely agnostic to transport internals.
4. **Unified Initialization & Token Routing**: Introduce a single static `RDMAExecutor::init()` method handling configuration parsing, RDMA NIC resolution, memory Arena allocation, and backend instantiation for both OSDs and clients. Replace ad-hoc OSD dispatch loops with static token-based routing methods in `RDMAExecutor`.
5. **Centralized Arena Memory Management**: Encapsulate buffer allocation through one `RDMAExecutor` call, `allocate_buffer(size, token)`. It returns a shared arena buffer (`ceph::buffer::ptr`) that frees itself when the last reference goes, so there is no `free_buffer()`. Because it takes the token, it also tells the caller whether this thread can perform RDMA (3.2). A buffer becomes remote when `buffer_token()` is called, so there is one allocator for every buffer (goal 9).
6. **Consistent Naming & Component Encapsulation**: Establish a dedicated top-level component directory `src/rdma/` with backend isolation (`src/rdma/cuobj/`, `src/rdma/ofi/`), replacing legacy `oob` naming with `rdma`.
7. **Scope Boundary for RGW `rc::Service`**: The RGW `rc::Service` (Reliable Connected RDMA for `hipObject`) is **in scope for its OSD-facing memory only**. Its relay buffers are Arena buffers whose token comes from `buffer_token()` and whose region is registered on the DC target (or by the lending libfabric backend). Its client-facing registration (a protection domain for each PUT buffer, an iova of 0, zeroing) and its session code are not part of this redesign.
8. **One Push Job for Client Reads and Inter-OSD Pushes** *(proposed, section 13)*: Replace `push_job` and `sub_read_push_job` with one `rdma_push_job` and a per-caller completion sink, so that client reads and the EC gather (`ECSubRead`) share one definition of *started*, *declined* and *landed*. The matching work for `pull_job` (needed for `ECSubWrite`, `MOSDRepOp` and `MOSDPGPush`) is not done yet (13.5).
9. **One Unified Memory Allocator** *(proposed, section 14 and 3.7)*: Replace the buddy-allocator Arena and the fixed pool of gather windows with one regional pool allocator (`memory-pool.md`). It serves the local buffers and the buffers that peers read and write by RDMA (EC gather). A buffer becomes remote when `buffer_token()` is called. The unit of remote key management is the region, which a background thread re-keys once every peer RDMA into it is over, so there is no per-buffer registration, no revoke, no buffer quarantine and no copy out of a window. The registration cost per region is not yet measured (3.7.6).
10. **Lease and Fence Subsystem Split**: The lease and fence module (`src/rdma/lease/`) is split into a client part (`lease/client/`, linked into `libceph-common.so`) and an OSD part (`lease/osd/`, for OSD processes only).

---

## 2. High-Level Architecture & Class Diagram

### 2.1. Execution Model: Who Calls the Executor

The executor does not choose a thread. `rdma_push_async()` and `rdma_pull_async()` queue a request on the calling thread, and that thread's `rdma_poll()` does the work and runs the callback (2.4). Two rules say who calls it and how a caller learns that a transfer is done:

1. **In the OSD, every RDMA data transfer is submitted as a push or pull job, and only a job calls the executor.** A job (`rdma_push_job`, `rdma_pull_job`; `push_job`, `sub_read_push_job`, `pull_job` in the prototype) is the unit that has timing bounds (`post_by`, `land_by`) and delivers its outcome to a sink. `Transfers` runs it on the submitting thread (inline: `run()`, which calls the synchronous `rdma_push()` and `rdma_pull()` forms) or hands it to a worker (`start()`, which calls `rdma_push_async()` or `rdma_pull_async()` to queue the transfer with a callback and returns; the worker's loop polls) (11.3, 11.4). In Crimson the job is a small class whose `run()` returns a future, and a seastar poller on each reactor polls (11.5, 11.6). Op code, planners and the EC path build and submit jobs; none of them calls the executor.
2. **In RGW and other clients, the request thread calls the synchronous `rdma_push()` and `rdma_pull()` forms directly and waits.** There is no job and no `Transfers`. The call takes a budget, so the transfer has a deadline all the same (3.5.4). This is all RGW needs, since its transfers are synchronous point-to-point operations (3.5).

The first rule is a design rule, not something the compiler enforces. The prototype follows it for data transfers, with some control-plane exceptions (buffer allocation and completion, planning queries, shutdown). Section 15 records the check and the open issues.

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
  E1 --> B[CuObjBackend / OfiBackend<br/>every transfer has a deadline]
  E3 --> B
  E2 --> B
```


### 2.2. Architectural Overview

```
+-------------------------------+  +-------------------------------+
| Classic OSD                   |  | Crimson OSD                   |
| PrimaryLogPG, ECBackend       |  | op coroutines                 |
| (op threads)                  |  | (one reactor per shard)       |
+-------------------------------+  +-------------------------------+
                |                                  |
+-------------------------------+  +-------------------------------+
| Job layer: rdma_job base,     |  | Crimson job classes:          |
| rdma_push_job, rdma_pull_job  |  | rdma_push_job, rdma_pull_job. |
| (xfer_job in the prototype).  |  | Separate classes, no          |
| Built and submitted by op     |  | rdma_job base. run()          |
| code and the EC path          |  | returns a future              |
+-------------------------------+  +-------------------------------+
                |                                  |
+-------------------------------+                  |
| Transfers (rdma_xfer.h):      |    No Transfers, no workers.
| classic OSD only. Optional    |    A shard loop on each reactor     +-------------------------------+
| worker pool, one inbox each.  |    A shard loop sleeps on the       | Clients                       |
| 0 workers: the job runs       |    thread's wait fds, then polls.   | RGW op / S3 (today)           |
| inline (run())                |                  |                  | NVMeGW, CephFS (future)       |
+-------------------------------+                  |                  +-------------------------------+
                |                                  |                                  |
 inline: rdma_push()/pull()         rdma_push_async()/                 rdma_push() / rdma_pull()
 worker: *_async + rdma_poll()      rdma_pull_async() + promise        (block until ended)
                v                                  v                                  v
+-- RDMAExecutor (src/rdma/rdma_executor.h): static facade -------------------------------------------+
| Lifecycle:  init(cct, opts{role, transfers}, alert), shutdown(), is_available()                     |
| Routing:    handles(token) and backend_for(token): picks the backend that serves a token            |
| Async core: rdma_push_async(), rdma_pull_async() queue a request on the calling thread;             |
|             rdma_poll(), rdma_wait(), rdma_has_work(), drain_thread() run on that thread            |
| Sync forms: rdma_push(), rdma_pull() queue one request, then poll until it has ended                |
| Memory:     allocate_buffer(size, token), buffer_token(), buffer_sync(),                             |
|             buffer_rdma_complete(outcome); get_arena() (non-const accessor, for rc::Service)        |
| Other:      dump_stats(), get_alerts(), get_transfers(), token helpers                              |
+-----------------------------------------------------------------------------------------------------+
          |                                       |
            allocate_buffer, get_arena              start(), poll(), region_provider()
          v                                       v
+-------------------------------+  +------------------------------------------------------------------+
| Arena (memory-pool.md)        |  | RDMABackend (rdma_backend.h): abstract interface                 |
| Regional pool allocator:      |  | start(), poll() (never wait); wait_hint(), wait_fd(), arm_wait() |
| local buffers and in-flight   |  | handles(), thread_can_transfer(), quiesce(), idle()              |
| buffers for peers.            |  | region_provider(): the lending backend registers and re-keys     |
| Re-keys a region in the       |  | the regions (RegionProvider, memory-pool.md 7.6)                 |
| background. Created by        |  | Each backend is given an Arena* at construction and uses it for  |
| init(); not owned by a        |  | staging, the pull buffer and the local registration of the pool  |
| backend.                      |  +------------------------------------------------------------------+
+-------------------------------+
                                                 |                                  |
                                   +-------------------------------+  +-------------------------------+
                                   | CuObjBackend                  |  | OfiBackend                    |
                                   | (src/rdma/cuobj/)             |  | (src/rdma/ofi/)               |
                                   | cuObjServer (DC initiator)    |  | ofi::Endpoint (verbs;rxm,     |
                                   | CuObjDcTarget (DCT: region    |  | uet, efa, tcp, shm)           |
                                   |  registration, read & write,  |  | RMA engine                    |
                                   |  re-key)                      |  | cut-off / tolerance guards    |
                                   | per-thread DCI channels       |  |                               |
                                   | AbandonedWrites               |  |                               |
                                   +-------------------------------+  +-------------------------------+
```

How to read the diagram. Solid arrows are calls. Ownership is not drawn; it is in the notes below.

1. **Two layers sit above the façade in the OSD, one in clients.** The classic OSD and Crimson submit jobs; only a job calls `RDMAExecutor` for a data transfer (2.1). Clients (RGW today; NVMeGW and CephFS later) call `RDMAExecutor` directly, with no job, no `Transfers` and no deadline.
2. **The job layers are not shared.** The classic `rdma_push_job` and `rdma_pull_job` derive from `rdma_job` and are scheduled by `Transfers` (11.3, 11.4). The Crimson jobs are separate classes that return a `seastar::future` and do not derive from `rdma_job` (11.6).
3. **Who polls.** In the classic OSD, an inline job (0 workers, or `inline_only()`) calls the synchronous `rdma_push()` or `rdma_pull()` on the submitting thread, and a job handed to a worker calls `rdma_push_async()` or `rdma_pull_async()` from `start()`, while the worker's loop calls `rdma_poll()`. In Crimson the job calls `rdma_push_async()` or `rdma_pull_async()` from the reactor, and a per-shard loop calls `rdma_poll()` after the reactor wakes on one of the thread's wait fds (11.5). The Crimson job calls the façade itself, so the box under it is not a stage: it marks the place where the classic OSD has `Transfers`, and says that Crimson has none and is polled by a seastar loop instead. In both, the request is queued and polled on one thread (2.4, rule 3).
4. **The backends are not merged.** `CuObjBackend` and `OfiBackend` are separate classes behind `RDMABackend`, and the façade picks one by token (`backend_for()`). Backends never run callbacks: the façade does.
5. **The Arena is created by `RDMAExecutor::init()` and is reached two ways.** Callers reach it through `allocate_buffer()` (and `get_arena()`, below). Each backend is given an `Arena*` when it is constructed, and uses it for the staging buffers of a push that cannot be sent in place, for the pull buffer, and for the local registration of the whole pool with the NIC. The prototype's executors do the same (`OSDCuObj` and `OSDOfi` take an `Arena*`; the OSD and RGW each create the arena themselves, at `OSD.cc:4327` and `rgw_appmain.cc:629`). There is one Arena in the process, and the OSD and RGW configure it differently (4.1).
6. **There are no gather windows. A buffer for a peer is an Arena buffer.** The Arena (`memory-pool.md`) is cut into regions and serves local buffers and buffers given to peers from the same regions (3.7). The lending backend (`s_lender_backend`, the backend of `oob_cluster_transport`) implements a `RegionProvider` (for cuObject, `DcRegionProvider` on the DC target; for libfabric, `OfiBackend`), which registers each region for peers and re-keys it, and the Arena's own background thread calls it once every peer RDMA into the region is over. The façade has no window calls. This replaces the prototype's `reserve()`d run of 16 windows, `acquire_window()`, `release_window()` and the quarantine (`osd_cuobj.cc:154-213`, `osd_ofi.cc:177-195`, `osd_ofi.cc:564-597`).
7. **`Transfers` is owned by the façade but is not below it.** `init()` creates it (`s_transfers`, `get_transfers()`, only when `Role::OSD` and `InitOptions::transfers`) and `shutdown()` destroys it, so the OSD gets it from the façade. It still calls the façade, as shown, and never a backend. This is why the diagram has it above the façade. The ownership is a lifetime rule, not a call path, and is left off the diagram.
8. **`get_arena()` is a non-const accessor, and it is there for `rc::Service`.** RGW's Reliable Connected service (`rgw::rdma::rc::Service`, goal 7) keeps its client-facing registration code. It takes buffers from the same arena as the cuObject backend (`rgw_appmain.cc:713-755`), and calls `Arena::alloc()`, `free()`, `ptr()`, `round()` and `size()` on it (`rgw_rdma_rc_session.cc:481-528`, `:744`, `:833`). A read-only pointer would not allow that. No other caller uses `get_arena()` to allocate: they call `allocate_buffer()`, which gives shared, self-freeing buffers. `rc::Service` passes the length it needs (at least 64 KiB, at most the Arena's maximum, which is `Arena::max_alloc()` and not a constant) and treats an empty slice as `-ENOMEM`. Its long-lived per-session buffers stay in their regions, so the RGW Arena is sized for them (`memory-pool.md` 9, item 4).

---

### 2.3. Why the Executor Is Asynchronous

A blocking executor, which returns only when the plan has landed or failed, is what both prototype executors are. It suits RGW, and it suits an OSD `Transfers` worker, whose job is to wait. It does not suit Crimson:

- Crimson runs one seastar reactor per shard. A reactor thread that waits for a completion stalls every other request on that shard. Crimson needs to **start** a transfer, go on, and **be told** when it is over, as a `seastar::future`.
- Seastar can drive such work with a *poller*: a function that the reactor calls on each loop iteration (`seastar::pollfn`, `src/seastar/include/seastar/core/internal/poll.hh:26`). Crimson already has one for SPDK (`src/crimson/os/seastore/spdk_nvme_io.cc:248`). A `pollfn` that has work in flight keeps the reactor from sleeping (F12), so this design uses a loop that sleeps on the thread's wait fds instead (11.5).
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
| Crimson | Declines every delivery | A Crimson `rdma_push_job` / `rdma_pull_job` queues from the reactor and returns a `seastar::future`. A loop on each shard sleeps on the thread's wait fds and calls `rdma_poll()` when it wakes (11.5) |
| `push_job` / `pull_job` interface seen by the PG and the sinks | (13.2) | Unchanged for the classic OSD. Crimson has its own classes |

### 2.4. The Model

Seven rules. Sections 3.2 to 11.6 follow from them.

1. **`rdma_push_async()` and `rdma_pull_async()` only queue.** They validate nothing that needs the transport, take no arena buffer, post no RDMA, and do not poll. They put a request on a structure that belongs to the calling thread and return.
2. **`rdma_poll()` does all the work, on the same thread.** One call makes one pass: it reaps completions that are ready, posts further operations of requests that are in flight, starts queued requests while the backend has room, and runs the callbacks of requests that finished. It never loops, sleeps or waits.
3. **A request is polled by the thread that queued it.** The queue and the in-flight state are `thread_local`. For cuObject this is also a transport rule: a DC channel belongs to one thread, and `poll()` takes the channel (`m_server->poll(events, POLL_BATCH, channel)`, `osd_cuobj.cc:686`). The libfabric backend has no such rule today (3.4.4), but takes the same one, so that callers have one contract.
4. **The callback runs exactly once, from `rdma_poll()`, on the thread that queued the request.** It never runs inside `rdma_push_async()` or `rdma_pull_async()`, even when the request is refused at once (3.2). A caller can therefore hold a lock across `rdma_push_async()` and be sure that the callback does not run under it.
5. **`rdma_poll()` returns true while the thread has work:** a queued request, a request in flight, or a completed request whose callback has not run. It returns false when there is none. A caller that gets false has nothing to wait for and may sleep.
6. **The blocking interface is a wrapper.** `rdma_push()` and `rdma_pull()` queue one request and call `rdma_poll()` in a loop until its callback has run. The decision to sleep or yield between polls lives in these wrappers, in the loops of the OSD worker and in the Crimson shard loop, never in the backend (3.6).
7. **A caller never polls for a thread other than its own.** There is no shared queue, no cross-thread completion and no lock on the request path. A thread that queues work and then stops polling leaves its work stuck. The classic OSD workers and the Crimson reactors are the two places where this is arranged (11.3 and 11.4, 11.5 and 11.6).

### 2.5. Waiting and Endpoints: Background

> **Status: proposed. Not validated by measurement, and none of it is implemented.** `src/ofi-rma` is unchanged. The design is in 3.4.4.9 to 3.4.4.12 (the library), 3.6.2 and 3.6.3 (waiting), 11.4 and 11.5 (the callers), and the Arena side is in 3.7.4 and `memory-pool.md`.

#### 2.5.1. Problem

`rdma_poll()` (one pass, never waits) and `rdma_wait()` (how to wait between passes) are used in three places:

1. the synchronous `rdma_push()` / `rdma_pull()` wrappers, on op and RGW threads;
2. the classic OSD `Transfers` workers (11.4);
3. the Crimson reactors (11.5).

What was wrong in the design before this section:

- **Two backends on one thread got a compromise.** A backend answered `spin`, `sleep` or `block`, and a `block` became a 50 us `sleep` when another backend had work.
- **cuObject had no wait object in the code**, so it slept 5 us between polls (3.6.1).
- **libfabric has one completion queue and fd for the whole process.** Every thread waited on the same fd, so an election and a `seq` count were needed to stop threads missing each other's completions, and a completion woke every waiter (3.4.4.3, 3.4.4.7 issues 3 and 4).
- **Nothing could tell a worker that a job had arrived**, so the OSD worker capped every wait at `JOB_POLL_CAP` (11.4).
- **Nothing could wake a Crimson reactor from the NIC**, so a shard with a transfer in flight spun at 100% (11.5).
- **One "home" endpoint did two jobs.** It posted the process's own reads and writes, and it was the address in every token. A cut-off that closed it would kill the endpoint that tokens name. Its progress was a library thread that sleeps 50 us in a loop whether or not a peer can write (`endpoint.c:1819-1830`), and no design said how a Crimson reactor does that job.

The three use cases:

| | Use case 1: Crimson | Use case 2: classic OSD `Transfers` | Use case 3: sync callers, up to the endpoint limit |
|---|---|---|---|
| Initiators | one per shard, for the life of the shard | one per worker, for the life of the worker | one per calling thread, leased for the duration of a call, while one is free |
| Region owner | shard | worker, set statically | calling thread, moved when idle (`memory-pool.md` 7.7) |
| Wait for own work | a private `epoll` for each wait fd, awaited with `seastar::pollable_fd` | `epoll` plus a job `eventfd` | `epoll` |
| Target poller | on one reactor (3.4.4.10) | a thread (3.4.4.10) | a thread (3.4.4.10), always made |

**The number of endpoints in a process is limited by one option, `oob_rdma_max_endpoints` (default 16, 3.2.4)**, for both backends: it is the number of libfabric initiators, and it is the number of cuObject DCI channels (`cuObjRDMATunable::setNumDcis()`, 3.4.1). Use cases 1 and 2 hold an endpoint for the life of the thread, and `init()` stops the process if there are more such threads than the limit (4.1). Use case 3 shares what is left: a synchronous caller leases an endpoint if one is free, and a thread that finds none does not wait but serves its request without RDMA (inline, or over HTTP for RGW; `thread_can_transfer()` is false, 3.3). So RGW with many request threads has at most that many in RDMA at once, and no job hand-off to workers is needed.

#### 2.5.2. Decisions

1. **One target endpoint and one target poller per process.** `tcp` and `shm` are for tests only. A production provider has hardware assist for data movement, so the target is idle, or does control-path work (connections, timers).
2. **Initiators and the target are separate endpoints.** An initiator posts and completes its thread's own reads and writes. The target is the address in every token and never posts. A cut-off resets one initiator and never touches the target, a token or a window (3.4.4.9).
3. **A rekey stops a peer's later reads and writes of our window, and nothing else.** A locally started operation is cut off by `fi_cancel()` where the provider supports it, else by `fi_close()` of that initiator (3.4.4.11).
4. **Waiting is per thread.** Each thread has one `epoll` fd; every backend's wait object for that thread is in it (3.6.3). A Crimson shard has no epoll fd for the thread: it watches each wait object through a private `epoll` of its own, which it hands to `seastar::pollable_fd` (11.5).
5. **The endpoints of a process are limited** by `oob_rdma_max_endpoints` (above and 3.2.4). A thread beyond the limit does not use RDMA; it never waits for an endpoint.
6. **The target poller runs on a Crimson reactor** (epoll through `seastar::pollable_fd` where the provider has a wait fd and is named in `oob_target_fd_providers`, a 50 us timer otherwise), **or on a thread of its own** elsewhere. The reactor is `target_shard`, an initialisation option that defaults to 0 (3.4.4.10, 4.1).

Accepted limitations:

- **One target.** There is no plan for more than one target endpoint or poller.
- **`tcp` wake-ups.** Every CQ fd in a `tcp` domain is readable on any socket activity (F8), so a `tcp` initiator can wake without work. This contradicts the "nothing is shared" claim of 3.6.3 for `tcp` only. `tcp` and `shm` are for tests only, so it is accepted.
- **The 50 us tick** (3.4.4.10) is not measured and no measurement is planned.

#### 2.5.3. Facts that the design rests on

Sources: `fi_*(3)` man pages and headers of libfabric 2.3.1 installed here; `v2.3.1` and `main` source of `prov/tcp`, `prov/rxm`, `prov/shm`, `prov/util`; the libfabric wiki "Provider Feature Matrix Main"; the seastar tree in `src/seastar`; `src/ofi-rma`. Providers other than those named were not read. The F-numbers are used in 3.4.4.9 to 3.4.4.12, 3.6.2, 3.6.3 and 11.5.

| # | Fact | Source |
|---|---|---|
| F1 | A libfabric completion queue can have a wait fd: `fi_cq_open()` with `FI_WAIT_FD` fails if the provider has none, and `fi_control(FI_GETWAIT)` returns the fd, which is usable in `epoll`. `fi_trywait()` must return `FI_SUCCESS` before a native wait on it, and returns `-FI_EAGAIN` if something is queued. `fi_cq_signal()` makes a util-provider CQ's fd readable. `ofi-rma` already probes the fd and falls back to `FI_WAIT_NONE`. | `fi_cq(3)`, `fi_poll(3)`; `endpoint.c:1162-1198`, `:1226-1236`; `util_wait.c:273`, `util_cq.c:388` (main) |
| F2 | With `FI_THREAD_SAFE` a multi-threaded application may use any allocated resource through any interface without restriction, and **every provider must support it**. `ofi-rma` already asks for it first (`endpoint.c:1971`, `cfg.thread_safe`). A CQ opened by `fi_cq_open()` has its own wait fd. | `fi_domain(3)` |
| F3 | cuObject: `getCompletionFd(channel)` returns a **per-channel** fd, readable only when **that channel's** CQ has a completion (no cross-channel wake-ups), non-blocking, owned by `cuObjServer` (never closed by the caller), `-1` if not available. `processCompletions(events, max, fd)` acks the fd, re-arms it, then polls, so no completion is missed in the race window. **If it returns `max`, call it again before waiting.** Every kind of completion on the channel (reads, writes, errors, flushed work requests on a failed connection) makes the fd readable, and `poll()` does not re-arm the fd, so a channel whose fd is in use is drained with `processCompletions()` only (both confirmed). A channel is used by one thread at a time (`allocateChannelId()`, `freeChannelId()`); the code takes one per thread (`osd_cuobj.cc:237`). | `cuobjserver.h:382-432` |
| F4 | `seastar::pollable_fd` wraps a `file_desc` (`file_desc::from_fd()`, `posix.hh:110`) and gives `future<> readable()`. It **owns its fd**: `file_desc` closes it in its destructor (`posix.hh:89`), and the last reference removes the fd from epoll. There is no way to cancel a `readable()` that is outstanding, and no `abort_readers()`: `pollable_fd::shutdown()` is `::shutdown(2)`, which works on sockets only. **Destroying a `pollable_fd` with a `readable()` outstanding is not safe**: the epoll backend drops the registration and breaks the promise, and the aio and io_uring `forget()` delete the state while the poll is still posted to the kernel, so a later completion writes to freed memory (read, not run). A `readable()` that has completed is safe to destroy after. Each `readable()` is one shot: it arms epoll again, and completes at once if the fd is still ready. **`readable()` on an epoll fd completes when an fd inside it is ready, and again after that fd is drained, on all three reactor backends** (confirmed by the design owner). So the design gives seastar only an epoll fd that it made itself, and never a library's fd (11.5). | `pollable_fd.hh:86`, `:114`, `:190-197`, `:219-220`; `posix.hh:89`, `:160`; `reactor_backend.cc:749-753`, `:1134-1156`, `:1791-1794` |
| F5 | `epoll_pwait2()` (nanosecond timeout) needs Linux 5.11. The dev kernel is 5.14. glibc 2.35 added the wrapper, but RHEL 9 backports it into its 2.34: on CentOS Stream 9 (`glibc-2.34-232.el9`) `libc.so.6` exports `epoll_pwait2@GLIBC_2.35`, `<sys/epoll.h>` declares it and `__NR_epoll_pwait2` (441) is defined. So the glibc version number is not a test; the build probes for the symbol (3.6.3). Not checked on RHEL 9.8 itself. | `epoll_pwait2(2)` |
| F6 | When a provider sets `FI_MR_ENDPOINT`, a registered region must be bound to an endpoint (`fi_mr_bind()`) and enabled before use. `ofi-rma` does this in `reg()` (`endpoint.c:581-591`), and registers everything again after a reset (`:1534-1570`). | `fi_mr(3)` |
| F7 | With manual progress, an endpoint that is only the target of RMA still needs a thread to progress it. OS waits (`poll`, `epoll`) do not progress it; `fi_trywait()` and the fabric wait calls do. A `fi_cq_read()` with a count of 0 drives progress. | `fi_domain(3)`, `fi_cq(3)` (line 372), `fi_poll(3)` |
| F8 | The fd of a `tcp` CQ is the domain's epoll fd, so it is readable for any socket activity in the domain. In `rxm` it covers the endpoint's MSG CQ and, for manual progress, its EQ (connections). In `shm` (v2.3.1), `smr_ep_trywait()` progresses the endpoint and returns `FI_SUCCESS` without looking at the ring, and no fd is made readable by a message that arrives in a ring: read in source, not run. Whether `shm` signals the fd for a completion on an initiator is not confirmed. `efa` has wait objects only for `FI_EP_RDM` with SHM transfers off (`FI_EFA_ENABLE_SHM_TRANSFER=0`), and none for `FI_EP_DGRAM` (3.4.4.10, table). `verbs` progresses by itself. | `xnet_cq.c:300`, `rxm_ep.c:980`, `smr_ep.c:670` (v2.3.1); `fi_efa(7)`, `fi_verbs(7)` |
| F9 | The progress model is in `fi_info`: `domain_attr->control_progress` and `domain_attr->data_progress` (the header names the second one `progress`; it is the same field). `FI_PROGRESS_AUTO` means the provider needs no application thread; `FI_PROGRESS_MANUAL` means it does. | `fabric.h:434-437`; `fi_domain(3)` |
| F10 | `ofi-rma` asks for `FI_WRITE \| FI_REMOTE_WRITE`, not `FI_RMA_EVENT`. A target gets no completion for an inbound write. It needs progress, not a completion handler. | `endpoint.c:1940` |
| F11 | `fi_close(ep)` discards outstanding operations; buffers return when it returns. `fi_cancel()` is asynchronous. Closing an MR says only that queued operations "may attempt to access an invalid memory region and fail". A bound MR makes `fi_close(ep)` return `-FI_EBUSY`. | `fi_endpoint(3)`, `fi_mr(3)` |
| F12 | A `seastar::pollfn` whose `try_enter_interrupt_mode()` returns false keeps the reactor from ever sleeping (`simple_pollfn<false>`, which `poller::simple()` makes). The loop is `reactor.cc:3479-3487`. | `poll.hh:26-57`, `reactor.cc:3525` |
| F13 | `seastar::timer<steady_clock_type>` is a high-resolution timer: the reactor arms a `timerfd` (`reactor.cc:2516`, `reactor_backend.cc:809, 924, 1805`) that wakes a sleeping reactor. `timer<lowres_clock>` has "a granularity of ~task_quota" (0.5 ms by default, `reactor.cc:4046`), so it cannot give 50 us. I found no timer-slack setting in `reactor.cc`, so the kernel default (50 us) presumably applies. | `lowres_clock.hh:44`, `reactor.cc:3330-3335` |
| F14 | **RUDI** (`IDEMPOTENT_SAFE`): a late duplicate of a completed operation can still reach a registered region. Confirmed by the design owner: a **local** buffer is never touched after its operation completes, is cancelled, or is closed. A **remote-registered** buffer can be read or written after the operation completed, for read tokens as well as write tokens. No test in the repository covers it. | design owner; `ofi_rma.h:427-436` (the late write) |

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

struct InitOptions {
  Role role = Role::Client;
  std::string_view fallback_ip = {};  ///< public IP to use if no RDMA network is configured
  /// Role::OSD only: create the Transfers job queue and its worker threads. Crimson
  /// sets this to false: it does not build Transfers (oob_xfer.h:183), and its jobs
  /// run on the reactors (11.5 and 11.6). Ignored for Role::Client, which never has Transfers.
  bool transfers = true;
  /// The number of threads that keep an endpoint for their whole life: the Transfers
  /// workers (osd_oob_transfer_threads) in the classic OSD, the I/O reactors in Crimson.
  /// init() does ceph_assert(dedicated_threads <= oob_rdma_max_endpoints), so a process
  /// whose pool is larger than the limit stops during initialisation (3.2.4, 4.1).
  unsigned dedicated_threads = 0;
  /// Crimson only: the shard that runs the target poller (3.4.4.10). Read once; not moved afterwards.
  unsigned target_shard = 0;
  /// How the ofi-rma target is waited on: auto (a provider named in oob_target_fd_providers, and with a wait fd, uses fd; the rest timed), fd, or timed (3.4.4.10).
  enum class TargetWait { Auto, Fd, Timed } target_wait = TargetWait::Auto;
};

/// Statistics structure for reporting and telemetry
struct RDMAStats {
  uint64_t bytes_written = 0;
  uint64_t bytes_read = 0;
  uint64_t writes_completed = 0;
  uint64_t reads_completed = 0;
  uint64_t operations_failed = 0;
  uint64_t timed_out = 0;          ///< transfers that reached their deadline (3.5.5)

  // Arena. Changed from the prototype's Arena::stats_t / Arena::dump(), which
  // had size, in_use, reserved, allocs and failed. `reserved` is gone: nothing is
  // set aside for windows. The full counters of the new Arena (regions by state,
  // rekeys, remote_pending, quarantined_bytes, and the failures by cause) are in
  // Arena::stats() and its dump (memory-pool.md 7.9); this struct carries the
  // ones that the executor's own telemetry reports.
  uint64_t arena_size_bytes = 0;
  uint64_t arena_in_use_bytes = 0;     ///< in buffers that alloc() handed out, in 64 KiB blocks
  uint64_t arena_remote_bytes = 0;     ///< allocated with remote_rdma and not yet declared complete
  uint64_t arena_alloc_failures = 0;   ///< alloc() calls that found nothing, or a size out of range
  uint64_t arena_rekeys = 0;           ///< region re-keys done by the Arena's worker
  uint64_t arena_rekey_failures = 0;

  // Waiting (3.6.3). Process-wide counters, incremented on the polling thread with relaxed
  // atomics. rdma_wait() and rdma_wait_budget() each count one outcome per call.
  uint64_t wait_calls = 0;             ///< calls that slept (a budget of 0 is not counted)
  uint64_t wait_fd_wakes = 0;          ///< ended by a backend's fd
  uint64_t wait_timeouts = 0;          ///< ended by the timeout: the backend's advice or a deadline
  uint64_t wait_wakes = 0;             ///< ended by rdma_wake() (a job, a stop)
  uint64_t wait_skipped = 0;           ///< arm_wait() said something was pending: polled again without sleeping

  // Endpoints (oob_rdma_max_endpoints, 3.2.4). A libfabric initiator or a cuObject DCI channel.
  uint64_t endpoints_max = 0;          ///< the limit
  uint64_t endpoints_in_use = 0;       ///< held now: dedicated threads and leases
  uint64_t endpoints_opened = 0;       ///< libfabric: initiators opened. cuObject: channels taken
  uint64_t endpoint_leases = 0;        ///< leases granted to synchronous callers
  uint64_t endpoint_refusals = 0;      ///< a thread found none free and went without RDMA
  uint64_t initiator_resets = 0;       ///< cut-offs that closed and reopened an initiator (3.4.4.9)

  // The ofi-rma target (3.4.4.10)
  uint32_t target_mode = 0;            ///< 0 none, 1 fd, 2 timed
  uint64_t target_polls = 0;           ///< passes of ofi_rma_target_progress()
  uint64_t target_live_tokens = 0;     ///< tokens that a peer can write through now
  uint64_t target_live_edges = 0;      ///< 0 to 1 and 1 to 0 changes of that count
  uint64_t target_errors = 0;          ///< target failures (3.4.4.10, "Errors on the target")
};

/// What one transfer did. Delivered to the callback exactly once (3.2.1).
struct rdma_completion {
  ssize_t r = -ECANCELED;      ///< plan_bytes(plan), or a negative errno (3.5.2)
  bool started = false;        ///< any write or read was handed to the transport
  /// When no write of this transfer can still land in the peer's memory: a write that was
  /// posted and not seen to complete (a timeout, a failed submission) may retry until then.
  /// The time of the call, or earlier, when nothing can (the usual case). Set by the backend
  /// (3.5.8). A pull's read never lands in the peer's memory, so it is always now
  ceph::mono_clock::time_point quiet_at = {};
  ceph::buffer::list out;      ///< a pull: one shared arena buffer (3.5.3). Empty on a push, and on failure
};

/// Move-only, because a completion usually owns a job or a promise.
/// fu2::unique_function: src/include/function2.hpp
using rdma_callback_t = fu2::unique_function<void(rdma_completion&&)>;

/// Moved here from src/osd/oob_xfer.h:85 (bounds_t), so that the executor can
/// see them. Both are always finite (3.5.4). Part of rdma_client (rdma_types.h, header only).
struct rdma_bounds {
  ceph::mono_clock::time_point post_by;  ///< nothing is handed to the transport after this
  ceph::mono_clock::time_point land_by;  ///< every operation lands or is cut off by this
  std::chrono::nanoseconds drain{0};     ///< maximum duration of an individual RDMA write
};

/// How to wait before the next poll (3.6.2)
enum class wait_kind {
  spin,    ///< poll again at once, after a yield
  sleep,   ///< sleep `max`, then poll
  block,   ///< RDMABackend::wait_fd() will wake the thread: sleep on the thread's epoll fd, at most `max`, then poll (3.6.3)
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
class Arena;            // memory-pool.md
class RegionProvider;   // memory-pool.md 7.6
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
   * 3. Creates and maps the Arena (memory-pool.md), with the configuration of
   *    the role: the OSD's smaller maximum allocation and region size, and its
   *    per-thread limit; RGW's larger regions and no per-thread limit (4.1).
   * 4. Instantiates configured transport backends (CuObjBackend, OfiBackend),
   *    and makes each backend's local registration of the whole Arena.
   * 5. If opts.role == Role::OSD:
   *    - Gives the Arena the RegionProvider of the designated cluster transport
   *      (`s_lender_backend`), so that regions are registered for peers (3.7.4).
   *    - Creates the `Transfers` job queue and its worker threads if configured
   *      and if `opts.transfers` is true (Crimson passes false).
   *
   * @param cct Ceph context
   * @param opts role, transfers and fallback_ip (3.1)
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
  /// both: there is no separate pull query (see 3.4.2). This is the one planning
  /// query. Planners (PrimaryLogPG, ECBackend) call it with the token and keep
  /// nothing: a plan, a push or a pull carries no executor or backend pointer
  /// (read_push.exec, pull_op.exec and gather.exec of the prototype go), and the
  /// transfer calls find the backend from the token again.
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
  //  - In Crimson, a job calls them from the reactor, and a per-shard loop
  //    polls when the reactor wakes on one of the thread's wait fds (11.5, 11.6).
  //  - In RGW and other clients, the request thread calls the synchronous forms.
  //
  // A non-negative result is plan_bytes(plan). `rdma_bounds` says when a
  // transfer may start (post_by) and when it must be over (land_by): both are
  // always finite (3.5.4).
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
  /// a thread-local counter. For a caller that must say whether the thread
  /// has work without polling it (the Crimson shard loop, 11.5).
  static bool rdma_has_work();

  /**
   * Wait before the next rdma_poll(), as the backends that have work on this
   * thread advise (3.6): yield, sleep, or sleep on the thread's epoll fd, which
   * also holds the wake fd (rdma_wake(), 3.6.3). Returns at once if the thread
   * has no work. Never waits past the earliest post_by or land_by of the
   * thread's requests, or longer than `cap`. For a caller that has its own
   * loop: the synchronous wrappers and the OSD worker (11.4).
   */
  static void rdma_wait(std::chrono::nanoseconds cap = std::chrono::nanoseconds::max());

  /// What rdma_wait() would wait for, without waiting (3.6.3): 0ns means poll again now.
  /// It does the arm_wait() of every backend with work, and tells the fd watcher (below)
  /// about a wait fd that appeared or went. For a thread that waits by itself (the
  /// Crimson shard poller, 11.5).
  static std::chrono::nanoseconds rdma_wait_budget(std::chrono::nanoseconds cap = std::chrono::nanoseconds::max());

  /// For a thread that waits by itself (the Crimson shard, 11.5): given before the first
  /// queue call, in place of rdma_wait(). The thread then has no epoll fd and no wake fd
  /// (rdma_thread_handle() is not available on it). The executor calls the watcher, on
  /// this thread: add() for a wait fd that a backend owns (from rdma_wait_budget()), and
  /// remove() for one that is about to be closed (from rdma_wait_fd_closing()). The watcher
  /// watches the fd and never closes it. remove() does not wait for anything.
  struct fd_watcher {
    virtual ~fd_watcher() = default;
    virtual void add(int fd) = 0;
    virtual void remove(int fd) = 0;
  };
  static void rdma_set_fd_watcher(fd_watcher*);

  /// A backend calls this, on the polling thread, BEFORE it closes a wait fd that it gave
  /// out through wait_fd(): fi_close() of a CQ (a reset, 3.4.4.9), freeChannelId(). The
  /// executor takes the fd out of the thread's epoll set, or tells the fd watcher, and
  /// forgets it, so a new fd that gets the same number is added again (3.6.3).
  static void rdma_wait_fd_closing(int fd);

  /// A handle that wakes the thread that made it from any other thread: a job was
  /// submitted, or stop. Made by rdma_thread_handle() on the thread itself (3.6.3); not available on a thread with an fd watcher.
  using thread_handle = std::shared_ptr<class WakeFd>;
  static thread_handle rdma_thread_handle();
  static void rdma_wake(const thread_handle&);

  /// Thread-local. Called from every queue call, on the polling thread (11.5), so that a
  /// thread that waits by itself polls soon, whatever it is sleeping on. Optional.
  static void rdma_set_work_hook(std::function<void()>);

  /**
   * Called by the owner of a thread that has used rdma_push_async() or rdma_pull_async(),
   * before the thread exits and after it has stopped queueing: polls and waits
   * (rdma_poll() and rdma_wait()) until the thread has no work, so every
   * callback has run. Every request ends by its land_by at the latest, so
   * this is bounded. After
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
  // Each queues one request and polls until it has ended (3.6.3). They are what
  // RGW and an inline OSD job call. `started`, when not null, is set when any
  // write was handed to the transport. `quiet_at`, when not null, is set to
  // rdma_completion::quiet_at (3.5.8). `budget` is required and finite, and
  // counted from the call (3.5.4).
  // --------------------------------------------------------------------------

  // The two calls take the same arguments in the same order: key, token, plan,
  // the data, budget, started. This is a change from the prototype, where
  // execute_plan() took the data before the plan and execute_pull() took the
  // plan, a length and then the output. `budget` has no default: the OSD
  // passes the budget its bounds leave (budget_left()), and RGW passes the
  // lease plus the drain of the OSDMap (3.5.4). There is no way to ask for
  // no deadline.

  static ssize_t rdma_push(const std::string& key,
                           const std::string& token,
                           const placement_plan& plan,
                           const ceph::buffer::list& data,
                           std::chrono::milliseconds budget,
                           bool* started = nullptr,
                           ceph::mono_clock::time_point* quiet_at = nullptr);

  static ssize_t rdma_pull(const std::string& key,
                           const std::string& token,
                           const placement_plan& plan,
                           ceph::buffer::list* out,
                           std::chrono::milliseconds budget,
                           bool* started = nullptr,
                           ceph::mono_clock::time_point* quiet_at = nullptr);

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
   * `size` is the length wanted, not a rounded length. The Arena takes it in
   * 64 KiB blocks, and the ptr's length() is `size`.
   *
   * `remote_rdma` says that a peer will read or write the buffer by RDMA. The
   * executor sets it for a gather buffer (3.7.3). The buffer is then taken
   * from the backend that lends memory (s_lender_backend), `token` must be
   * empty, and the caller owes one buffer_rdma_complete() for it (3.7.2). A
   * buffer with `remote_rdma` false is an ordinary local buffer and costs
   * nothing for peers.
   *
   * Returns an empty ptr (length() == 0) when:
   *  - `token` is not empty and no backend handles it, or
   *  - `token` is not empty and the backend says that the calling thread
   *    cannot perform RDMA (RDMABackend::thread_can_transfer(): for
   *    cuObject, the thread has no DC channel), or
   *  - `size` is under 64 KiB (a short RDMA gains nothing), or more than
   *    Arena::max_alloc() (a configuration value that is smaller on the OSD
   *    than on RGW), or
   *  - the arena has no space, or `remote_rdma` and the bytes lent are at
   *    `rdma_lent_bytes_max`, or `remote_rdma` and the lending backend could
   *    not register its regions.
   * All of these are -ENOMEM to the caller, which serves the request without
   * RDMA (an inline transfer). This is the per-thread availability check:
   * RDMAExecutor::is_available() is process-wide.
   *
   * An empty `token` with `remote_rdma` false names no backend and skips the
   * thread check: the buffer is for memory that no transfer is chosen for yet,
   * such as a BlueStore read target.
   *
   * Formerly: RGWCuObjServer::acquire_buffer() (with release_buffer()), and
   * Arena::alloc_shared_ptr().
   */
  static ceph::buffer::ptr allocate_buffer(size_t size, const std::string& token);

  /**
   * The token that names [ofs, ofs+len) of a buffer, making it remote on first
   * call for a peer to write into or read from: the key of the buffer's
   * region and the buffer's address (RegionProvider::token(), memory-pool.md
   * 7.6). Can fail (empty string) with -EOPNOTSUPP, -ENOMEM or -EALREADY.
   */
  static std::string buffer_token(const ceph::buffer::ptr& b, uint64_t ofs, uint64_t len);

  /**
   * Order reads of the buffer after the transport's placement of the peer's
   * writes (formerly window_sync()). Done for the buffer's region. A no-op
   * where the backend needs none.
   */
  static void buffer_sync(const ceph::buffer::ptr& b);

  /**
   * The peer's RDMA into or out of this buffer is over: it finished cleanly (CLEAN)
   * or failed (FAILED). Tells the Arena (Arena::remote_rdma_complete(), memory-pool.md 7.4),
   * so that the buffer's region can be re-keyed on failure or RUDI, and reused.
   *
   * May be called before the buffer is released, and after: it needs the
   * ptr only for the buffer's place and length in the Arena, so `b` must be
   * the ptr that allocate_buffer() returned and not a trimmed or sub-range ptr
   * (the ReadOp's gather_buffers_t keeps the original, 3.7.3). Call it exactly once
   * for each buffer for which buffer_token() returned a token, on every path.
   * Also legal for a buffer that never got a token.
   */
  static void buffer_rdma_complete(const ceph::buffer::ptr& b,
                                   outcome_t outcome = outcome_t::CLEAN);

  /**
   * The Arena that init() created, or null before init() and after shutdown().
   * Not const, and there for rc::Service: RGW's Reliable Connected service is
   * outside this redesign (goal 7), keeps its own registration code, and takes
   * its buffers with Arena::alloc() and Arena::free() from the same arena as
   * the cuObject backend (rgw_rdma_rc_session.cc:481-528). Every other caller
   * allocates with allocate_buffer(), and uses this only for stats and layout
   * queries. A caller of Arena::alloc() passes the unrounded length (at least
   * 64 KiB, at most Arena::max_alloc()) and treats an empty slice as -ENOMEM
   * (3.7.2). shutdown() destroys the arena
   * after the backends, so rc::Service must have shut down before it, as the
   * prototype's RGW does (oob_arena.reset() comes last, rgw_appmain.cc:971).
   */
  static Arena* get_arena();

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
  /// Null unless Role::OSD with InitOptions::transfers. init() creates it and
  /// shutdown() destroys it, so the façade owns it, yet it sits above the façade
  /// in the call order: jobs call Transfers, and Transfers calls the façade
  /// (2.2, note 7).
  static Transfers* get_transfers();

private:
  static RDMABackend* backend_for(const std::string& token);

  static std::mutex s_lock;
  static std::shared_ptr<Arena> s_arena;   // shared: every buffer holds a reference (memory-pool.md 7.1)
  static std::vector<std::unique_ptr<RDMABackend>> s_backends;
  static RDMABackend* s_lender_backend;
  static std::unique_ptr<Transfers> s_transfers;   // null unless Role::OSD
  static CephContext* s_cct;
  static Role s_role;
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

**Ordering.** Requests of one thread, for one backend, start in the order they were queued. They may complete in any order. There is no ordering between threads, and so none between initiators: a caller must not depend on the relative order of requests made from different threads, and the executor does not promise any. In particular, the OSD push and pull jobs (15.2) that run on `Transfers` worker threads may start and complete in any order relative to each other. Nothing in the OSD relies on such an order, so this is the contract and not a limitation to be removed.

#### 3.2.2. Synchronous calls

`rdma_push()` and `rdma_pull()` have the arguments, the result and the meaning of the prototype's blocking calls, with `budget` relative to the call (RGW: 7.1; OSD inline job: 11.3). The names `rdma_push_async()` and `rdma_pull_async()` mean the asynchronous forms. The change from the prototype is deliberate, so that code that still calls the old name with the old arguments fails to compile and is not left to block by accident.

A synchronous call polls the **whole thread**: the callbacks of any other request queued on it run inside the call, and the call returns when its own request has finished (3.6.3). That is allowed, and there is no debug assert for it. It matters only on a thread that mixes the two forms, and the classic OSD does not: the synchronous form is called from op threads (the inline job) and RGW threads, which queue nothing else, and an OSD worker uses only the asynchronous calls.

#### 3.2.3. Thread-local state

| Per thread | Holds | Created |
|---|---|---|
| Pending queue, one per backend | Requests queued by `rdma_push_async()` / `rdma_pull_async()` and not yet started | On the first queue call on the thread |
| In-flight list | Started requests. The thread state owns them; the backends hold non-owning pointers | By `rdma_poll()` |
| Finished list | Requests whose callback has not run yet | By `rdma_poll()` |
| `in_poll`, work counter | Re-entrancy guard; what `rdma_has_work()` reads | With the thread state |
| `epfd`, `wake_fd` | The thread's epoll fd and the eventfd that `rdma_wake()` writes; the backends' `wait_fd()`s are added to `epfd` as they appear (3.6.3). Closed with the thread state. Not made for a thread that has an `fd_watcher` (a Crimson shard, 3.2, 11.5) | On the first queue call on the thread |
| Destructor | `ceph_assert(!has_work())`: a thread that exits with a request queued or in flight is a bug in its owner, who should have called `drain_thread()`. It runs no callbacks | At thread exit |
| `CephContext*` | The context for options read on this thread (3.2.4) | By `attach_thread()`; else `s_cct` |
| Backend per-thread state | cuObject: the channel, `AbandonedWrites`, delayed releases (all already `thread_local` today, `osd_cuobj.cc:85-89`). libfabric: the thread's initiator (3.4.4.9) | By the backend |

#### 3.2.4. Options, logging and threads

The executor's code runs on three kinds of thread: **the polling thread** (a classic worker, an RGW request thread, a Crimson reactor), **library threads** (the `ofi-rma` target poller thread when the library runs it, and the insert thread, which call hooks that the backend gave the library; under Crimson the target poller is a reactor task on `target_shard` and not a library thread, 3.4.4.10), and the thread that calls `init()`. Under Crimson, `CephContext::_conf` is a reference to one shard's config (`local_conf()`), and `dout` reads `local_conf()` too (`dout.h:137-150`), so **neither may be used on a thread that is not that shard's reactor** (11.5). The rules:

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
| `osd_ofi_force_idempotent_safe` (3.7.4) | startup | `init()` | `OfiBackend::init()` |
| `oob_target_fd_providers` (new, below) | startup | `init()` | `OfiBackend::init()`: copied into `cfg.target_fd_providers` (3.4.4.10) |
| `oob_rdma_max_endpoints` (new, below) | startup | `init()` | `RDMAExecutor::init()` (the endpoint limit and its assert), `CuObjBackend::init()` (`setNumDcis()`), `OfiBackend::init()` (the initiator limit) |
| `osd_ofi_inject_cutoff_delay`, `osd_ofi_inject_cutoff_failure` | **runtime** | **`OfiBackend::start()`**, on the polling thread | Stored in two atomics of the backend. The cut-off hook, which `ofi-rma` can call on a library thread, reads the atomics. Today it reads `cct->_conf` (`osd_ofi.cc:125-134`), which breaks rule 1 under Crimson |
| `osd_debug_oob_delay_post_ms`, `osd_debug_oob_delay_done_ms` | runtime | Classic `Transfers` only (`md_config_cacher_t`, `oob_xfer.cc:91-92`) | Not the executor; Crimson has no `Transfers` |

**`oob_target_fd_providers`** (new; `str`, advanced, default `tcp, verbs_ofi_rxm, tcp_ofi_rxm, cxi, efa`, `startup`, services `osd` and `rgw`; in `global.yaml.in` beside `oob_cluster_transport`). The libfabric providers for which the `ofi-rma` target is waited on through the provider's wait fd and not by a 50 us timer. A comma-separated list in the spelling of `oob_client_transports` (`verbs_ofi_rxm`, since a semicolon starts a comment in a configuration file). Each entry must equal the provider's full name exactly (3.4.4.10). `OfiBackend::init()` reads it once and gives it to `ofi-rma` as `cfg.target_fd_providers`. Its description names the providers that must never be added and the `efa` condition (3.4.4.10).

**`oob_rdma_max_endpoints`** (new; `uint`, advanced, default 16, minimum 1, `startup`, services `osd` and `rgw`; in `global.yaml.in` beside `oob_memory`). The most RDMA endpoints that one process has at once. For cuObject an endpoint is a DCI channel, and `CuObjBackend::init()` passes the option to `cuObjRDMATunable::setNumDcis(int)`. For libfabric an endpoint is an initiator (3.4.4.9). It replaces the number that the prototype worked out (`get_num_op_threads()` plus the transfer threads, `OSD.cc:4348`) and `rgw_cuobj_num_dcis` (default 128, `rgw.yaml.in:4837`), which is removed. What the limit means for each kind of thread is in 4.1 (`init()`) and 3.3 (`thread_can_transfer()`). Its description says that a value larger than needed costs NIC and device resources for every endpoint, and a smaller one sends the threads beyond it to the non-RDMA path.

`oob_arena.cc` reads no option, and `osd_cuobj.cc` reads only `cuobj_dc_key` (in its constructor), so neither has a library-thread read. The one change that this rule makes to the prototype code is the cut-off hook. `src/rdma/` is built for both classic and Crimson (16.1, step 4).

---

### 3.3. Abstract Backend Interface: `RDMABackend` (`src/rdma/rdma_backend.h`)

`RDMABackend` provides the internal polymorphic interface implemented by all transport plugins (`CuObjBackend`, `OfiBackend`). A backend never blocks and never runs a callback. It has `start()` and `poll()`, which the façade's `rdma_poll()` calls on the thread that owns a request (3.3.1), and `wait_hint()`, `wait_fd()` and `arm_wait()`, which say how to wait between passes (3.6.2). The OSD's `execute_plan()` and `execute_pull()` become the push and the pull case of one `start()` / `poll()` state machine, and so do RGW's `rdma_write_to_client()` and `rdma_read_from_client()`, with a one-triple plan. The façade's calls take their arguments in the same order: key, token, plan, data, bounds. This is a change from the prototype.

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
  /// plan_bytes(plan) bytes (Arena::alloc_shared_ptr(), not remote_rdma), the read lands in it,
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
  /// Whether the calling thread can start a transfer now. A process has at most
  /// oob_rdma_max_endpoints endpoints (a cuObject DCI channel, a libfabric
  /// initiator). A dedicated thread (a Transfers worker, a Crimson reactor) took
  /// its endpoint at attach_thread(), so it is true. Any other thread takes a
  /// lease if one is free and holds it until it has no request in flight (the
  /// end of a synchronous call); false if none is free, and the thread serves its
  /// request without RDMA (3.5.7). It never waits for an endpoint. This may take
  /// the lease for the thread, as the first transfer would, and so does not move
  /// the cost of taking it. RDMAExecutor::allocate_buffer() calls it (3.2).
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

  /// How to wait before the next pass (3.6.2). The backend owns the policy:
  /// it knows whether its transport has a wait object and what counts as a
  /// sign of work. The wait itself is the executor's, on the thread's epoll fd (3.6.3).
  virtual wait_advice wait_hint(const wait_limits& limits) = 0;
  /// The calling thread's level-triggered wait fd, or -1 (3.6.2).
  virtual int  wait_fd() { return -1; }
  /// Just before the thread sleeps on wait_fd(): false if something is pending (3.6.2).
  virtual bool arm_wait() { return true; }

  // Memory for peers (3.7). The backend that lends memory (s_lender_backend)
  // returns a RegionProvider (memory-pool.md 7.6): it registers each region of
  // the Arena for remote write and remote read, makes tokens, syncs, and
  // re-keys a region when the Arena's worker asks. Every other backend returns
  // null. The façade passes it to Arena::set_remote_provider() in init().
  // Its needs_rekey() is false for cuObject and for libfabric tcp, shm and
  // verbs, and true for every other provider (3.7.4).
  virtual std::shared_ptr<RegionProvider> region_provider() { return nullptr; }

  // Worker Thread Lifecycle & Maintenance (3.5.5)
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
| `OfiBackend` | the legs in flight on the calling thread's initiator are at the backend's parallel limit (the initiator's transmit capacity, counted in legs: a number for the first implementation to set, with the arena sized to hold the staging of that many). Nothing else is `FULL`. The arena having no staging buffer (`-ENOBUFS`) is `FAILED` with `-ENOMEM`. A first contact refused for a peer limit (`-EBUSY`: `max_pending_inserts`, `max_peers`) is `FAILED` with `-EBUSY`: it would hold up the requests behind it, which are for peers that may be known, and `max_peers` clears only when a peer goes away. `-EAGAIN` (a peer's insert not done, the lock not got) is not `FULL` either: the request is `STARTED` and its leg is offered again at the next pass (3.4.4.6) | the `-EBUSY`, `-ENOBUFS` and `-EAGAIN` answers of 3.4.4.2 |

The 16 outstanding writes were per plan in the prototype. They are per channel now, shared by every request on the thread. That is what lets one worker keep several transfers moving, and it bounds what one thread asks of the NIC.

**`FULL` is a wait, never a failure.** A request that the backend cannot start stays in the thread's queue, in order, until a later `poll()` finds room. The caller is not refused and the request is not failed because the backend is busy: the limit on parallel RDMAs is the backend's, and the thread's queue is where the excess waits. Only its `post_by` can end the wait, with `-ETIMEDOUT` and `started = false` (16.3, risk 4). The arena is sized for the parallelism the backends allow, that is, for the buffers of every request that can be started at once on every transferring thread, so a request that starts finds its buffer. **A pull's buffer is held for longer than its transfer:** it is the payload of a write, and stays until the write has finished (3.4.4.7, issue 5). The arena must cover that too: the payloads of every write request in flight, which the client message throttle bounds, as well as the parallel limit. The `-ENOMEM` of the previous point is for an arena that is short for another reason (`allocate_buffer()` and the other users of the arena).

**Known issue: FIFO lets one request take the whole channel.** Requests start in the order they were queued, and `poll()` posts while the channel has room. A request with many triples (a 64 MiB sparse plan) can hold all 16 slots, and a small push queued behind it posts its first write only as slots free. Its latency then depends on the large request's drain time and not on its own size. The same holds for the transmit queue of an `ofi-rma` endpoint. This is accepted in the first version: there is no per-request share of the slots. If the latency of small pushes behind large ones shows up in measurements, `start()` and `poll()` can limit a request to part of the slots (say 8 of 16) while others are queued, at the cost of one field in the request state.

---

### 3.4. Transport Backend Implementations

#### 3.4.1. `CuObjBackend` (`src/rdma/cuobj/rdma_cuobj.h`)

Encapsulates all cuObject (Dynamically Connected Transport) functionality, merging `OSDCuObj` and `RGWCuObjServer`. The two share the per-thread channel (`get_channel_id()`), the arena registration, and the split of a range into operations of at most 1 GiB (`MAX_RDMA_OP_SIZE`), which each class implements today. What the OSD adds (deadlines, timed-out writes) is kept apart in `AbandonedWrites`, and every process now has it, since every transfer has a deadline (3.5). Memory lent to peers is no longer a DC target pool with 16 slots: the backend returns a `RegionProvider` (`DcRegionProvider`) that registers each region on the DC target with remote read and remote write access (3.7.4).

```cpp
namespace ceph::rdma::cuobj {

class CuObjBackend : public RDMABackend {
public:
  CuObjBackend(CephContext* cct,
               const std::string& rdma_ip,
               bool lend_memory,
               int num_dcis,
               Arena* arena);
  ~CuObjBackend() override;

  std::string_view name() const override { return "cuobj"; }
  bool is_available() const override;
  bool handles(const std::string& token) const override;

  /// Whether this thread has a DC channel, taking one (allocateChannelId()) if it has
  /// none and one is free: the library has oob_rdma_max_endpoints of them. A leased
  /// channel is freed (freeChannelId(), after rdma_wait_fd_closing() with its fd, 3.6.3)
  /// when the thread has no request in flight
  /// (RGWCuObjServer::is_available() today, rgw_cuobj.cc:164)
  bool thread_can_transfer() override;

  // Transfers: neither blocks (3.3.1)
  start_result start(rdma_request& r) override;
  void poll(std::vector<rdma_request*>& finished) override;
  wait_advice wait_hint(const wait_limits& limits) override;
  int  wait_fd() override;      // getCompletionFd(tls_channel_id) (3.6.2)

  // Memory for peers: needs_rekey() is false (3.7.4)
  std::shared_ptr<RegionProvider> region_provider() override;

  // Quiesce & Idle (3.5.5)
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
  std::unique_ptr<DcRegionProvider> m_dct; // null unless lend_memory: the DC target region provider (3.7.4, 3.7.6)
  Arena* m_arena;
  struct rdma_buffer* m_arena_handle = nullptr;

  /// Timed-out writes: the held buffers, the delayed releases, and the
  /// retry-until time (3.5.5)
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

**Library version and DCI count.** The design needs `getCompletionFd()` and `processCompletions()` (F3), which `cuobjserver.h` of cuObjServer **2.1** has (`CUOBJ_SERVER_MAJOR_VERSION 2`, `CUOBJ_SERVER_MINOR_VERSION 1`, `cuobjserver.h:30-31`, in the library installed here). **Older libraries are not supported**, so there is no polling-only path for cuObject. The build enforces it, in the `WITH_RADOSGW_CUOBJ` block of the top-level `CMakeLists.txt` (and in `src/rdma/CMakeLists.txt` once the backend is built there, 5):

```cmake
find_path(CUOBJSERVER_INCLUDE_DIR cuobjserver.h REQUIRED)
file(STRINGS ${CUOBJSERVER_INCLUDE_DIR}/cuobjserver.h _cuobj_ver
     REGEX "^#define CUOBJ_SERVER_(MAJOR|MINOR)_VERSION")
string(REGEX REPLACE ".*MAJOR_VERSION ([0-9]+).*" "\\1" _major "${_cuobj_ver}")
string(REGEX REPLACE ".*MINOR_VERSION ([0-9]+).*" "\\1" _minor "${_cuobj_ver}")
if(NOT _cuobj_ver)                                      # no version macros at all: too old
  message(FATAL_ERROR "cuObjServer 2.1 or newer is required (cuobjserver.h has no version)")
elseif("${_major}.${_minor}" VERSION_LESS 2.1)
  message(FATAL_ERROR "cuObjServer 2.1 or newer is required (found ${_major}.${_minor})")
endif()
```

and `rdma_cuobj.h` has `static_assert(CUOBJ_SERVER_VERSION >= 2010)` (`CUOBJ_SERVER_VERSION` is `major * 1000 + minor * 10`, `cuobjserver.h:34-36`), so a build that skips the CMake check still fails. A header without the version macros is taken as too old. A channel for which the library still gives no fd (`getCompletionFd()` returns -1) is not a supported case: `wait_fd()` returns -1 and the thread polls with the `spin` then `sleep` of the table in 3.6.2, which is not tested. `CuObjBackend::init()` calls `cuObjRDMATunable::setNumDcis(oob_rdma_max_endpoints)` (3.2.4) where the prototype passes `num_dcis` (`osd_cuobj.cc:120`), so the library has exactly the channels that the limit allows. The classic OSD and RGW no longer work the number out (`OSD.cc:4348`, `rgw_cuobj.cc`).

The state machine of `run_plan()` (`osd_cuobj.cc:477-800`) moves into `rdma_request::st`, and the loop at `:642-792` becomes `poll()`. What changes:

| Prototype `run_plan()` (one plan, blocking) | `start()` / `poll()` (many requests, one channel) |
|---|---|
| Local variables `next`, `outstanding`, `completed`, `posted`, `err`, `submit_failed`, `reset` | Fields of the request's state |
| `first = m_next_handle.fetch_add(items.size())`: this plan's handles are `first .. first+n-1` | The same. The thread also keeps an ordered map from `first` to the request, so a completion's handle names its request (`upper_bound`). Handles are already unique in the process (`osd_cuobj.cc:67-77`), which is the property this needs |
| `mine(handle)` / `credit_mine()`: is this completion this plan's? Otherwise `credit_abandoned()` | A lookup in the map: a request in flight is credited. A handle that no request in flight owns goes to `credit_abandoned()`, as now |
| `while (completed < items.size())`: post up to `POLL_BATCH`, `poll()`, yield or sleep | One pass: `poll()` once (`n == 0` is not an error: return), post while the channel has room, return |
| The spin and sleep after `n == 0` (`POLL_SPIN`, `POLL_SLEEP`, `:687-694`), and the spin window reset by a completion (`:751`) | Out of the loop and into `wait_hint()` and `wait_fd()` (3.6.2). The backend keeps the time of its last post and last non-empty poll, and answers `spin` for `POLL_SPIN` after it, then `sleep` for `POLL_SLEEP`. `poll()` itself never waits |
| `deadline` checked before each post and after each poll; on timeout, `tls_abandoned.abandon()` and `return -ETIMEDOUT` | The same checks, for each request in flight, in `poll()`. A request that times out is abandoned and finished with `-ETIMEDOUT`. The others on the channel go on |
| `-EIO` from `poll()`: the library reset the QP and flushed everything posted | The flush fails **every** request in flight on the channel with `-EIO`, since none of them can complete |
| Another failure of `poll()` (`n < 0`, not `-EIO`): the plan fails and abandons what is posted | The event array says which handles completed but not which write failed. Fail every request in flight and abandon all that is posted |
| `reap_abandoned()` at the start of a plan, `-EBUSY` while any is held | In `start()`, as now: a request is refused with `-EBUSY` while this thread holds abandoned writes. Requests already in flight are not affected |
| `release_delayed()`, `note_retry_until()`, `quiesce()`, `idle()` | Unchanged. They are already thread-local and need only that the thread keeps polling |

**The retry budget, and what it asks of the cluster's timing.** cuObject cannot cancel a write that it posted. A write that is not acknowledged is sent again, and can go on retrying after the caller stopped waiting. `CUOBJ_RETRY_BUDGET` is how long that can last after the path last acknowledged a packet of the write. Two code constants fix it (`osd_cuobj.cc:30-52`), and `do_init()` sets both on the library through `cuObjRDMATunable` (`setTimeout()`, `setRetryCount()`), in place of the library's defaults of 16 and 7, which allow 8.6 s:

| Constant | Value | Meaning |
|---|---|---|
| `CUOBJ_ACK_TIMEOUT` | 14 | The DC initiator's transport ACK timeout, as the IB exponent: 4.096 us * 2^14, about 67 ms |
| `CUOBJ_RETRY_COUNT` | 7 | How often an unacknowledged write is sent again before its QP fails: the most IB allows |
| `CUOBJ_RETRY_BUDGET` | about 2.15 s (2147 ms) | `4096 ns << CUOBJ_ACK_TIMEOUT`, times 4 (IB lets a NIC run the ACK timeout at up to four times its nominal value), times `CUOBJ_RETRY_COUNT + 1` (the first send and each retry wait out the timeout). Computed at compile time from the two constants above |

The merged backend sets them for **every** process, so RGW's cuObject writes now fail within about 2.15 s of the last acknowledged packet and no longer within 8.6 s. `start()` refuses a request whose budget (`land_by` less now) is not more than `CUOBJ_RETRY_BUDGET`, with `-ETIMEDOUT`, before anything is staged and with `started` false, and counts it in `budget_refused`. `poll()` stops posting at `land_by` less `CUOBJ_RETRY_BUDGET`, so that a write posted last has the retry budget to end before `land_by`.

The budget of a transfer is the cluster's delivery lease plus drain (3.5.4), so **with the cuObject backend the sum of `mon_rdma_delivery_lease` and `mon_rdma_delivery_drain` must exceed `CUOBJ_RETRY_BUDGET`, about 2.15 s, for any RDMA to be attempted**. If it does not, every cuObject transfer is refused at `start()` and its caller goes inline (the OSD) or over HTTP (RGW). Nothing is lost but the acceleration, and `budget_refused` shows it. The defaults (5 s and 3 s, 8 s) pass with room to spare. The remaining headroom is what a request can spend on the queue, the arena and the copy before its first write (`osd_cuobj.cc:556`). libfabric has its own minimum: the cut-off cost that `ofi-rma` measures (100 ms at first, at most 2 s) plus its scheduling slack (`endpoint.c:2538`, 3.4.4.7).

`CUOBJ_ACK_TIMEOUT` and `CUOBJ_RETRY_COUNT` are code constants, and so is the budget derived from them. A **future enhancement** is to make them configuration options, for fabrics where a shorter retry budget allows a shorter lease and drain, or a lossy one needs a longer one. `CUOBJ_RETRY_BUDGET` would then be computed at `init()`. It is not proposed here: a change to the lease and drain re-peers the cluster (`rdma-lease-and-fencing.md` 3.11), and a value of these options that the lease and drain do not cover would silently refuse every transfer.

#### 3.4.2. `OfiBackend` (`src/rdma/ofi/rdma_ofi.h`)

Encapsulates all Libfabric (OFI) transport functionality, supporting both OSDs and clients. The library's synchronous `ofi_rma_write()` and `ofi_rma_read()` block until the writes completed or the budget ran out, so the prototype's backend has no polling loop of its own. A backend that starts a transfer and is polled needs a library that can do the same, so `ofi-rma` gains `ofi_rma_write_start()`, `ofi_rma_write_staged_start()`, `ofi_rma_read_staged_start()`, `ofi_rma_ep_advance()` and `ofi_rma_xfer_result()` (3.4.4), and `OfiBackend` calls them from `start()` and `poll()` (3.4.4.6). The backend passes every transfer's `land_by` to `ofi-rma` as `ofi_rma_bounds`, so the cut-off code is used by every caller, RGW included (3.4.4.7).

Every libfabric provider that offers RMA writes also offers RMA reads, and the reverse, so the backend has no separate pull query: `handles(token)` covers both directions. `init()` opens the endpoint with `config_t::reads` set and then asserts `ofi_rma_ep_reads()` (`ep->reads()`), so a provider that opens write-only stops the daemon at start-up instead of failing a pull later. This is a change from the prototype, where `OSDOfi::pulls()` returned `ep && ep->reads() && handles(token)` and the planner declined pull descriptors when it was false. `ofi-rma` itself keeps its fallback to a write-only endpoint; the backend does not accept it.

**Delivery-complete writes are required.** `init()` also checks `ofi_rma_ep_delivery_complete()` (`ep->delivery_complete()`), whether the provider promises `FI_DELIVERY_COMPLETE`, and fails with `-EOPNOTSUPP` if it does not. `RDMAExecutor::init()` then does not register the backend, as it already does for any backend whose `init()` fails, and logs why; if it was the only backend, `is_available()` is false and callers use their non-RDMA path. This applies to every role. Without the promise a reply can come before its bytes are in the window, so RGW had to wait out the whole fence (`delivery_fence()`, 12 seconds at the largest lease, drain and tolerance) before every response, and `landing_reports` declined passthrough for 600 seconds and then probed again. Neither the wait nor the back-off is worth having: a transport that cannot promise this is not used. This is a change from the prototype, where `OSDOfi::init()` logged a warning (`osd_ofi.cc:230`) and went on.

With the check at start-up, a push that returns `plan_bytes(plan)` has landed, and `RDMABackend` has no `delivery_complete()` query. `CuObjBackend` has always reported true. The prototype's `RDMABackend::delivery_complete()`, `RDMAExecutor::delivery_complete(token)` and `rdma_push_result::delivery_complete` are removed, and the sink sets `LANDED` for every fully placed op (13.2). The lease and fencing design takes the same position as its R12 (`rdma-lease-and-fencing.md`).

```cpp
namespace ceph::rdma::ofi {

class OfiBackend : public RDMABackend {
public:
  OfiBackend(CephContext* cct, rdma_alert_t alert);
  ~OfiBackend() override;

  int init(const std::string& provider,
           const location_t& loc,
           bool lend_memory,
           Arena* arena);

  std::string_view name() const override { return "ofi"; }
  bool is_available() const override;
  bool handles(const std::string& token) const override;

  // Transfers: neither blocks (3.3.1). thread_can_transfer() is the default, true.
  start_result start(rdma_request& r) override;
  void poll(std::vector<rdma_request*>& finished) override;
  wait_advice wait_hint(const wait_limits& limits) override;   // ofi_rma_wait_hint()
  int  wait_fd() override;                                      // ofi_rma_ctx_wait_fd(): the calling thread's initiator
  bool arm_wait() override;                                     // ofi_rma_ctx_arm()

  // Memory for peers: registers each region with IDEMPOTENT_SAFE where the provider
  // needs it, re-keys it when asked, and syncs (3.7.4)
  std::shared_ptr<RegionProvider> region_provider() override;

  void dump_stats(ceph::Formatter* f) const override;
  void get_alerts(std::map<std::string, std::string>& alerts) const override;

private:
  CephContext* cct;
  rdma_alert_t alert;
  Arena* arena = nullptr;
  std::unique_ptr<ceph::ofi::Endpoint> ep;
  std::atomic<bool> stopped{false};
};

} // namespace ceph::rdma::ofi
```

---

#### 3.4.3. Every backend sends from arena buffers

The prototype's `OSDOobExecutor::stages_from_arena()` said whether `execute_plan()` writes data that lies in one shared arena buffer (`Arena::alloc_shared()`, now `alloc_shared_ptr()`) from where it is, with no copy. The PG used it to decide whether to read an op's data straight into such a buffer (`osd_oob_direct_read`). Only `OSDOfi` said yes (`arena && is_available()`); `OSDCuObj` kept the default `false`, so with cuObject the data was read into an ordinary `bufferlist`.

There is no reason for a backend not to support it, so the query is removed from `RDMAExecutor`, `RDMABackend` and both backends, and the callers act as if it returned true: `PrimaryLogPG.cc:9756` and `:9845` and `ECBackend.cc:808` drop the check and keep the others (direct reads allowed, an arena, a token a backend `handles()`). This is a change from the prototype.

What it requires of each backend: `rdma_push_async()` must write data that lies in a shared arena buffer from where it is, with no copy into a staging buffer. The arena is already registered with the transport as a whole (`RDMAExecutor::init()`, 4.1).

- **`OfiBackend`** does this today: it finds the shared buffer with `Arena::hold()` and writes from it (`osd_ofi.cc:351`).
- **`CuObjBackend`** does not today. `OSDCuObj::execute_plan()` takes a staging buffer from the arena (`acquire_buffer()`) and copies the data into it (`osd_cuobj.cc:584-593`), then posts the writes with the handle of the whole arena (`m_arena_handle`). **The copy is not needed.** The cuObject library writes from the middle of the registered arena, given an offset and a length, and every buffer a caller gives the executor comes from the arena, so `CuObjBackend::push()` posts the writes from the shared buffer where it is, with the same arena handle. What changes is ownership. A staging buffer was the backend's own, so a timed-out write kept it (`held_t`, `settle()`, 3.5.5). A shared buffer belongs to the bufferlist that holds it, so the backend takes its own reference with `Arena::hold()` and `AbandonedWrites` keeps it until the transport acknowledges that the RDMA has stopped (3.5.5). The reference holds the **whole** buffer the caller provided, not only the range being written. That is accepted: the buffer stays out of the arena a little longer after a timeout, which is rare.

#### 3.4.4. The `ofi-rma` Changes

This is the largest dependency of the asynchronous executor, and it is outside this repository's design documents. `src/ofi-rma` is a separate library (its own repository, C, MIT) that this tree builds as a submodule, so we can change it: its present API is not a limit. Everything below was read in source, in `src/ofi-rma/src/endpoint.c` and `include/ofi_rma/ofi_rma.h`, and in libfabric's manual pages. None of it was run. **3.4.4.1 to 3.4.4.8 design the asynchronous API over the endpoint. 3.4.4.9 to 3.4.4.12 then make that endpoint one initiator for each thread and add one target. Where they differ, 3.4.4.9 to 3.4.4.12 win: in the API of 3.4.4.2 and the wait advice of 3.4.4.3, "the endpoint" means the calling thread's initiator.**

##### 3.4.4.1. Verdict: it can be made asynchronous

`ofi_rma_write()`, `ofi_rma_write_staged()` and `ofi_rma_read()` are one function, `transfer()` (`endpoint.c:2481-2836`). It validates, finds the peer's address, takes the endpoint lock, takes a staging buffer, gathers the payload, posts the operations and then waits in a loop until they complete, are cut off, or the deadline passes. Nothing in it needs a thread of its own **except the wait**. What it needs between calls is already in a heap object:

- `struct plan` (`:138-171`): the operations (`ops`, allocated up front and never moved, because the provider holds their contexts), `outstanding`, `err`, `deadline`, `budget_end`, the staging buffer (`stage_off`, `stage_len`), the peer, and the cut-off flags.
- `poll_locked()` (`:1105`) completes the operations of **every** plan on the endpoint, through the `op` pointer that each completion carries. It does not care which thread polls (after 3.4.4.9 one thread polls each initiator, so the question does not arise).
- `cut_due_locked()` (`:1652`) already cuts off every plan past its deadline "on its writer's behalf", and a plan whose writer has left is retired by whoever polls next (`abandoned`, `complete_locked()` `:1080`).
- The libfabric calls do not wait: `fi_write()` and `fi_read()` return `-FI_EAGAIN` when the transmit queue is full, `fi_cq_read()` returns at once, and `fi_cancel()` is a request whose completion arrives later.

What blocks today, and what it becomes:

| # | Where | What blocks | In the asynchronous form |
|---|---|---|---|
| 1 | `get_peer()` (`:749-833`, called at `:2555`) | The address insert of a first contact: `peer_cv` until the peer is ready. Milliseconds, and up to a second for the UET reference provider (`ofi_rma.h` says so). On a `FI_THREAD_DOMAIN` domain, at most `insert_wait_ms`, then `-EBUSY` | Split. The lookup, the queued insert and the capacity refusals (`:753-793`) do not wait. The wait (`:794-832`) stays in the synchronous wrapper. A peer that is not ready makes `start` return `-EAGAIN` with **nothing taken**: no plan, no reference, no staging. The insert goes on (the comment at `:798` already says so), so a later `start` finds the peer ready. The library gets no waiting state for this |
| 2 | `lock_for_write()` (`:969-1005`) | The endpoint lock up to the deadline; on a `FI_THREAD_DOMAIN` domain also a 1 ms sleep loop while an insert holds the endpoint quiet | `lock_async()`: try the lock for at most `ASYNC_LOCK_WAIT_NS` (a new constant, 100 us). A quiet endpoint or a lock not got is `-EAGAIN`. The sleep loop stays in the wrapper |
| 3 | Staging: `stage_get_locked()` (`:1040`) and the gather (`:2626-2632`) | Not a wait. `stage_alloc` takes the arena's mutex under the endpoint lock and says `-EBUSY` when no buffer is free. The gather is a `memcpy` of up to `stage_size` (the Arena's `max_alloc()`) outside the lock; a staged write has none | Stays as it is, with nothing taken, but under its own code: `-ENOBUFS` from `start` (3.4.4.2), since `-EBUSY` is now only for the peer limits. The gather runs in `start`. A read has no scatter: `ofi_rma_read_staged_start()` reads into the caller's arena buffer (3.4.4.2), so `:2758-2769` is kept only for the synchronous `ofi_rma_read()`. The gather is CPU time on the polling thread (issue 5, 3.4.4.7) |
| 4 | The post loop (`:2655-2717`) | On `-FI_EAGAIN` it polls, drops the lock, calls `sched_yield()` and retries until the deadline (`:2673-2685`) | The plan keeps a cursor (range and offset) and stops at `-FI_EAGAIN`; a later pass resumes. The plan must now own what the loop reads: a copy of the ranges, the peer's `fi_addr_t`, and the token's `base` and `key` |
| 5 | The wait loop (`:2725-2836`) | Poller election (`d->poller`), `done_cv`, and `wait_cq()` (`:1162`): `ppoll()` on the completion queue's fd, a yield, or a sleep | Gone from the asynchronous path. One pass is `ofi_rma_ep_advance()`. How to wait between passes is advice from `ofi_rma_wait_hint()` (3.4.4.3), carried out by the caller (3.6). The election goes altogether (3.4.4.9) |
| 6 | Cut-off: `cut_off_locked()` (`:1601`), `reset_locked()` (`:1482`) | `fi_cancel()` of the plan's operations, or `fi_close()` and reopen of the endpoint, all under the endpoint lock. Tens to hundreds of milliseconds (`cutoff_cost_ms` starts at 100 and may reach 2000) | Not made asynchronous. Who runs it is a design question (3.4.4.4). After 3.4.4.9 it acts on one initiator only |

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

/* One pass over the calling thread's initiator (3.4.4.9). */
void ofi_rma_ep_advance(struct ofi_rma_ep *);

/* -EINPROGRESS, or what ofi_rma_write() would have returned. A final answer frees the transfer.
 * *posted: as in ofi_rma_write(). */
int ofi_rma_xfer_result(struct ofi_rma_ep *, struct ofi_rma_xfer *, bool *posted);

/* The caller will not ask again (shutdown, thread exit). The transfer goes on to its deadline, is cut off
 * if it needs to be, and is freed when it ends. */
void ofi_rma_xfer_abandon(struct ofi_rma_ep *, struct ofi_rma_xfer *);

/* How to wait between passes (3.4.4.3), and the calling thread's wait fd and arming (3.4.4.9). The wait
 * itself is the caller's, on its epoll set (3.6.3). */
void ofi_rma_wait_hint(struct ofi_rma_ep *, int64_t until_ns, struct ofi_rma_wait *out);
int  ofi_rma_ctx_wait_fd(struct ofi_rma_ep *);   /* -1: none */
bool ofi_rma_ctx_arm(struct ofi_rma_ep *);       /* false: events are pending, poll again now */
```

**`*_start()`** returns 0 and a transfer, or a negative errno **with nothing taken**. It makes every check of `transfer()` that needs no lock: `-EOPNOTSUPP`, `-EPROTONOSUPPORT`, `-EINVAL`, `-ERANGE`, `-E2BIG`, and `-ETIMEDOUT` when `land_by` leaves no more than the cut-off margin (`:2534-2550`). Three answers are about capacity. Only the last says "try again":

- **`-ENOBUFS` (new): the arena has no staging buffer.** `stage_alloc` said no (`stage_get_locked()`, `:1040-1061`, which passes its `-EBUSY` through). `OfiBackend` turns it into `-ENOMEM` at once, so the backend must be able to tell it from the peer limits. The request fails; the caller's fallback is inline.
- **`-EBUSY`: refused for a peer limit**, as today: `max_pending_inserts` or `max_peers` is reached (`:765`, `:783`). It is final for this request: `OfiBackend` fails it with `-EBUSY` and `started = false` (decided: not `FULL`). A later request to the same peer usually finds it inserted. The synchronous calls keep returning `-EBUSY` for the missing staging buffer too, as before: their wrappers map `-ENOBUFS` back.
- **`-EAGAIN` (new): momentary**, try at the next pass: the peer's insert is not done, the endpoint lock was not got, (an insert that kept a `FI_THREAD_DOMAIN` domain quiet is gone with that mode, 3.4.4.9).

Once a transfer exists, every outcome comes through `ofi_rma_xfer_result()`, including a failed first post.

**Buffer ownership of the staged form.** `ofi_rma_write_staged()` takes the arena buffer on every return except `-EOPNOTSUPP` and `-EFAULT`, including errors, and `stage_free`s it itself. A start that may be repeated cannot do that. `ofi_rma_write_staged_start()` takes the buffer **only when it returns 0**; for any negative return it stays with the caller. The synchronous `ofi_rma_write_staged()` keeps its contract by freeing the buffer when its start fails, as it does at `:2863-2870`.

**Buffer ownership of the staged read.** `ofi_rma_read_staged_start()` follows the rule of the staged write: it takes the buffer **only when it returns 0**, and for any negative return the buffer stays with the caller. The difference is who frees it. A staged write's buffer is the library's after `start` and it `stage_free`s it. A read's buffer is the **caller's**, since the data in it is the result, so the caller keeps its own reference as well. As for a staged write, the caller takes one more reference for the library (`Arena::hold()`, `arena_slices()`), and the library gives it back with `stage_free` when the plan retires. The buffer therefore cannot return to the arena under a posted read, however the transfer ends: an abandoned or cut-off read keeps it until the plan retires, whatever the caller does with its own reference. The library does not zero it, so an unwritten range of a failed read holds whatever was there; this is why the caller discards the buffer (below).

**What the caller keeps valid.** A push's `iov`, until the first post: `OfiBackend` keeps the request's `data` for its whole life anyway. A pull has no `iov`: the buffer it reads into is the arena buffer, held until the result. The ranges and the token are copied.

**`ofi_rma_ep_advance()`** is one pass and waits for nothing but the initiator's lock (`ASYNC_LOCK_WAIT_NS`). Under the lock it calls `poll_locked()`, timed as `:2822-2828` does (which keeps `poll_floor` and the spin window of 3.4.4.3), resumes each plan stopped at `-FI_EAGAIN`, and calls `cut_due_locked()`. A pass completes and posts only the transfers of its own thread (3.4.4.9), so the **results** are read, and their callbacks run, by the thread that did the work.

**`ofi_rma_xfer_result()`** is a cheap atomic read while the transfer is in flight. When it is done, the plan is retired (a staged read has no scatter to do). A transfer that was cut off goes as `:2734-2754`: poll once, and if cancellations are still outstanding mark the plan abandoned, so that whoever polls next retires it.

**`ofi_rma_xfer_abandon()`** needs a flag that does not exist. `abandoned` means "cut off, and its writer has left", and `cut_due_locked()` skips such plans (`:1662`). A plan whose caller leaves **before** its deadline must still be cut off at its deadline, so it gets a second flag, `orphaned`: `cut_due_locked()` still cuts it, and `complete_locked()` retires it as it does an abandoned one.

**The synchronous calls stay**, with their signatures, errors and tests (the gtests in `test_ofi_rma.cc`, and `test_c_api.c`). Each becomes a wrapper: wait for the peer as `get_peer()` does, call the same `start`, then loop on advance, result and the wait of 3.4.4.3. The version moves to 0.5, `ofi_rma.hpp` gains the matching calls, and `src/CMakeLists.txt` raises its minimum from 0.4 to 0.5 when `OfiBackend` starts to use them.


##### 3.4.4.3. Wait advice from `ofi-rma`

`transfer()` decides how to wait in `wait_cq()` and the election around it. That logic is the library's own and is what 3.6 asks of a backend, so the advice is exposed in one call, `ofi_rma_wait_hint()`, and the wait itself is the caller's, on the thread's epoll set (3.6.3), so that the caller can wait without knowing the policy:

```c
enum ofi_rma_wait_kind {
	OFI_RMA_WAIT_SPIN,    /* poll again at once, after a yield */
	OFI_RMA_WAIT_SLEEP,   /* sleep max_ns, then poll */
	OFI_RMA_WAIT_BLOCK,   /* sleep on ofi_rma_ctx_wait_fd(), at most max_ns, then poll (3.6.3) */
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

`spin_until` and `poll_floor` become fields of the initiator, set by `start` and `advance` on its owning thread, so `ofi_rma_wait_hint()` reads them without a lock. In `transfer()` they are locals of the thread that is the poller.

**There is no election and no `seq`.** An earlier version of this design kept `transfer()`'s election in a public `ofi_rma_ep_wait(ep, seq, max_ns)`: several threads shared one completion queue and one fd, and a thread whose completion another thread's pass had read would have slept until its 1 ms ran out, so one waiting write was the poller, the others slept on `done_cv` and took over after `POLLER_STALE_NS` (5 ms). With an initiator for each thread (3.4.4.9) every thread blocks on **its own** CQ's fd (3.6.3), and no other thread reads that CQ, so `ofi_rma_ep_wait()`, `seq`, `done_cv`, the election and `POLLER_STALE_NS` are not needed. The fd is now given to the executor, which owns the epoll set, so it is no longer hidden in the library. A cut-off can replace it (3.4.4.9); the executor asks again before every sleep (3.6.3). `fi_trywait()`, which libfabric requires to return `FI_SUCCESS` before a native wait on the fd, is in `ofi_rma_ctx_arm()`; `-FI_EAGAIN` means events are queued, and the caller polls again at once (`:1172-1181`).


##### 3.4.4.4. Cut-offs with nobody waiting

`land_by` is a fencing bound. A write still in flight at the deadline must be **cut off**, by cancelling it or closing the endpoint, so that it cannot land in the peer's window after the caller has given up. Today the cut-off is made by a waiting writer, or, when the scheduler left that writer idle, by **any other waiting writer or the progress thread, "on its behalf"**: `cut_due_locked()` is called from the wait loop (`:2818`, `:2830`) and from `progress_loop()` (`:1825`), and a waiting writer wakes at its own deadline (`:2813`).

With the asynchronous API **no thread waits inside the library**: the cut-off is made by the thread that owns the initiator, on its next `ofi_rma_ep_advance()` or its own deadline wake-up. No other thread cuts off an initiator's plans (3.4.4.9), so the sharing "on its writer's behalf" that exists today goes. A reactor that runs a long task, or a worker busy in a callback, polls late, and the cut-off starts late with it.

**Decided: each thread cuts off its own work, and nothing watches it.** No watchdog is added, not on the target poller and not elsewhere. **The requirement on every caller is that `rdma_poll()` is called often enough that `osd_oob_cutoff_late_tolerance` is not exceeded**: a callback, a long task on a reactor, or a worker's pass must be short against that tolerance. A cut-off that starts late is handled by what the library already does:

- The library measures how late a cut-off ends against the budget it protects, and how long after the writes' deadline it started (`notice_delay`), and notes in its message when nothing polled the endpoint for that time (`endpoint.c:1362-1389`). A late start and a slow close are not told apart in the result: both are "late".
- `osd_oob_cutoff_late_tolerance` (`config_t::late_tolerance`) bounds it. A cut-off that ends within the tolerance is `LATE`, counted and reported. One that ends beyond it is `PAST_TOLERANCE` and raises `OOB_CUTOFF_PAST_TOLERANCE` with delivery going on, which is what the default policy `warn` does; with `disable` it is `UNSAFE` and stops the libfabric executor, and with `abort` the OSD exits (`late_fail_closed = policy != "warn"`, `osd_ofi.cc:115-116,258-260`). A cut-off whose close or cancel itself exceeds the tolerance is `UNSAFE` under every policy. `check_unsafe()` and the cluster log already report it. **That tolerance now also covers the time before the cut-off starts**, as the library already counts it; the option's description should say so.
- A poll that is later than the tolerance is therefore a violation of the tolerance, dealt with by the existing policy, and not a new failure mode. The callers have to keep their callbacks short, but this is not enforced. The count of `LATE` and `PAST_TOLERANCE` cut-offs is the signal that a thread polled too late (3.7.6, item 8).

The wait advice of 3.4.4.3 helps: `ofi_rma_wait_hint()` never advises a wait that ends after the earliest plan deadline less the cut-off cost, so an idle thread wakes in time. The `progress_thread` of today is now the target poller (3.4.4.10; `cfg.progress_thread`, set for the gather windows, `osd_ofi.cc:106`). It has no initiator, so it no longer cuts off on behalf of late callers, as it does today.


##### 3.4.4.5. What changes, by function

| In `endpoint.c` | Change |
|---|---|
| `struct plan` (`:138`) | Add `state` (`POSTING`, `WAITING`, `DONE`), the post cursor, a copy of the ranges, `addr`, remote `base` and `key`, `post_by`, `orphaned`, and a pointer to the transfer's result record. A plan for `n` ranges costs `24 * n` bytes more |
| `transfer()` (`:2481`) | Split into `plan_prepare()` (the checks and the margin, `:2489-2550`, unchanged), `plan_begin()` (peer, lock, `stage_get_locked()`, plan, gather), `post_more_locked()` (the post loop without its `-FI_EAGAIN` spin), and `plan_settle_locked()` (the exits at `:2734-2836`: statistics and `plan_rate`). The synchronous calls use all four and keep the wait loop |
| `get_peer()` (`:749`) | Separate the lookup, queued insert and reference from the wait, as row 1 says |
| `lock_for_write()` (`:969`) | Add `lock_async()` beside it |
| `complete_locked()`, `retire_locked()` (`:1080`, `:1072`) | **A write's plan is retired when its last operation completes**, as an abandoned one is today (`:1096`). The transfer keeps only a small result record (`err`, a `done` flag, a `posted` flag). This frees the arena buffer at the completion, not whenever the owner next polls, and keeps a finished write from holding up a `FI_THREAD_DOMAIN` insert, which waits while `d->plans` is not empty (`insert_busy_locked()`, `:863`; moot once 3.4.4.9 drops `FI_THREAD_DOMAIN`). A read's plan stays until its scatter |
| `cut_due_locked()` (`:1652`) | Honour `orphaned`; keep the earliest deadline in an atomic that `ofi_rma_wait_hint()` reads |
| `reset_locked()` (`:1482`) | On one initiator (3.4.4.9). Nothing for plans with no operation outstanding: a reset leaves them alone and they go on in the reopened endpoint (`:1501-1525`), which a plan stopped at `-FI_EAGAIN` needs. But a provider with `FI_MR_ENDPOINT` registers the staging memory again (`:1534-1570`), so `stage_mr.desc` changes: the post step reads it under the lock at each post, and the plan does not keep it |
| `wait_cq()` (`:1162`), `call_wait_hook()` (`:2460`) | The decisions move into `ofi_rma_wait_hint()`, `ofi_rma_ctx_wait_fd()` and `ofi_rma_ctx_arm()`. The test hook `hooks.wait` stays in the synchronous loop |
| `progress_loop()` (`:1819`) | Becomes the target poller (3.4.4.10); it does not call `ofi_rma_ep_advance()` |
| `ofi_rma.h`, `ofi_rma.hpp` | The types and calls of 3.4.4.2, 3.4.4.3 and 3.4.4.9 to 3.4.4.12. Version 0.5 |

The size is a guess: most of `transfer()` (about 350 lines) moves into the helpers, and the new code is the plan states, the entry points and the wait advice.


##### 3.4.4.6. `OfiBackend`

`OSDOfi::execute_plan()` and `execute_pull()` (`osd_ofi.cc:405-562`) become `start()` and `poll()`. The shape of a request follows what they do now:

- **A push** is one or more *legs*. Data that lies in shared buffers of the arena is written from where it is: one `ofi_rma_write_staged_start()` per buffer (`arena_slices()`, `:434-462`). Anything else is one `ofi_rma_write_start()` that copies. `start()` offers the legs in order and keeps what is accepted. A leg that gets `-EAGAIN` stays offered, and `poll()` offers it again at the next pass, so a request that waits for a peer's first contact is `STARTED` and does not hold up the requests behind it. A leg that gets `-EBUSY` fails like any other error. All the legs of a request go to one peer, so a peer limit is met by the first leg and nothing of the request is accepted.
- **A pull** is one `ofi_rma_read_staged_start()` into the arena buffer that `start()` took for it (`allocate_buffer()`, `plan_bytes(plan)` bytes, shared, `remote_rdma` false). It replaces the page-aligned destination of `osd_ofi.cc:536-539`, and so the library's own staging slot and the copy between them. The result is the same buffer, handed to the caller in `out` as cuObject does (3.4.1). **If the pull fails, the buffer is discarded:** `out` is left empty and the buffer goes back to the arena with the request. The partly written bytes are never read, so the prototype's rule that a failed pull leaves its destination untouched (`osd_ofi.cc:534`) is dropped. The buffer is held from `start()` until the write request that asked for the pull is finished, not only until the pull completes (3.4.4.7, issue 5).
- **`start()` returns `FULL` only when the endpoint is at its parallel limit of legs (3.3.1).** The limit is checked first, before any arena buffer is taken. `-ENOBUFS` is `FAILED` with `-ENOMEM`, `started = false`, and nothing taken. `-EBUSY` (a first contact refused for `max_pending_inserts` or `max_peers`) is `FAILED` with `-EBUSY`, `started = false`, and nothing taken: the push is delivered inline, or the client resends the pull inline, as today, and it does not hold up the requests behind it. Anything else that is negative and not `-EAGAIN` is `FAILED` with `started = false`.
- **`poll()`** calls `ofi_rma_ep_advance()` **once** per pass, whatever the number of requests, offers legs that are waiting, and calls `ofi_rma_xfer_result()` for each leg in flight. A request **finishes when every leg it started has ended**, each of which ends by `land_by` at the latest. The first failure is its result; legs not yet started are dropped and their arena buffers freed by the backend, which still owns them. `started` is true if any leg reports `posted`. On success `r` is `plan_bytes(plan)`.
- **`wait_hint()`** is `ofi_rma_wait_hint(ep, limits.until)`, **`wait_fd()`** is `ofi_rma_ctx_wait_fd(ep)` and **`arm_wait()`** is `ofi_rma_ctx_arm(ep)`. The backend keeps no `seq`.
- **Thread exit and `shutdown()`:** `ofi_rma_xfer_abandon()` for each leg in flight.

Compared with `CuObjBackend`:

- A push's data is copied before its first post, so a leg in copy mode need not keep `data` once posted; a staged leg is owned by the library after `start`. cuObject needs both until the write completes.
- A pull's destination is written by `ofi_rma_xfer_result()` on the polling thread, never by the provider. A pull that timed out can drop its destination at once; with cuObject the library reads into it, so an abandoned read pins it (3.4.1). The staging buffer of an abandoned libfabric transfer is held by the library and freed with the plan (`stage_free`).
- There is no `AbandonedWrites` for libfabric and no `-EBUSY` for "this thread holds abandoned writes".
- A cut-off that resets an initiator fails every plan of **that initiator** with an operation outstanding with `-ECANCELED` (`reset_locked()`, `:1512-1525`), or `-ETIMEDOUT` for the one it is for; other threads' plans are not touched (3.4.4.9). That is the same rule as for a cuObject channel (3.4.1): every request in flight fails.

`thread_can_transfer()` is true for a dedicated thread, which took its initiator at `attach_thread()`, and for a thread that can lease one of the `oob_rdma_max_endpoints` initiators (3.4.4.9). It is false for a thread that finds none free, and that thread serves its request without RDMA. A thread is never made to wait for an initiator. A provider that refuses an endpoint before the limit (it has fewer than the option allows, `ep_cnt`) is the same: the open fails, the thread goes without RDMA, `endpoint_refusals` counts it and one log line gives the provider's error. `init()` also opens the dedicated threads' initiators, so a provider limit that is below `dedicated_threads` stops the process there, as the option's own limit does (4.1).


##### 3.4.4.7. Issues found

None stops the change. Each needs a decision or a test.

| # | Issue | Effect | Handling |
|---|---|---|---|
| 1 | Nobody waits to cut a plan off (3.4.4.4) | A cut-off starts when the owner next polls, so `land_by` is weaker than in the synchronous call | **Accepted.** The polling thread is relied on; a late start is counted against `osd_oob_cutoff_late_tolerance`, and the existing policy handles a violation |
| 2 | A cut-off holds the initiator's lock for the whole `fi_cancel()`, or the `fi_close()` and reopen. Without a provider that says cancel discards (`OPT_CANCEL_DISCARDS`, `:1283`) **every** cut-off is an initiator reset that fails every plan of that initiator | The owner's reactor is held for tens to hundreds of ms; **no other thread waits**, since no other thread takes the initiator's lock (3.4.4.9) | `lock_async()` is kept for the window lock (`win_mtx`). Every plan of the initiator fails (3.4.1), and each gets `-ECANCELED` |
| 3 | One endpoint, one lock: every thread's pass, start and result took `mtx`, and `stage_alloc` takes the arena's mutex under it | Contention grew with the number of reactors and workers | **Resolved by 3.4.4.9:** one initiator and one lock for each thread. The locks that remain are the provider's (a domain lock for registration, an AV lock for an insert, and in the `util` providers an endpoint lock), `win_mtx` (taken only to look up a window) and `stage_alloc`'s arena mutex. They are shared by all threads and are accepted: the design does not try to remove them |
| 4 | One completion queue and fd for all threads | A thread blocked on the fd could miss a completion that another thread read, and every finished plan woke every waiter | **Resolved by 3.4.4.9:** one CQ and fd for each thread (3.6.3). No election, no `seq`. On `tcp` a shared domain still wakes every CQ fd (2.5.2) |
| 5 | **A pull holds one arena buffer, for the whole write request.** A copy-mode push holds an arena buffer from `start` to its last completion. A pull reads straight into one arena buffer (3.4.4.6), which goes to the caller as the payload and is held until the write that carries it has finished (`OpRequest::oob_pulled` and the ops' `indata` keep it, and the client message throttle is charged for it until then, `oob_pull.cc:482`, `OpRequest.h:55`). Pulled data is therefore held for far longer than the transfer, by as long as the OSD takes to log, replicate and commit the write | The arena also serves `allocate_buffer()`, the gathers and the pushes. The bytes held by pulls are bounded by the client message throttle, not by the backend's parallel limit | **The arena must be large enough** for the pulled payloads of every write request in flight, as well as for the buffers of the transfers in flight (3.3.1). The pulled bytes are bounded by the client message throttle (the same limit as for inline payloads) plus the bytes of reads and gathers held at once. `oob_memory` (default 2 GiB, a startup option) must be set with that in mind, and its description should say so (not yet changed). A pull that finds the arena full fails with `-ENOMEM` and `started = false`, so the client sends the payload inline. The `memcpy` and the second buffer are gone |
| 6 | A finished plan that the owner has not collected holds its arena buffer (and, before 3.4.4.9, blocked `FI_THREAD_DOMAIN` inserts: `insert_busy_locked()`) | A busy worker holds a staging buffer longer, and before 3.4.4.9 starved a first contact | A write's plan is retired at completion (3.4.4.5). A read waits for its scatter, within the owner's next pass |
| 7 | `ofi_rma_ep_last_error()` is one string per endpoint | With several transfers in flight the text may belong to another | A copy in the transfer's result record at the point of failure |
| 8 | `-EBUSY` for a refused first contact is a prompt refusal today. As `FULL` it would hold up every request behind it on the thread, including those for known peers, and `max_peers` clears only when a peer goes away | None: the prompt refusal is kept | **Decided:** `FAILED` with `-EBUSY`, not `FULL` (3.3.1). Only the parallel limit is `FULL` |
| 9 | `post_by` is a fencing bound, and `start()` may be repeated many times before the first post | The check in `OfiBackend::start()` is not enough | `ofi_rma_bounds.post_by_ns` is checked by the library at each `start` and at the first post: `-ETIMEDOUT`, nothing sent |
| 10 | `NO_BUDGET` was a very long budget in the prototype: the margin is taken off `INT64_MAX`, so no unbounded wait is seen | A deadline 292 years away and a timed lock | **Gone.** Every transfer has a finite budget (3.5.4), so `land_by_ns` is always set and the unbounded path is not used. `ofi-rma` still accepts `land_by_ns = 0` for its other users |
| 11 | The test hooks (`hooks.wait`, `hooks.pre_post`, `hooks.cancel`) assume a waiting writer | The tests for cut-off on a writer's behalf need an equivalent | Keep the hooks in the synchronous loop. New tests use a caller that polls late |


##### 3.4.4.8. Order of work in `ofi-rma`, and tests

1. **Factor, no behaviour change.** Split `transfer()` and `get_peer()` as in 3.4.4.5. The existing tests pass unchanged.
2. **Add** the plan states, `lock_async()`, the three `*_start()` calls, `ofi_rma_ep_advance()`, `ofi_rma_xfer_result()`, `ofi_rma_xfer_abandon()` and the earliest-deadline atomic. They use the helpers of step 1, so the cut-off logic is one body of code.
3. **Make the synchronous calls wrappers** over them.
4. **Add** `ofi_rma_wait_hint()`, `ofi_rma_ctx_wait_fd()` and `ofi_rma_ctx_arm()` (3.4.4.9), and make the synchronous loop call them in place of `wait_cq()`'s own decisions. Initiators come first (3.4.4.12): without them there is no per-thread fd, and `ofi_rma_ep_wait()` is not made.
5. **Tests** (`test_ofi_rma.cc` already runs `tcp` and `shm`): several transfers in flight from one thread, with results in a different order; `-ENOBUFS` with the arena exhausted, `-EBUSY` with `max_pending_inserts` first contacts under way and with `max_peers` all in use, and `-EAGAIN` with the peer not ready, each with nothing taken, and a staged buffer still the caller's; and, in the `OfiBackend` test, a request refused for a peer limit that is `FAILED` with `-EBUSY` and does not delay a request for a known peer queued behind it; a transfer past its deadline whose owner polls late, cut off by the first pass and counted as late (within the tolerance: `LATE`; beyond it: `PAST_TOLERANCE` under `warn`, `UNSAFE` under `disable` and `abort`); `ofi_rma_xfer_abandon()` of one in flight; a transfer waiting for a slow peer insert (`hooks.insert` sleeps) that reaches `post_by` and sends nothing; a read whose `iov` is untouched on failure; two threads, each with its own initiator, with a completion on one waking only that thread (the herd test of 3.4.4.12); `ofi_rma_wait_hint()` never advising a wait that ends after `until_ns`; a pass that cannot get the lock returning at once while a cut-off holds it.

##### 3.4.4.9. Initiators and one target

The background and the decisions are in 2.5. The shape:

```mermaid
flowchart LR
    subgraph threads["initiator threads"]
        I1["initiator 1: CQ + EP"]
        I2["initiator 2"]
    end
    T["target: CQ + EP, never posts"]
    P["target poller (3.4.4.10)"] --> T
    I1 -. "fi_write / fi_read" .-> peers((peers))
    I2 -.-> peers
    peers -. "inbound writes and reads of our windows" .-> T
```

Today one `struct ofi_rma_ep` holds the fabric, the domain, the address vector, **one** CQ and **one** endpoint, and one lock, `mtx`, covers all its state (`endpoint.c:178-330`). It splits in three:

| Shared, one per `ofi_rma_ep` | Per thread, an **initiator** (`ofi_rma_ctx`, new) | The **target** (`ofi_rma_target`, new), one |
|---|---|---|
| `fid_fabric`, `fid_domain`, `fid_av` (one AV, bound to every endpoint, so a `fi_addr_t` from an insert is valid on all of them), `info` | `fid_cq` (opened by `fi_cq_open()` with `FI_WAIT_FD`) and its fd | `fid_cq` (`FI_WAIT_FD` if the provider has it) and its fd |
| The peer table and its insert and remove threads (`peer_mtx`, unchanged) | `fid_ep` (`fi_endpoint()`, bound to the shared AV and to its own CQ, then `fi_enable()`). Its name is never given out | `fid_ep`. Its name is in every token. No cut-off touches it. It never posts |
| Windows, retired keys and the staging registration, under a lock of their own (`win_mtx`, new). Lock order: `ctx->mtx`, then `win_mtx`, then `peer_mtx` | `mtx`, the plans in flight, `poll_floor`, `ep_enabled`, the cut-off and reset state | Used by the target poller alone; it needs no lock of its own beyond the provider's (F2) |
| Counters (atomic already), `err_mtx` | Nothing is shared with another thread, so `mtx` is uncontended | The live-token count (3.4.4.10) |

`open_ep()` (`endpoint.c:1216`) becomes `ctx_open()` (a CQ and an endpoint on the shared domain), and the **hint is `FI_THREAD_SAFE` only**: the fallback to `FI_THREAD_DOMAIN` at `endpoint.c:1971` goes, since one domain is now used from many threads at once. Every provider supports `FI_THREAD_SAFE` (F2). That also removes the quiesce machinery that an address insert on a `FI_THREAD_DOMAIN` domain needed (`quiesce`, `inserting`, `insert_busy_locked()`, the 1 ms loops, `-EAGAIN` for a quiet endpoint and `insert_wait_ms`: rows 1 and 2 of 3.4.4.1, the `-EAGAIN` of 3.4.4.2, and the `-EINPROGRESS` rekey outcome of 3.7.4).

A **dedicated** thread (a `Transfers` worker, a Crimson reactor) gets its initiator in `attach_thread()` and keeps it until `drain_thread()`. Any other thread gets one on its first `ofi_rma_*_start()` or synchronous call, **if fewer than `oob_rdma_max_endpoints` are open**, and otherwise the call returns `-EBUSY` and nothing is taken (the executor has asked `thread_can_transfer()` before this, so it is a race that loses). Such a lease is kept thread-local, keyed by the endpoint, until the thread has no plan on it, and then `ofi_rma_ctx_release()` closes it (`drain_thread()` does too). The limit is a counter in the shared part of `ofi_rma_ep`, `cfg.max_initiators`, and a closed initiator returns its place at once. **The signatures of 3.4.4.2 do not change:** every function that takes `ofi_rma_ep*` and touches the CQ or the endpoint uses the calling thread's initiator. The synchronous `ofi_rma_write()` and `ofi_rma_read()` use the same initiator, so they too need no election: **an initiator has one thread, which polls it, so there is nothing to elect.**

**The initiator's wait fd, arming and reset:**

1. `int ofi_rma_ctx_wait_fd(ep)`: the CQ fd of the calling thread's initiator (`-1` if the provider has none). `bool ofi_rma_ctx_arm(ep)`: `fi_trywait()` on that CQ, as `wait_cq()` does now (`:1172`); false if it returned `-FI_EAGAIN`.
2. **A reset is the thread's own and costs only its own writes.** `reset_locked()` (`:1482`) closes and reopens one initiator. It now cancels only that thread's plans, not every plan in the process as today (`:1501-1525`), so a cut-off on one thread no longer fails writes of the others. It is called from the thread's own pass or the thread's own deadline wake-up, so the fd of 3.6.3 is replaced by its owner, between two waits. It calls `rdma_wait_fd_closing()` with the old CQ's fd before it closes the CQ (3.6.3). It closes the initiator's local registration before its endpoint (F11), opens the endpoint and registers again (3.7.4, "Registrations by endpoint"). The target, the regions and the tokens do not change.
3. `OfiBackend::wait_fd()` returns the initiator's CQ fd; `arm_wait()` calls step 1's arm. `ofi_rma_ep_wait()`, `seq`, `done_cv` and `POLLER_STALE_NS` are dropped.

**Ordering and capacity.** Writes of one initiator are as ordered as the provider makes them (`FI_ORDER_*`); writes of two initiators to one peer have no order, which is the contract of 3.2.1 (requests are not ordered between threads). Every initiator is a provider endpoint, so the number of threads that transfer is bounded by `oob_rdma_max_endpoints`: the dedicated threads hold theirs, and synchronous callers share the rest (2.5.1). The target poller has no initiator and cuts nothing off.

##### 3.4.4.10. The target, and when it needs polling

**When the target needs polling at all.** The target poller is made only if `data_progress` or `control_progress` is `FI_PROGRESS_MANUAL` (F9). If both are `AUTO`, `ofi_rma_target_wait_fd()` returns -1, `ofi_rma_target_mode()` returns `NONE`, and no poller does any work. Use case 3 makes the poller object always, and it stays asleep in this mode. With manual progress the target needs a poller although nothing completes on it (F7, F10).

**Live tokens.** Timed polling costs CPU, so it runs only while a peer can write. The library counts **live tokens**: `ofi_rma_target_live_add(+1)` when a token for a buffer is issued, `(-1)` when that buffer is freed or its region rekeyed. The Arena makes both calls, since it knows allocate and free (3.7.4; `memory-pool.md` 7.6).

- The counter is atomic; the calls may come from any thread.
- A hook, `set_live_hook(fn(bool live))`, is called on each 0 to 1 and 1 to 0 edge. Crimson's hook is `smp::submit_to(target_shard, ...)`. A thread's hook may set a flag and signal an `eventfd` instead.
- The hook may run late by a cross-shard hop. A peer cannot write before it has the token, which the caller sends after `live_add()` returns, so the cost is a few microseconds of latency on the first write, not a lost write.
- In **FD mode** nothing is switched. A silent fd costs nothing, so the count does not matter.

**How the poller chooses epoll or a timer.** `ofi_rma_target_mode(t)` is computed once at open. It answers `NONE`, `FD` or `TIMED`:

```
if data_progress == AUTO and control_progress == AUTO         -> NONE
else if fi_cq_open(FI_WAIT_FD) and fi_control(FI_GETWAIT) work
         and ofi_rma_ep_provider() is in cfg.target_fd_providers -> FD
else                                                           -> TIMED
```

The answer has two parts, and the second is not a query:

- **Is there a wait fd?** Yes, by the call above (F1). This is the existing probe in `open_ep()` (`:1226-1236`).
- **Does the fd cover everything the target is owed?** The man pages say `fi_trywait()` returning `FI_SUCCESS` makes blocking safe, and by that contract a provider with an fd should signal for work that needs progress. The sources do not all agree: `shm` does not (F8). Nothing in `fi_info` tells which providers keep the promise, and because a target gets no completions (F10), a fd that stays silent when it should not cannot be noticed at run time, so there is no self-check that could demote `FD` to `TIMED`. So `FD` is used only for providers that the operator's list names.

**The list of safe providers: `oob_target_fd_providers`.** A new Ceph option (3.2.4) holds the libfabric providers whose wait fd is trusted for the target. `OfiBackend::init()` reads it once (`startup`), parses it with `parse_transport_list()` (so the spelling `verbs_ofi_rxm` of a configuration file, and `verbs` for `verbs;ofi_rxm`, work as in `oob_client_transports`) and gives it to `ofi-rma` as `cfg.target_fd_providers`. The match is **exact**: the whole string that `ofi_rma_ep_provider()` returns (`fabric_attr->prov_name`, `:2031`) must equal an entry. `tcp` does not match `tcp;ofi_rxm`, and the other way round. A provider that is not named is `TIMED`, which is always correct and costs a 50 us wake-up while tokens are live. An empty option makes every target `TIMED`. `cfg.target_wait = auto | fd | timed` (an `InitOptions` field, not a Ceph option) overrides the list, for tests only.

The default is the providers of the table below that can be made safe: `tcp, verbs_ofi_rxm, tcp_ofi_rxm, cxi, efa`. A provider on the list is still `TIMED` if it has no wait fd at run time, which is how `efa` with its default settings ends up (see its row).

| Provider (libfabric name) | In the default list | Wait fd, `FI_GETWAIT` and `fi_trywait()` on the data path | Conditions and caveats (these go in the user documentation) |
|---|---|---|---|
| `tcp` | Yes | Yes. `util_cq` with `util_wait_fd`: an epoll fd over the provider's sockets, and `ofi_trywait()` | A test provider, not for production (2.5.2). The fd is the domain's epoll fd, so it is readable for any socket activity in the domain (F8): extra wake-ups, which cost CPU and are harmless |
| `verbs;ofi_rxm` (written `verbs` or `verbs_ofi_rxm`) | Yes | Yes, over an FD-capable MSG provider. `rxm` sets `trywait = ofi_trywait` and uses `util_wait_fd`; its fd covers the MSG CQ and, with manual progress, the MSG EQ (F8) | Native `verbs` by itself has a wait fd only on `FI_EP_MSG` endpoints (`ibv_comp_channel`, `vrb_trywait`); its `FI_EP_DGRAM` and `FI_EP_RDM` have none. `ofi-rma` asks for `FI_EP_RDM`, so it always runs `verbs` under `ofi_rxm`, and `verbs` in the option means `verbs;ofi_rxm` (`libfabric_name()`) |
| `tcp;ofi_rxm` | Yes | Yes, as above, since the MSG provider under `rxm` supplies the fds | As `tcp`: a test provider, with the same extra wake-ups |
| `cxi` | Yes | Yes. `FI_WAIT_FD` and `FI_WAIT_POLLFD`; `FI_WAIT_UNSPEC` defaults to `FI_WAIT_FD` | Slingshot NICs only. `ofi-rma` asks for `FI_WAIT_FD` |
| `efa` | Yes, and effective only if SHM transfers are off | Conditional. `FI_EP_DGRAM`: no wait objects. `FI_EP_RDM` (`efa`, `efa-direct`): only with `FI_EFA_ENABLE_SHM_TRANSFER=0`. With intra-node SHM transfers on, which is the default, `FI_WAIT_FD` is unsupported | `ofi-rma` uses `FI_EP_RDM`. With the default environment the fd probe fails and the target is `TIMED`, so listing `efa` does not make it unsafe. To get `FD` the operator sets `FI_EFA_ENABLE_SHM_TRANSFER=0` in the daemon's environment. The executor does not set it itself, since it changes how transfers between processes on the same host are carried |
| `shm`, `sm2` | **No, never** | No. Shared-memory ring polling with `FI_PROGRESS_MANUAL`; no kernel or device fd on the data path. In v2.3.1, `smr_ep_trywait()` progresses the endpoint and returns `FI_SUCCESS` without looking at the ring, and nothing ties the ring to the fd (F8) | Always `TIMED`. A write could sit unprocessed in the ring until some other event woke the poller |
| `opx` | **No, never** | No. It polls the memory-mapped `/dev/hfi1` receive header queues from user space, with no kernel fd interrupt | Always `TIMED` |
| `psm2`, `psm3` | **No, never** | No (not native-fd driven). User-space matching queue polling (`psm2_mq_ipeek2`, `psm2_mq_test2`); blocking waits use internal yield and progress threads, and no hardware wait fd | Always `TIMED` |
| Any other (UET and so on) | No | Not assessed | `TIMED`. An operator can add a provider after judging it for themselves; it is not tested and not supported |

**Where this comes from.** The `tcp`, `rxm` and `shm` rows were checked by reading libfabric v2.3.1 (F8). The other rows are the findings of the design owner and have not been read in source for this document. Nothing in this table has been run, and the libfabric version is not part of the match: a later release could change a provider's behaviour. Of the listed providers, only `tcp` and `verbs;ofi_rxm` are run in our tests (3.4.4.10, tests); `tcp;ofi_rxm`, `cxi` and `efa` rest on the findings. The option's description must warn that `shm`, `sm2`, `opx`, `psm2` and `psm3` must not be added to it. The code does not refuse them: a listed provider that is not safe stalls the target.

**For the user documentation.** The page for `oob_target_fd_providers` (and the RDMA setup page) says: what the option is for and that an unlisted provider costs a 50 us tick while a peer can write; the exact-match rule and the underscore spelling; the default list; the `efa` condition (`FI_EFA_ENABLE_SHM_TRANSFER=0`, otherwise `TIMED`); that `tcp` and `tcp;ofi_rxm` are for testing; that `verbs` means `verbs;ofi_rxm` and that native `verbs` without `rxm` is not used; and that `shm`, `sm2`, `opx`, `psm2` and `psm3` are never to be added.

**The poller.** One pass, in the library, is the same for every caller: `ofi_rma_target_progress(t)` is one non-blocking `fi_cq_read(cq, NULL, 0)` (F7), plus `fi_cq_readerr()` if it reports an error (below). `ofi_rma_target_arm(t)` is `fi_trywait()` on its CQ.

**Errors on the target.** A target error is fatal for lending, and the target is reopened when nothing can reach it. No cut-off touches the target, so none of the paths of 3.4.4.11 can reopen it, and this is the only one.

1. **Detect.** `ofi_rma_target_progress()` treats as a failure a CQ error that `fi_cq_readerr()` returns, or a `fi_cq_read()` result that is neither success nor `-FI_EAGAIN`. The library sets the target's state to `FAILED` (an atomic), counts it (`target_errors`), keeps the error text, and calls the failure hook (`ofi_rma_target_set_fail_hook()`, new, beside the live hook). Like every library hook it touches no `cct` and no log (3.2.4, rule 1): it sets a flag and signals the thread's `wake_fd`.
2. **Stop lending.** The Arena stops issuing tokens: the `RegionProvider` of `OfiBackend` fails `register_region()` and `buffer_token()`, so an allocation with `remote_rdma` returns `-EOPNOTSUPP`, as when there is no provider (`memory-pool.md` 7.6). Every gather goes inline. Tokens already out are not recalled; they end by their own bound (`land_by` and the lease), and a peer's write to a failed target fails at the peer.
3. **Alert.** The polling thread that sees the flag calls `rdma_alert_t` once, with the error text, and logs the state change.
4. **Reopen when quiescent.** When the Arena reports that every token is over (`remote_pending` is 0 for every region) and the live-token count is 0, the library closes the target (CQ, endpoint, and the remote registrations that were bound to it under `FI_MR_ENDPOINT`), opens a new one with a new name, and registers each region again (`set_remote_provider()` of `memory-pool.md` 7.6 again). A failed reopen leaves the target `FAILED` and is tried again after a back-off; lending stays off meanwhile and the OSD still serves every request inline. A reopened target has a new name, which is safe because no token that names the old one is live.

The initiators do not depend on the target, so transfers that the OSD starts go on throughout.

*Crimson, on one reactor* (`target_shard`, an option read once at initialisation, default 0; a production target does only control work, so it is not moved afterwards):

```cpp
// src/crimson/osd/rdma_target_poller.cc, only on target_shard
class TargetPoller {
  ofi_rma_target* t;
  std::optional<FdWatch> watch;                  // FD mode: the target CQ's fd in a private epoll (11.5)
  seastar::timer<> tick;                         // TIMED mode: steady_clock, not lowres_clock (F13)
public:
  seastar::future<> fd_loop() {                  // FD mode
    while (!watch->stopping()) {
      co_await watch->readable();
      if (watch->stopping()) break;              // the stop wins; else the CQ fd is readable
      do { ofi_rma_target_progress(t); } while (!ofi_rma_target_arm(t));   // fi_trywait must succeed before waiting again (F1)
    }
  }
  void live(bool on) {                           // TIMED mode: called by the hook, on this shard
    if (on) { tick.set_callback([this] { ofi_rma_target_progress(t); });
              tick.arm_periodic(50us); }
    else      tick.cancel();
  }
  void stop() { if (watch) watch->stop(); tick.cancel(); }     // writes the watch's eventfd, which ends fd_loop
};
```

- **FD mode** watches the target CQ's fd with an `FdWatch` (11.5): the library's fd is registered in a private epoll of ours, not wrapped, not dup'd and not closed by seastar. `stop()` writes the watch's eventfd, so `fi_cq_signal()` is not needed to end the loop, and the CQ can be closed after `fd_loop()` has returned.
- **TIMED mode:** use `seastar::timer<steady_clock_type>`, **not** `lowres_clock` (F13: ~0.5 ms), and **not** a `pollfn`:
  - A `pollfn` is called every reactor iteration, which suits a spin. But `try_enter_interrupt_mode()` must return `true` to let the reactor sleep (F12), and then nothing wakes it. A `pollfn` that returns `true` plus a timer is the timer design with extra parts. A `pollfn` that returns `false` is the 100% CPU that 11.5 removes for the initiators.
  - A looping `seastar::sleep(50us)` is the same thing as a periodic timer with a future allocated for each tick.
- **The 50 us period is the existing choice** (`endpoint.c:1827`; `WAIT_SLEEP_NS` is 50 us too), and is accepted. With the default kernel timer slack (F13), a tick fires between 50 and about 100 us after it is due, and on a busy reactor it runs when the reactor next services timers. The timer is cancelled when `live` goes false, so an idle OSD has no wake-up.

*Elsewhere* (use cases 2 and 3, and the library's own thread when no caller provides one): a plain pthread, one for the process.

- **FD mode:** `epoll_wait` on the target CQ fd and a stop `eventfd`; on wake: `progress`, then `arm` until it succeeds, then wait again.
- **TIMED mode:** `ppoll` on the stop `eventfd` with a 50 us timeout while `live > 0`; with `live == 0` no timeout. The hook signals the same `eventfd`. This is `progress_loop()` (`endpoint.c:1819`) with its unconditional `sleep_ns(50 us)` made conditional on live tokens.
- **NONE mode:** the thread waits on the stop `eventfd` and nothing else.

`cfg.progress_thread` (3.4.4.4) now means "the library runs this poller itself". Crimson sets it to false and runs `TargetPoller`.

##### 3.4.4.11. Cutting off a locally started operation, and rekey

Two different buffers are involved, and they are handled differently.

| What | How | Guarantee |
|---|---|---|
| A write or read that this thread started, and that has to be stopped | `fi_cancel()` where the provider discards (`OPT_CANCEL_DISCARDS`, `endpoint.c:48`, `:1281-1283`, `:1608`), else `fi_close()` of **that initiator** | After `fi_close()` returns, nothing of that endpoint is outstanding (F11). The target and every token are untouched. |
| A peer's later reads or writes of our window | Rekey of the region, when its last buffer is freed and it is quiescent | The old key fails at the peer. `MR_REKEY` (`endpoint.c:53`) in place, else register again with the quarantine of `ofi_rma_window_rekey()` (`:2323`). |

**What RUDI does** (F14):

- **The local buffer of an operation is not accessed again once the operation has ended**, whether it completed, was cancelled by `fi_cancel()`, or was ended by `fi_close()`. So a local buffer needs no rekey and no quarantine, and can be reused as soon as the completion, the cancel or the close is seen.
- **The remote registered buffer may still be accessed after the operation has completed:** read (a peer's RDMA read) or written (a peer's RDMA write). So with RUDI the region must be rekeyed before its memory is used for another purpose. This holds for read tokens as well as write tokens. A late write can overwrite the new contents, and a late read can expose them.

A rekey is **not** used to stop an operation that this thread started (F11; `MR_REKEY` is described in `ofi_rma.h:427-436` for a window that peers write into), and the cut-off needs no rekey.

**The target-side rekey is lazy.** As each RDMA that used a region's tokens completes, the Arena records whether a rekey is required: if it ran over RUDI, or failed, or was cut off. When every buffer of the region is freed, it is rekeyed if marked, and only then may the region be reused or moved to another thread (`memory-pool.md` 7.4, 7.7).

##### 3.4.4.12. Changes for initiators and the target, and their tests

None of this exists yet. The line numbers are those of `src/ofi-rma/src/endpoint.c` as read.

| # | Change | Where today |
|---|---|---|
| 1 | `struct ofi_rma_ctx` (initiator): CQ, EP, `mtx`, plans, `poll_floor`, cut-off and reset state; split from `struct ofi_rma_ep`. A thread-local lookup keyed by endpoint | `struct ofi_rma_ep` `:178-330` |
| 2 | `open_ep()` becomes `ctx_open()`; the CQ `FI_WAIT_FD` probe stays | `:1216-1285` (probe `:1226-1236`, `my_name` `:1263-1278`, `OPT_CANCEL_DISCARDS` `:1281-1283`) |
| 3 | Hint `FI_THREAD_SAFE` only; drop the `FI_THREAD_DOMAIN` fallback and the quiesce machinery of address insert | `ofi_rma_ep_open()` `:1871`, `thr_tries` `:1971`, `d->thread_safe` `:2038` |
| 4 | `ofi_rma_ctx_wait_fd()`, `ofi_rma_ctx_arm()`; `wait_cq()` split into arm and wait | `wait_cq()` `:1162-1198` |
| 5 | `ofi_rma_ep_advance`, `ofi_rma_ep_wait` and `seq` become per initiator (the wait is the executor's, 3.6.3); the election, `done_cv` and `POLLER_STALE_NS` are removed | `poll_locked()` `:1105`; `ofi_rma_ep_advance` and `ofi_rma_wait_hint` do not exist yet (3.4.4.2, 3.4.4.3) |
| 6 | `reset_locked()` acts on one initiator and cancels only its plans; re-registers only that initiator's arena registration under `FI_MR_ENDPOINT` | `:1482-1572` (plans `:1501-1525`, re-registration `:1534-1570`) |
| 7 | `cut_off_locked()` and `cut_due_locked()` act on one initiator; `fi_cancel()` where `OPT_CANCEL_DISCARDS` holds | `:1601`, `:1652` |
| 8 | `struct ofi_rma_target` and `ofi_rma_target_open/close/name()`, `_mode()`, `_wait_fd()`, `_arm()`, `_progress()`, `_signal()`, `_live_add()`, `_set_live_hook()`; `cfg.target_wait`; `cfg.target_fd_providers` (a null-terminated array of provider names in libfabric's spelling, compared with `strcmp()` against `ofi_rma_ep_provider()`; an empty array means no provider) | new; the mode probe uses `ofi_rma_ep_provider()` `:2158` |
| 9 | `ofi_rma_window_register()` binds to the target under `FI_MR_ENDPOINT`; `ofi_rma_window_token()` writes the target's name | `reg()` `:507-607` (bind `:581-591`), `reg_window_locked()` `:610-639`, `ofi_rma_window_register()` `:2270-2300`, token name `:2433` |
| 10 | `progress_loop()` becomes the thread poller of 3.4.4.10, runs only if the mode is not `NONE`, and its `sleep_ns(50 us)` is conditional on live tokens | `:1819-1830`; thread created `:2142-2149` under `cfg.progress_thread` |
| 11 | Staging registration kept per initiator under `FI_MR_ENDPOINT`, once on the domain otherwise | `:2091-2119` |
| 12 | `win_mtx` for windows, retired keys and the staging registration | single `mtx` today |
| 13 | `ofi_rma.h`: document the initiator and target split, `cfg.target_wait`, `cfg.target_fd_providers`, the live-token calls, and that a rekey is needed for reads as well as writes under RUDI | `ofi_rma.h:405-462` |
| 14 | The tests below, in `test_ofi_rma.cc` (which has `OfiRekey.OldTokenStopsWorking`), and a shim for `FI_MR_ENDPOINT` | `src/ofi-rma/test/test_ofi_rma.cc` |
| 15 | `FI_MR_CACHE_MAX_COUNT=0` set (overwriting) before the first libfabric call, in place of the advice to set `FI_MR_CACHE_MONITOR=disabled`; the probe re-key after the first `ofi_rma_window_register()` (3.7.4). The comments and messages that name `FI_MR_CACHE_MONITOR=disabled` change (`ofi_rma.h:442`, `endpoint.c:2388-2391`, `README.md:50`), and so does the test setup (`test_ofi_rma.cc:112`) | `ofi_rma_ep_open()` `:1871`; `ofi_rma_window_rekey()` `:2370-2394` |

**Order.** This work follows steps 1 to 4 of 3.4.4.8 and replaces step 4's `ofi_rma_ep_wait()`: rows 1 to 7 and 12 first (the initiator, with the synchronous calls as wrappers), then rows 8 to 11 (the target and the registrations), then 13 and 14.

**Tests** (in addition to those of 3.4.4.8 and 16.2):

- **Poller, no hardware:** a fake backend with an fd (an eventfd that the test writes) and one without: a thread with both sleeps for the fd-less backend's `sleep` and wakes at once on the fd; a `rdma_wake()` from another thread ends the wait; `rdma_wait_budget()` returns 0 when `arm_wait()` says events are pending; `sync_epoll()` adds an fd that appears, and `rdma_wait_fd_closing()` removes one before the close, also when the new fd gets the same number.
- **No herd:** two threads, each with a transfer in flight on a provider whose CQ fds are per CQ (`tcp` is not one, 2.5.2; whether `shm` signals its fd for a completion is not confirmed, F8, so the test starts with `verbs` or a shim): a completion on one thread's initiator does not wake the other (count `epoll_wait` returns). The same for two cuObject channels with a fake `cuObjServer`.
- **Initiators:** a cut-off on one thread's initiator leaves another thread's writes in flight; a thread that exits closes its initiator; with `FI_MR_ENDPOINT` (a provider or a test shim that sets it) each initiator's arena registration is its own and survives a reset.
- **cuObject drain:** `processCompletions()` returning `max` makes `poll()` call it again before the thread waits; a library whose `getCompletionFd()` is `-1` takes the 5 us `sleep` path.
- **Callers:** a `Transfers` test where a job submitted to a worker that is in `rdma_wait()` starts within one poll (no `JOB_POLL_CAP`); a Crimson test where a shard with a libfabric or a cuObject transfer in flight does not spin (reactor utilisation near 0 between completions).
- **Target mode:** `data_progress` and `control_progress` both `AUTO` gives `NONE` and no poller work; a shim with a fd gives `FD` if its provider name is in the list and `TIMED` if it is not (also with a fd); a shim without a fd gives `TIMED` whether it is listed or not; `cfg.target_wait` overrides.
- **Target provider list:** `tcp` and `verbs;ofi_rxm` are the only listed providers that are run (a write to an idle target, counting fd wake-ups against placements, with `FD` and with `TIMED` forced). The match is exact: `tcp;ofi_rxm` is not matched by a list that holds only `tcp`, and `verbs` in the option is read as `verbs;ofi_rxm` (`libfabric_name()`). The others in the list (`tcp;ofi_rxm`, `cxi`, `efa`) are not tested: they rest on the findings of 3.4.4.10.
- **Target, timed:** the timer runs only while `live > 0`; the 0 to 1 edge arms it, the 1 to 0 edge cancels it (no wake-ups at idle, counted on a Crimson shard); a write to a `tcp` target with `TIMED` forced lands within about 100 us.
- **Target, fd:** the loop does `fi_trywait()` before each wait; `stop()` ends the loop with no hung future.
- **Target, reactor:** a Crimson shard with only the target poller in fd mode sleeps (utilisation near 0).
- **Endpoint limit:** with `oob_rdma_max_endpoints` set to 2 and two threads holding leases, a third synchronous caller gets `thread_can_transfer()` false and `-EBUSY` from a start, without waiting, and counts in `endpoint_refusals`; when one thread ends its call, the third gets the place. For cuObject the same with a fake `cuObjServer` whose `setNumDcis()` is checked against the option. `init()` with `dedicated_threads` above the limit aborts (a death test), for the classic `Transfers` size and for a Crimson reactor count.
- **Target error:** a shim that makes the target's CQ return an error sets `FAILED`, the next `allocate_buffer(…, remote_rdma)` returns empty and the gather goes inline, the alert fires once, and when the last token is over the target is reopened and lending resumes; a failed reopen leaves lending off and retries.
- **Cut-off:** a cut-off on an initiator leaves a token usable and the next peer write lands.
- **Quiescent rekey:** a region with a failed write is rekeyed after its last free and not before; a write with the old key then fails.
- **RUDI:** a region that had a read or a write token over RUDI is rekeyed before its memory is reused, and a read or write with the old key then fails; a local buffer of a completed, cancelled or closed operation is reused at once with no rekey.
- **Registrations:** under `FI_MR_ENDPOINT` (a shim that sets it) each initiator has its own registration of the arena, the target holds every region's remote registration, and a reset of one initiator leaves the regions and tokens alone.
- **Registration cache:** with `FI_MR_CACHE_MAX_COUNT` unset or set to another value in the environment, the library has set it to 0, and `ofi_rma_window_rekey()` gives a new key on `verbs;ofi_rxm` and old-key writes fail; `OfiRekey.OldTokenStopsWorking` runs with it and without `FI_MR_CACHE_MONITOR=disabled`. If libfabric was initialised before the library with the cache on, the probe re-key returns `-EOPNOTSUPP` and `set_remote_provider()` fails.

### 3.5. Requirements of the OSD and RGW, and How the Merged Executor Meets Them

The two callers want different things from the same transfer. This section lists each difference, says how the merged executor serves both, and says what is still open. The OSD column is `OSDCuObj` / `OSDOfi` as in the prototype; the RGW column is `RGWCuObjServer`.

#### 3.5.1. An asynchronous core and a synchronous wrapper

`rdma_push_async()` and `rdma_pull_async()` queue a request on the calling thread and return; `rdma_poll()` does the work and runs the callback (2.4). `rdma_push()` and `rdma_pull()` queue one request and poll until it has ended, and return what the prototype's blocking calls returned. Neither prototype executor returned early: `OSDCuObj::run_plan()` polled until every write completed or its deadline passed, and `RGWCuObjServer` waited inside the library call with no deadline of its own. The poll loop of the first is now the executor's, for both callers (3.5.4), and a caller either runs it (the synchronous forms) or has its thread run it (the others).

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

**Overlaps are not checked.** The executor does not check that the triples are disjoint or that they cover the buffer. A malformed plan, with an overlap, leaves part of `*out` unfilled on cuObject; libfabric refuses it (`-ERANGE`). What the façade guarantees is that no read writes outside the buffer. The planners build the plans (`linear_plan` today), and the check does not replace getting them right. This is accepted: the only pull plan today is `linear_plan`, which builds disjoint triples.

For `rdma_push_async()` and `rdma_push()` the façade bounds the triples the same way, against `data.length()`. `OSDCuObj::run_plan()` already did this for push and pull with the length it was given.

Both calls take a `placement_plan`, so RGW is the one-triple case of the OSD's interface and there is no second interface for it. The backend splits any triple at `MAX_RDMA_OP_SIZE`, and RGW's loop goes. A non-negative return is always the plan's total byte count (`plan_bytes(plan)`). A partial transfer is an error: `CuObjBackend` returns a negative errno for a short chunk, never a partial count, so RGW's length check (`rgw_op.cc:3138`) becomes dead code and can go. The SDK's meaning of a short return is still to be checked, to choose the errno (for example `-EIO`).

#### 3.5.3. Data ownership: one form of each call

The prototype has two paths. The OSD's `execute_plan()` and `execute_pull()` copy through a staging buffer that the executor takes and frees. RGW's `acquire_buffer()`, `rdma_write_to_client()`, `rdma_read_from_client()` and `release_buffer()` work on a buffer that RGW takes before the HTTP headers go out, fills itself and releases by hand (`rgw_op.cc:3065`, `:3125`, `:5953-6016`, `rgw_rest_s3.cc:413`). The merged executor has one form of each call and no caller-owned buffer. RGW's buffer was an arena buffer, and a shared arena buffer from `allocate_buffer()` is the same memory, filled the same way, that frees itself.

| | Who provides the memory | Who owns it | Copies |
|---|---|---|---|
| `rdma_push_async(plan, data)` / `rdma_push(plan, data)` | The caller, who builds `data` from a buffer of `allocate_buffer()`; or BlueStore, which read into one (3.4.3) | The `bufferlist`: the buffer returns to the arena with its last reference | None. If `data` does not lie in a shared arena buffer (it was read the ordinary way), the backend copies it into an arena buffer that it takes for the call and gives back at the end |
| `rdma_pull_async(plan)` / `rdma_pull(plan)` | The executor takes a shared arena buffer of `plan_bytes(plan)` bytes and reads into it | The caller, through `rdma_completion::out` (`*out` of `rdma_pull()`): the buffer returns to the arena with its last reference | None, on either backend. The read lands in the arena buffer that `*out` holds, so a pull holds one buffer and not two (3.4.4.2, `ofi_rma_read_staged_start()`). A pull that fails may leave the buffer partly written; the executor discards it and the result is left empty, so no caller sees it |

Allocation can fail, and the two calls say how: `-ENOMEM`, before anything starts, as the result of `rdma_push_async()` / `rdma_push()` when it has to stage and of `rdma_pull_async()` / `rdma_pull()` always, with `started` false. The arena buffer is taken when the transfer starts (3.3.1), not when it is queued. A caller that needs to know before it commits, as RGW's GET does before its headers go out, takes its buffer first with `allocate_buffer()`, whose empty result means no RDMA for this request (3.2). The prototype's `OSDOfi::execute_pull()` returned `-E2BIG` for a pull larger than `Arena::MAX`; it is `-ENOMEM` now, since `Arena::alloc_shared_ptr()` returns an empty buffer for a length over the Arena's `max_alloc()` (and for one under 64 KiB).

**Deadlines.** A timed-out transfer may leave writes posted that still read or write a buffer, and the executor has to keep that buffer (3.5.5). A caller-owned buffer that the executor did not control would be a limit here, since the executor could not keep it, and so there is none. A buffer is always shared, so the backend takes a reference with `Arena::hold()` when it must keep the buffer past the call, whoever allocated it (3.4.3, 3.5.5), and the caller's own reference can go at once.

#### 3.5.4. Deadlines: every transfer has one

Every transfer is bounded, for every caller. There is no initialisation option, no `NO_BUDGET`, and no mode in which the executor waits for the library without a limit. The OSD's prototype enforced a deadline and RGW's did not, and the OSD's is the better of the two: a cuObject write is posted with an async handle, the thread polls its channel, and it stops waiting at the deadline, so the merged `CuObjBackend` has that one path for both callers. RGW's blocking `handleGetObject()` / `handlePutObject()` calls (`rgw_cuobj.cc:294`, `:340`) are not used, so what the SDK's blocking form does on a failure no longer matters.

**Where the budget comes from.** The lease, the drain and the late tolerance are three cluster-wide values in the `OSDMap`, which the monitor sets from `mon_rdma_delivery_lease`, `mon_rdma_delivery_drain` and `mon_rdma_cutoff_late_tolerance` (`rdma-lease-and-fencing.md` 3.11). They replace the pool options `rdma_delivery_lease` and `rdma_delivery_drain` that the prototype's OSD reads (`pg_pool_t::get_rdma_delivery_lease()`, `PrimaryLogPG.cc:9942`). No new option is needed for RGW.

| | OSD | RGW |
|---|---|---|
| Counted from | The lease origin: the client's send stamp, or receipt if earlier (`rdma-lease-and-fencing.md` 3.7) | The start of the call. RGW has no request stamp that means anything here: a GET's transfer comes after its RADOS reads, and a PUT's before its RADOS writes |
| Values | The PG's own map, under the PG lock, when the message is accepted (`rdma-lease-and-fencing.md` 3.12) | The map of RGW's RADOS client when the call starts, read with `librados::Rados::get_rdma_timing()` (`librados-rdma-api-design.md` 3.6.9) |
| `post_by` | origin + lease | start + lease |
| `land_by` | origin + lease + drain | start + lease + drain |
| Passed to the executor as | `rdma_bounds` | `rdma_bounds` (from `timing_t::bounds_from(now)`) |

The late tolerance is not part of the budget. It is the libfabric cut-off's, and the cuObject backend does not use it (`rdma-lease-and-fencing.md` B.3).

**What the executor does with it.**

| | Every transfer |
|---|---|
| Bounds | `post_by` and `land_by` are finite. A synchronous call takes a `budget` and has no default |
| Before starting | A request whose `post_by` has passed, or whose `land_by` less now is no larger than the retry budget, is refused with `-ETIMEDOUT`, with nothing staged (`CUOBJ_RETRY_BUDGET`, `osd_cuobj.cc:550`, and 3.4.1 for what it asks of the lease and drain); `ofi-rma` refuses one too small for a cut-off |
| While waiting | Stops posting and waiting at `land_by` less the retry budget (cuObject), or at the cut-off time `ofi-rma` computes (libfabric) |
| Possible results | Bytes, or an errno that includes `-ETIMEDOUT`, `-EBUSY` (`channel_busy`), `-ECANCELED` and `-ENOTRECOVERABLE` |
| libfabric | `ofi_rma_bounds` passed to `ofi_rma_*_start()` (3.4.4.2) |
| Machinery | `AbandonedWrites` and the delayed release (3.5.5), and the cut-off and tolerance code of `ofi-rma` |

A transfer that is refused is not an error of the cluster: the caller goes inline (the OSD) or over HTTP (RGW), as for any other decline.

#### 3.5.5. Timed-out writes

A caller that stops waiting for a write that is still posted must not lose track of it. cuObject cannot cancel a write, so the recovery code of the prototype's `OSDCuObj` now serves every caller:

| Machinery (from `osd_cuobj.cc`) | Use |
|---|---|
| `tls_abandoned`: buffers held after a plan timed out, with their handle ranges (`oob_abandoned.h`) | Holds the buffer by a reference from `Arena::hold()`, taken for every caller in place of the staging buffer of the prototype, and keeps it until the completions show that the RDMA has stopped. The reference is to the whole buffer the caller provided, not only the range written |
| `credit_abandoned()`: a completion that belongs to an earlier plan | Called when a poll returns a handle that is not a request in flight |
| `reap_abandoned()` at the start of a request, and in `idle()` | Runs, and refuses with `-EBUSY` while any are held on the thread's channel |
| `tls_delayed` and `release_delayed()`: a buffer kept for `CUOBJ_RETRY_BUDGET` after a failed submission | Used by every caller: a submission that fails may have posted part of a write, so the backend keeps its own reference for `CUOBJ_RETRY_BUDGET` and the caller's can go at once. RGW's `release_buffer()` right after an error (`rgw_op.cc:3125`) is then safe |
| `note_retry_until()` and `quiesce()`: shutdown waits until no retry can land | Waits |
| `drop_abandoned()` on `-EIO`: the channel was reset, everything posted was flushed | Releases what was held |
| Handle numbering (`m_next_handle`) | Each write carries a unique async handle, so a late completion can name its request (several requests share a channel, 3.4.1) |

An RGW thread that holds abandoned writes is refused with `-EBUSY` for the next request on its channel until they have completed, as an OSD worker is, and the request goes over HTTP. The cost for RGW is a thread-local list that is empty unless a transfer timed out.

A write that is still posted can land in the **client's** memory when the caller is RGW, and that is not a question of buffers. 3.5.8 says what RGW does about it.

#### 3.5.6. Outcome

| | OSD | RGW |
|---|---|---|
| What the caller needs | Whether any write was started (the window must be fenced if so), whether the data landed, and why it failed | Whether the transfer completed in full or failed |
| Return value | `rdma_completion::r` (the synchronous calls return it): `plan_bytes(plan)` or a negative errno | The same |
| `started` | `rdma_completion::started` (the `bool*` of the synchronous calls), set when any write was handed to the transport. The job uses it for `push_declined` and the `DECLINED` flag | Not read. The synchronous call is given `nullptr` |
| `quiet_at` | `rdma_completion::quiet_at`. The OSD does not read it: its lease and fence rules count from the lease origin, and the Objecter applies them (`rdma-lease-and-fencing.md` 3.2). For an OSD-owned Arena buffer the re-key is the fence, and the executor's `quiet_at` is unused | The `quiet_at` out argument of a push. RGW fences the client's window until then (3.5.8) |
| Landed | A push that returned `plan_bytes(plan)` has landed: every backend has promised delivery-complete writes since initialisation (3.4.2). The job's sink combines the return value and `started` into the result (13.2) | `r == plan_bytes(plan)` |

The merged executor has one result shape, `rdma_completion`. The OSD uses every field, and RGW uses the byte count. For an OSD-owned Arena buffer the re-key is the fence, and the executor's `quiet_at` is unused. No `started` is needed for RGW because the question it answers (does the client's window need fencing) is the OSD's lease and fence rule.

#### 3.5.7. What each caller still does itself

| | OSD | RGW |
|---|---|---|
| Choosing the thread | `Transfers` and `inline_only()` (11.3) | The request thread |
| Channel unavailable | Plans are refused with `-EIO` (`osd_cuobj.cc:563`) and the data goes inline | `allocate_buffer(size, token)` returns an empty buffer, because `thread_can_transfer()` is false, and the request is served over HTTP (`rgw_cuobj.cc:239`). The transfer calls still return `-EIO` for a thread that lost its channel since |
| Fencing the client's window after a timed-out or failed push | The Objecter, from the lease origin (`rdma-lease-and-fencing.md` 3.2). For OSD-owned Arena buffers, re-key is the fence | RGW, via `quiet_at_from_backend()` and the common `hold_until` API, before it answers in-band (3.5.8) |
| Counters | `m_plans_started` and the others in `dump_stats()` | The same set |

#### 3.5.8. RGW fences the client's window after a failed push

A staged GET writes the S3 client's memory itself: RGW stages the object in an arena buffer and the executor pushes it to the window the client's token names (7.1). If that push times out, or fails after it started, a write of it may still be retrying and may land later. RGW then answers the client in-band, with the data in the HTTP body or with an error, and the client is free to reuse its window the moment it has the reply. A late write would then land in memory that is no longer the client's to expect it in. This is the same hazard that the OSD-direct passthrough path has, and RGW already guards against it there (`delivery_fence()`, `rgw_rdma_fence.h`); a staged GET has to do the same.

The two cases differ in what they wait for, and RGW's code is not the same:

| | Passthrough (OSD writes the window) | Staged (RGW writes the window) |
|---|---|---|
| Who may still write | An OSD, whose transfer RGW does not see | The cuObject or libfabric write that RGW's own call left posted |
| How long | `A` from the send, or `D` from the reply (`rdma-lease-and-fencing.md` B.4), which the Objecter applies | Until `quiet_at`, which the backend knows exactly |
| Who waits | The Objecter, by deferring the completion (3.2 of that document) | RGW, in `RGWGetObj`, before the in-band reply or the error |

**`quiet_at` is the backend's.** It is the time after which no write of the transfer can land, as `m_retry_until` already is for cuObject (`osd_cuobj.cc:392`, `abandoned_until()`):

| Outcome of the call | `quiet_at` |
|---|---|
| Every write completed | Now (the call's own time): no wait |
| Refused before anything was posted (`started` false) | Now |
| Timed out with writes posted | The time at which the last of them can stop retrying: `abandoned_until()`, that is the time of the timeout plus `CUOBJ_RETRY_BUDGET`, or twice that when a failed submission may also have posted part of a write (3.4.1) |
| A submission failed, with part of a write posted | The same |
| `-EIO`: the library reset the channel and flushed everything posted | Now |
| libfabric: a write cut off | The end of its cut-off, as the library measures it (`ofi_rma_xfer_result()`), and no later than `land_by` plus the late tolerance |

`quiet_at_from_backend()` is clamped to `land_by + Tol`. A backend may not claim a write can retry beyond what the cluster values allow, and a backend that cannot meet that returns `-EOPNOTSUPP` at start.

**What RGW does.** RGW calls the client-part lease API (`quiet_at_from_backend()` and `hold_until()`):

```cpp
rdma_completion completion;
ssize_t r = RDMAExecutor::rdma_push(key, rdma_token, linear_plan(0, rdma_buf_offset), out,
                                    bounds, &completion);
if (r < 0) {
  // before anything else writes the window or the client hears back:
  // the data in-band, the HTTP error, or a retry staged
  auto quiet_at = ceph::rdma::lease::quiet_at_from_backend(completion);
  auto quiet = ceph::rdma::lease::quiet_create([y]() { resume(y); });
  ceph::rdma::lease::hold_until(sched, quiet_at, quiet);
}
```

- **On every failed push**, whatever the errno, RGW calls `hold_until` before it sends the data in the HTTP body, before it fails the request, and before it tries another way to write the window. A push that did not fail waits for nothing. The hold primitive adds no skew margin.
- **A pull needs no fence.** A PUT's staged read only reads the client's window; a read that lands late fills RGW's own buffer, which the backend holds (3.5.5). A failed pull still returns at once, as the lease and fencing document says (the "failed PUT pull" case of section 1).
- **`rc::Service` buffer lifecycle and BUSY rule:**
  - GET: `buffer_token()` is called at READY. `buffer_rdma_complete(b, outcome)` is called once when the read phase ends (with `CLEAN` or `FAILED`).
  - PUT: calls `buffer_rdma_complete(b, CLEAN)` straight after allocation.
  - A BUSY status after an OSD RDMA ends the session (`500` error) instead of rolling back to re-arm. A BUSY of a staged GET returns `409` and retries without a token.
- **Test.** A fake `CuObjBackend` that times out with writes posted, and a GET whose reply must not go out before `quiet_at`: the in-band reply is delayed, the data is correct, and the window sees no write after the reply.

### 3.6. Waiting: One epoll Set per Thread, Synchronous Wrappers and the Pacing Logic

The decision to yield, sleep or block lives in one function, `RDMAExecutor::rdma_wait()`, called by the two synchronous wrappers, by the OSD worker loop and (through `rdma_wait_budget()`) by the Crimson shard loop. **How to wait is not the same for every backend**, so `rdma_wait()` holds no constants. It asks the backends that have work on the thread, and carries out their advice by sleeping on **one `epoll` fd that belongs to the thread**. The background is in 2.5.

#### 3.6.1. The two backends wait differently

The prototype's constants are cuObject's (`osd_cuobj.cc:54-65`). `ofi-rma` has its own logic, which grew around libfabric's providers (`endpoint.c:26-69`, `:1162-1198`, `:2725-2836`). This table is **the prototype as it is today**; what replaces its second column is 3.4.4.3 and 3.4.4.9:

| | cuObject (`run_plan()`, `osd_cuobj.cc:642-792`) | `ofi-rma` (`transfer()`, wait loop) |
|---|---|---|
| Who polls | Each plan polls the thread's own channel | **One waiting write, the poller, polls the completion queue for every plan on the endpoint.** The others sleep on `done_cv` and take over if nothing polled for 5 ms (`POLLER_STALE_NS`) |
| Wake source | None: polling only | The completion queue's **wait fd**, when the provider has one (`open_ep()`, `:1226`). `fi_trywait()` must say it is safe before the block; if events are queued the write polls again at once. The block is `ppoll()` on the fd for at most 1 ms (`WAIT_MAX_NS`), so that a cut-off is noticed |
| Spin, then sleep | Yield for 50 us (`POLL_SPIN`) after the start or the last poll that returned events, then sleep 5 us (`POLL_SLEEP`) | Only without a wait fd (manual progress): yield for 200 us (`SPIN_TIME_NS`), then sleep 50 us (`WAIT_SLEEP_NS`) |
| What counts as a sign of work | A poll that returned events | A completion, **or a poll that took clearly longer than an idle one** (more than twice the shortest poll seen, plus 2 us). A provider that moves data only inside `fi_cq_read()` shows its progress in the poll time, long before the write completes |
| Bound on any one wait | None needed (5 us) | The time left to the plan's deadline, and 1 ms on the fd |

Three consequences:

1. **One pair of constants is wrong for libfabric.** Which wait to use depends on the provider (does it have a wait fd? does it progress only when polled?), which only `ofi-rma` knows.
2. **A block on a completion queue's fd is a third kind of wait**, beside "yield" and "sleep". With one initiator and one fd for each thread (3.4.4.9) it needs no election, and `cuObject`'s per-channel fd (F3) is the same kind of thing.
3. **The sign of work is measured inside the backend** (a completion, or the poll's duration against its floor). The façade sees only "a callback ran", which is too late and too coarse. `rdma_poll()` therefore no longer reports progress.

#### 3.6.2. `RDMABackend`: `wait_fd()`, `arm_wait()` and `wait_hint()`

The types `wait_kind`, `wait_advice` and `wait_limits` are in 3.1. `RDMABackend::block()` is **removed**. Two virtuals take its place, and `wait_hint()` keeps its name.

```cpp
// In RDMABackend (after poll(), 3.3.1):

/// The calling thread's level-triggered fd: readable when poll() may find something for this
/// thread. May differ from call to call (3.6.3). -1: no wait object (a provider that gives
/// none; cuObject, from cuObjServer 2.1, always has one): only polling shows progress.
virtual int wait_fd() { return -1; }

/// Called just before the thread sleeps on wait_fd() for a non-zero time.
/// false: something is pending already: do not sleep, poll again now.
/// libfabric: fi_trywait() on this thread's CQ (F1). cuObject, default: true.
virtual bool arm_wait() { return true; }

/// Called by rdma_wait() for a backend that has a request queued or in flight on this
/// thread. Says how to wait before the next pass. Never blocks. The backend keeps its own sign
/// of work, updated in start() and poll(), so the caller does not report progress.
///   spin   poll again at once, after a yield
///   sleep  there is no fd to wake you: poll again after `max`
///   block  wait_fd() will wake you: you may sleep for up to `max`
virtual wait_advice wait_hint(const wait_limits& limits) = 0;
```

| Backend | `wait_fd()` | `wait_hint()` | `arm_wait()` |
|---|---|---|---|
| `CuObjBackend` | `getCompletionFd(tls_channel_id)`. cuObjServer 2.1 or newer is required (3.4.1), so there is an fd | `spin` for `POLL_SPIN` (50 us) after the last post or non-empty poll, then `block` up to the limits. If a channel has no fd (`-1`, not expected): `spin` for `POLL_SPIN`, then `sleep` for `POLL_SLEEP` (5 us), the values and rule of `osd_cuobj.cc:58-65` | default |
| `OfiBackend` | The CQ fd of the thread's initiator (3.4.4.9); `-1` if the provider gave none | `ofi_rma_wait_hint()` (3.4.4.3) with its rule 2 (`BLOCK`, at most 1 ms) and rule 3 (`SPIN`) kept, now without the election | `ofi_rma_ctx_arm()` |

`CuObjBackend::poll()` drains with `processCompletions()` and **not** with `poll()` whenever it has an fd, since only the first re-arms it (F3). Without an fd it calls `poll()` as today.

Every advice is cut down to `limits.cap` and to the time left to `limits.until`: whatever a backend returns, a wait never runs past the earliest bound of the thread's requests, or past what the caller allows.

**Several backends on one thread** (rare: a process that uses cuObject and libfabric both). The combination rule of the earlier design (three rules, with a `block` counted as a 50 us `sleep`, since a thread could not block on two things) is replaced by one: **the timeout is the least of every backend's answer, and any fd that is ready ends the wait.** A thread with a libfabric transfer and a cuObject transfer in flight sleeps until either completes (or `rdma_wake()`, or the earliest deadline). The `sleep` is left only for a libfabric provider that gives no fd (a 50 us `sleep`, 3.4.4.3 rule 4).

#### 3.6.3. One epoll set for each polling thread, and `rdma_wait()`

Every thread that waits through `rdma_wait()` owns one `epoll` fd, created with its thread state (3.2.3) and closed with it. **The thread waits on this one fd, whichever backends it uses.** Every fd in it belongs to this thread alone, so no wake-up reaches a thread that has nothing to do. The exception is `tcp`, whose CQ fds all follow the domain's socket activity (F8); it is a test provider, so it is accepted (2.5.2). A Crimson shard waits by itself and has no epoll fd (below, and 11.5).

```mermaid
flowchart LR
    subgraph T["polling thread (thread state)"]
        EP["epfd (level-triggered)"]
    end
    W["wake_fd (eventfd, this thread)"] --> EP
    CQ["libfabric: CQ fd of this thread's initiator"] --> EP
    CH["cuObject: completion fd of this thread's channel"] --> EP
```

| Source | Registered | Signalled by | Means |
|---|---|---|---|
| `wake_fd` (eventfd) | When the thread state is made | `rdma_wake(handle)` from any thread: a job was submitted (`Transfers`), stop | Run `rdma_poll()` |
| libfabric CQ fd (`OfiBackend::wait_fd()`) | The first time this thread has libfabric work; replaced when the thread's initiator is reset (3.4.4.9) | The provider, when **this thread's** CQ may hold something | Run `rdma_poll()`; it reads the initiator's CQ |
| cuObject completion fd (`CuObjBackend::wait_fd()`) | The first time this thread has cuObject work (needs the thread's channel) | The library, when **this thread's** channel has a completion | Run `rdma_poll()`; it calls `processCompletions()` |

Everything is **level-triggered**. The executor reads only `wake_fd`; the backends' `poll()` drain their own fds (libfabric by reading the CQ, cuObject by `processCompletions()`). So there is no lost wake-up between `rdma_poll()` and the wait: readiness that arrives in between is still there when `epoll_wait` is entered. Backend `poll()` must leave its fd armed when it returns: libfabric's `fi_trywait()` (in `arm_wait()`) checks this, and cuObject's `processCompletions()` loops until it returns less than `max` before the thread waits (F3).

**A thread's fd can change.** libfabric replaces an initiator's CQ (and so its fd) when a cut-off resets it (3.4.4.9), and cuObject frees the fd with the channel. The backend calls `rdma_wait_fd_closing(fd)` (3.2) **before** it closes the old fd: the executor does `EPOLL_CTL_DEL` on `epfd` and forgets the fd. `rdma_wait_budget()` asks each backend for its `wait_fd()` before it sleeps, and adds an fd that is not registered, so a new fd that gets the number of the old one is added too. The thread that resets an initiator or frees a channel is the thread that waits on it, so nothing can be in `epoll_wait` on the old fd meanwhile.

**A thread that waits by itself** (a Crimson shard) gives the executor an `fd_watcher` (3.2) and has no epoll set. Adding an fd is `add(fd)` on the watcher, from `rdma_wait_budget()`, and `rdma_wait_fd_closing()` is `remove(fd)`. `remove()` does not wait for the watch to end (11.5): the backend closes the fd as soon as it returns. The thread has no `wake_fd`: under Crimson nothing queues from another thread (there is no `Transfers`), and `stop()` runs on the shard.

**There is no completion on another thread's pass.** Each thread polls its own CQ or channel and no other, so the owner of a transfer is always the one that sees its completion. That removes the election, `seq`, `done_cv` and `ofi_rma_ep_wait()` from `OfiBackend`.

```cpp
// In RDMAExecutor (3.2). rdma_poll() is unchanged: one pass, never waits.

/// How long the calling thread may sleep before it must poll again. Does what rdma_wait() does
/// before it sleeps. 0ns: poll again now.
static std::chrono::nanoseconds RDMAExecutor::rdma_wait_budget(std::chrono::nanoseconds cap = max());

static void RDMAExecutor::rdma_wait(std::chrono::nanoseconds cap = std::chrono::nanoseconds::max()) {
  const auto t = rdma_wait_budget(cap);
  if (t > 0ns) epoll_wait_ns(thread_state()->epfd, t);   // epoll_pwait2 (F5); drains wake_fd if it was ready
  else         std::this_thread::yield();
}

static nanoseconds RDMAExecutor::rdma_wait_budget(nanoseconds cap) {
  auto* ts = thread_state();
  if (!ts || !ts->has_work()) return 0ns;
  const wait_limits lim{ts->earliest_bound(), cap};      // the façade holds every request's bounds
  nanoseconds t = lim.remaining();                       // the least of cap and the time to `until`
  for (auto& b : ts->backends_with_work()) {
    const auto a = b->wait_hint(lim);
    if (a.kind == wait_kind::spin) return 0ns;           // any spin wins
    t = std::min(t, a.max);                              // sleep: its poll interval; block: its bound
  }
  for (auto& b : ts->backends_with_work()) {             // we are going to sleep
    const int fd = b->wait_fd();
    if (fd < 0) continue;
    ts->sync_epoll(b, fd);                               // fd not registered: ADD it (fd watcher: add(fd)); an old one left by rdma_wait_fd_closing()
    if (!b->arm_wait()) return 0ns;                      // events pending: poll now
  }
  return t;
}
```

The cost compared with `sleep_for`: one `epoll_pwait2` call. The spin phase makes no extra call. `has_work()` false still returns at once, so a loop that has nothing in flight never blocks in `rdma_wait()`. Rules 1 to 7 of 2.4 are unchanged.

**`epoll_wait_ns()` and `epoll_pwait2` (F5).** `epoll_wait()` takes whole milliseconds, so a sub-millisecond budget needs `epoll_pwait2()`. Three waits are below 1 ms: the 5 us `sleep` of a cuObject channel with no fd (not expected), the 50 us `sleep` of a libfabric provider with no fd (3.4.4.3 rule 4), and the 100 us `PEER_WAIT_NS` `block` while a first contact is pending (3.4.4.3 rule 2). The helper picks the call at build time, not by glibc or kernel version number:

1. `epoll_pwait2()` when CMake finds it (`check_symbol_exists(epoll_pwait2 sys/epoll.h HAVE_EPOLL_PWAIT2)`, with `_GNU_SOURCE`). This is true for glibc 2.35 or newer and for RHEL 9, which backports the wrapper.
2. Else `syscall(SYS_epoll_pwait2, ...)` when `<sys/syscall.h>` defines `SYS_epoll_pwait2`.
3. Else `epoll_wait()` with the timeout rounded up to 1 ms.

If a kernel older than 5.11 runs a binary built with 1 or 2, the call fails with `ENOSYS`. The helper then remembers it, logs it once, and uses 3 from then on. With 3 a 5 us or 50 us wait becomes 1 ms, which is acceptable only for the unsupported or rare cases above. With an fd on each backend, the main path does not need a sub-millisecond wait. The default timer slack (50 us) applies to `epoll` as it did to `nanosleep`. RHEL 9 (5.14), Rocky 10 and RHEL 10 (6.12) and Ubuntu 22.04 or newer (5.15 or newer) all have a kernel of 5.11 or newer, so 3 is not expected in practice.

**What a caller's `cap` is for.** A caller with something of its own to watch can still pass a `cap`. The OSD worker no longer needs one: a new job, or a stop, ends the wait through `wake_fd` (11.4), so `JOB_POLL_CAP` is removed. A synchronous caller has nothing else to watch and passes none. A Crimson shard does not call `rdma_wait()`; it sleeps in the reactor on a private epoll for each wait fd, with a timer for the budget (11.5).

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
- `bounds_from(budget)` is `{post_by = now + budget, land_by = now + budget}`: a synchronous caller has one budget, and the wrapper does not split it into a lease and a drain. A budget that is zero or negative is delivered as `-ETIMEDOUT`, with nothing started.
- The `ceph_assert(busy)` is a check on the backends: every request ends by an error or its deadline, so `rdma_poll()` cannot return false before the callback has run.
- A synchronous wrapper makes its thread's `epfd` and `wake_fd` on its first queue call, and a leased initiator (3.4.4.9).

`rdma_wait()` is a function of the executor, not of a backend, so a caller with its own loop can use it. The OSD worker does (11.4). The three decisions of 3.6.1 stay in the backend: the executor never learns what a "sign of work" is, whether there is a wait fd, or why a provider needs polling.

**`rdma_wake()`** takes a `thread_handle` (a `shared_ptr` to the thread's `wake_fd`), obtained by `rdma_thread_handle()` on the thread itself. A handle that outlives its thread writes to nothing.

### 3.7. Unified Memory: One Allocator for Local and Peer Buffers

The Arena (`memory-pool.md`) is the only allocator. This section says how the RDMA layer uses it. It does not repeat the allocator's design.

#### 3.7.1. One kind of buffer, becoming remote via `buffer_token()`

In the prototype the OSD had two kinds of memory in one arena: **arena buffers** (a buddy allocator, 1 MiB to 64 MiB, registered once for local use) and **gather windows** (16 windows of 8 MiB taken out of the allocator with `reserve()`, each registered separately for peers, and re-keyed on every release).

Now there is one kind of buffer. Every allocation starts as an ordinary in-flight buffer and becomes remote when `buffer_token()` is called:

| | Before `buffer_token()` | After `buffer_token()` |
|---|---|---|
| State | Ordinary in-flight buffer | Remote buffer (`remote_mask` bit set) |
| Use | Local staging, BlueStore read target, RGW cuObject staging | EC gather target, write staging read by replicas |
| Local registration | Whole Arena, once per backend, never re-keyed | Same |
| Remote registration | None used | Region key registered with remote write and remote read (`memory-pool.md` 7.6) |
| Token for a peer | None | `buffer_token()`: key of the region and buffer's address |
| Region needs re-key | No (fast path to `IDLE` if no token issued) | Yes, if marked by failure or RUDI |
| NIC writes zero-copy | Yes (`Arena::hold()`, `write_staged()`) | Yes |

**Pull-direction staging join (`staging_buffer` owner).** When replicas or shards read a primary's write staging buffer (`ECSubWrite`, `MOSDRepOp`, `MOSDPGPush`), several peers read one buffer. A `staging_buffer` owner tracks the pending-peer count and a sticky `failed` flag. It calls `buffer_token()` once per peer (the Arena tracks the buffer once via `remote_mask`). When all peers complete, the owner calls `buffer_rdma_complete(b, outcome)` once: `outcome_t::FAILED` if any peer failed, else `outcome_t::CLEAN`. If `buffer_token()` is refused for a peer, that peer is served inline and not counted in the join.

**Copy-get and copy-from buffers.** `PrimaryLogPG::_copy_some()` allocates an Arena buffer per chunk (no reuse), calls `buffer_token()`, and sends the descriptor in early mode with a `quiet_t` holding the buffer. `on_quiet` calls `buffer_rdma_complete(b, outcome)` with `outcome_t::CLEAN` on success/decline or `outcome_t::FAILED` on error.

**RGW `rc::Service` buffers.** `rc::Service` allocates session buffers at PREPARE. For a GET, it calls `buffer_token()` at READY when direct delivery is chosen, and `buffer_rdma_complete(b, outcome)` when the read phase ends. For a PUT, it calls `buffer_rdma_complete(b, outcome_t::CLEAN)` immediately after allocation so the region is not held in `PENDING_REKEY`. A BUSY outcome after an OSD RDMA ends the session (HTTP 500) rather than re-arming with a new key.

#### 3.7.2. Rules for every user of a buffer for a peer

The calls are in 3.2 (`allocate_buffer()`, `buffer_token()`, `buffer_sync()`, `buffer_rdma_complete()`) and 3.3 (`RDMABackend::region_provider()`). `memory-pool.md` 8 states the same rules for the allocator.

1. **Completion is exactly once.** Every buffer for which `buffer_token()` returned a token gets one `buffer_rdma_complete(b, outcome)` on every path. The Arena detects duplicate completions via `inflight_mask`.
2. **No reuse.** A buffer for a peer is used for one transfer. A resent or restarted sub-read allocates a new buffer.
3. **Read-only.** The contents of a buffer given to a peer are not changed from the time its token is sent until its region has been re-keyed.
4. **A token only for an in-flight buffer.** `buffer_token()` succeeds only while the buffer is in flight (`inflight_mask` bit set).
5. **Failure is `-ENOMEM`, and the caller goes inline.** An empty `ptr` comes back for a size under 64 KiB, a size over the Arena's maximum, no space, or the cap on bytes lent (`rdma_lent_bytes_max`).

#### 3.7.3. EC gather with arena buffers

```mermaid
sequenceDiagram
    participant P as Primary (ReadPipeline)
    participant A as Arena
    participant S as Shard (rdma_push_job)
    P->>A: allocate_buffer(bytes, "")
    P->>A: buffer_token(b, ofs, len)
    P->>S: ECSubRead(rdma_delivery_t: buffer_token)
    S->>S: rdma_push into the buffer
    S->>P: ECSubReadReply(rdma_result_t: LANDED, crc32c)
    P->>P: buffer_sync(), verify crc32c in place
    P->>A: buffer_rdma_complete(b, outcome_t::CLEAN)
    P->>P: hand the buffer to the bufferlist
    Note over P,A: the region is re-keyed in the background once every peer RDMA in it is over
    Note over P,A: last bufferlist reference: Arena::free()
```

What happens after the reply does not depend on the backend. What differs is whether the region needs a re-key (`RegionProvider::needs_rekey()`, decided as in 3.7.4):

| Backend | `needs_rekey()` | When the region of the buffer is finished with |
|---|---|---|
| cuObject | false | Every peer RDMA in it is declared over: re-keys only if marked `FAILED`, else goes straight to `IDLE` |
| libfabric `tcp`, `shm`, `verbs` | false | As cuObject |
| libfabric UET, slingshot, and any other or unrecognised provider | true | Every peer RDMA in it is over, then the worker re-keys the region (the old key stops working), then `IDLE` |
| Any libfabric provider, with the test option (3.7.4) | true | As the row above |

The data is used in place, with no copy, on every backend:

1. `do_read_op()` calls `allocate_buffer(len, "")` for each remote shard that qualifies, calls `buffer_token()`, and puts the token in the sub-read.
2. When a reply says the data was pushed, `handle_sub_read_reply()` calls `buffer_sync()` and then verifies the crc32c **in place**.
3. The buffer goes into `buffers_read` as the `buffer::ptr` that `allocate_buffer()` returned, whose last reference runs `Arena::free()`.
4. The primary calls `buffer_rdma_complete(b, outcome)` for it when the peer's RDMA is over.

**Outcome reporting for kind 2 buffers.** For an OSD-owned Arena buffer, the initiating OSD calls `buffer_rdma_complete(b, outcome)` with no time argument:

| Outcome of the sub-read | Call |
|---|---|
| Clean `LANDED` reply, declined push, zero bytes | `buffer_rdma_complete(b, outcome_t::CLEAN)` |
| Descriptor never sent (local shard, or message not queued) | `buffer_rdma_complete(b, outcome_t::CLEAN)` |
| Pull success or `-EOPNOTSUPP` | `buffer_rdma_complete(b, outcome_t::CLEAN)` |
| Bad reply (crc or length mismatch, inline after push attempt) | `buffer_rdma_complete(b, outcome_t::FAILED)` |
| No reply, or `ReadOp` destroyed (cancel, interval change, PG stop) | `buffer_rdma_complete(b, outcome_t::FAILED)` |

`FAILED` marks the region. The region is re-keyed once all in-flight buffers in it are completed, then reused. The call is made immediately: a lost peer holds no memory.

**Crimson** only requires `ECBackend::on_actingset_changed()` to call `read_pipeline.on_change()`. Kind 2 gather buffers do not depend on Crimson implementing a read lease (which is only needed for kind 1 forwarding).

#### 3.7.4. Region registration, `IDEMPOTENT_SAFE` and the `ofi-rma` changes

**Two registrations, and what is re-keyed.** Each backend makes one **local registration** of the whole Arena (`RDMAExecutor::init()`, 4.1), as it does today, and never re-keys it. The lending backend, `s_lender_backend`, also registers **each region for peers**, with remote write and remote read access, through the `RegionProvider` that it returns (`RDMABackend::region_provider()`, 3.3). Only the per-region remote keys are ever re-keyed. A region key gives a peer access to every buffer in its region. This is accepted: only OSD processes read and write remotely, and they are trusted. The OSD's regions are smaller than RGW's (`memory-pool.md` 2).

**Which transports need a re-key.** A late duplicate of a completed operation comes from RUDI, which retransmits without connection state (`ofi_rma.h:427-436`), and the lease and fence cannot bound it. Replacing the key is the safety mechanism where it can happen, and only there. What was established by the owner of this design (it is not covered by a test in the repository):

- cuObject does not produce late duplicates.
- libfabric over `tcp`, `shm` and `verbs` does not.
- Only UET and slingshot support RUDI today.
- RUDI is used only for memory registered with `IDEMPOTENT_SAFE`. Memory registered without it is never sent to over RUDI, so it gets no late duplicates.
- **A late duplicate can be a read as well as a write.** A remote-registered region can be read or written after the operation completed (F14). A late write can overwrite the new contents of reused memory, and a late read can expose them. So the re-key is needed for **read tokens as well as write tokens**; an earlier version of this section said only writes. A **local** buffer of an operation is never touched after the operation completes, is cancelled by `fi_cancel()`, or is ended by `fi_close()`, so it needs no re-key and no quarantine (3.4.4.11).

There is no query that tells whether a libfabric provider can use RUDI. The decision is therefore made by name, and made to fail safe.

**The rule, in `OfiBackend`.** At initialisation, after the endpoint is open, the backend reads the provider that libfabric chose (`ofi_rma_ep_provider()`, the name in `fabric_attr->prov_name`, which for a layered provider is `"verbs;ofi_rxm"`), and takes the part before the first `;`. One boolean, `idempotent_safe`, is computed once:

```
idempotent_safe = !( core == "tcp" || core == "shm" || core == "verbs" ) || force_idempotent_safe
```

It is a list of the providers that are **known** not to need it. Anything else is treated as needing it: UET, slingshot (`cxi`, name not checked here), `efa`, a provider that is not on the list, a layered name that does not start with one of the three, and an empty name. `"verbs_x"` does not match `"verbs"`; the comparison is of the whole part before the `;`. The function sits with `is_verbs_provider()` and `needs_net_raw()` (`src/common/oob_config.cc` today), so that it can be tested without an endpoint, as `needs_net_raw()` is in `src/test/common/test_oob_caps.cc`.

The boolean has two uses, and they are one decision:

| Where `idempotent_safe` | Registration of a region | `needs_rekey()` | When a region is finished with |
|---|---|---|---|
| true | with `IDEMPOTENT_SAFE` | true | re-keyed (`rekey_region()`) |
| false | without it | false | not re-keyed |

`needs_rekey()` reads the same value that the registration used, and is never computed from the provider name again. The two cannot disagree. The dangerous combination is a region registered with the flag and not re-keyed, which allows a late write into reused memory, or a late read of it. The other, a re-key of a region registered without the flag, only costs time. Every case that is in doubt (a name that is not recognised, the option below, a failure to read the provider name) falls on the first row.

**Re-key outcomes.** `ofi_rma_window_rekey()` has four outcomes. The Arena's worker handles them (`memory-pool.md` 7.8):

| Outcome | Meaning | The Arena does |
|---|---|---|
| `0`, in place (UET `FI_UET_MR_REKEY`) | New key, same registration, old key quarantined by the provider | Region goes to `IDLE` |
| `0`, re-registered (tcp, shm, and others that cannot re-key in place) | New registration under a key not in `retired`; old region closed, old key in `key_quarantine_ms` quarantine | Region goes to `IDLE` |
| `-EOPNOTSUPP` | The provider's registration cache handed back the old key; closing a region does not revoke it either | Region goes to `COOLING` for `key_quarantine`, then `IDLE`. The only place where a time hold remains |
| `-EINPROGRESS` | An insert held a `FI_THREAD_DOMAIN` endpoint past `insert_wait_ms`. **Cannot happen once the library uses `FI_THREAD_SAFE` only (3.4.4.9)**; the Arena keeps the case for another provider | The worker retries after a back-off. The region is not allocated from meanwhile (it is not `IDLE`) |

A re-key only stops a peer's writes if the provider really registers the memory again and gives a new key. A registration cache defeats that: closing a region leaves it registered and registering the memory again returns the same key (`ofi_rma.h` names verbs and efa). **The design turns the cache off** ("Registration cache" below), so the outcome `-EOPNOTSUPP` is a safety net and not an expected result. If it happens the region takes the `COOLING` path, which is safe. A `verbs;ofi_rxm` gather in normal operation is not re-keyed, but the cache is off for every provider all the same. RGW's relay path, which does re-key, is unchanged.

**When the re-key is made: the mark.** The re-key is lazy and is decided per completion. As each peer RDMA into a region is declared over (`buffer_rdma_complete()`, `memory-pool.md` 7.4), the Arena records whether that RDMA makes a re-key necessary: it ran over RUDI (`needs_rekey()` is true for the region), or it failed, or it was cut off. When the region is quiescent (every buffer allocated with `remote_rdma` is declared over) it is re-keyed if it is marked, and **only then** may it be reused or moved to another thread (`memory-pool.md` 7.7). Today `quiesced()` asks `needs_rekey()` once; the mark replaces that.

**Registrations by endpoint** (`FI_MR_ENDPOINT`, F6). The Arena makes **one allocation**, and there are two kinds of registration of it:

| | Local | Remote |
|---|---|---|
| Of | the whole allocation (`cfg.stage_mem`, `endpoint.c:2091-2119`) | each region, by `ofi_rma_window_register()` |
| Access | `FI_WRITE`, `FI_READ`; a descriptor, no key | `FI_REMOTE_WRITE` and/or `FI_REMOTE_READ`; a key, in the token |
| Used by | every initiator, as the source or target of an operation it starts | peers, through tokens |
| Without `FI_MR_ENDPOINT` | registered once on the domain | registered once on the domain |
| With `FI_MR_ENDPOINT` | **once for each initiator**, bound to it | once, bound to the target |
| Registered again when | that initiator is reset (3.4.4.9) | the region is re-keyed |

The library keeps a descriptor for each initiator, since under `FI_MR_ENDPOINT` the descriptors of two initiators differ. In the libfabric tree that was read, only `cxi` and `opx` mention `FI_MR_ENDPOINT`; the others are not confirmed. The same memory is registered twice on purpose (the whole allocation for local use and a region for peers), and under `FI_MR_ENDPOINT` the whole allocation is registered once for each initiator.

**Decided for `FI_MR_ENDPOINT`:**

- **One registration for each endpoint.** The same memory may be registered for several endpoints, but a registration cannot be shared between them: each initiator makes its own `fi_mr_reg()` of the allocation and its own `fi_mr_bind()` to its endpoint, and gets its own descriptor. That is what the library does (`reg()`, `endpoint.c:581-591`), and the table above stands. A region's remote registration is made once and bound to the target alone, so the same region is never registered for two endpoints. It is the local registration of the allocation that is repeated, once for each initiator, and again when that initiator is reset (3.4.4.9).
- **Cost.** Accepted: one registration of the allocation for each initiator, at most `oob_rdma_max_endpoints` of them (3.2.4), and one more each time an initiator is reset. It is not measured and no measurement is planned.

**Registration cache.** A key is revoked only if the memory is registered again under a new key. The prototype relies on `FI_MR_CACHE_MONITOR=disabled`, and that is **not enough**: some providers still cache with it. The library does one of two things, and the design takes the first:

1. **Set the cache size to 0 (taken).** `ofi_rma_ep_open()` sets `FI_MR_CACHE_MAX_COUNT=0` in the environment (`setenv(…, 1)`, so it replaces any value that was set) **before its first libfabric call**, which is when libfabric reads its variables. With a cache of size 0 no registration is kept, so a close revokes the key and registering again gives a new one, whatever the provider and the monitor. This applies to every registration in the process, the local one of the allocation and the regions' remote ones, so the cache gives no saving. That is accepted: the allocation is registered once for each initiator and a region once, when each is made (3.7.6, item 1 is simpler for it: nothing is shared).
2. **Invalidate the entry (not taken).** Import a memory monitor into libfabric (`fi_import()`, `fi_ext.h:162`; the header says "open mr_cache fid and import"), which gives a `struct fid_mem_monitor` whose `import_ops->notify(monitor, addr, len)` (`fi_ext.h:126-136`) tells the cache that a range changed. The library would call it for a region before it registers the region again, so that the cache drops the entry and the registration is made again. It keeps the cache for everything else, but it needs a monitor of its own and depends on how each provider uses the notification. It is the way back if the cost of item 1 proves too high. The name to open it with, and the log subsystem flag (`FI_LOG_MR`) that the request for this change mentions, have not been checked against libfabric's source.

Because libfabric reads the variable once, **the library checks the result**: `ofi_rma_window_register()` of the first region is followed by a `ofi_rma_window_rekey()` of it before `set_remote_provider()` returns, and a rekey that gives the old key (`-EOPNOTSUPP`) fails `set_remote_provider()`. No remote buffer can then be allocated, every gather goes inline, and a counter and one log line say why. This is the case where something in the process initialised libfabric before the library, with the cache on.

**Live tokens.** The Arena tells the library when a peer can write: `ofi_rma_target_live_add(+1)` when `buffer_token()` issues a token for a buffer, and `(-1)` when that buffer is freed or its region re-keyed (3.4.4.10). Timed polling of the target runs only while the count is above zero. The Arena owns the count because it is the one that knows allocate and free; the `RegionProvider` carries the call (`memory-pool.md` 7.6).

**cuObject (DC Target Region Provider).** `CuObjBackend` returns a `DcRegionProvider` implementing `RegionProvider`. It registers each region on the prototype's DC target with `IBV_ACCESS_REMOTE_WRITE | IBV_ACCESS_REMOTE_READ` on the target's protection domain. `needs_rekey()` returns false (cuObject produces no late duplicates), but a `FAILED` outcome marks the region and causes a re-key.
- The region re-key performs `ibv_dereg_mr` followed by `ibv_reg_mr` on the worker thread.
- If re-registration fails, it registers the old range again before returning the error.
- If the new rkey matches the old one or a quarantined retired rkey, it returns `-EOPNOTSUPP` (taking the `COOLING` path for `key_quarantine`, derived from `A`).
- The provider maintains a list of retired rkeys for `key_quarantine` (from `A` of the PG's map).
- **Security & Trust:** A DC target accepts requests from any host holding `cuobj_dc_key`. With remote read enabled, holders of the key can read buffers in the region. The default key `0xffeeddcc` should be changed in production.
- **Lost Peer Collateral:** Re-keying a region with a lost peer's write in flight deregisters memory under the DCT, failing in-flight writes to other buffers in the same region with a remote access error without putting the peer's DC initiator into error.

**The flag lives in `ofi-rma`.** `IDEMPOTENT_SAFE` is **bit 63 of the `requested_key` argument** of the registration calls (`fi_mr_reg()`, and `fi_mr_attr::requested_key` for `fi_mr_regattr()`). The library owns registration (`reg()` in `endpoint.c`), so the change is there. The prototype **never sets the bit, so RUDI cannot be used with it today**. That also means that, until the change is made, the late-duplicate risk does not arise in the prototype on any provider, and the re-key that the window pool does on release is a defence for a case that cannot yet happen.

What `ofi-rma` has to change:

1. **A new access bit.** `ofi_rma_window_register()` accepts only `OFI_RMA_REMOTE_WRITE` and `OFI_RMA_REMOTE_READ` and returns `-EINVAL` for another bit. Add one, say `OFI_RMA_IDEMPOTENT_SAFE`, kept with the window's access across re-keys and cut-offs, as `struct region::access` already is. It is not a libfabric access flag and is not passed in the `access` argument of `fi_mr_reg()`; `reg()` turns it into bit 63 of `requested_key`.
2. **The key interacts with `FI_MR_PROV_KEY`.** `ofi-rma` asks for `FI_MR_PROV_KEY` in its hints (`endpoint.c:1869`), and where the provider returns that mode, `reg()` passes `requested_key = 0` and the provider chooses the key (`endpoint.c:513`). Libfabric's documentation says `requested_key` is ignored under `FI_MR_PROV_KEY` (stated from memory of `fi_mr(3)`; the headers and man pages are not available here to check). So bit 63 has an effect only if (a) the provider that supports RUDI reads it even with `FI_MR_PROV_KEY`, or (b) `ofi-rma` stops asking for `FI_MR_PROV_KEY` for those providers and supplies the keys itself (it already does for a provider that does not return the mode: `next_key`, and the `retired` quarantine map). **Not verified for either**, and (b) changes how keys are allocated, quarantined and compared. Which of the two the UET and slingshot providers expect is the first thing to find out.
3. **The key that comes back.** Whether `fi_mr_key()` returns the key with bit 63 set, cleared, or something else is not known. It matters because `ofi-rma` compares keys (`key != cur->key`, `u64map_get(&d->retired, key, NULL)`), puts the key in the token (`ofi_rma.h`: "the key is the region's `fi_mr_key()`"), and refuses keys longer than 8 bytes. A key whose bit 63 is the flag must be treated the same way by all three. **Not verified.**
4. **Re-keying.** A re-key in place (`FI_UET_MR_REKEY`, `endpoint.c:2253`) keeps the registration, and so presumably the flag. A re-key by registering again must pass the bit again (`reg_window_locked()` registers with `cur->access`, which would carry it). Not verified for the in-place case.
5. **Which registrations get it.** Only a region registration that peers write into or read from and that is re-keyed, which is the remote registration of a region. The local registration of the whole Arena never has it.
6. **Size.** A region registration is one window of the region size. `ofi_rma_window_register` may limit the size of a window; this is not verified (3.7.6).

The names and behaviour of the providers (whether `tcp`, `shm` and `verbs` ignore bit 63, refuse it, or take it as part of the key) are not verified either. The test option below needs them to ignore it, or `ofi-rma` to leave the bit off for them and say so. The provider-name rule that decides `idempotent_safe` already leaves it off for these three in normal operation, but the test option sets it on them.

**Provider refuses the flag.** No silent fallback. Where `idempotent_safe` is true and the provider refuses the registration, `set_remote_provider()` fails (`memory-pool.md` 7.6), no remote buffer can be allocated, every gather goes inline, and a counter and one log line say why. A fallback without the flag would be safe (no RUDI, no duplicates) but would hide a configuration that is slower than it should be. Whether to add that fallback is an open question. A provider that ignores bit 63 is not a refusal: its regions are registered, and re-keyed, as intended.

**Test option.** `osd_ofi_force_idempotent_safe` (bool, dev level, default false, takes effect at startup; the name follows `osd_ofi_inject_cutoff_failure`, and the name for other daemons is open). When true, `idempotent_safe` is true for every libfabric provider, so regions are registered with `IDEMPOTENT_SAFE` and are re-keyed once they are finished with. It exists so that the flag path and the re-key path can be run on `tcp` and `shm` in a test environment that has no UET or slingshot hardware. It never turns the safe path off: there is no option to force `idempotent_safe` false. The OSD logs at level 0 when it is set.

**Another option, not taken.** Never set `IDEMPOTENT_SAFE` on any provider, which is what the prototype does today. Then no provider can have a late duplicate and no region needs a re-key, which is simpler than everything above and needs no change to `ofi-rma`. It gives up RUDI on UET and slingshot, which the decision above wants to keep. The cost of giving it up has not been measured.

#### 3.7.5. What changes, and what does not

| Item | Change |
|---|---|
| `Arena` | Replaced by the Arena of `memory-pool.md` (same class name, new allocator). `reserve()`, `unreserve()` and `alloc_shared()` are gone. `alloc()` takes the unrounded length. `round()`, `MIN` and `MAX` become members of the one Arena. See `memory-pool.md` 10 |
| `GATHER_WINDOW_SIZE`, `GATHER_WINDOW_COUNT`, `RDMAWindow`, `acquire_gather_window`, `release_gather_window`, `window_sync`, `RDMABackend::acquire_window`, `release_window`, `window_sync` | Removed. Replaced by `allocate_buffer(size, token)`, `buffer_token`, `buffer_sync`, `buffer_rdma_complete(b, outcome)` and `RDMABackend::region_provider()` |
| `ofi::WindowPool`, `OSDOfi`'s 16 windows, `OSDCuObj`'s 16 slots of the DC target | Removed. `OfiBackend` and `CuObjBackend` (via `DcRegionProvider`) implement `RegionProvider` |
| `RDMABufferEntry`, the per-buffer record of the executor | Removed. No buffer has a registration of its own |
| `revoke_buffer`, `needs_revoke`, `revokes_keys`, `quarantine_buffer`, the per-buffer registration cache | Not adopted. The Arena re-keys regions on failure or RUDI, with no time argument |
| `gather_windows_t` in `ReadOp` | Becomes `gather_buffers_t`. Holds a `buffer::ptr` for each remote shard, with a flag that completion was called. Its destructor calls `buffer_rdma_complete(b, outcome_t::FAILED)` for each buffer not yet declared complete (3.7.3) |
| `take_pushed()` | Removed. The data is used in place on every backend |
| `ECSubRead::push_token`, `ECSubReadReply::pushed_crc`, `push_declined` | Replaced by `rdma_delivery_t` / `rdma_result_t` (section 13 and `message-rdma-design.md`) |
| `RDMAStats` | The `arena_*` fields change (3.1). `arena_reserved_bytes` is removed |
| New option `osd_ofi_force_idempotent_safe`; new function that decides `idempotent_safe` from the provider name; new `ofi-rma` access bit for `IDEMPOTENT_SAFE` | Added (3.7.4) |
| Re-key decision, live-token calls, owner table and region moves | A per-completion mark replaces the single `needs_rekey()` question; `live_add(±1)` on `RegionProvider`; `owner[]` in the Arena (3.7.4; `memory-pool.md` 7.4, 7.6, 7.7) |
| New `ArenaConfig` values for the OSD (`max_alloc`, `region_size`, `per_thread_limit`) and `rdma_lent_bytes_max` | Added (4.1) |
| Lease and fence | Unchanged. They apply to the buffer as they did to the window (`rdma-lease-and-fencing.md` 3.13) |
| Local buffers, `alloc_shared_ptr()`, `hold()`, `write_staged()` | Unchanged, apart from the 64 KiB minimum and the rounding of the extent (`memory-pool.md` 10) |

#### 3.7.6. Validation before adopting this design

1. **The two registrations coexist.** On each provider (`tcp`, `shm`, `verbs`, UET) and on cuObject (where local registration is the cuObject server library's `registerBuffer()` and remote is the DC target's `ibv_reg_mr()`), the local registration of the whole Arena and a region's remote registration coexist, and a re-key of the region's key does not change the local key.
2. **DC Target remote read and write verification.** A DC target with `REMOTE_READ | REMOTE_WRITE` accepts a push and a pull from the cuObject server library on the peer.
3. **Confirm the basis of 3.7.4, and what is not yet known.** The no-duplicate behaviour of cuObject, `tcp`, `shm` and `verbs`, and that RUDI is used only with `IDEMPOTENT_SAFE`, are the findings of the owner of this design and are not covered by a test here.
4. **`rekey_region()` is synchronous** for each lending backend (libfabric and DC target): on return, an operation carrying the old key fails, and a new rkey differs from the old and quarantined ones.
5. **Region size and re-key cost.** `ofi_rma_window_register` and `DcRegionProvider` accept a window of the OSD's region size, and of RGW's. The cost of an mlx5 region re-key on the background thread is measured and acceptable.
6. **Read-only rule.** Every consumer of gather data obeys it (3.7.2, item 3): EC decode, `buffers_read`, the client-read push, and any bufferlist call that can write in place (`c_str()`, `rebuild()`).
7. **Completion on every path.** Every path that drops a gather buffer reaches one `buffer_rdma_complete()`: reply, cancel, interval change, PG stop, no reply.
8. **Counters** in `dump_stats`: the Arena's own (`memory-pool.md` 7.9), including `rekeys`, `rekey_failures`, `rekey_ms_max`, `remote_pending`, `quarantined_bytes` and `bad_completes`; and the executor's own, which are the fields of `RDMAStats` (3.1) and which `RDMAExecutor::dump_stats()` writes in three groups: `wait` (`wait_calls`, `wait_fd_wakes`, `wait_timeouts`, `wait_wakes`, `wait_skipped`), `endpoints` (`endpoints_max`, `endpoints_in_use`, `endpoints_opened`, `endpoint_leases`, `endpoint_refusals`, `initiator_resets`) and `target` (`target_mode` as `none`, `fd` or `timed`, `target_polls`, `target_live_tokens`, `target_live_edges`, `target_errors`). They also go to the perf counters of the daemon where the OSD has them. The cut-off counters that already exist (`LATE`, `PAST_TOLERANCE`, `UNSAFE`) are kept, and show a thread that polled too late (3.4.4.4).

The risks are in 16.3.


---

## 4. Unified Initialization Flow

### 4.1. Static Initialization Workflow

The initialization logic previously duplicated across `OSD::init()`, `OSDService`, and `rgw_appmain.cc` / `RGWCuObjServer::init()` is unified into `RDMAExecutor::init()`. The options below decide what is built, and they are independent:

| Option | Values | Decides |
|---|---|---|
| `role` | `Role::OSD`, `Role::Client` | Whether `Transfers` (the job queue and workers) is created, whether memory is lent to peers (the Arena gets a `RegionProvider`), and which Arena configuration is used (below) |
| `transfers` | `true` (default), `false` | For `Role::OSD`: whether `Transfers` is created. Crimson passes `false`: it does not build `Transfers` |
| `dedicated_threads` | `unsigned`, default 0 | The threads that keep an endpoint for life: `osd_oob_transfer_threads` for the classic `Transfers` workers, the number of I/O reactors for Crimson. `init()` does `ceph_assert(dedicated_threads <= oob_rdma_max_endpoints)`, so the daemon stops at start if its pool is larger than the limit (3.2.4) |
| `target_shard` | `unsigned`, default 0 | Crimson only: the shard that runs the `ofi-rma` target poller (3.4.4.10). Read once; the target is not moved afterwards |
| `target_wait` | `Auto` (default), `Fd`, `Timed` | How the target is waited on: `Auto` picks `Fd` for a provider that is named in `oob_target_fd_providers` and has a wait fd, and `Timed` otherwise; the other two override it, for tests (3.4.4.10) |
| `target_fd_providers` | list of libfabric provider names | Filled by `OfiBackend::init()` from the option `oob_target_fd_providers` (3.2.4) and passed to `ofi-rma` (3.4.4.10) |

**The endpoint limit.** `init()` reads `oob_rdma_max_endpoints` (default 16) once and gives it to both backends: `setNumDcis()` for cuObject and `cfg.max_initiators` for `ofi-rma` (3.4.1, 3.4.4.9). It then checks `dedicated_threads` against it as above. What is left, `oob_rdma_max_endpoints - dedicated_threads`, is what synchronous callers can lease (the classic op threads that run inline jobs, RGW's request threads); a caller beyond that goes without RDMA and is counted (`endpoint_refusals`, 3.7.6 item 8).

There is no option for deadlines: every transfer has one, whoever calls (3.5.4). The OSD's budget comes from its request's lease origin and the cluster's lease and drain. RGW's is the lease plus the drain of the same `OSDMap` values, from the call. Both read them from the monitor's `mon_rdma_*` options through the `OSDMap` (`rdma-lease-and-fencing.md` 3.11), so there is no per-daemon option to keep in step.

```
                          RDMAExecutor::init(cct, options{role, ...}, alert)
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
                                Allocate & Map Arena
                      (regional pool allocator, memory-pool.md;
                       configured for the role, below)
                                                 │
                         ┌───────────────────────┴───────────────────────┐
                         ▼                                               ▼
               Initialize CuObjBackend                        Initialize OfiBackend
              (Local registration of the                     (Open OFI Endpoint/Domain;
               whole Arena)                                  local registration)
                         │                                               │
                         └───────────────────────┬───────────────────────┘
                                                 │
                                                 ▼
                                        Role == Role::OSD ?
                                                 │
                                ┌────────────────┴────────────────┐
                             Yes│                                 │No (Client/RGW)
                                ▼                                 ▼
                     Arena::set_remote_provider(            No remote registration; create
                       lender->region_provider()):          no Transfers: callers use synchronous forms
                     each region registered for peers
                     Start Transfers (job queue,
                     only if opts.transfers)
                                │                                 │
                                └────────────────┬────────────────┘
                                                 │
                                                 ▼
                                   Mark RDMAExecutor Available
```

**Arena configuration.** There is one Arena in a process (`memory-pool.md` 2), and `init()` creates it with the values of the role. The values in `memory-pool.md` (a 64 MB maximum allocation and large regions) are those of the RGW client. The OSD uses a smaller maximum, a smaller region and so more regions, and it sets a per-thread limit.

| Value | RGW / `Role::Client` | `Role::OSD` |
|---|---|---|
| Total size | `oob_memory` | `oob_memory` |
| Region size | Large (for example 256 MB) | Smaller, so that the pool has more regions (value to be chosen) |
| `max_alloc` | 64 MB | Smaller (value to be chosen). A client read or gather above it gets an empty buffer and goes inline (3.2, 3.7.2) |
| `per_thread_limit` | 0: every thread uses the shared active region | Set from the number of threads that allocate often, at least two less than the number of regions. The classic OSD uses a small limit or none; Crimson uses per-thread regions for its reactors (`memory-pool.md` 7.7) |
| `remote_bytes_max` | not used | `rdma_lent_bytes_max` |
| `RegionProvider` | none | from `s_lender_backend`, set after the backends are created |

Threads are counted as they make their first allocation. A thread beyond the limit, and every later one, uses the shared region. `create()` fails if the limit is not at least two less than the number of regions (`memory-pool.md` 2, 7.7), so `init()` returns that error and the daemon does not start. The OSD's `max_alloc` also bounds what the client read path asks for (`arena_layout`) and the size of a gather buffer (the sum of one shard's extents); both are checked against it.

### 4.2. Caller Initialization Examples

#### In OSD Initialization (`src/osd/OSD.cc`):
```cpp
// Replaces lines 4310-4440 of OSD.cc. Transfers run as jobs (2.1):
int r = ceph::rdma::RDMAExecutor::init(
    cct,
    {.role = ceph::rdma::Role::OSD,
     .fallback_ip = client_messenger->get_myaddrs().front().ip_only_to_str()},
    [this](const std::string& m) { if (clog) clog->error() << m; });
if (r < 0) {
  dout(1) << "RDMA execution subsystem not available: " << cpp_strerror(r) << dendl;
}
```

#### In RGW Main Initialization (`src/rgw/rgw_appmain.cc`):
```cpp
// Replaces lines 629, 753-760 of rgw_appmain.cc. No jobs: request threads
// call the synchronous forms, with a budget, and block (2.1):
int r = ceph::rdma::RDMAExecutor::init(
    dpp->get_cct(),
    {.role = ceph::rdma::Role::Client});
if (r < 0) {
  dout(1) << "RDMA client acceleration not active: " << cpp_strerror(r) << dendl;
}
```

#### In New Clients (NVMeGW, CephFS / Ganesha):
```cpp
// Single-line initialization in any new client daemon:
ceph::rdma::RDMAExecutor::init(cct, {.role = ceph::rdma::Role::Client});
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
| `RGWCuObjServer::acquire_buffer(size)` | `RDMAExecutor::allocate_buffer(size, token)` | `RDMAExecutor` | Arena allocation. Returns a `buffer::ptr`, empty when the thread cannot do RDMA (`RDMABackend::thread_can_transfer()`), the size is under 64 KiB or over the Arena's maximum, or the arena has no space |
| `RGWCuObjServer::release_buffer(...)` | None | | The last reference to the `buffer::ptr` frees the buffer. RGW's six release calls and the `~RGWGetObj_ObjStore_S3()` cast go |
| `RGWCuObjServer::is_available()` (per thread) | `RDMABackend::thread_can_transfer()`, through `allocate_buffer()` | `RDMABackend` | The per-thread check |
| `Arena::alloc_shared_ptr(...)` | `RDMAExecutor::allocate_buffer(size, token)` | `RDMAExecutor` | The same call as RGW's buffer. BlueStore reads into it, with an empty token (3.2). The length is the unrounded length wanted (at least 64 KiB) |
| `OSDOobExecutor::acquire_window(...)` | `RDMAExecutor::allocate_buffer(size, "", true)` and `buffer_token()` | `RDMAExecutor` | EC shard push gather buffer, from the Arena (3.7). No window |
| `OSDOobExecutor::release_window(...)` | `RDMAExecutor::buffer_rdma_complete(b, outcome)` | `RDMAExecutor` | Tells the Arena that the peer's RDMA into the buffer is over. The buffer itself is freed by its last reference. Outcome (`CLEAN` / `FAILED`) replaces `not_before` / quarantine (3.7.3) |
| `OSDOobExecutor::window_sync(...)` | `RDMAExecutor::buffer_sync(b)` | `RDMAExecutor` | Region-level sync |
| `OSDService::oob_executor_for(token)` | `RDMAExecutor::backend_for(token)` | Internal `RDMAExecutor` | Static backend routing by token |
| `OSDService::oob_puller_for(token)` | `RDMAExecutor::handles(token)` | `RDMAExecutor` | No separate pull routing: the backend that handles a token does both push and pull |
| `RGWCuObjServer::parse_rdma_descriptor_size()` | `RDMAExecutor::parse_token_size()` | `RDMAExecutor` | Generic token size parser |
| `RGWCuObjServer::RDMABufEntry`, `OSDCuObj::BufEntry` | None | | No buffer has a registration of its own: the whole Arena has a local registration per backend, and each region has a remote one (3.7.4). Callers hold a `buffer::ptr` |
| `OSDOobExecutor::window_t` | None | | A gather buffer is an Arena buffer allocated with `remote_rdma` (3.7.1) |
| `Arena::reserve()`, `unreserve()`, `alloc_shared()` | None | | Removed (`memory-pool.md` 10) |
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

## 6. Subsystem Structure, Directory & CMake Targets

### 6.0. Module Architecture

```mermaid
flowchart TB
  subgraph CC["libceph-common.so  (rdma_client target, object files)"]
    T["rdma_token, rdma_config, rdma_types<br/>(wire types, transports, rdma_bounds)"]
    LC["lease/ client part<br/>timing, fence rules, quiet + hold_until,<br/>clock_sync (calibration), advice"]
    CF["rdma_crc_fold<br/>(not part of the lease)"]
  end
  subgraph TR["rdma_transport  (OSD + RGW + other direct users)"]
    EX["RDMAExecutor, Arena, backends<br/>(cuobj/, ofi/)"]
  end
  subgraph OS["rdma_osd  (OSD processes only, classic and Crimson)"]
    LO["lease/ OSD part<br/>lease_origin, request bounds, budget cap,<br/>peer clock-source interface, stamp for a peer"]
    JB["Transfers, push/pull jobs, read delivery"]
  end
  OBJ["Objecter / SplitOp<br/>(libceph-common; also used by the OSD for copy-get)"] --> LC
  OBJ --> CF
  LIB["librados, neorados<br/>(thin wrappers)"] --> OBJ
  RGW["RGW staging"] --> LC
  RGW --> EX
  OSDP["OSD: PG, ECBackend, ReplicatedBackend"] --> LO
  OSDP --> JB
  LO --> LC
  JB --> EX
  EX --> T
  LC --> T
```

- **Client part** (in `libceph-common.so`): no dependency on the OSD, the backends or librados. It holds the neutral types, the `quiet_at` rule, and the "hold until `quiet_at`" primitive. The Objecter and RGW staging use it.
- **OSD part** (OSD processes only): the receiver's side (lease origin, request bounds, drain cap) and the translation of a stamp for a peer. It reaches OSD state only through small interfaces, so it builds for classic and Crimson.
- **Objecter, librados and neorados** keep hiding the lease and fence.
- The lease module is specified in `rdma-lease-and-fencing.md`. `rdma_crc_fold` is a shared CRC utility in `src/rdma/` (in `rdma_client`, linked into `libceph-common.so`), used by the client part and OSD sinks.

### 6.1. Capability Mapping: Who Needs What

| Capability | Objecter (clients, and OSD copy-get) | RGW staging | OSD receiving any token | OSD forwarding client token (kind 1) | OSD owning Arena buffer (kind 2) |
|---|---|---|---|---|---|
| Wire types (`rdma_delivery_t`, results) | yes | yes | yes | yes | yes |
| Timing from `OSDMap` (`L`, `Dr`, `Tol`) | yes | yes | yes (PG's map) | no (client fences) | only for key-quarantine floor |
| Rule table: outcome to `quiet_at` | yes | backend-supplied | no | no | no |
| Hold until `quiet_at`, then call back | yes (heap and timer) | yes | no | no | no (Arena re-key, no timer) |
| Outcome to Arena, for re-key mark | no | no | no | no | **yes**, after `buffer_token()` |
| Clock calibration for stamp | yes (`MOSDClockPing`) | no (local clock) | no | yes (heartbeat bound, to translate client stamp) | optional |
| Lease origin, request bounds, drain cap | no | no | yes | no | no |
| Executor and backends | no | yes | yes | yes (shard pushes) | yes |

### 6.2. Directory and CMake Targets

```
src/rdma/
├── CMakeLists.txt                         # defines rdma_client, rdma_transport, rdma_osd
├── rdma_token.{h,cc}                      # moved from common/; rdma_client
├── rdma_config.{h,cc}                     # moved from common/oob_config; rdma_client
├── rdma_types.h                           # rdma_bounds, rdma_completion, Role; header only
├── rdma_crc_fold.{h,cc}                   # CRC fold of delivered ranges; rdma_client, so in libceph-common
├── lease/
│   ├── client/                            # rdma_client: linked into libceph-common
│   │   ├── rdma_timing.{h,cc}             # timing_t {lease, drain, tolerance, epoch}; from OSDMap
│   │   ├── rdma_fence.{h,cc}              # rule table as pure functions
│   │   ├── rdma_quiet.{h,cc}              # quiet_t (release object), hold_until
│   │   ├── rdma_clock_sync.{h,cc}         # calibration state machine
│   │   └── rdma_advice.{h,cc}
│   └── osd/                               # rdma_osd: OSD processes only
│       ├── rdma_lease_osd.{h,cc}          # lease_origin, request_bounds, budget cap
│       ├── rdma_peer_clock.h              # interface the OSD implements over HeartbeatStamps
│       └── rdma_peer_stamp.{h,cc}         # stamp for a peer: forwarded client stamp
├── rdma_executor.{h,cc}                   # rdma_transport
├── rdma_backend.h                         # rdma_transport
├── rdma_request.h                         # rdma_transport
├── rdma_arena.{h,cc}                      # rdma_transport: regional pool allocator (memory-pool.md)
├── rdma_placement.{h,cc}                  # rdma_transport
├── cuobj/                                 # rdma_transport
│   ├── rdma_cuobj.{h,cc}                  # CuObjBackend class
│   ├── rdma_dc_target.{h,cc}              # dc_target and DcRegionProvider; HAVE_MLX5DV only
│   └── rdma_abandoned.h                   # CuObjAbandoned
├── ofi/                                   # rdma_transport
│   ├── rdma_ofi.{h,cc}                    # OfiBackend class
│   ├── ofi_rma.h                          # OFI endpoint & RMA engine
│   └── ofi_rma_fwd.h
├── rdma_xfer.{h,cc}                       # rdma_osd: Transfers
├── rdma_pull.{h,cc}                       # rdma_osd: Pulled write orchestration
├── rdma_read_delivery.{h,cc}              # rdma_osd: Read push planning & delivery logic
├── rdma_direct_read.h                     # rdma_osd
└── rdma_direct_read_cacher.h              # rdma_osd
```

| Target | Contents | Linked into |
|---|---|---|
| `rdma_client` | `rdma_token`, `rdma_config`, `rdma_crc_fold`, `lease/client/*`, `rdma_types.h` | object files added to `ceph_common_objs`, so `libceph-common.so` |
| `rdma_transport` | `rdma_executor`, `rdma_arena`, `rdma_placement`, `cuobj/` (including `rdma_dc_target`), `ofi/`, `ofi-rma` | OSD, RGW, and direct users (NVMe-oF gateway, Ganesha). **Not** `libceph-common` |
| `rdma_osd` | `lease/osd/*`, `Transfers`, push and pull jobs, read delivery | OSD only. Depends on `rdma_transport` and `rdma_client` |

### 6.3. File Migration Table

| Existing Source File | New Source File | Target / Scope |
|---|---|---|
| `src/osd/oob_executor.h` | `src/rdma/rdma_executor.h`<br>`src/rdma/rdma_backend.h` | `rdma_transport` |
| `src/rgw/rgw_cuobj.{h,cc}` | *Eliminated* (Merged into `RDMAExecutor` and `CuObjBackend`) | `rdma_transport` |
| `src/osd/osd_cuobj.{h,cc}` | `src/rdma/cuobj/rdma_cuobj.{h,cc}` | `rdma_transport` |
| `src/common/rdma_dc_target.h` | `src/rdma/cuobj/rdma_dc_target.{h,cc}` | `rdma_transport` |
| `src/osd/osd_dc_target.{h,cc}` | *Deleted* (Replaced by `DcRegionProvider`) | `rdma_transport` |
| `src/rgw/rgw_rdma_dc_target.{h,cc}` | *Deleted* (Replaced by `DcRegionProvider`) | `rdma_transport` |
| `src/osd/oob_abandoned.h` | `src/rdma/cuobj/rdma_abandoned.h` | `rdma_transport` |
| `src/osd/osd_ofi.{h,cc}` | `src/rdma/ofi/rdma_ofi.{h,cc}` | `rdma_transport` |
| `src/common/ofi_rma.h` | `src/rdma/ofi/ofi_rma.h` | `rdma_transport` |
| `src/common/ofi_rma_fwd.h` | `src/rdma/ofi/ofi_rma_fwd.h` | `rdma_transport` |
| `src/common/oob_arena.{h,cc}` | `src/rdma/rdma_arena.{h,cc}` | `rdma_transport` (moved out of `libceph-common`) |
| `src/common/oob_config.{h,cc}` | `src/rdma/rdma_config.{h,cc}` | `rdma_client` (`libceph-common`) |
| `src/common/rdma_token.{h,cc}` | `src/rdma/rdma_token.{h,cc}` | `rdma_client` (`libceph-common`) |
| (new CRC utility) | `src/rdma/rdma_crc_fold.{h,cc}` | `rdma_client` (`libceph-common`) |
| (new Lease Client) | `src/rdma/lease/client/*` | `rdma_client` (`libceph-common`) |
| (new Lease OSD) | `src/rdma/lease/osd/*` | `rdma_osd` (OSD only) |
| `src/osd/oob_placement.{h,cc}` | `src/rdma/rdma_placement.{h,cc}` | `rdma_transport` |
| `src/osd/oob_xfer.{h,cc}` | `src/rdma/rdma_xfer.{h,cc}` | `rdma_osd` |
| `src/osd/oob_pull.{h,cc}` | `src/rdma/rdma_pull.{h,cc}` | `rdma_osd` |
| `src/osd/oob_read_delivery.{h,cc}` | `src/rdma/rdma_read_delivery.{h,cc}` | `rdma_osd` |
| `src/osd/oob_direct_read.h` | `src/rdma/rdma_direct_read.h` | `rdma_osd` |
| `src/osd/oob_direct_read_cacher.h` | `src/rdma/rdma_direct_read_cacher.h` | `rdma_osd` |

---

## 7. Migration & Integration Strategy

### 7.1. RGW Integration (Before vs. After)

RGW calls the synchronous forms directly, on its own request thread, and blocks until the transfer is done (2.1). It uses no jobs and no `Transfers`. The calls are the prototype's blocking calls under new names, with one change: each takes a budget (3.5.4) and, for a GET, gives back a `quiet_at` that RGW waits for after a failed push (3.5.8).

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

The calls need no buffer handle and no release, and the same two calls serve both transports. `allocate_buffer()` is the check that this thread can do RDMA.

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
// Bounds from timing_from(osdmap).bounds_from(now) (3.5.4).
ceph::buffer::list in;
ssize_t r = ceph::rdma::RDMAExecutor::rdma_pull(
    key, rdma_descr, ceph::rdma::linear_plan(remote_offset, size), &in,
    rdma_bounds);
if (r != static_cast<ssize_t>(size)) {
  // -ENOMEM: the arena filled since the probe (503). -ETIMEDOUT: the budget
  // ran out. Otherwise failed. A pull writes nothing in the client's
  // window, so there is nothing to fence (3.5.8).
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
ceph::rdma::rdma_completion completion;
ssize_t r = ceph::rdma::RDMAExecutor::rdma_push(
    key, rdma_token, ceph::rdma::linear_plan(0, rdma_buf_offset), out,
    rdma_bounds, &completion);
if (r < 0) {
  auto quiet_at = ceph::rdma::lease::quiet_at_from_backend(completion);
  auto quiet = ceph::rdma::lease::quiet_create([y]() { resume(y); });
  ceph::rdma::lease::hold_until(sched, quiet_at, quiet); // common hold API (3.5.8)
}
rdma_buf = {};                             // the destructor in rgw_rest_s3.cc:407 goes
```

The PUT's probe costs one arena allocation and free for each PUT. It cannot be left out: whether the PUT is staged or declined is decided at `rgw_op.cc:5923-5934`, before the PUT archives a Swift version or reserves a notification, and a PUT without a body that is declined must be declined there, while the client's window is still untouched. The probe is the question "can this thread do RDMA for this token, and is there room" that `is_available()` answers there today; `rdma_pull()` takes its own buffer later, and returns `-ENOMEM` if the arena filled in between (503, as `rgw_op.cc:5957` does now).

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
The arguments and the result are the same, but `plan` and `data` have swapped places, so that the push and pull calls take their arguments in the same order (key, token, plan, data or out, budget, started). The executor is now found from the token inside `RDMAExecutor`, not through a pointer that every planner carries. A planner asks `RDMAExecutor::handles(token)` (3.2) and stores only the token. A job that a `Transfers` worker runs does not call the synchronous form. Its `start()` calls `rdma_push_async()` with the job's bounds and a callback, and the worker's loop polls (11.3, 11.4).

---

## 8. Summary of Benefits

1. **Elimination of Duplicate Code**: Merges ~2,000 lines of redundant initialization, buffer management, and descriptor parsing between OSD and RGW. `OSDCuObj` and `RGWCuObjServer` become one `CuObjBackend`; the per-buffer `RDMABufEntry` and `BufEntry` go: no buffer has a registration of its own (3.7).
2. **Transparent Multi-Client Libfabric Support**: RGW, NVMeGW, and CephFS immediately gain multi-provider RDMA capabilities (`verbs`, `uet`, `efa`, `tcp`) without custom transport code.
3. **Decoupled Architecture**: Callers in OSD and Client domains interact solely with `RDMAExecutor` using one operation for each direction (`rdma_push` and `rdma_pull`, with synchronous forms), completely insulated from driver and transport changes.
4. **Clean Codebase Organization**: All RDMA-related code is cleanly contained in `src/rdma/` with strict separation between common logic and backend plugins (`src/rdma/cuobj/`, `src/rdma/ofi/`).
5. **One Core, Three Drivers**: The executor has one asynchronous core. The classic OSD drives it from a `Transfers` worker, which keeps several transfers in flight and takes no cap that makes a job fail because the backend is busy (11.4); Crimson drives it from a per-shard poller that sleeps on the thread's wait fds and gets a future (11.5); RGW and an inline OSD job drive it through the synchronous wrappers and need no jobs and no worker threads. The backends own the wait policy and the executor sleeps on one epoll set for each thread, so a wait suits the transport and wakes only the thread that has work (3.6).
6. **One Deadline Rule for Every Caller**: Every transfer has a finite budget, and the abandoned-plan, delayed-release and retry-budget machinery serves the OSD and RGW alike (3.5.4, 3.5.5). RGW gains the OSD's better enforcement of a deadline, and has one library path (an async handle and a poll) in place of two.
7. **Crimson Can Start Transfers**: The executor needs nothing from `Transfers` or from a thread of its own, so a Crimson reactor starts a transfer, goes on with other requests, and is told when it ends (11.5, 11.6). Crimson no longer has to decline every delivery.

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
| `src/osd/CMakeLists.txt` | +22 / -0 | Directly compiles `oob_placement.cc`, `oob_read_delivery.cc`, `oob_xfer.cc`, `osd_cuobj.cc`, `osd_dc_target.cc`, `osd_ofi.cc`, `oob_pull.cc`, and links `ofi_rma`. | **Decouple OSD build from RDMA backends.** Remove all OOB/RDMA backend source files and transport libraries (`ofi_rma`). Add single target dependency: `target_link_libraries(osd PRIVATE rdma)`. The cuObjServer 2.1 version check of 3.4.1 moves with the cuObject sources into `src/rdma/CMakeLists.txt`. | `src/rdma/CMakeLists.txt` |
| `src/osd/OSD.h` | +106 / -1 | Declares `OSDCuObj* cuobj`, `bool oob_cuobj_transfer_threads`, `vector<unique_ptr<OSDOobExecutor>> oob_executors`, `OSDOobExecutor* oob_lender`, `Arena oob_arena`, `Transfers oob_xfer`, and routing methods (`oob_executor_for`, `oob_puller_for`, `oob_gather_executor`, `oob_runs_inline`). | **Remove all executor and backend members.** `OSDService` drops all transport pointers and routing containers. Forward gather window and executor queries to `RDMAExecutor` static methods; `oob_runs_inline()` takes a token in place of an executor pointer. | `src/rdma/rdma_executor.h` |
| `src/osd/OSD.cc` | +436 / -10 | 1. `OSD::init()` (~130 lines): parses config, resolves RDMA IP/GID, creates `Arena`, instantiates `OSDCuObj` / `OSDOfi`, configures gather windows, and starts `Transfers` threads.<br>2. `OSD::shutdown()`: drains and stops transfers and quiesces executors.<br>3. `OSDService`: implements routing lookup loops and admin socket hooks. | **Replace with single static calls.**<br>1. Replace lines 4310–4440 in `OSD::init()` with single call `RDMAExecutor::init(cct, Role::OSD, fallback_ip, alert)`.<br>2. Replace `OSD::shutdown()` teardown with `RDMAExecutor::shutdown()`.<br>3. Remove all dispatch helper loops from `OSDService`. Delegate admin socket commands to `RDMAExecutor::dump_stats()`. | `src/rdma/rdma_executor.cc`<br>`src/rdma/rdma_config.cc`<br>`src/rdma/rdma_xfer.cc` |
| `src/osd/OSDMap.cc` | +23 / -0 | Validates pool delivery lease and drain bounds (`DEFAULT_RDMA_DELIVERY_LEASE`, `MAX_RDMA_DELIVERY_LEASE`, etc.) during map decode and health checks. | **Maintain clean transport-agnostic logic.** No changes required beyond updating comments to reference `RDMAExecutor`. | *N/A (OSD core)* |
| `src/osd/osd_types.h` / `src/osd/osd_types.cc` | +116 / -3 | Defines `pool_opts_t::RDMA_DELIVERY_LEASE` & `RDMA_DELIVERY_DRAIN` keys, constants, and helper methods. | **Maintain clean transport-agnostic definitions.** Update comments to describe generic timing bounds enforced by `RDMAExecutor`. | *N/A (OSD core)* |
| `src/osd/OpRequest.h` / `src/osd/OpRequest.cc` | +102 / -0 | Context initialization for incoming RDMA operations: stores `oob_pulled`, `std::shared_ptr<pull_set> oob_pull`, `oob_pull_waits`, `oob_throttle`, `oob_push_started`. | **Standardize naming.** Rename `oob_pulled` $\rightarrow$ `rdma_pulled`, `oob_pull` $\rightarrow$ `rdma_pull` (`std::shared_ptr<ceph::rdma::pull_set>`), `oob_throttle` $\rightarrow$ `rdma_throttle`. Tracking remains strictly transport-agnostic. | `src/rdma/rdma_pull.h`<br>`src/rdma/rdma_types.h` |
| `src/osd/PGBackend.h` | +23 / -1 | Adds `objects_read_local_into()` (direct BlueStore-to-memory read via `iovec`) and `into_arena` flag on `objects_read_async()`. | **Keep zero-copy backend interface.** Rename `into_arena` $\rightarrow$ `into_rdma_arena` / `zero_copy_read`. Completely transport-agnostic. | *N/A (PG backend interface)* |
| `src/osd/ReplicatedBackend.h` / `.cc` | +24 / -2 | Implements `objects_read_local_into()` by calling `ObjectStore::read_into()`. | **Maintain implementation.** Keep direct read method forwarder to ObjectStore. Completely transport-agnostic. | *N/A (Replicated backend)* |
| `src/osd/PrimaryLogPG.h` | +213 / -0 | Declares: `deliver_oob_prepare`, `deliver_oob`, `oob_read_declined`, `oob_direct_read_buffer`, `oob_read_into_arena`, `pull_oob_payloads`, `oob_pull_holds` map, `hold_for_oob_pull`, `park_for_oob_pull`, `rdma_push_fences`, `oob_read_kick`, `oob_pull_kick`. | **Encapsulate & streamline declarations.**<br>1. Replace manual direct read helpers with `ceph::rdma::prepare_direct_read()`.<br>2. Replace `oob_pull_holds` container with `std::unique_ptr<ceph::rdma::pull_hold_manager>`.<br>3. Rename methods `deliver_oob` $\rightarrow$ `deliver_rdma`, `pull_oob_payloads` $\rightarrow$ `pull_rdma_payloads`, `oob_read_fences` $\rightarrow$ `rdma_push_fences`, and kick hooks $\rightarrow$ `rdma_push_kick`, `rdma_pull_kick`. | `src/rdma/rdma_pull.h`<br>`src/rdma/rdma_read_delivery.h` |
| `src/osd/PrimaryLogPG.cc` | +1190 / -65 | 1. Direct read preparation & layout calculation (~150 lines).<br>2. Read push preparation, execution, and fencing (~350 lines).<br>3. Pulled write coordination, hold map management, and parking (~400 lines).<br>4. EC gather window synchronization and token passing (~150 lines). | **Major Encapsulation & Code Reduction:**<br>1. Move Direct Read layout and buffer acquisition (~150 lines) into `prepare_direct_read()` in `src/rdma/rdma_read_delivery.cc`.<br>2. Move Pulled Write Hold queue management (~150 lines) into `class pull_hold_manager` in `src/rdma/rdma_pull.cc`.<br>3. Replace all `osd->oob_executor_for()` calls. The data transfers (`execute_plan`, `execute_pull`) are made only by the job classes, which call static `RDMAExecutor::rdma_push_async()` / `RDMAExecutor::rdma_pull_async()` (2.1, 15.2). The planning query becomes the token-keyed `RDMAExecutor::handles(token)`, and no plan keeps an executor pointer (`read_push.exec`, `pull_op.exec` and `gather.exec` go). `stages_from_arena` is removed, and its callers act as if it returned true (3.4.3). | `src/rdma/rdma_read_delivery.cc`<br>`src/rdma/rdma_pull.cc`<br>`src/rdma/rdma_executor.cc` |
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

`inline_only()` is a constraint of the thread, not a choice of the caller's. cuObject keeps one channel for each thread, so a backend that keeps its transfers on the op threads makes its jobs inline (`runs_inline(token)`, keyed by the token like `handles()`, in place of `runs_inline(exec)`); a pull also runs inline when the request is run by a coroutine (`env.here`, `oob_pull.h:341-343`, `oob_pull.cc:494-497`). The caps of the prototype did not bound inline jobs (the comment at `oob_xfer.cc:167`), because an inline job takes no queue slot, and the design removes the caps (11.4).

### 11.4. The Worker Loop

`Transfers::worker()` (`oob_xfer.cc:238-287`) takes one job, runs it to the end, and goes back to the queue. The new loop takes every job in its inbox, polls, and waits only when it has nothing in flight and nothing to start. While it has work in flight it sleeps in `rdma_wait()` on the thread's epoll fd (3.6.3), where `submit()` can wake it.

**The queue is split: one inbox for each worker.** Today all workers take from one `queue`, and a worker holds one job, so a free worker takes the next job and the work spreads by itself. That stops being true here. A worker now takes *every* waiting job and puts it in its own thread-local executor queue (3.2.3), from which no other thread can take it (2.4, rule 7). With the shared queue, the worker that wakes first would take the whole backlog and the other workers would find it empty. So `Transfers` keeps one inbox for each worker, and `submit()` chooses the inbox:

```cpp
// in submit(), under `lock`, for a job that is not inline
const unsigned w = next_worker++ % nthreads;           // round-robin
workers[w].inbox.push_back({std::move(job), now});
workers[w].cond.notify_one();
if (workers[w].in_wait.load(std::memory_order_acquire))   // the worker is in rdma_wait(): the cond does not reach it
  RDMAExecutor::rdma_wake(workers[w].handle);             // a write to its wake_fd (3.6.3); no syscall if it is running
```

`workers[w].handle` is the `thread_handle` that the worker took on its own thread (`rdma_thread_handle()`). `in_wait` is set by the worker around the `rdma_wait()` call below, so a worker that is running pays nothing. The `cond` stays for the idle case (step 4 of the loop).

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
      // 5. work in flight: wait as the backends advise (3.6). A job that arrives, and a stop,
      //    end the wait through the thread's wake fd (submit() and stop() call rdma_wake()),
      //    so there is no cap.
      l.unlock();
      w.in_wait.store(true, std::memory_order_release);
      if (!w.inbox_nonempty_or_stop())                   // re-check after publishing in_wait: no lost wake-up
        RDMAExecutor::rdma_wait();
      w.in_wait.store(false, std::memory_order_relaxed);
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
| Heartbeat | `thread_grace` covers one whole transfer (`oob_xfer.cc:268-271`) | The worker resets it every loop iteration. `rdma_poll()` never blocks, and `rdma_wait()` is bounded by the earliest `land_by` and by what the backends advise (at most 1 ms for libfabric, or 50 us for a provider with no fd; for cuObject, an fd wait bounded by the limits), so the grace has to cover one pass, the callbacks in it, and one wait. A worker is woken at once by a new job or a stop |
| `push_lat`, `pull_lat` | `run()` start to end | `start()` to `finished()`. Queue time inside the executor is now part of it |
| Waiting for a job | The worker blocks on the queue's `cond` between jobs | The worker sleeps on its epoll fd while it has work in flight, and `submit()` and `stop()` wake it with `rdma_wake()`. `JOB_POLL_CAP` is **removed**, which also removes the 50 us poll of a busy worker |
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
        W->>E: rdma_wait()
        E->>B: wait_hint(), wait_fd(), arm_wait(): spin, sleep, or epoll on the thread's fds and wake_fd
    end
    W->>Op: (sink) reply sent, PGRdmaPushKick queued
```

### 11.5. Crimson OSD: Poller and Initialisation

Crimson never starts a transfer today: every reply declines its deliveries (`decline_rdma_deliveries()`, `src/crimson/osd/osd_operations/client_request.cc:30-40`). With the asynchronous executor it can start them, and the executor needs nothing from `Transfers`, which Crimson does not build (`oob_xfer.h:18`, `:183`).

The core `src/rdma/` library must not link seastar, because the classic OSD and RGW do not. The seastar part is a small adapter in `src/crimson/osd/`. It has **two** pollers, which are independent: a loop on every shard that polls the shard's own initiators and backends, and the target poller, on `target_shard` only (3.4.4.10).

**The shard poller: a private epoll for each wait fd.** An earlier version of this design registered a `seastar::pollfn` on every reactor (`shard_pollfn`, with `poll()`, `pure_poll()` and `try_enter_interrupt_mode()`). It is **removed**: a `pollfn` is called on every reactor iteration, and `try_enter_interrupt_mode()` had to answer "no" while a transfer was in flight, because nothing could wake a sleeping reactor from the NIC (F12). That is the 100% utilisation of 16.3, risk 7. Later versions gave seastar the thread's epoll fd, and then a dup of each library fd. Both met the same fact of seastar (F4): a `pollable_fd` owns its fd and cannot be destroyed with a `readable()` outstanding, so a library's fd cannot be given to it, and a watch could not end once the library had closed the fd. **A shard has no epoll set for the thread.** The executor tells a watcher (`fd_watcher`, 3.2) about every fd that can say "this shard's transfer may have finished": the CQ fd of each initiator and the completion fd of the channel. For each, the poller makes an `FdWatch`: **a small epoll of our own that holds the library's fd and an eventfd of ours**. Seastar is given that epoll fd, which is ours to give, and nothing else. One timer carries the bounds (F4, F13):

```cpp
// src/crimson/osd/rdma_fd_watch.h
class FdWatch {
  seastar::file_desc    _stop_fd;  // an eventfd, made here, in the epoll below. stop() writes it, nobody reads it
  seastar::pollable_fd  _ep;       // the private epoll fd, made here: seastar owns it and closes it
  bool                  _stopping = false;     // set and read on the shard: a plain bool
  static seastar::file_desc make_ep(int libfd, int stopfd) {
    auto ep = seastar::file_desc::epoll_create(EPOLL_CLOEXEC);
    for (int fd : {libfd, stopfd}) {             // level-triggered
      epoll_event e{EPOLLIN, {.fd = fd}};
      seastar::throw_system_error_on(::epoll_ctl(ep.get(), EPOLL_CTL_ADD, fd, &e) == -1, "epoll_ctl");
    }
    return ep;
  }
public:
  explicit FdWatch(int libfd)      // libfd is registered, not wrapped, not dup'd, and never closed here
    : _stop_fd(seastar::file_desc::eventfd(0, EFD_CLOEXEC | EFD_NONBLOCK)),
      _ep(make_ep(libfd, _stop_fd.get())) {}
  seastar::future<> readable() { return _ep.readable(); }   // the library fd is readable, or stop() was called
  bool stopping() const { return _stopping; }
  void stop() { _stopping = true; ::eventfd_write(_stop_fd.get(), 1); }
};

// src/crimson/osd/rdma_poller.{h,cc}, one ShardPoller on each shard
class ShardPoller final : public RDMAExecutor::fd_watcher {
  std::map<int, std::shared_ptr<FdWatch>> _watches;     // live watches, by the library's fd number
  seastar::timer<seastar::steady_clock_type> _bound;    // the earliest bound of 3.6.2, or "now" (F13)
  seastar::condition_variable _work;                    // broadcast by the work hook, and by remove()
  seastar::gate _gate;                                  // the fd loops, for stop()
  bool _stopping = false;

  void add(int fd) override {                           // from rdma_wait_budget(), on this shard
    auto w = std::make_shared<FdWatch>(fd);
    _watches[fd] = w;
    (void)fd_loop(w);                                   // the loop holds its own reference
  }
  void remove(int fd) override {                        // BEFORE the owner closes fd (rdma_wait_fd_closing())
    auto it = _watches.find(fd);
    if (it == _watches.end()) return;
    it->second->stop();                                 // flag, then the eventfd. Does not wait
    _watches.erase(it);                                 // a new fd with this number gets a new watch
    _work.broadcast();                                  // a loop that is parked below must see the flag too
  }

  seastar::future<> fd_loop(std::shared_ptr<FdWatch> w) {   // one loop for each library fd
    auto hold = _gate.hold();
    while (!w->stopping()) {
      if (!RDMAExecutor::rdma_has_work()) { co_await _work.wait(); continue; }   // parked: no readable() outstanding
      if (RDMAExecutor::rdma_wait_budget() == 0ns) {    // arm_wait() before every wait (F1). 0ns: events pending, or a spin
        service(); co_await seastar::yield(); continue;
      }
      co_await w->readable();                           // the one outstanding readable() of this watch
      if (w->stopping()) break;                         // the stop wins. Otherwise the library fd is readable:
      service();                                        // no epoll_wait is needed to find out
    }
  }                                                     // the watch is destroyed here, with no readable() outstanding

  void service() {                                      // any wake: an fd, the timer or the work hook
    RDMAExecutor::rdma_poll();
    const auto t = RDMAExecutor::rdma_wait_budget();    // arm_wait() (F1), and add() for a new fd
    if (RDMAExecutor::rdma_has_work()) _bound.rearm(seastar::steady_clock_type::now() + t);   // 0ns: the next iteration
    else                                _bound.cancel();
  }
public:
  void on_queued() { _work.broadcast(); _bound.rearm(seastar::steady_clock_type::now()); }   // the work hook
  seastar::future<> start();    // _bound.set_callback(service); rdma_set_fd_watcher(this); rdma_set_work_hook(on_queued)
  seastar::future<> stop();
};
```

- **Who owns what.** Seastar closes what it is given (F4), so it is given only what is ours: the private epoll fd. The library's fd stays the library's: libfabric closes a CQ's with `fi_close(cq)`, and `cuObjServer` owns a channel's, which the caller never closes (F3). It is registered in the private epoll and nowhere else: no dup and no `pollable_fd` of its own. The eventfd and the epoll fd are closed with the `FdWatch`.
- **One wake, no second `epoll_wait`.** The private epoll is readable when the library's fd is, or when the eventfd is. After a wake the loop reads the flag. If it is clear, the library's fd is the cause, and the loop runs `service()` without calling `epoll_wait` itself. If the flag is set, the loop ends. A wake that finds nothing to do costs one `rdma_poll()`, which allows a pass with nothing to do. The registrations are level-triggered, so a backend's `poll()` must drain its fd before the loop waits again, as in 3.6.3: libfabric reads the CQ, and cuObject calls `processCompletions()` until it returns less than `max` (F3). The eventfd is never read, so it stays readable and the stop is never missed.
- **Two levels of nesting.** The reactor's epoll holds the private epoll, which holds the library's fd, against the kernel limit of 5 (`epoll_ctl(2)`). The one exception is a `tcp` CQ, whose fd is itself an epoll fd (F8): three levels, and `tcp` is a test provider.
- **One `readable()` for each watch**, awaited by that watch's loop, so the rule of F4 (no second `readable()` while one is outstanding) holds with no code that keeps a future between calls. A loop does not wait while the thread has no work: it parks on `_work`, with no `readable()` outstanding, so a library fd that is readable with nothing to drain (a late completion that nobody waits for) does not wake the shard.
- **`rdma_wait_budget()` before every `readable()`**, so `fi_trywait()` has succeeded since the last drain (F1). If it returns `0ns` (events pending, or a `spin` advice) the loop runs `service()` and yields, and so other tasks get their turn.
- **Retiring a watch** (a cut-off reset, 3.4.4.9; a channel freed; `stop()`). The backend calls `rdma_wait_fd_closing(fd)` first (3.2), which calls `remove(fd)`. `remove()` sets the flag, writes the eventfd, drops the watch from the map and broadcasts `_work`. **It does not wait for the loop**, so the backend closes the fd straight after (`fi_close(cq)`, `freeChannelId()`), and the buffers of F11 return when it says. That is safe in either order, because the loop never touches the library's fd: closing it drops its registration from the private epoll (nothing else refers to the same open file), and if the provider kept the file open, the extra wake ends in the flag. The loop wakes on the eventfd, sees the flag and returns. Its last reference goes, and the `pollable_fd` is destroyed with its `readable()` already complete, which is safe on all three backends (F4). Only the private epoll fd and the eventfd outlive the close, and for a short time. A new CQ that gets the number of the old one gets a new watch, because the old one has left the map.
- **`service()` is the one pass**, run by whichever wake comes first: `rdma_poll()`, then `rdma_wait_budget()`, which does `arm_wait()` for every backend with work and calls `add()` for an fd that is new. `t` is the bound of the timer, a `seastar::timer<steady_clock_type>` and not `lowres_clock` (F13). `0ns` arms it for now, which runs on the next reactor iteration. The timer is the only wake for a backend that has no fd (a libfabric provider without a wait object), and for it the shard wakes at the `sleep` of `wait_hint()`.
- **The work hook** is `rdma_set_work_hook()`, thread-local, called from **every** queue call on the reactor thread (so it may touch seastar objects). It broadcasts `_work` and arms the timer for now. A request queued while the shard sleeps on an fd, with another transfer in flight, therefore starts on the next iteration and not at the next wake. It replaces `try_enter_interrupt_mode()`.
- **No wake fd.** Nothing queues from another thread under Crimson (there is no `Transfers`), and `stop()` runs on the shard, so the shard has no `wake_fd` and no `rdma_wake()`.
- **What this changes for Crimson.** A shard with transfers in flight **sleeps in the reactor** until one of its own CQ fds, its own cuObject channel fd, the work hook or the earliest bound wakes it, so the 100% utilisation of 16.3 risk 7 goes away for both backends. A cuObject shard always has an fd (cuObjServer 2.1 or newer is required, 3.4.1).
- `seastar::reactor::poller::simple()` is still not used for this: it builds a `simple_pollfn<false>`, whose `try_enter_interrupt_mode()` is always false (`poll.hh:47-57,65`), so a reactor with it registered would never sleep, even with nothing in flight. That is what the SPDK poller does (`spdk_nvme_io.cc:248`).
- **The target poller** (3.4.4.10) is **not part of this loop.** `TargetPoller` runs on `target_shard` beside it, in `fd_loop()` for `FD` mode or from a periodic `seastar::timer<steady_clock_type>` for `TIMED` mode, and `start()` creates it there only if `ofi_rma_target_mode()` is not `NONE`. The library's own thread is not made under Crimson (`cfg.progress_thread` false).
- `start()` calls `RDMAExecutor::init()` once, from one shard, with `Role::OSD`, **no `Transfers`** (`InitOptions::transfers = false`) and `target_shard`, and then runs `invoke_on_all()` to call `attach_thread(shard_services.get_cct())` and to start the `ShardPoller` on each shard, which sets the fd watcher and the work hook (a shard that has an fd watcher has no epoll fd and no wake fd, 3.6.3). `start()` passes `dedicated_threads = smp::count`, the number of I/O reactors, so that `init()` does `ceph_assert(smp::count <= oob_rdma_max_endpoints)` (default 16): **a Crimson OSD with more I/O reactors than the limit stops during initialisation**, and the operator raises `oob_rdma_max_endpoints` (or lowers the reactor count). Each shard takes its endpoint (a cuObject DCI channel or a libfabric initiator) in `attach_thread()`, and keeps it. So no shard can find the limit reached later, and `thread_can_transfer()` is true on every shard. Another thread of the process that transfers (a seastar `alien` thread) has to lease one of the endpoints that remain (16.3, risk 6).
- `stop()` stops the jobs from queueing, then waits until `rdma_has_work()` is false while the fd loops and the timer go on polling (bounded: every transfer ends by its `land_by`). It then sets `_stopping`, cancels the timer, calls `stop()` on every watch, broadcasts `_work` and closes the gate, which waits for every loop to return. Each watch is destroyed with no `readable()` outstanding, so the library's fds can then be closed (`drain_thread()` finds nothing left and only releases the endpoint). The target poller is stopped after that (`stop()` writes its eventfd and ends `fd_loop()`, 3.4.4.10). The shard does not call `drain_thread()` to wait, because that would block the reactor in `rdma_wait()`.

**`CephContext` under Crimson (read from source, not built).** The executor takes a `CephContext*` in `init()`, and its backends keep it (`s_cct`, `CuObjBackend::m_cct`, `OfiBackend::cct`). Under `WITH_CRIMSON` that name is a different class:

- `common_fwd.h` maps `CephContext` to `crimson::common::CephContext`, a shim (`ceph_context.h:74-102`) with `_conf` (the shard's `ConfigProxy`), the perf counters collection, `random()` and `get_module_type()`. It has no `_log`, no `get_set_uid()`, no heartbeat map and no admin socket. Its `ConfigProxy` is a per-shard `sharded<>` service: `local_conf()` is valid only on a reactor, so a library thread (an `ofi-rma` progress thread, a cuObject callback) must not use it. `cutoff_close_hook` in `osd_ofi.cc` does exactly that: it captures `cct` and reads `_conf` from whichever thread cuts a write off, which can be the library's `progress_thread`.
- `dout` under Crimson ignores `cct` and writes to the seastar logger (`dout.h:137-150`), so `dout_context cct` code compiles unchanged and logs elsewhere.
- `LogChannelRef` is `std::shared_ptr<::LogChannel>` in classic and a different type, `crimson::LogChannel` (a `seastar::lw_shared_ptr`, `crimson/common/logclient.h`), in Crimson. The `clog` argument of `init()` cannot be passed as it is.
- `g_ceph_context` is not set in `crimson-osd`. Only `AlienStore::start()` sets it (`alien_store.cc:97`), to a real classic context made for BlueStore's threads, and only when BlueStore is built. It must not be relied on.
- `oob_config.cc` and `oob_arena.cc` are in `src/common/CMakeLists.txt` but not in `crimson-common`, and `oob_config.h:175` already says that Crimson builds the options without `oob_config.cc`. No `rdma`, `oob`, `osd_ofi` or `osd_cuobj` source is in any Crimson CMake list. `src/rdma/` is built for both classic and Crimson, so it needs its own Crimson target whatever is chosen.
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
- **Inter-OSD gather buffers are owned by the `ReadOp`, not by the op** (3.7.3). The Crimson primary allocates a gather buffer (`allocate_buffer(…, "", true)`) from `ReadPipeline::do_read_op()`, which is shared code. An interval change does not free it unless the `ReadOp` is destroyed, and `ECBackend::on_actingset_changed()` is empty in Crimson today (`ec_backend.h:44`). It must call `read_pipeline.on_change()`, for `same_primary` true and false, and `PG::stop()` already reaches it with `false`. That destroys each `ReadOp`, and the destructor of `gather_buffers_t` calls `buffer_rdma_complete(b, sent_at + A)` for every buffer not yet declared complete (3.7.3). A retried read allocates a new buffer, and the first RDMA ends by its own `land_by` or is cut off. **What the awaiting op sees.** The completion holds a `seastar::promise` (`ec_backend.cc:69`), and destroying the `ReadOp` destroys it unfulfilled, so the read's future fails with `broken_promise`. Crimson copes with that, by reading the code (not yet run): `PeeringState::start_peering_interval()` sets `same_interval_since` before it calls `PG::on_change()`, and `PG::stop()` sets `stopping` before it calls `on_actingset_changed(false)`, so the op's `IOInterruptCondition` is already true. When the coroutine resumes, `awaiter::await_resume()` (`coroutine.h:220`) checks it first and discards the failed future, so the op gets `actingset_changed` (or `system_shutdown_exception`) and never sees the `broken_promise`. `with_pg_process()` turns that into a clean exit, and `PG::on_change()` has requeued the request if the OSD is still primary, or dropped it if not (`pg.cc:1725-1731`). No RDMA cleanup depends on this: it is done by the destructor above.

**Missing code in Crimson today.** `ECBackend::on_actingset_changed()` is an empty function (`ec_backend.h:44`), so no `ReadOp` is destroyed on an interval change or PG stop. The gather buffers stay held, and the read waits for its replies. The design is not complete without the call to `read_pipeline.on_change()` above, and it has to be added before Crimson lends a gather buffer.

**To validate, with the integration tests.** The reading above is not a substitute for running it. The design has to be validated by the integration tests (16.2, tests (a) to (e) of the Crimson interruption tests), on a Crimson OSD with the call added: an interval change and a PG stop with a gather in flight and a push in flight, checking that the op ends with an interruption and not `broken_promise`, that the order of destruction at PG stop is safe (the `ReadOp`s and their buffers against the Arena and the executor), and that no buffer is reused before `sent_at + A`. Crimson also cannot lend a gather buffer until the OSD lease and heartbeat-stamp work of `rdma-lease-and-fencing.md` (3.13, Crimson note) exists, because an OSD with no usable clock sample for a peer sends that peer no descriptor.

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

**Three sinks** replace the completion paths:

| Sink | Replaces | `done()` does |
|---|---|---|
| `client_read_sink` | The tail of `push_job::finish()` | `join->finish(p, result)`, with `p` the `read_push` minus its payload (op index, sparse extents, requested checksums), which runs `finish_op()` for that op and drops a reference on `rdma_push_results` (`oob_reply`). The last reference sends the `MOSDOpReply`. |
| `ec_sub_read_sink` | The tail of `sub_read_push_job::run()` and `decline()` | Sets `push_declined` (or `FLAG_DECLINED` in the `rdma_result_t` of `message-rdma-design.md`). If every byte was placed, fills `pushed` and `pushed_crc`, clears `buffers_read`, and sets `FLAG_LANDED`. Then calls `send(reply)`. |
| `forwarded_client_sink` | Shard pushing into a forwarded client window (MSG flow 2) | Fills `rdma_result_t` with CRC ranges and `FLAG_LANDED` on clean push, and replies to the primary. |

Both sinks already run on the thread that completed the push (a `Transfers` thread, or the submitting thread when `inline_only()`), so no thread hand-off is added.

**Submission.** `submit_pushes()` loops over several jobs for one reply and returns `handed_off`. The EC path submits one job from `_handle_message` and calls `job->expire(r)` itself when `submit()` refuses it. A small `submit_one(job)` helper, used by both, keeps the refusal handling in one place; `submit_pushes()` calls it in its loop.

### 13.3. What stays outside the job

| Concern | Where it lives | Why |
|---|---|---|
| Plan construction (`plan_read_push`: linear, sparse, EC-direct) | The client read path, under the PG lock | Only client reads have sparse and EC-direct plans |
| Checksums | The sink's `done()` | The job does not need to know whether the result carries crc32c over the whole payload (EC) or per-range crc64nvme/crc32c (client). Both are computed on the completing thread, as today |
| Join over several ops, the read fence, `hand_off()` | `rdma_push_results` and `PrimaryLogPG` | The EC path has no work left after submitting, so it needs none of it |
| The reply object and its reference | The sink | `oob_reply` is tied to `MOSDOpReply` (`claim_ops`, `set_oob_results`) |

**RGW is not a sink.** The job exists to carry timing bounds, to hand the transfer to a worker thread, and to deliver the outcome to a sink. RGW needs none of these: it computes its own budget, it blocks on its own request thread, and it has nothing to report to except its caller. RGW therefore calls `RDMAExecutor::rdma_push()` and `RDMAExecutor::rdma_pull()` directly (2.1). Crimson has its own job classes, which await a future (11.6). `Transfers` and the classic job classes are created and used only when `Role::OSD` is given to `init()` with `transfers` true (4.1).

### 13.4. Challenges

1. **One result, two wire shapes.** `oob_result_t` flags and `push_declined`/`pushed` both reduce to *none placed / partly placed / all placed*, plus *started*. The sinks map this; the mapping is a few lines each. Once `ECSubReadReply` carries `rdma_result_t`, the two shapes are the same type, and `ec_sub_read_sink` shrinks.
2. **`LANDED` is set on both paths.** The prototype set it for client reads only, from `delivery_complete()`; the EC path did not read it and relied on `window_sync()` plus the crc check. Since every backend promises delivery-complete writes (3.4.2), the common job reports every placed op as landed to both sinks. The primary uses it (3.7.3) to decide whether the gathered buffer was written in full, and so whether it is checked and used in place or the shard's reply is treated as bad.
3. **Extent layout in the EC reply.** `rdma_result_t` has ranges in window space and a crc, but no object name or object offset. A shard can return fewer extents than requested (short read, error on one object), so the primary cannot always rebuild the layout from the ranges alone. `ec_sub_read_sink` therefore keeps the `pushed` extent map in the reply; this is a property of the sink and not of the job.
4. **Data ownership.** `sub_read_push.all` shares buffers with `reply->buffers_read`, because the reply needs them for its inline fallback. `read_push.payload` is a separate bufferlist. In the common job the job holds one reference; the sink holds whatever it must clear on success (for EC, `buffers_read`).
5. **Logging and `dump()`.** The client job logs the object name; the EC job logs `pgid` and `tid` captured when the job was created (the reply's `pgid` names the primary, not this shard). The sink provides `dump()` fields; the job prints the common ones. A partial placement is logged at level 0 in `push_job::run()` and level 10 in `sub_read_push_job::run()`; pick one.
6. **Destructor.** Both classes finish "not started" from the destructor today. With sinks, the destructor calls `done({-ECANCELED})` if the job did not finish, and for the EC sink that sends the reply from a destructor, as now. A job on a worker is destroyed by the worker after `rdma_poll()` has returned (11.4), never from inside the executor's callback.
7. **Statistics.** `Transfers` has push and pull latency counters only, so client and EC pushes already share `push_lat`. On a worker the latency is `start()` to the callback, so it includes the time the request waited in the executor's queue (11.4). If EC gather traffic should be reported separately, the job needs a `kind` tag.
8. **Tests.** `test_ec_gather.cc` constructs `sub_read_push_job` and the reply directly; it moves to constructing the job with an `ec_sub_read_sink`. Client tests change in the same way.

### 13.5. Follow-up work: `pull_job`

This section covers the Write push only. The same unification is needed for the Pull side, because `ECSubWrite`, `MOSDRepOp` and `MOSDPGPush` will use RDMA Read in the opposite direction (`message-rdma-design.md`; `rdma-lease-and-fencing.md` 3.13 lists the lender and receiver per message): the peer reads the sender's staging memory instead of the sender writing into the peer's.

`pull_job` differs from `push_job` in ways that a common interface must allow for:

| | Push | Pull |
|---|---|---|
| Granularity | One job per op | One job per request (`pull_op` vector, sequential) |
| Failure | Independent per op; failed op goes inline | All-or-nothing; remaining pulls abort |
| Fallback | Data in the reply | `-EOPNOTSUPP` means nothing was read and the sender resends inline; `-EIO` is a failed read |
| Result flags | `DECLINED`, `LANDED` | Neither: a pull only reads, so it needs no fence after a reply |
| Sink | Reply, then push fence kick | Settles the `pull_set`, then pull kick |
| Data lands in | Remote memory | Local arena buffers (`take()`), with crc computed as bytes arrive |
| Completion call | `buffer_rdma_complete(b, outcome)` | Success or `-EOPNOTSUPP` is `outcome_t::CLEAN` (marks on RUDI only); error is `outcome_t::FAILED` |

---

## 14. The Unified Memory Allocator

> **Status: proposed. Not yet validated by measurement.** The verifications are in 3.7.6 and in section 11 of `memory-pool.md`.

This section replaces the earlier proposal to give each remotely accessible buffer its own registration and to cache registered buffers. That proposal is dropped, together with the gather windows it was to replace.

**One allocator serves every buffer.** The Arena of `memory-pool.md` is a pool cut into regions. It serves the local buffers (staging, pull targets, BlueStore read targets, RGW buffers) and the buffers that a peer reads or writes by RDMA (the EC gather buffer). The unit of remote key management is the **region**, not the buffer, and a key is replaced by a background thread once a region that held peer buffers is finished with. There are no gather windows, no per-buffer registration, no cache of registered buffers, no revoke call and no buffer quarantine.

The design is in `memory-pool.md`. How the RDMA layer uses it is in 3.7, and this section is the index:

| Topic | Where |
|---|---|
| The allocator: regions, the state machine, the bitmaps, thread modes, the re-key worker, configuration, statistics, the rules for callers | `memory-pool.md` |
| Why a late write cannot corrupt a reused buffer, and why a time-based quarantine is not used | `memory-pool.md` 1.1 to 1.3 and 4 |
| The Arena's API, and what changes from the buddy Arena | `memory-pool.md` 7.1 and 10 |
| The region provider that a lending backend implements (`RegionProvider`) | `memory-pool.md` 7.6; 3.3 and 3.4 here |
| `allocate_buffer(…, remote_rdma)`, `buffer_token()`, `buffer_sync()`, `buffer_rdma_complete()` | 3.2 |
| One kind of buffer and one flag; the rules for every user of a buffer for a peer | 3.7.1, 3.7.2 |
| EC gather with these buffers: owner, completion, what is declared when | 3.7.3 |
| Region registration, the provider-name rule, `IDEMPOTENT_SAFE` and the `ofi-rma` changes | 3.7.4 |
| Per-thread initiators, the one target, who polls it and when, cut-off and the lazy re-key, the `ofi-rma` change list | 2.5, 3.4.4.9 to 3.4.4.12 |
| Waiting: one epoll set for each thread, `wait_fd()` and `arm_wait()` | 3.6 |
| Registrations for each initiator, live tokens, region owners and moves | 3.7.4; `memory-pool.md` 7.6 and 7.7 |
| What changes in the prototype, and what does not | 3.7.5 |
| Validation | 3.7.6 |
| Sizes and thread limit for the OSD, and where the Arena is created | 4.1 |
| Risks | 16.3 |

---

## 15. Validation of the Job Rule, and Open Issues

### 15.1. The rule being validated

Section 2.1 states the rule: in the OSD, **every RDMA data transfer is submitted as a push or pull job, and only jobs call the executor**. RGW calls the synchronous forms directly and uses no jobs. This section checks the first half against the prototype and lists what does not fit.

Method: static reading. The callers of `execute_plan()` and `execute_pull()` were found by search, each was followed up to the thread that runs it, and `src/osd` was searched for direct calls to the cuObject and libfabric libraries. Nothing was run, and nothing enforces the rule, by decision. Line numbers are those of this branch.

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
- Tests call executors directly (`test_osd_ofi.cc`, and fakes in `test_oob_read_delivery.cc`, `test_oob_pull.cc`, `test_ec_gather.cc`, `TestBackendBasics.cc`). These are backend unit tests or stand-ins, and are exempt.

### 15.3. Executor calls and RDMA operations outside jobs

These are not data transfers. They are the exceptions to a broad reading of the rule ("all RDMA requests"), and each stays outside jobs by decision: buffer allocation, `buffer_sync()` and `buffer_rdma_complete()` are control plane and stay on the op thread. Region registration and re-key are not on any request thread: the Arena's worker does them (`memory-pool.md` 7.8), so the registration measurements of 3.7.6 decide whether the worker keeps up, and not whether a job is needed.

| Call | Where | What it is |
|---|---|---|
| `oob_executor_for()` | `PrimaryLogPG.cc:9755`, `:9844`, `:9894`; `ECBackend.cc:807`, `:860` | Planning query, made before a job exists (becomes `handles(token)`; the result is no longer stored in the plan: `read_push.exec`, `pull_op.exec`, `gather.exec`). The `stages_from_arena()` checks beside it at `PrimaryLogPG.cc:9756`, `:9845` and `ECBackend.cc:808` are removed (3.4.3) |
| `oob_puller_for()` | `PrimaryLogPG.cc:10146` | Planning query for pulls (becomes `handles(token)`) |
| `delivery_complete()` | `oob_read_delivery.cc:215` | Removed: a backend that cannot promise it does not initialise (3.4.2) |
| `oob_gather_executor()`, `acquire_window()` | `ECCommon.cc:582`, `:612` | Become `allocate_buffer(len, "", true)` and `buffer_token()`: an allocation from the Arena, on the op thread (3.7.3) |
| `release_window()` | `ECCommon.h:336`, `:348` | Becomes `buffer_rdma_complete(b, outcome)`, on the op thread. It only tells the Arena; the re-key is the Arena worker's |
| `window_sync()` | `ECBackend.cc:1001` | Becomes `buffer_sync(b)`: synchronises the region with the NIC, on the op thread |
| `note_gather_crc_mismatch()` | `ECBackend.cc:1022` | Counter |
| `quiesce()` | `OSD.cc:657` | Shutdown |
| `idle()` | `Transfers::worker()`, `oob_xfer.cc:251` | Maintenance on an idle transfer thread |

---

## 16. Implementation Order, Tests and Risks

The asynchronous executor of sections 2.3 to 3.6 and 11.3 to 11.6 is built in the steps below. Nothing in it is implemented yet.

### 16.1. Order

Each step keeps the tree working.

1. **The Lease Module (`src/rdma/lease/`).** Implement `lease/client/` (`timing_t`, `quiet_at_for`, `quiet_t`, `hold_until`, `clock_sync`) in `rdma_client` and `lease/osd/` (`lease_origin`, `request_bounds`, `peer_clock_source`, `stamp_for_peer`) in `rdma_osd`. Add `rdma_types.h` and `rdma_crc_fold.{h,cc}`. This must precede the executor's OSD cut-over because `rdma_bounds` uses it.
2. **Executor and `CuObjBackend`.** Add `rdma_request`, the thread state (with its `epfd` and `wake_fd`, 3.6.3), `rdma_poll()`, `rdma_wait()` with `wait_hint()`, `wait_fd()` and `arm_wait()`, and the synchronous wrappers (`rdma_push` and `rdma_pull`); port `OSDCuObj::run_plan()` into `start()` / `poll()`, with `POLL_SPIN` and `POLL_SLEEP` in its `wait_hint()` and `getCompletionFd()` as its `wait_fd()`. Add the option `oob_rdma_max_endpoints` and the endpoint limit, with the assert on `dedicated_threads` (3.2.4, 4.1), and the cuObjServer 2.1 check in CMake (3.4.1). Switch RGW and the inline OSD jobs to these synchronous wrappers. Behaviour is the same as today: one request per thread at a time, since only synchronous callers exist.
3. **OSD worker loop.** `rdma_job::start()` and the new `Transfers::worker()` (11.4), with an inbox for each worker, round-robin in `submit()`, `rdma_wake()` instead of `JOB_POLL_CAP`, and without the `max_jobs` and `max_bytes` caps (the options `osd_oob_transfer_queue_max` and `osd_oob_transfer_queue_bytes` go, with their text in `doc/radosgw/s3-rdma.rst`). A worker takes every job in its inbox, and the jobs of one worker now overlap, as far as the backend can run them in parallel. There is no option for the overlap. `osd_oob_transfer_threads` still sets the number of workers, and so of inboxes.
4. **`ofi-rma` asynchronous API**, in the steps of 3.4.4.8, and then `OfiBackend::start()` / `poll()` / `wait_hint()` / `wait_fd()` / `arm_wait()`. **The initiators and the target of 3.4.4.9 to 3.4.4.12 go in before step 4 of 3.4.4.8** (the per-thread wait fd needs them), in the order given in 3.4.4.12. The `ofi-rma` work and steps 2 and 3 are independent and can go in parallel; step 4 needs both. A cut-off depends on the owning thread polling its initiator when a deadline passes, which `rdma_wait()` wakes it to do at the deadline (3.4.4.4). A reactor or worker held in a long callback starts it late, which `osd_oob_cutoff_late_tolerance` covers (3.4.4.4).
5. **Crimson:** the shard loop (11.5), the `TargetPoller` on `target_shard` (3.4.4.10), `start()` / `stop()`, jobs, and the reply paths in `client_request.cc`. The `FdWatch` test of 16.2 comes first.
6. **The Arena of `memory-pool.md`.** It is independent of steps 1 to 5 and can go first or in parallel. Replace `src/common/oob_arena.{h,cc}` with the regional pool allocator (`create(ArenaConfig)`, `alloc()` with in-flight tracking, `buffer_token()`, `remote_rdma_complete(slice, outcome)`, worker, stats and dump), moving it to `rdma_transport`. Update callers: `rc::Service` uses `buffer_token()` at READY and `buffer_rdma_complete()` when read phase ends.
7. **Region registration and the gather buffer** (3.7). Add `RegionProvider` to `OfiBackend` (over `ofi_rma_window_register`, `ofi_rma_window_rekey`, `ofi_rma_window_deregister`) and `DcRegionProvider` to `CuObjBackend` (over the DC target with remote write and remote read), the provider-name rule and the `ofi-rma` access bit for `IDEMPOTENT_SAFE` (3.7.4), and `allocate_buffer()`, `buffer_token()`, `buffer_sync()` and `buffer_rdma_complete(b, outcome)` in the façade. Then change `do_read_op()`, `handle_sub_read_reply()` and `ReadOp` (`gather_buffers_t`) to use them, and remove the windows, `take_pushed()` and `ofi::WindowPool`. Needs steps 2 and 6, and the verifications of 3.7.6 that decide whether a provider can be used (items 1 to 5).

### 16.2. Tests

- A `FakeBackend` whose operations complete only when the test says so. It exercises the façade without a NIC: queue order, `FULL`, the callback running once and only from `rdma_poll()`, refusal reported from the next poll, `rdma_poll()` returning false only when there is no work, and the debug assert for a callback that calls `rdma_poll()`.
- A `CuObjBackend` test on a fake `cuObjServer`: several requests on one channel, completions in a different order, a timeout of one request while another completes, a channel reset with several in flight.
- An options test: every option the executor reads is flagged `startup`, or is in the per-request list of 3.2.4 (the test reads the flags from `Option`); and, with `FakeBackend`, the cut-off hook runs on a thread that has no `CephContext` and reads only the backend's atomics.
- A worker test: jobs beyond what the backend can start wait in the worker's executor queue and none fails because the backend is busy; `submit()` refuses nothing but `-ESHUTDOWN` (there are no caps); a job is destroyed after `rdma_poll()` returns and outside `lock`; `stop()` drains and `drain_thread()` finds nothing left. With 2 workers: `submit()` gives jobs to the inboxes in turn (the 1st, 3rd, 5th to worker 0, and the others to worker 1), an inline job takes no turn, and a worker never takes a job from the other's inbox.
- A seastar test: the shard loop resolves a future; a shard with no work sleeps in the reactor and one with a transfer in flight on a fake fd sleeps too (reactor utilisation near 0), and wakes when the fd is written; with two fake fds, each wakes the shard, and only one `readable()` is outstanding for each; **a stop while a loop is blocked**: `remove(fd)` returns at once, the fd is closed straight after, and the loop ends and its watch is destroyed with nothing outstanding, under each reactor backend (epoll, aio, io_uring); a new fd that gets the number of a closed one gets a new watch; a request queued while the shard sleeps on an fd starts on the next iteration.
- **Initiators, the target, waiting and rekey tests**: the list in 3.4.4.12 (poller without hardware, no herd, initiators, cuObject drain, callers, target mode, timed and fd target, quiescent rekey, RUDI for reads and writes, registrations under `FI_MR_ENDPOINT`).
- Crimson interruption tests, with `FakeBackend` holding a transfer open: (a) an interval change while a push is in flight, the OSD still primary: the second instance starts no transfer, does not reply until the first ends, and replies inline with neither flag; (b) the same, no longer primary: no reply, no transfer; (c) a gather is abandoned by an interval change: the windows are not on `free_` before `sent_at + A`, are afterwards, and a late reply changes nothing; (d) `ReadPipeline::on_change()` leaves the coroutine awaiting the read with an interruption and not `broken_promise` (run it with `ECBackend::on_actingset_changed()` calling `read_pipeline.on_change()`, which Crimson lacks today, 11.6); (e) PG stop with windows held, including the order in which the `ReadOp`s, the Arena and the executor are destroyed. These are integration tests, and the design for 11.6 is not validated until they pass.
- `rdma_push()` and `rdma_pull()` stay under the existing backend tests, which become a test of the synchronous wrapper over `FakeBackend`.
- **Arena tests** (`memory-pool.md` 11): first fit around survivors; the active-free rule (a freed block is not allocated again in the same cycle); a short last region; `hold()` on an interior pointer, bounded by the extent; a `free()` of a wrong length or offset is refused and counted; a size under 64 KiB or over `max_alloc()` is refused with `-EINVAL`; a request that fits no region fails in a bounded number of attempts and leaves the active region alone; the fast rollover with no remote buffer; thread mode (the per-thread limit, a thread beyond it is shared, a thread that exits gives its place back and retires its region); `create()` refuses a limit within two of the number of regions.
- **Remote completion tests**, with a fake `RegionProvider`: `PENDING_REKEY` until `inflight_count` is zero, and then `REKEYING` if marked, then `IDLE`; a completion with outcome `CLEAN` or `FAILED`; completion after the buffer is freed; a missing completion for a token buffer keeps the region out of use; a duplicate completion trips the debug assertion and is clamped and counted in a release build; a re-key that returns `-EINPROGRESS` is retried, and one that returns `-EOPNOTSUPP` goes to `COOLING` and then `IDLE`; `needs_rekey()` false without `FAILED` goes straight to `IDLE`; `remote_bytes_max` refuses `buffer_token()`.
- **Gather tests** (`test_ec_gather.cc`): every path that drops a gather buffer reaches one `buffer_rdma_complete(b, outcome)` (clean reply, declined push, zero bytes, bad reply, no reply, `ReadOp` destroyed, descriptor never sent); a retried read allocates a new buffer; the data is used in place and the crc32c is checked in place on every backend; no consumer writes to a buffer given to peers.

### 16.3. Risks

| # | Risk | Mitigation |
|---|---|---|
| 1 | Many requests on one cuObject channel make the abandoned-write bookkeeping, written for one plan at a time, wrong. A late completion is credited to the wrong request, or a buffer is freed with a write posted | Handles are unique, and the lookup by handle is the only way a completion is credited. Test 16.2 "timeout of one request while another completes". Step 1 keeps one request per thread, so the existing behaviour is the baseline |
| 2 | A request is queued on a thread that never polls again: a stuck RGW or OSD request, a Crimson shard that stopped its poller | The wrappers, the worker loop and the poller are the only pollers. `rdma_has_work()` is true until the work ends. A thread-exit check |
| 3 | Callbacks run in `rdma_poll()` and delay every other request on the thread. The pull sink computes CRC32C and CRC64 over MiB of data in `done()` | Accepted; no limit is placed on a callback. A request held up past its `land_by` ends as late, as for any other delay on the thread |
| 4 | The classic worker takes every job in its inbox, so a job that the backend cannot start waits in the executor queue and not in the inbox. This is by design. Its `post_by` can pass there | The executor checks `post_by` before it starts the first operation (3.1). The job's sink gets the same `-ETIMEDOUT` with `started == false` that `expire()` gives |
| 5 | `rdma_completion::out` changes the ownership of a pull's result from a pointer to a value | Only the synchronous wrapper copies it into the caller's `*out`. `std::move` of a `bufferlist` is cheap |
| 6 | **The endpoints of a process are limited by `oob_rdma_max_endpoints` (default 16)**: cuObject has that many DCI channels (`setNumDcis()`), and libfabric that many initiators. Crimson's reactors and the classic `Transfers` workers each keep one | A pool larger than the limit is refused at start (`init()` asserts on `dedicated_threads`), so a deployment with more than 16 reactors or transfer threads has to raise the option. Synchronous callers (op threads running inline jobs, RGW's request threads) share what is left and fall back to no RDMA when none is free. At 16 with a pool of 1 to 4 that leaves 12 or more, which is in line with the 16-thread use of RGW; a busy gateway with more request threads sends the rest over HTTP, which `endpoint_refusals` shows. The cost of a larger value (a QP or a hardware context for each endpoint, and a connection to every peer for each initiator with a connection-oriented layer such as `ofi_rxm`) has not been measured |
| 7 | **A busy shard that cannot sleep** (no wait fd: a libfabric provider with no wait object) is woken by a timer and polled at the `sleep` of `wait_hint()` (3.6.2, 11.5), which costs CPU. With an fd for each backend the reactor sleeps, so utilisation falls to what the transfers need | Accepted for the no-fd case. The 100% utilisation of the earlier `pollfn` design is gone: a shard sleeps while its transfers are outstanding (11.5) |
| 8 | **FIFO start order lets one large request hold every slot of a channel**, and small requests behind it wait (3.3.1) | Accepted in the first version. Measure the latency of small pushes behind large ones; the remedy is a per-request share of the slots |
| 9 | **Initiators and the single target** (3.4.4.9 to 3.4.4.11): an endpoint and a connection to every peer for each thread, bounded by `oob_rdma_max_endpoints` (risk 6); the arena registered once for each initiator under `FI_MR_ENDPOINT` (3.7.4: accepted); provider locks that remain shared (3.4.4.7, issue 3: accepted); a target that is `TIMED` for every provider that is not in `oob_target_fd_providers`, costing a 50 us tick while tokens are live (3.4.4.10) | Accepted for now. The endpoint limit bounds the first; the rest are measured and checked as the OIs say |
| 10 | **A read of the config or a `dout` on a library thread** is invalid under Crimson (per-shard `local_conf()`), and compiles without a warning (3.2.4) | The rules of 3.2.4, the options test of this section, and a code check: no lambda given to `ofi-rma` captures `cct` |
| 11 | **An abandoned gather holds its region in `PENDING_REKEY` until completions arrive**, and a `ReadOp` that is never cleared holds them for ever (3.7.3, 11.6) | `on_actingset_changed()` calls `ReadPipeline::on_change()`. Destructor calls `buffer_rdma_complete(b, FAILED)` at once. A failed allocation goes inline. `rdma_lent_bytes_max` and the smaller OSD regions bound how much a stuck gather takes out of use (`memory-pool.md` 9) |
| 12 | **A requeued Crimson request, with an earlier instance's push in flight**, replies late (11.6) | Only in this case, and only until the earlier transfer ends, bounded by its `land_by + Tol` |
| 13 | **Round-robin does not look at load.** With more than one worker, a job goes to the next worker's inbox whether or not that worker is busy, so a job can wait behind a large transfer while another worker is idle. The shared queue of today did not do this: an idle worker took the next job (11.4) | Accepted. The usual setting is 0 or 1 workers, where there is nothing to distribute. A better rule (the shortest inbox, or an idle worker taking a job from another's inbox) can replace `next_worker` later without a change to the jobs or the executor. Measure the latency of a small push behind a large one with 2 workers before changing it |
| 14 | **A region key gives a peer access to every buffer in the region** (3.7.4), including local staging that belongs to other requests | Accepted: for libfabric, only trusted OSD processes read and write remotely; for cuObject DC target, access is controlled by `cuobj_dc_key` and users should change the default |
| 15 | **A late duplicate of a completed write lands after the buffer was used in place** (a provider outside the list of 3.7.4, or a re-key that did not take effect) | One `idempotent_safe` value drives the registration flag and `needs_rekey()`; every case in doubt needs a re-key. A buffer is not reused and its contents are not changed (3.7.2). `OfiRekey.OldTokenStopsWorking` with the flag set (3.7.6, item 4) |
| 16 | **The local registration of the whole Arena and a region's remote registration interfere**: a provider's registration cache returns the old registration, or a re-key of one changes the other | Test on every provider and on cuObject (3.7.6, item 1). If a provider cannot keep them apart, it cannot lend memory, and `set_remote_provider()` fails: every gather goes inline |
| 17 | **A region that is never re-keyed because a completion is missing**, or whose in-flight buffers stay active, takes memory out of use. Several of them starve local allocations (no separate windows isolate gathers any more) | Exactly-once completion on every path, with `gather_buffers_t` owning it (3.7.3); `rdma_lent_bytes_max`; the smaller OSD regions; `remote_pending` and `pending_rekey_regions` in the stats; at least three regions (`memory-pool.md` 2, 9) |
| 18 | **Thread mode.** The per-thread limit is wrong for the threads that allocate: too low and threads share a lock, too high and idle regions run out | Set at init from the thread count; threads beyond the limit use the shared region; at least two regions are kept back (`memory-pool.md` 7.7); `threads_per_thread` and `threads_shared` in the stats |
| 19 | **An allocation of under 64 KiB, or over the OSD's smaller maximum, now fails** where the buddy Arena rounded up to 1 MiB and served up to 64 MiB | The callers already handle `-ENOMEM` and go inline. The client read path and the gather size are checked against `max_alloc()` (4.1); `arena_alloc_failures` counts it |
| 20 | **A late read of a re-used region** (RUDI): a peer's RDMA read after the operation completed can expose new contents (F14) | The re-key is lazy and per completion (3.7.4): a region is marked when an RDMA over RUDI, a failed one or a cut-off one completes, is re-keyed when quiescent, and only then is reused or moved. The RUDI tests of 3.4.4.12 cover reads as well as writes |
| 21 | **Cost of region re-key on mlx5 and duration in PENDING_REKEY** | Sizing of pool and monitoring `pending_rekey_regions`. The DC-target region re-key is tested on mlx5 hardware |

### 16.4. What the Asynchronous Executor Does Not Change

The plans and placement triples, the arena and shared buffers, `allocate_buffer()`, tokens and routing, deadlines and the lease and fence rules, the unified allocator (section 14, 3.7: buffers for peers to write into), the reply and sink structure of section 13, and the message formats. What does change for RGW is that its transfers now have a deadline and a fence (3.5.4, 3.5.8).
