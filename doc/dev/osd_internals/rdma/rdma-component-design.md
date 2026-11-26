# RDMA Subsystem Redesign: Unified `RDMAExecutor` Architecture

## 1. Executive Summary & Objectives

This design document specifies the refactoring and unification of the prototype Out-of-Band (OOB) RDMA architecture in Ceph. 

### Key Goals
1. **Unify Disparate RDMA Implementations**: Merge the OSD's `OSDOobExecutor` hierarchy and RGW's `RGWCuObjServer` into a single, unified `RDMAExecutor` component.
2. **Support Dual Execution Semantics**: Provide native support for both **asynchronous batch operations** (`rdma_write_async`, `rdma_read_async` via placement plans) used by OSDs and **synchronous point-to-point operations** (`rdma_read_sync`, `rdma_write_sync`) used by clients (RGW, NVMeGW, CephFS/Ganesha).
3. **Multi-Backend Transport Transparency**: Fully encapsulate transport-specific details (`cuObject` Dynamically Connected Transport and `libfabric` OFI) behind a common backend abstraction (`RDMABackend`). RGW and other clients gain immediate access to libfabric providers (`verbs;rxm`, `uet`, `efa`, `tcp`, `shm`), while OSDs and clients remain completely agnostic to transport internals.
4. **Unified Initialization & Token Routing**: Introduce a single static `RDMAExecutor::init()` method handling configuration parsing, RDMA NIC resolution, memory Arena allocation, and backend instantiation for both OSDs and clients. Replace ad-hoc OSD dispatch loops with static token-based routing methods in `RDMAExecutor`.
5. **Centralized Arena Memory Management**: Encapsulate all buffer allocation and deallocation through `RDMAExecutor` functional APIs (`allocate_buffer`, `free_buffer`, `allocate_shared_buffer`).
6. **Consistent Naming & Component Encapsulation**: Establish a dedicated top-level component directory `src/rdma/` with backend isolation (`src/rdma/cuobj/`, `src/rdma/ofi/`), replacing legacy `oob` naming with `rdma`.
7. **Scope Boundary**: The RGW `rc::Service` class implementing Reliable Connected (RC) RDMA for `hipObject` is preserved as-is and excluded from this redesign.

---

## 2. High-Level Architecture & Class Diagram

### Architectural Overview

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
 |  |  |   init(cct, role, ...) / shutdown() / is_available()                  |  |  |
 |  |  |   rdma_write_async() / rdma_read_async()   [Dispatches by RDMA Token] |  |  |
 |  |  |   rdma_write_sync()  / rdma_read_sync()    [Dispatches by RDMA Token] |  |  |
 |  |  +-----------------------------------------------------------------------+  |  |
 |  |  | Memory Arena Management:                                              |  |  |
 |  |  |   allocate_buffer() / free_buffer() / allocate_shared_buffer()        |  |  |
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
 |  |  RDMAMemory   |                                           | RDMATransfers|     |
 |  |     Arena     |                                           | (Queue/Pool) |     |
 |  +---------------+                                           +-------------+      |
 |         ^                                                           |             |
 |         |                                                           |             |
 |         +------------------------------+----------------------------+             |
 |                                        | (dispatches to backends)                 |
 |                                        v                                          |
 |  +-----------------------------------------------------------------------------+  |
 |  |                     RDMABackend (Abstract Backend Interface)                |  |
 |  |   - write_async() / read_async()                                            |  |
 |  |   - write_sync()  / read_sync()                                             |  |
 |  |   - acquire_window() / release_window() / window_sync()                     |  |
 |  |   - handles(token) / pulls(token) / delivery_complete() / quiesce()         |  |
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
 |  |  - CuObjAbandoned plan recovery   |   |  - Async cut-off / tolerance guards |  |
 |  +-----------------------------------+   +-------------------------------------+  |
 +-----------------------------------------------------------------------------------+
```

---

## 3. Class Definitions & Core Method Signatures

### 3.1. Public Data Types (`src/rdma/rdma_types.h`)

```cpp
namespace ceph::rdma {

enum class Role {
  OSD,
  Client,
};

/// Descriptor for a staged memory buffer allocated from the Arena
struct RDMABufferEntry {
  void* ptr = nullptr;
  size_t size = 0;
  uint64_t offset = 0;
  void* transport_handle = nullptr;  ///< Opaque transport handle (e.g. rdma_buffer*)
};

/// A memory window lent out to peer OSDs for incoming RDMA pushes (e.g. EC shard gather)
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
  uint64_t async_writes_completed = 0;
  uint64_t async_reads_completed = 0;
  uint64_t sync_writes_completed = 0;
  uint64_t sync_reads_completed = 0;
  uint64_t operations_failed = 0;
  uint64_t arena_in_use_bytes = 0;
  uint64_t arena_free_bytes = 0;
};

} // namespace ceph::rdma
```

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
   * 4. Instantiates configured transport backends (CuObjBackend, OfiBackend) and registers the Arena.
   * 5. If role == Role::OSD:
   *    - Configures gather window lending for the designated cluster transport.
   *    - Initializes background RDMATransfers worker threads if configured.
   *
   * @param cct Ceph context
   * @param role Role::OSD or Role::Client
   * @param fallback_ip Public IP to fallback to if RDMA network is not explicitly configured
   * @param clog Cluster log reference for alerts (optional)
   * @return 0 on success, or negative errno on failure
   */
  static int init(CephContext* cct, Role role,
                  std::string_view fallback_ip = {},
                  LogChannelRef clog = nullptr);

  /// Quiesces pending transfers and tears down all backends, workers, and the memory arena.
  static void shutdown();

  /// Returns true if at least one RDMA backend is active and available.
  static bool is_available();

  /// Returns true if an active backend can handle the provided RDMA token.
  static bool handles(const std::string& token);

  /// Returns true if an active backend supports RDMA Read (Pull) for the given token.
  static bool pulls(const std::string& token);

  // --------------------------------------------------------------------------
  // Asynchronous Execution (OSD Op Path & Pushed/Pulled Extents)
  // --------------------------------------------------------------------------

  /**
   * Asynchronously writes data from a bufferlist to a remote window according to a placement plan.
   * Dispatches automatically to the appropriate backend based on the token.
   *
   * Formerly: OSDOobExecutor::execute_plan()
   */
  static ssize_t rdma_write_async(const std::string& key,
                                  const std::string& token,
                                  const ceph::buffer::list& data,
                                  const placement_plan& plan,
                                  std::chrono::milliseconds budget,
                                  bool* started = nullptr);

  /**
   * Asynchronously reads data from a remote window into a local bufferlist according to a placement plan.
   * Dispatches automatically to the appropriate backend based on the token.
   *
   * Formerly: OSDOobExecutor::execute_pull()
   */
  static ssize_t rdma_read_async(const std::string& key,
                                 const std::string& token,
                                 const placement_plan& plan,
                                 uint64_t total_bytes,
                                 ceph::buffer::list* out,
                                 std::chrono::milliseconds budget,
                                 bool* started = nullptr);

  // --------------------------------------------------------------------------
  // Synchronous Execution (Client / Gateway Path: RGW, NVMeGW, CephFS)
  // --------------------------------------------------------------------------

  /**
   * Synchronously reads bytes from a remote client buffer into a local staging buffer.
   * Dispatches automatically to the appropriate backend based on the token.
   *
   * Formerly: RGWCuObjServer::rdma_read_from_client()
   */
  static ssize_t rdma_read_sync(const std::string& key,
                                RDMABufferEntry* buf,
                                uint64_t remote_offset,
                                size_t size,
                                const std::string& token);

  /**
   * Synchronously writes bytes from a local staging buffer into a remote client buffer.
   * Dispatches automatically to the appropriate backend based on the token.
   *
   * Formerly: RGWCuObjServer::rdma_write_to_client()
   */
  static ssize_t rdma_write_sync(const std::string& key,
                                 RDMABufferEntry* buf,
                                 uint64_t remote_offset,
                                 size_t size,
                                 const std::string& token);

  // --------------------------------------------------------------------------
  // Memory Management Façade (Arena Allocation & Deallocation)
  // --------------------------------------------------------------------------

  /**
   * Allocates a staging buffer of at least `size` bytes from the RDMA Arena.
   * Replaces direct Arena and RGWCuObjServer buffer allocation calls.
   */
  static RDMABufferEntry* allocate_buffer(size_t size);

  /**
   * Frees a staging buffer back to the RDMA Arena.
   */
  static void free_buffer(RDMABufferEntry* buf);

  /**
   * Allocates a shared buffer::ptr of `size` bytes backed directly by the Arena.
   * Enables zero-copy read paths from Bluestore into the RDMA staging memory.
   */
  static ceph::buffer::ptr allocate_shared_buffer(size_t size);

  /**
   * Direct read-only inspection access to the underlying Arena (for stats, layout queries).
   */
  static const Arena* get_arena();

  // --------------------------------------------------------------------------
  // Gather Window Management (OSD EC Shard Transfers)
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
  static RDMABackend* puller_for(const std::string& token);

  static std::mutex s_lock;
  static std::unique_ptr<Arena> s_arena;
  static std::vector<std::unique_ptr<RDMABackend>> s_backends;
  static RDMABackend* s_lender_backend;
  static std::unique_ptr<Transfers> s_transfers;
  static CephContext* s_cct;
  static Role s_role;
  static std::atomic<bool> s_initialized;
};

} // namespace ceph::rdma
```

---

### 3.3. Abstract Backend Interface: `RDMABackend` (`src/rdma/rdma_backend.h`)

`RDMABackend` provides the internal polymorphic interface implemented by all transport plugins (`CuObjBackend`, `OfiBackend`).

```cpp
namespace ceph::rdma {

class RDMABackend {
public:
  virtual ~RDMABackend() = default;

  // Transport Identification & Capabilities
  virtual std::string_view name() const = 0;
  virtual bool is_available() const = 0;
  virtual bool handles(const std::string& token) const = 0;
  virtual bool pulls(const std::string& token) const { return false; }
  virtual bool delivery_complete() const { return false; }
  virtual bool stages_from_arena() const { return false; }

  // Asynchronous Operations
  virtual ssize_t write_async(const std::string& key,
                              const std::string& token,
                              const ceph::buffer::list& data,
                              const placement_plan& plan,
                              std::chrono::milliseconds budget,
                              bool* started) = 0;

  virtual ssize_t read_async(const std::string& key,
                             const std::string& token,
                             const placement_plan& plan,
                             uint64_t total_bytes,
                             ceph::buffer::list* out,
                             std::chrono::milliseconds budget,
                             bool* started) {
    if (started) *started = false;
    return -EOPNOTSUPP;
  }

  // Synchronous Operations
  virtual ssize_t read_sync(const std::string& key,
                            RDMABufferEntry* buf,
                            uint64_t remote_offset,
                            size_t size,
                            const std::string& token) = 0;

  virtual ssize_t write_sync(const std::string& key,
                             RDMABufferEntry* buf,
                             uint64_t remote_offset,
                             size_t size,
                             const std::string& token) = 0;

  // Gather Windows
  virtual std::optional<RDMAWindow> acquire_window(size_t size) { return std::nullopt; }
  virtual void release_window(uint64_t id, uint64_t quarantine_ms) {}
  virtual void window_sync() {}

  // Worker Thread Lifecycle & Maintenance
  virtual void idle() {}
  virtual void quiesce(ceph::mono_clock::time_point until) {}

  // Telemetry & Alerts
  virtual void dump_stats(ceph::Formatter* f) const = 0;
  virtual void get_alerts(std::map<std::string, std::string>& alerts) const {}
};

} // namespace ceph::rdma
```

---

### 3.4. Transport Backend Implementations

#### 3.4.1. `CuObjBackend` (`src/rdma/cuobj/rdma_cuobj.h`)

Encapsulates all cuObject (Dynamically Connected Transport) functionality, merging `OSDCuObj` and `RGWCuObjServer`:

```cpp
namespace ceph::rdma::cuobj {

class CuObjBackend : public RDMABackend {
public:
  CuObjBackend(CephContext* cct,
               const std::string& rdma_ip,
               bool lend_windows,
               int num_dcis,
               Arena* arena);
  ~CuObjBackend() override;

  std::string_view name() const override { return "cuobj"; }
  bool is_available() const override;
  bool handles(const std::string& token) const override;
  bool pulls(const std::string& token) const override;
  bool delivery_complete() const override { return true; }

  // Async Execution (OSD)
  ssize_t write_async(const std::string& key,
                      const std::string& token,
                      const ceph::buffer::list& data,
                      const placement_plan& plan,
                      std::chrono::milliseconds budget,
                      bool* started) override;

  ssize_t read_async(const std::string& key,
                     const std::string& token,
                     const placement_plan& plan,
                     uint64_t total_bytes,
                     ceph::buffer::list* out,
                     std::chrono::milliseconds budget,
                     bool* started) override;

  // Sync Execution (Clients: RGW, NVMeGW, CephFS)
  ssize_t read_sync(const std::string& key,
                    RDMABufferEntry* buf,
                    uint64_t remote_offset,
                    size_t size,
                    const std::string& token) override;

  ssize_t write_sync(const std::string& key,
                     RDMABufferEntry* buf,
                     uint64_t remote_offset,
                     size_t size,
                     const std::string& token) override;

  // Gather Windows & Target
  std::optional<RDMAWindow> acquire_window(size_t size) override;
  void release_window(uint64_t id, uint64_t quarantine_ms) override;

  // Quiesce & Idle
  void idle() override;
  void quiesce(ceph::mono_clock::time_point until) override;
  void dump_stats(ceph::Formatter* f) const override;

private:
  uint16_t get_channel_id();
  void release_channel_id();

  CephContext* m_cct;
  std::unique_ptr<cuObjServer> m_server;
  std::unique_ptr<CuObjDcTarget> m_dct;
  Arena* m_arena;
  struct rdma_buffer* m_arena_handle = nullptr;

  // Per-thread DCI channel tracking and abandoned write recovery
  static thread_local uint16_t tls_channel_id;
  static thread_local bool tls_channel_valid;
  static thread_local CuObjAbandoned tls_abandoned;
};

} // namespace ceph::rdma::cuobj
```

#### 3.4.2. `OfiBackend` (`src/rdma/ofi/rdma_ofi.h`)

Encapsulates all Libfabric (OFI) transport functionality, supporting both OSDs and clients:

```cpp
namespace ceph::rdma::ofi {

class OfiBackend : public RDMABackend {
public:
  OfiBackend(CephContext* cct, LogChannelRef clog);
  ~OfiBackend() override;

  int init(const std::string& provider,
           const location_t& loc,
           bool lend_windows,
           Arena* arena);

  std::string_view name() const override { return "ofi"; }
  bool is_available() const override;
  bool handles(const std::string& token) const override;
  bool pulls(const std::string& token) const override;
  bool delivery_complete() const override;
  bool stages_from_arena() const override;

  // Async Execution
  ssize_t write_async(const std::string& key,
                      const std::string& token,
                      const ceph::buffer::list& data,
                      const placement_plan& plan,
                      std::chrono::milliseconds budget,
                      bool* started) override;

  ssize_t read_async(const std::string& key,
                     const std::string& token,
                     const placement_plan& plan,
                     uint64_t total_bytes,
                     ceph::buffer::list* out,
                     std::chrono::milliseconds budget,
                     bool* started) override;

  // Sync Execution (Now enabled for RGW / Clients!)
  ssize_t read_sync(const std::string& key,
                    RDMABufferEntry* buf,
                    uint64_t remote_offset,
                    size_t size,
                    const std::string& token) override;

  ssize_t write_sync(const std::string& key,
                     RDMABufferEntry* buf,
                     uint64_t remote_offset,
                     size_t size,
                     const std::string& token) override;

  // Gather Windows & Sync
  std::optional<RDMAWindow> acquire_window(size_t size) override;
  void release_window(uint64_t id, uint64_t quarantine_ms) override;
  void window_sync() override;

  void dump_stats(ceph::Formatter* f) const override;
  void get_alerts(std::map<std::string, std::string>& alerts) const override;

private:
  CephContext* cct;
  LogChannelRef clog;
  Arena* arena = nullptr;
  std::unique_ptr<ceph::ofi::Endpoint> ep;
  std::unique_ptr<ceph::ofi::WindowPool> windows;
  std::atomic<bool> stopped{false};
};

} // namespace ceph::rdma::ofi
```

---

## 4. Unified Initialization Flow

### 4.1. Static Initialization Workflow

The initialization logic previously duplicated across `OSD::init()`, `OSDService`, and `rgw_appmain.cc` / `RGWCuObjServer::init()` is unified into `RDMAExecutor::init()`:

```
                          RDMAExecutor::init(cct, role, fallback_ip, clog)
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
              (Register Arena with NIC)                      (Open OFI Endpoint/Domain)
                         │                                               │
                         └───────────────────────┬───────────────────────┘
                                                 │
                                                 ▼
                                        Role == Role::OSD ?
                                                 │
                                ┌────────────────┴────────────────┐
                             Yes│                                 │No (Client/RGW)
                                ▼                                 ▼
                     Setup Gather Windows Pool              Skip Window Pool &
                     Start RDMATransfers Queue             Transfer Queue Setup
                                │                                 │
                                └────────────────┬────────────────┘
                                                 │
                                                 ▼
                                   Mark RDMAExecutor Available
```

### 4.2. Caller Initialization Examples

#### In OSD Initialization (`src/osd/OSD.cc`):
```cpp
// Replaces lines 4310-4440 of OSD.cc:
int r = ceph::rdma::RDMAExecutor::init(
    cct,
    ceph::rdma::Role::OSD,
    client_messenger->get_myaddrs().front().ip_only_to_str(),
    clog);
if (r < 0) {
  dout(1) << "RDMA execution subsystem not available: " << cpp_strerror(r) << dendl;
}
```

#### In RGW Main Initialization (`src/rgw/rgw_appmain.cc`):
```cpp
// Replaces lines 629, 753-760 of rgw_appmain.cc:
int r = ceph::rdma::RDMAExecutor::init(
    dpp->get_cct(),
    ceph::rdma::Role::Client,
    /* fallback_ip */ "");
if (r < 0) {
  dout(1) << "RDMA client acceleration not active: " << cpp_strerror(r) << dendl;
}
```

#### In New Clients (NVMeGW, CephFS / Ganesha):
```cpp
// Single-line initialization in any new client daemon:
ceph::rdma::RDMAExecutor::init(cct, ceph::rdma::Role::Client);
```

---

## 5. Token Routing & Method Mapping

### 5.1. Naming & Method Consolidation

| Existing Method / Identifier | New Method / Identifier | Class Owner | Notes |
|---|---|---|---|
| `OSDOobExecutor::execute_plan(...)` | `RDMAExecutor::rdma_write_async(...)` | `RDMAExecutor` / `RDMABackend` | Push write over RDMA using placement plan |
| `OSDOobExecutor::execute_pull(...)` | `RDMAExecutor::rdma_read_async(...)` | `RDMAExecutor` / `RDMABackend` | Pull read from remote client memory into `bufferlist` |
| `RGWCuObjServer::rdma_read_from_client(...)` | `RDMAExecutor::rdma_read_sync(...)` | `RDMAExecutor` / `RDMABackend` | Direct synchronous read into staging buffer |
| `RGWCuObjServer::rdma_write_to_client(...)` | `RDMAExecutor::rdma_write_sync(...)` | `RDMAExecutor` / `RDMABackend` | Direct synchronous write from staging buffer |
| `RGWCuObjServer::acquire_buffer(...)` | `RDMAExecutor::allocate_buffer(...)` | `RDMAExecutor` | Centralized Arena allocation |
| `RGWCuObjServer::release_buffer(...)` | `RDMAExecutor::free_buffer(...)` | `RDMAExecutor` | Centralized Arena release |
| `Arena::alloc_shared_ptr(...)` | `RDMAExecutor::allocate_shared_buffer(...)` | `RDMAExecutor` | Bluestore zero-copy shared buffer wrapper |
| `OSDOobExecutor::acquire_window(...)` | `RDMAExecutor::acquire_gather_window(...)` | `RDMAExecutor` | EC shard push gather window allocation |
| `OSDOobExecutor::release_window(...)` | `RDMAExecutor::release_gather_window(...)` | `RDMAExecutor` | EC shard push gather window return |
| `OSDService::oob_executor_for(token)` | `RDMAExecutor::backend_for(token)` | Internal `RDMAExecutor` | Static backend routing by token |
| `OSDService::oob_puller_for(token)` | `RDMAExecutor::puller_for(token)` | Internal `RDMAExecutor` | Static pull backend routing by token |
| `RGWCuObjServer::parse_rdma_descriptor_size()` | `RDMAExecutor::parse_token_size()` | `RDMAExecutor` | Generic token size parser |
| `RGWCuObjServer::RDMABufEntry` | `ceph::rdma::RDMABufferEntry` | `src/rdma/rdma_types.h` | Unified buffer descriptor |
| `OSDOobExecutor::window_t` | `ceph::rdma::RDMAWindow` | `src/rdma/rdma_types.h` | Unified gather window descriptor |
| `oob` naming everywhere | `rdma` | Whole subsystem | Subsystem naming consistency |

### 5.2. Execution Data Structures & Scheduler Kick Renamings

To establish consistent, unambiguous naming between the RDMA Write (Read Delivery / Push) and RDMA Read (Write Payload / Pull) pipelines, the following renamings will be performed in the implementation:

| Prototype Entity | Target Redesign Name | Scope / Header | Purpose & Function |
|---|---|---|---|
| `placement_plan` | `rdma_placement_plan` | `src/rdma/rdma_placement.h` | Direction-agnostic vector of `<local_ofs, client_ofs, len>` triples. |
| `read_push` | `rdma_write_plan` | `src/rdma/rdma_read_delivery.h` | Per-op plan container for RDMA Write push (data, token, bounds, layout). |
| `push_job` | `rdma_write_job` | `src/rdma/rdma_read_delivery.h` | Transfer worker job unit executing an RDMA Write push for one op. |
| `xfer_job` | `rdma_job` | `src/rdma/rdma_xfer.h` | Base abstract job interface for transfer thread pool queue items. |
| `oob_reply` | `rdma_write_results` | `src/rdma/rdma_read_delivery.h` | Atomic join tracker collecting completions of all write push jobs in a request. |
| `PGOobReadKick` | `PGRdmaWriteKick` | `src/osd/scheduler/OpSchedulerItem.h` | Scheduler queue item kicked when RDMA Write pushes complete to dissolve read fence. |
| `pull_op` | `rdma_read_plan` | `src/rdma/rdma_pull.h` | Per-op plan descriptor for RDMA Read pull (token, base offset, length). |
| `pull_job` | `rdma_read_job` | `src/rdma/rdma_pull.h` | Transfer worker job unit executing RDMA Read pulls for a write request. |
| `pull_set` | `rdma_read_results` | `src/rdma/rdma_pull.h` | Stateful tracker holding fetched buffers, parking state, and waiter kicks. |
| `PGOobPullKick` | `PGRdmaReadKick` | `src/osd/scheduler/OpSchedulerItem.h` | Scheduler queue item kicked when RDMA Read pulls complete to unpark write op. |

---

## 6. Source File Hierarchy & Mapping

All files listed in the OOB section of `rdma.md` and RGW cuobj files are relocated into the new `src/rdma/` hierarchy:

```
src/rdma/
├── CMakeLists.txt                         # Subsystem build definitions
├── rdma_executor.h / rdma_executor.cc     # Unified RDMAExecutor façade
├── rdma_backend.h                         # Pure virtual RDMABackend base interface
├── rdma_types.h                           # Common types (RDMABufferEntry, RDMAWindow, Role)
├── rdma_arena.h / rdma_arena.cc           # Memory Arena & buddy allocator
├── rdma_config.h / rdma_config.cc         # Transport options & GID/NIC resolution
├── rdma_token.h / rdma_token.cc           # Token serialization and format parsing
├── rdma_placement.h / rdma_placement.cc   # Placement plans & triples
├── rdma_xfer.h / rdma_xfer.cc             # Async transfer thread pool & queue
├── rdma_pull.h / rdma_pull.cc             # Pulled write orchestration & parking
├── rdma_read_delivery.h / .cc             # Read push planning & delivery logic
├── rdma_direct_read.h                     # Bluestore direct-to-arena read integration
├── rdma_direct_read_cacher.h              # Page cache bypass & pinning helpers
├── cuobj/                                 # cuObject Backend Implementation
│   ├── rdma_cuobj.h / rdma_cuobj.cc       # CuObjBackend class (merged OSD & RGW)
│   ├── rdma_dc_target.h / .cc             # CuObjDcTarget (DCT endpoint management)
│   └── rdma_abandoned.h                   # CuObjAbandoned (channel reset tracking)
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

#### Before (RGW Staged PUT / GET with `RGWCuObjServer`):
```cpp
// Old RGW PUT operation:
auto* cuobj = RGWCuObjServer::get_instance();
auto* buf = cuobj->acquire_buffer(content_length);
ssize_t r = cuobj->rdma_read_from_client(key, buf, remote_offset, size, rdma_descr);
// ...
cuobj->release_buffer(buf);
```

#### After (RGW Staged PUT / GET with `RDMAExecutor`):
```cpp
// New RGW PUT operation (Transport Agnostic: Works with both cuObject and Libfabric!):
if (!ceph::rdma::RDMAExecutor::handles(rdma_descr)) {
  return -ENOTSUP; // fallback to inline HTTP
}
auto* buf = ceph::rdma::RDMAExecutor::allocate_buffer(content_length);
ssize_t r = ceph::rdma::RDMAExecutor::rdma_read_sync(key, buf, remote_offset, size, rdma_descr);
// ...
ceph::rdma::RDMAExecutor::free_buffer(buf);
```

### 7.2. OSD Integration (Before vs. After)

#### Before (OSD Push Execution via `OSDService`):
```cpp
OSDOobExecutor* exec = osd->oob_executor_for(delivery.token);
if (exec) {
  ssize_t r = exec->execute_plan(key, delivery.token, data, plan, budget, &started);
}
```

#### After (OSD Push Execution via `RDMAExecutor`):
```cpp
// Direct static invocation; RDMAExecutor routes internally based on delivery.token:
ssize_t r = ceph::rdma::RDMAExecutor::rdma_write_async(
    key, delivery.token, data, plan, budget, &started);
```

---

## 8. Summary of Benefits

1. **Elimination of Duplicate Code**: Merges ~2,000 lines of redundant initialization, buffer management, and descriptor parsing between OSD and RGW.
2. **Transparent Multi-Client Libfabric Support**: RGW, NVMeGW, and CephFS immediately gain multi-provider RDMA capabilities (`verbs`, `uet`, `efa`, `tcp`) without custom transport code.
3. **Decoupled Architecture**: Callers in OSD and Client domains interact solely with `RDMAExecutor` using clear semantic operations (`rdma_write_async`, `rdma_read_sync`, etc.), completely insulated from driver and transport changes.
4. **Clean Codebase Organization**: All RDMA-related code is cleanly contained in `src/rdma/` with strict separation between common logic and backend plugins (`src/rdma/cuobj/`, `src/rdma/ofi/`).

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
| `src/osd/OSD.cc` | +436 / -10 | 1. `OSD::init()` (~130 lines): parses config, resolves RDMA IP/GID, creates `Arena`, instantiates `OSDCuObj` / `OSDOfi`, configures gather windows, and starts `Transfers` threads.<br>2. `OSD::shutdown()`: drains and stops transfers and quiesces executors.<br>3. `OSDService`: implements routing lookup loops and admin socket hooks. | **Replace with single static calls.**<br>1. Replace lines 4310–4440 in `OSD::init()` with single call `RDMAExecutor::init(cct, Role::OSD, fallback_ip, clog)`.<br>2. Replace `OSD::shutdown()` teardown with `RDMAExecutor::shutdown()`.<br>3. Remove all dispatch helper loops from `OSDService`. Delegate admin socket commands to `RDMAExecutor::dump_stats()`. | `src/rdma/rdma_executor.cc`<br>`src/rdma/rdma_config.cc`<br>`src/rdma/rdma_xfer.cc` |
| `src/osd/OSDMap.cc` | +23 / -0 | Validates pool delivery lease and drain bounds (`DEFAULT_RDMA_DELIVERY_LEASE`, `MAX_RDMA_DELIVERY_LEASE`, etc.) during map decode and health checks. | **Maintain clean transport-agnostic logic.** No changes required beyond updating comments to reference `RDMAExecutor`. | *N/A (OSD core)* |
| `src/osd/osd_types.h` / `src/osd/osd_types.cc` | +116 / -3 | Defines `pool_opts_t::RDMA_DELIVERY_LEASE` & `RDMA_DELIVERY_DRAIN` keys, constants, and helper methods. | **Maintain clean transport-agnostic definitions.** Update comments to describe generic timing bounds enforced by `RDMAExecutor`. | *N/A (OSD core)* |
| `src/osd/OpRequest.h` / `src/osd/OpRequest.cc` | +102 / -0 | Context initialization for incoming RDMA operations: stores `oob_pulled`, `std::shared_ptr<pull_set> oob_pull`, `oob_pull_waits`, `oob_throttle`, `oob_push_started`. | **Standardize naming.** Rename `oob_pulled` $\rightarrow$ `rdma_pulled`, `oob_pull` $\rightarrow$ `rdma_pull` (`std::shared_ptr<ceph::rdma::pull_set>`), `oob_throttle` $\rightarrow$ `rdma_throttle`. Tracking remains strictly transport-agnostic. | `src/rdma/rdma_pull.h`<br>`src/rdma/rdma_types.h` |
| `src/osd/PGBackend.h` | +23 / -1 | Adds `objects_read_local_into()` (direct BlueStore-to-memory read via `iovec`) and `into_arena` flag on `objects_read_async()`. | **Keep zero-copy backend interface.** Rename `into_arena` $\rightarrow$ `into_rdma_arena` / `zero_copy_read`. Completely transport-agnostic. | *N/A (PG backend interface)* |
| `src/osd/ReplicatedBackend.h` / `.cc` | +24 / -2 | Implements `objects_read_local_into()` by calling `ObjectStore::read_into()`. | **Maintain implementation.** Keep direct read method forwarder to ObjectStore. Completely transport-agnostic. | *N/A (Replicated backend)* |
| `src/osd/PrimaryLogPG.h` | +213 / -0 | Declares: `deliver_oob_prepare`, `deliver_oob`, `oob_read_declined`, `oob_direct_read_buffer`, `oob_read_into_arena`, `pull_oob_payloads`, `oob_pull_holds` map, `hold_for_oob_pull`, `park_for_oob_pull`, `oob_read_fences`, `oob_read_kick`, `oob_pull_kick`. | **Encapsulate & streamline declarations.**<br>1. Replace manual direct read helpers with `ceph::rdma::prepare_direct_read()`.<br>2. Replace `oob_pull_holds` container with `std::unique_ptr<ceph::rdma::pull_hold_manager>`.<br>3. Rename methods `deliver_oob` $\rightarrow$ `deliver_rdma`, `pull_oob_payloads` $\rightarrow$ `pull_rdma_payloads`, `oob_read_fences` $\rightarrow$ `rdma_read_fences`, and kick hooks $\rightarrow$ `rdma_read_kick`, `rdma_write_kick`. | `src/rdma/rdma_pull.h`<br>`src/rdma/rdma_read_delivery.h` |
| `src/osd/PrimaryLogPG.cc` | +1190 / -65 | 1. Direct read preparation & layout calculation (~150 lines).<br>2. Read push preparation, execution, and fencing (~350 lines).<br>3. Pulled write coordination, hold map management, and parking (~400 lines).<br>4. EC gather window synchronization and token passing (~150 lines). | **Major Encapsulation & Code Reduction:**<br>1. Move Direct Read layout and buffer acquisition (~150 lines) into `prepare_direct_read()` in `src/rdma/rdma_read_delivery.cc`.<br>2. Move Pulled Write Hold queue management (~150 lines) into `class pull_hold_manager` in `src/rdma/rdma_pull.cc`.<br>3. Replace all `osd->oob_executor_for()` calls with static `RDMAExecutor::rdma_write_async()` / `RDMAExecutor::rdma_read_async()`. | `src/rdma/rdma_read_delivery.cc`<br>`src/rdma/rdma_pull.cc`<br>`src/rdma/rdma_executor.cc` |
| `src/osd/scheduler/OpSchedulerItem.h` / `.cc` | +94 / -0 | Defines `PGOobPullKick` and `PGOobReadKick` scheduler queue items to resume ops after background RDMA transfers finish. | **Standardize naming.** Rename `PGOobPullKick` $\rightarrow$ `PGRdmaWriteKick` (wakes up parked write ops) and `PGOobReadKick` $\rightarrow$ `PGRdmaReadKick` (clears read fences and wakes waiting ops). Pure scheduler queue items; completely transport-agnostic. | *N/A (OSD Scheduler)* |

---

## 11. Asynchronous Execution & Completion Architecture

In the OSD op pipeline, RDMA transfers must not block the main op worker threads or hold PG locks while waiting for network fabric round-trips. The subsystem uses background transfer worker threads (`Transfers`), concurrency fences, request parking, and scheduler queue items (`PGRdmaReadKick`, `PGRdmaWriteKick`) to achieve fully non-blocking asynchronous execution.

### 11.1. RDMA Write Push Completion (`execute_plan` / `rdma_write_async`)

```
 [Op Worker Thread]          [Transfer Worker Thread]          [Transport (NIC)]          [OSD Shard Scheduler]
         │                              │                              │                            │
   PrimaryLogPG:                        │                              │                            │
   - Reads data from disk               │                              │                            │
   - Builds placement_plan              │                              │                            │
   - Submits push_job (submit_pushes) ─►│                              │                            │
   - If handed_off == true:             │                              │                            │
     * Sets rdma_read_fence on object   │                              │                            │
     * Drops PG Lock & returns          │                              │                            │
                                        │ RDMAExecutor:                │                            │
                                        │ rdma_write_async()           │                            │
                                        │ (CuObj / OFI Backend) ──────►│                            │
                                        │                              │ RDMA Write to              │
                                        │                              │ Client Window              │
                                        │◄─────────────────────────────│                            │
                                        │ Poll CQ / Completion Event   │                            │
                                        │                              │                            │
                                        │ oob_reply::send_reply()      │                            │
                                        │ (Sends MOSDOpReply to client)│                            │
                                        │                              │                            │
                                        │ queue_rdma_read_kick() ──────────────────────────────────►│
                                        │ (Queue PGRdmaReadKick)       │                            │
                                                                                                    │ PGRdmaReadKick::run():
                                                                                                    │ - Takes PG Lock
                                                                                                    │ - Clears rdma_read_fence
                                                                                                    │ - Wakes waiting ops
```

1. **Plan Formulation, Submission & Conditional Read Fencing**:
   - `PrimaryLogPG::complete_read_ctx()` detects that the op has an RDMA delivery descriptor.
   - It builds a `placement_plan` (a list of `<local_ofs, len, client_ofs>` triples) specifying where local buffer extents map into the remote client memory window.
   - The op's completion tracking is attached to an `oob_reply` join tracker, and `submit_pushes()` submits the `push_job` to `Transfers`.
   - **If handed off to background threads (`handed_off == true`)**: To prevent concurrent write ops from altering the object while the background RDMA push is traveling across the network, the primary installs a read fence (`rdma_read_fences`) on `hobject_t head`. Any subsequent write on that object is placed in the fence wait list. The op thread releases the PG lock via `hand_off()`.
   - **If executed synchronously (`handed_off == false`, e.g. 0 worker threads)**: The push already ran and completed inline inside `submit_pushes()`. No fence is added, and the reply is sent immediately without enqueuing a scheduler kick.
2. **Background Transport Execution**:
   - A `Transfers` worker thread dequeues the `push_job` and invokes `RDMAExecutor::rdma_write_async(...)` (formerly `OSDOobExecutor::execute_plan`).
   - The active backend (`CuObjBackend` or `OfiBackend`) initiates RDMA Write operations:
     - **cuObject**: Posts write work requests over the thread's Dynamically Connected Initiator (DCI) channel to the target DCT and polls completion queue entries (`ibv_poll_cq`).
     - **OfiBackend**: Invokes `ofi::Endpoint::write()`, which submits libfabric RMA write requests and waits for delivery-complete completion queue events or lease/drain timeout cutoff.
3. **Completion & Scheduling Kick (`PGRdmaReadKick`)**:
   - When all pushes associated with the `oob_reply` join tracker complete, `oob_reply::send_reply()` sends the `MOSDOpReply` with RDMA result metadata to the client messenger.
   - Immediately upon dispatching the reply, the completion handler calls `OSDService::queue_rdma_read_kick()`, placing a `PGRdmaReadKick` (formerly `PGOobReadKick`) onto the OSD shard's immediate scheduler queue.
   - When the OSD shard thread executes `PGRdmaReadKick::run()`, it re-acquires the PG lock, dissolves the object's `rdma_read_fences`, and wakes up/reschedules any client operations that were queued waiting for the read push to land.

---

### 11.2. RDMA Read Pull Completion (`execute_pull` / `rdma_read_async`)

```
 [Op Worker Thread]          [Transfer Worker Thread]          [Transport (NIC)]          [OSD Shard Scheduler]
         │                              │                              │                            │
   PrimaryLogPG:                        │                              │                            │
   - Detects delivery_t::FLAG_PULL      │                              │                            │
   - Creates pull_set & park in hold    │                              │                            │
   - Submits pull_job ─────────────────►│                              │                            │
   - Drops PG Lock & returns            │                              │                            │
     (PULLS_PARKED)                     │ RDMAExecutor:                │                            │
                                        │ rdma_read_async()            │                            │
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
                                        │ queue_rdma_write_kick() ─────────────────────────────────►│
                                        │ (Queue PGRdmaWriteKick)      │                            │
                                                                                                    │ PGRdmaWriteKick::run():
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
   - The worker invokes `RDMAExecutor::rdma_read_async(...)` (formerly `OSDOobExecutor::execute_pull`).
   - The transport backend reads client memory into local Arena staging buffers:
     - **cuObject**: Issues RDMA Read operations via `handlePutObject` across the thread's DCI channel and polls for completion.
     - **OfiBackend**: Issues RMA Read operations via `ofi::Endpoint::read()` and awaits completion queue notification.
   - As bytes arrive in local memory, the worker validates extent lengths and computes checksums (Castagnoli CRC32C and CRC64-NVME).
3. **Settlement & Read Kick (`PGRdmaReadKick`)**:
   - When all extents of the pull job complete (or fail), `pull_job::settle()` transitions the `pull_set` from `in_flight` to `settled` and retrieves all waiting targets.
   - It invokes `OSDService::queue_rdma_write_kick()`, enqueuing a `PGRdmaReadKick` (formerly `PGOobPullKick`) onto the PG's OSD shard queue.
   - When the OSD shard thread executes `PGRdmaReadKick::run()`:
     - It acquires the PG lock.
     - It unparks the parked write op and calls `pull_set::consume()`, moving the fetched staging buffers directly into `OSDOp.indata`.
     - The write request now possesses its full payload and proceeds down the standard OSD write pipeline (transaction generation, replication, BlueStore commit).
     - Upon write completion, all dependent ops waiting in the object's pull hold are unblocked and processed in order.

---

## 12. Execution Model & Concept Reference (RDMA Write Push vs. RDMA Read Pull)

### 12.1. Summary Comparison Table

| Architectural Concept | RDMA Write Push (Read Delivery Path) | RDMA Read Pull (Write Payload Path) |
|---|---|---|
| **Placement Geometry** | `rdma_placement_plan` (list of triples) | `rdma_placement_plan` (`linear_plan` per op) |
| **Op Descriptor** | `rdma_write_plan` (`read_push` in prototype) | `rdma_read_plan` (`pull_op` in prototype) |
| **Async Work Unit** | `rdma_write_job` (`push_job` in prototype) | `rdma_read_job` (`pull_job` in prototype) |
| **Execution Job Granularity** | **Per-Op** (1 `rdma_write_job` per op) | **Per-Request** (1 `rdma_read_job` per `MOSDOp`) |
| **Multi-Op Execution Flow** | **Concurrent** across worker threads | **Sequential / Serialized** on 1 worker thread |
| **Partial Failure Handling** | **Independent Fallback** (failed op goes inline) | **Strict All-or-Nothing** (aborts remaining pulls) |
| **Coordination / Join Tracker** | `rdma_write_results` (`oob_reply` in prototype) | `rdma_read_results` (`pull_set` in prototype) |
| **Object Concurrency Guard** | `rdma_read_fences` (blocks later writes) | `oob_pull_holds` (holds ops behind parked write) |
| **Scheduler Kick** | `PGRdmaWriteKick` (clears read fence) | `PGRdmaReadKick` (unparks write & consumes data) |

---

### 12.2. RDMA Write Push Concepts (Read Path)

1. **`rdma_placement_plan` (`placement_plan`)**:
   - A direction-agnostic geometric layout mapping local OSD buffer extents to remote client memory window offsets via `placement_triple`s ($\langle\text{local\_ofs}, \text{client\_ofs}, \text{len}\rangle$).
   - Can contain multiple disjoint ranges (e.g. `sparse_plan` for sparse file extents, `ec_direct_plan` for interleaving EC stripe chunks).
2. **`rdma_write_plan` (`read_push`)**:
   - Encapsulates the complete execution context for one read op: the placement plan, local buffer payload, target window token, timing bounds, and backend executor pointer.
3. **`rdma_write_job` (`push_job`)**:
   - A worker queue item inheriting `rdma_job` (`xfer_job`).
   - Represents the RDMA Write push of **a single op**.
   - Submitting a multi-op read request spawns multiple independent `rdma_write_job` instances that execute concurrently across `Transfers` worker threads.
4. **`rdma_write_results` (`oob_reply`)**:
   - An atomic join tracker shared across all `rdma_write_job`s in a request.
   - Allows independent fallback: if $op_0$ succeeds over RDMA but $op_1$ fails, $op_0$ data is cleared while $op_1$ falls back to inline delivery in `MOSDOpReply`.
   - The final `rdma_write_job` to complete triggers `rdma_write_results::send_reply()` and enqueues `PGRdmaWriteKick` to dissolve the object's read fence.

---

### 12.3. RDMA Read Pull Concepts (Write Path)

1. **`rdma_read_plan` (`pull_op`)**:
   - Describes the read parameters for a single pulled write op (length, remote window base offset, delivery token, checksum requirements).
2. **`rdma_read_results` (`pull_set`)**:
   - A stateful tracker attached to the `OpRequest` that records the pull lifecycle (`in_flight` $\rightarrow$ `settled` $\rightarrow$ `consumed`).
   - Stores the parked `kick_target` (`pgid`, `head`, `epoch`) and holds the fetched `bufferlist` memory until the PG resumes and consumes it into `OSDOp.indata`.
   - Safely handles interval changes and resends via `pulls_out`.
3. **`rdma_read_job` (`pull_job`)**:
   - A worker queue item inheriting `rdma_job` (`xfer_job`).
   - Represents the RDMA Read fetch for **the entire request** (contains a vector of `rdma_read_plan`s).
   - **Serialized Execution & Fail-Fast**: Executes each `rdma_read_plan` sequentially. If any op fails or times out past its lease deadline, the job immediately aborts remaining pulls to conserve network bandwidth and NIC resources.
   - **Transactional Atomicity**: All write payloads in a compound request must be present in local memory before the PG can log and replicate the transaction.
   - Upon completing all pulls, `rdma_read_job::settle()` settles `rdma_read_results` and triggers `PGRdmaReadKick` to unpark the write.
