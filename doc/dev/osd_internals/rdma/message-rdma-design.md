# RDMA Message Protocol and Descriptor Encoding — Design Document

Design document version 0.2, 18 Nov 2026  
Author: bill_scales@uk.ibm.com, written by Bob

## 1. Approach & Planning

### Goal

Provide a consistent, extensible, and backwards-compatible message-level interface across the Ceph messenger protocol for transferring RDMA memory window tokens and returning out-of-band execution results (including byte counts, hardware-calculated CRCs, and transfer status) for all client-to-OSD and OSD-to-OSD bulk data operations.

### Problem Statement

In standard Ceph deployments, bulk data (such as client I/O payloads, Erasure Coded shard traffic, replica transactions, and PG recovery/backfill extents) travels in-band across TCP/IP messenger connections serialized inside `ceph::buffer::list` payloads. As network bandwidth scales to 100GbE–400GbE and NVMe storage bandwidth exceeds tens of gigabytes per second, CPU overhead from messenger buffer allocations, memory copying, kernel networking context switches, and software checksumming becomes the primary throughput bottleneck.

The S3-over-RDMA and librados RDMA prototype introduced out-of-band zero-copy data delivery (via RoCEv2/InfiniBand RDMA Read/Write and libfabric OFI). However, review of the prototype codebase (`branch 73164-rdma`) reveals several design limitations and inconsistencies across message formats:

1. **Inconsistent Message Interfaces & Naming:** While [`MOSDOp`](src/messages/MOSDOp.h:32) and [`MOSDOpReply`](src/messages/MOSDOpReply.h:56) were given per-op descriptor vectors (`rdma_deliveries` containing `ceph::rdma::delivery_t` and `oob_results` containing `ceph::rdma::oob_result_t`), internal OSD messages like [`MOSDECSubOpRead`](src/messages/MOSDECSubOpRead.h:22) and [`MOSDECSubOpReadReply`](src/osd/ECMsgTypes.h:149) adopted ad-hoc string and extent fields (`push_token`, `pushed_crc`, `push_declined`), whereas other high-volume bulk messages like [`MOSDRepOp`](src/messages/MOSDRepOp.h:26), [`MOSDECSubOpWrite`](src/messages/MOSDECSubOpWrite.h:22), and PG recovery messages ([`MOSDPGPush`](src/messages/MOSDPGPush.h:20) and [`MOSDPGPushReply`](src/messages/MOSDPGPushReply.h:20)) remained strictly inline.
2. **Dense vs. Sparse Multi-Op Vectors:** The prototype serialized dense vectors (`std::vector<delivery_t>` and `std::vector<oob_result_t>`) mirroring `ops`. In mixed requests (e.g., combining a bulk read or write with `getxattr`, `stat`, or a Ceph class method), serializing full empty descriptor structs for non-RDMA sub-operations wastes network bandwidth and memory. Sparse vectors using `std::vector<std::optional<rdma_delivery_t>>` and `std::vector<std::optional<rdma_result_t>>` are required.
3. **Redundancy of Direction Flags (`FLAG_PULL`) Under Sparse Vectors:** The prototype's dense vectors needed an explicit `FLAG_PULL` bitmask in `delivery_t` to tell an RDMA Read pull from a push. With sparse vectors, the presence of an `rdma_delivery_t` plus the sub-operation opcode establishes the direction (Section 3.6), so the flag is redundant.
4. **Redundant and Disjoint CRC Formats in Descriptors:** The prototype defined separate fields (`crc64` and `crc32c`) and independent flag bits (`FLAG_CRC64NVME` and `FLAG_CRC32C`) inside `oob_result_t` and `crc_range_t`, bloating message headers and creating ambiguities when combining chunk ranges. A unified CRC model with a single active CRC type per message is needed.
5. **Resent Writes Cannot Replay RDMA Results:** The OSD answers a resent write from the PG log, which does not hold the `rdma_result_t` of a pulled write. The prototype's workaround is fragile and incomplete (see "Duplicate Write Detection and the `rdma_result_t` Problem" below).

#### The Intermediate Gateway CRC Problem & Resolution

Beyond message structural inconsistencies, zero-copy forwarding introduces a fundamental data integrity challenge for intermediate gateways (such as Ceph Object Gateway / RGW):

- **The Problem:** When RGW forwards a client's RDMA memory token directly to OSDs for true zero-copy GET or PUT operations, data flows directly between the OSD storage daemons and client memory. Because the gateway CPU never touches the payload bytes, RGW cannot compute or verify data checksums (such as S3 `CRC32C` or `CRC64NVME`) in software.
- **The Resolution:** Because the OSDs read and write the underlying storage blocks, the OSDs compute canonical CRCs on behalf of the gateway using hardware acceleration (ISA-L) and return these values in the reply message result structures (`rdma_results`). RGW can then validate user-supplied checksum headers on writes (PUT) or emit authoritative S3 checksum headers on reads (GET) without ever inspecting the payload bytes.

#### Duplicate Write Detection and the `rdma_result_t` Problem

The OSD guarantees idempotency for client writes. Clients (Objecter) resend a request, with the same `osd_reqid_t`, when a reply is lost, the connection drops, or the primary changes. A write must not be applied twice, and the client must receive the same result as the first execution. The OSD does this in `PrimaryLogPG::do_op()` ([`PrimaryLogPG.cc:2345`](src/osd/PrimaryLogPG.cc:2345)):

- For ops that `may_write()` or `may_cache()`, `check_in_progress_op()` looks up the `reqid` in the PG log (`pg_log_entry_t` via `caller_ops`, and the older `pg_log_dup_t` entries via `dup_index`, which keep the `reqid`, `version`, `user_version`, `return_code` and `op_returns` of requests trimmed from the log).
- On a hit the write is **not** re-executed. If it is committed, `reply_op_error()` sends a reply built purely from the stored fields. If it is still committing, the resend waits in `waiting_for_ondisk` and is answered when the original commits.
- Because the reply is rebuilt from the log, **anything the client needs in the reply must be in the log entry**. Write replies historically carry only a result code and versions, so these were sufficient. Return data is the exception: it is kept in `op_returns` when the request has `CEPH_OSD_FLAG_RETURNVEC`.

The new RDMA fields break this assumption. For a write whose payload the OSD pulls, `MOSDOpReply` carries an `rdma_result_t` (bytes pulled, CRC, CRC type, flags), and RGW and librados rely on it to validate S3 checksums and to know what happened to their registered memory window. That result exists only in the original reply. If a resend is answered as a duplicate and the result is not in the PG log, the OSD cannot reproduce it: the checksum is lost, and the OSD cannot tell the client whether its window was read, which forces the client to fence the window or fail the request.

**Therefore the `rdma_result_t` returned for a pulled write must be kept with the PG log entry** (and carried into `pg_log_dup_t` on trim), so a duplicate reply can replay it.

##### Why the Prototype's Storage Is Not Sufficient

The prototype encodes a small record (about 30 bytes: `bytes`, `flags`, `crc64`, `crc32c`) as the output of the pulled op, so that it is logged in `pg_log_entry_t::op_returns`. This avoids a PG log format change but has several problems.

**1. Storage depends on `RETURNVEC`, a client-chosen flag that changes every op in the request.** `CEPH_OSD_FLAG_RETURNVEC` ([`rados.h:488`](src/include/rados.h:488)) is a client opt-in that lets a write return data (it exists for cls methods that modify an object and also return output, such as the RGW 2PC queue). `op_returns` ([`pg_log_op_return_item_t`](src/osd/osd_types.h:4367): `rval` plus a `bufferlist`) therefore means "what this request returned to the client", and a dup is answered from that stored copy ([`PrimaryLogPG.cc:4559-4579`](src/osd/PrimaryLogPG.cc:4559)):

| | Without `RETURNVEC` (legacy write) | With `RETURNVEC` |
|---|---|---|
| Result code of the write | Forced to 0 on success | The real result of the ops |
| Output of each op in the reply | Discarded (`ignore_out_data`) | Returned to the client, per op |
| Output of each op in the PG log | Nothing | Everything (`set_op_returns()`) |
| An op output larger than `osd_max_write_op_reply_len` (default 64 bytes) | Ignored | The whole request fails with `-EOVERFLOW` |

Because the flag changes the behavior of **every** op, the prototype has two variants. The names are used in this document only; see the comments in [`oob_pull.h:381-417`](src/osd/oob_pull.h:381) and [`MOSDOp.h:214-226`](src/messages/MOSDOp.h:214), and [`doc/radosgw/s3-rdma.rst`](doc/radosgw/s3-rdma.rst).

- **Variant A1: the Objecter sets `RETURNVEC`.** `Objecter::_prepare_osd_op()` does so through `MOSDOp::wants_pull_records()` ([`Objecter.cc:3788`](src/osdc/Objecter.cc:3788)) when every op that is not a pull is one of `CREATE`, `SETALLOCHINT`, `WRITE`, `WRITEFULL`, `APPEND`, `TRUNCATE`, `ZERO`, `SETXATTR`, `RMXATTR`, `OMAPSETVALS`, `OMAPSETHEADER`, `OMAPRMKEYS`, `OMAPCLEAR`. The pull record is the op's output. It is logged with everything else by `set_op_returns()`, and the reply carries it in the op's output as well as in `rdma_results`.
- **Variant A2: no `RETURNVEC`.** Some other op, such as a `CALL` or a read, is in the request, and the Objecter cannot set the flag without changing that op's behavior. `finish_ctx()` ([`PrimaryLogPG.cc:9629-9646`](src/osd/PrimaryLogPG.cc:9629)) calls `keep_pull_records()`, which logs only the pull records. The reply carries no op output, only `rdma_results`.

Example (Variant A2). For an RGW-style request `[CALL (cls index prepare, returns 200 bytes), WRITEFULL (pulled, 4 MiB)]` the Objecter cannot set `RETURNVEC`: the 200-byte `CALL` output would exceed `osd_max_write_op_reply_len` and fail the whole request, including the write, with `-EOVERFLOW`. The OSD stores the record in the `WRITEFULL`'s output and drops the `CALL` output, so the log entry holds `op_returns = [ {}, {record} ]` and the reply carries `result = 0`, no op output, and `rdma_results = [nullopt, {bytes=4MiB, crc, ...}]`. A dup rebuilds `rdma_results` from `op_returns[1]`.

**2. One field with two meanings and three code paths.** In A1 `op_returns` holds what the client was sent. In A2 it holds OSD-private bookkeeping that no reply carried. `set_op_returns()` and `keep_pull_records()` must both persist the pull record, and `record_write_error()` has no pull code at all (item 3).

**3. A successful pulled write can be logged without its result.** A write that succeeds but changes nothing takes the `update_log_only` path and is logged by `record_write_error()` ([`PrimaryLogPG.cc:9510-9516`](src/osd/PrimaryLogPG.cc:9510), [`PrimaryLogPG.cc:4631-4653`](src/osd/PrimaryLogPG.cc:4631)). That path keeps `op_returns` only if `allows_returnvec() || result < 0` ([`PrimaryLogPG.cc:4651`](src/osd/PrimaryLogPG.cc:4651)) and does not call `keep_pull_records()`. A pulled write can reach it, because the pull happens before the ops run (examples in Section 3.5, "When the Field Is Set"). With `RETURNVEC` (A1) the record is stored; without it (A2) it is not, and a dup loses the byte count and CRC of the original attempt.

**4. Side effects of reusing the op output.**
- In A1 the encoded record is visible to the client in the pulled op's output, in addition to `rdma_results`. The client does not use it, but an internal encoding now appears in a reply.
- The `osd_max_write_op_reply_len` cap applies to the pull record. The default of 64 bytes is enough, but if an administrator lowers it below the record size, no record is stored and every dup of a pulled write reports `bytes = 0`.
- A client that sets `RETURNVEC` itself on a pulled write plus a `CALL` that returns more than `osd_max_write_op_reply_len` bytes gets `-EOVERFLOW` for the whole request, after the pull has already read the client's window. The reply to that failure must not mark the pulled op as declined.
- Nothing marks a slot as a pull record, so `decode_pull_record()` has to guess from the bytes and reject anything that does not look right.

**5. A dedicated PG log field is a persistent-format change.** The alternative to reusing `op_returns` is a dedicated field. It is persisted, replicated to peers, copied into `pg_log_dup_t` on trim, and re-encoded by every OSD that handles the entry, so it must be safe in a cluster with OSDs that do not know about it ("Upgrade & Backwards Compatibility").

**Resolution.** The result is stored in a dedicated `pull_results` field of `pg_log_entry_t`, carried into `pg_log_dup_t` on trim, and filled by one helper on every path that logs a write (Section 3.5).

### Why Is This Important?

Standardizing RDMA tokens and result structures across Ceph messages provides:
- **Consistent Developer & Maintenance Architecture:** Eliminates divergence between client-facing and inter-OSD message codecs.
- **True Zero-Copy Bulk Data Transfer:** Enables 100GbE–400GbE wire speeds with near-zero CPU consumption across client reads/writes, replication, EC reconstruction, and cluster recovery/backfill.
- **Uncompromised Data Integrity:** Delivers cryptographic/canonical CRC verification (CRC-64/NVME and CRC-32C) back to gateways and clients without breaking the zero-copy datapath.
- **Safe Heterogeneous Clusters:** Guarantees seamless backward compatibility and graceful degradation to inline messenger buffers when peering with older or non-RDMA nodes.

### Scope

#### In Scope (Requirements)
- Standardize wire protocol data structures: [`ceph::rdma::rdma_delivery_t`](src/common/rdma_token.h:162), [`ceph::rdma::rdma_result_t`](src/common/rdma_token.h:318), and [`ceph::rdma::rdma_crc_range_t`](src/common/rdma_token.h:263) for all messages.
- Sparse multi-op descriptor vectors using `std::vector<std::optional<rdma_delivery_t>>` and `std::vector<std::optional<rdma_result_t>>`.
- Removal of redundant `FLAG_PULL` direction flag in favor of opcode-directed RDMA execution.
- Unified CRC request/response representation with a single CRC type tag (`rdma_crc_type_t`) and unified 64-bit CRC field.
- Full message protocol specification for Client $\leftrightarrow$ Primary OSD messages:
  - [`MOSDOp`](src/messages/MOSDOp.h:32) (multi-op requests with write pull and read push delivery descriptors)
  - [`MOSDOpReply`](src/messages/MOSDOpReply.h:56) (multi-op replies with byte counts, transfer settlement flags, combined CRCs, and per-range CRC lists)
- Full message protocol specification for Inter-OSD messages:
  - Erasure Coding: [`MOSDECSubOpRead`](src/messages/MOSDECSubOpRead.h:22) / [`MOSDECSubOpReadReply`](src/osd/ECMsgTypes.h:149) and [`MOSDECSubOpWrite`](src/messages/MOSDECSubOpWrite.h:22) / [`MOSDECSubOpWriteReply`](src/osd/ECMsgTypes.h:103)
  - Replication: [`MOSDRepOp`](src/messages/MOSDRepOp.h:26) / [`MOSDRepOpReply`](src/messages/MOSDRepOpReply.h:31)
  - PG Recovery & Backfill: [`MOSDPGPush`](src/messages/MOSDPGPush.h:20) (multi-chunk push delivery descriptors `rdma_deliveries`) and [`MOSDPGPushReply`](src/messages/MOSDPGPushReply.h:20) (multi-chunk push commit results `rdma_results`). Note: [`MOSDPGPull`](src/messages/MOSDPGPull.h:21) remains a pure metadata control request carrying no payload data and requires no RDMA structures.
- End-to-end CRC generation, combining, and propagation rules for both Read (Push) and Write (Pull) flows.
- Multi-op alignment, validation, error handling, and timeout/lease enforcement.
- The lease and fence for inter-OSD descriptors (Section 3.9): the send stamp in `rdma_delivery_t` (in receiver's `mnow`; 0 means count from receipt), its translation by the OSD heartbeat clock bound, and the lease and fence rules across the three kinds of token ([`rdma-lease-and-fencing.md` 1.3, 3.13](doc/dev/osd_internals/rdma/rdma-lease-and-fencing.md:200)): Kind 1 forwarded client tokens, Kind 2 OSD-owned Arena buffers (where invalidation and region re-key on failure via `buffer_rdma_complete(outcome)` replaces sender time fences; [`rdma-component-design.md` 3.7.4](doc/dev/osd_internals/rdma/rdma-component-design.md:1900)), and Kind 3 OSD as Objecter client.
- Safe serialization with trailing optional fields, gating on `require_osd_release >= umbrella` (no new feature bit), and fallback degradation to in-band transmission.
- Duplicate (resent) write handling: new `pull_results` fields in `pg_log_entry_t` and `pg_log_dup_t` so a resent pulled write is answered with its original `rdma_result_t` (Section 3.5), and the upgrade rules that make the PG log change safe.

### Customer Facing Story / High-Level User Stories

1. **Zero-Copy Client Writes (MVP):** *As a storage client/gateway, I want to send write operations containing only memory window descriptors in `MOSDOp`, so that the OSD pulls the payload directly via RDMA Read without messenger memory copying.*
2. **Zero-Copy Client Reads (MVP):** *As a storage client/gateway, I want to provide memory window descriptors in `MOSDOp` read requests, so that OSDs RDMA-Write data directly into my destination buffer and return byte counts and computed CRCs in `MOSDOpReply`.*
3. **Gateway End-to-End Integrity Verification (MVP):** *As an RGW gateway forwarding client RDMA tokens, I want OSDs to calculate and return CRC-32C or CRC-64/NVME in `MOSDOpReply` for both reads and writes, so that RGW can validate and commit S3 checksums without touching the payload data.*
4. **Zero-Copy Inter-OSD Replication and EC Gathering:** *As a cluster operator, I want primary and replica/EC OSDs to exchange sub-op read and write data via RDMA tokens, eliminating internal cluster network CPU overhead.*
5. **High-Speed Zero-Copy PG Recovery & Backfill:** *As an administrator recovering degraded placement groups, I want PG Push/Pull messages to transfer object chunks via RDMA tokens, dramatically shortening recovery windows while minimizing CPU impact on active client I/O.*

### Success Criteria

- 100% consistent use of canonical RDMA delivery descriptors (`rdma_delivery_t`) and result structures (`rdma_result_t`) across all identified bulk data messages.
- 0 bytes of bulk data payload serialized over TCP messenger connections when RDMA is negotiated.
- Bit-accurate CRC-32C and CRC-64/NVME return verification for single-extent, multi-extent, and erasure-coded striped read/write operations without multi-CRC payload bloat.
- 100% transparent fallback to standard in-band bufferlists when communicating with legacy OSDs or when an RDMA lease/transfer is declined.
- A resent pulled write is never executed twice and is answered with its original `bytes`, CRC and CRC type, whether the duplicate is found in the live PG log, in the trimmed dups list, or after primary failover.

### High-Level Solution

The message protocol design introduces standard delivery tokens and out-of-band execution descriptors across all Ceph messages handling bulk data.

#### Key Architectural Flows

##### 1. Write Operation Flow (Client Pull $\rightarrow$ Primary Staging $\rightarrow$ Peer RDMA Pull)
For a write operation, the Primary OSD stages incoming data by executing an RDMA Read pull from the client's registered memory window. The Primary then coordinates with Replicas (for replicated pools) or EC Shards (for erasure coded pools) by passing internal RDMA memory window tokens referencing the Primary's staging buffers. Each peer OSD executes an RDMA Read to pull its respective payload directly from the Primary OSD memory into local memory before writing to storage.

```mermaid
sequenceDiagram
    autonumber
    participant Client as Client / RGW
    participant Primary as Primary OSD
    participant Peer as Replica / EC Shard OSD

    Note over Client,Primary: Phase 1: Ingest Client Write (RDMA Read)
    Client->>Primary: MOSDOp (Ops + rdma_deliveries[opt<rdma_delivery_t>[CRC32C, token_client]])
    Primary->>Client: RDMA Read (Pull payload into Primary staging buffer)
    Client-->>Primary: RDMA Data Ingested (Zero-Copy)
    Primary->>Primary: BlueStore Commit & Stage Buffer in Memory

    Note over Primary,Peer: Phase 2: Inter-OSD Write Propagation (RDMA Read)
    Primary->>Peer: MOSDRepOp / MOSDECSubOpWrite (rdma_delivery_t[token_primary_staging])
    Peer->>Primary: RDMA Read (Pull payload from Primary staging buffer)
    Primary-->>Peer: RDMA Data Transferred (Zero-Copy)
    Peer->>Peer: BlueStore Commit
    Peer-->>Primary: MOSDRepOpReply / MOSDECSubOpWriteReply (rdma_result_t[FLAG_LANDED])

    Note over Primary,Client: Phase 3: Client Acknowledgment
    Primary->>Client: MOSDOpReply (rdma_results[opt<rdma_result_t>[bytes, crc32c, FLAG_LANDED]])
```

##### 2. Read Operation Flow (Direct EC Shard to Client Push)

Note: With support for direct reads it is faster for the client to split read requests and issue one request per OSD, however issuing a read to the primary and having it stage data from other OSDs is still supported. The example here just illustrates how an RDMA token can be forwarded with the data transfer happening from the OSD with the data straight back to the client.

For an Erasure Coded read operation, the Primary OSD receives the client read request containing the client's destination RDMA memory window token. Rather than gathering all shard data back to the Primary and relaying it to the client, the Primary forwards the client RDMA token (with appropriate stripe sub-window offsets) directly to each EC Shard OSD via [`MOSDECSubOpRead`](src/messages/MOSDECSubOpRead.h:22). Each EC Shard OSD reads its stripe chunk from local storage and performs an RDMA Write directly into the Client's destination memory window. The shards return chunk CRCs and landing confirmations to the Primary via [`MOSDECSubOpReadReply`](src/osd/ECMsgTypes.h:149), and the Primary combines the CRCs and completes the client request via [`MOSDOpReply`](src/messages/MOSDOpReply.h:56).

**Primary Reply Rule for Forwarded Client Tokens:** The Primary OSD sends `MOSDOpReply` to the client only after *every* forwarded shard has replied (or timed out / errored). The primary combines the chunk CRCs via `ceph::rdma::fold_crc32c_ranges()` / `fold_crc64_ranges()` into the single authoritative `rdma_result_t`. If any shard fails, times out, or returns `FLAG_DECLINED`, the primary either falls back (e.g. reading missing chunks inline or serving from primary) or returns an error result; it never acknowledges completion before all forwarded shards have finished their remote writes. Note that Fast Read (`fast_read`) does not forward client tokens; fast read requests read inline or through the primary gather flow.

```mermaid
sequenceDiagram
    autonumber
    participant Client as Client / RGW
    participant Primary as Primary OSD
    participant Shard1 as EC Shard OSD 1
    participant Shard2 as EC Shard OSD 2

    Note over Client,Primary: Step 1: Client Issues Read Request
    Client->>Primary: MOSDOp (Read Op + rdma_deliveries[opt<rdma_delivery_t>[token_client, CRC32C]])

    Note over Primary,Shard2: Step 2: Primary Forwards Token to EC Shards
    par Shard 1 Read
        Primary->>Shard1: MOSDECSubOpRead (rdma_delivery_t[token_client, ofs=0])
        Shard1->>Shard1: BlueStore Read Chunk 1 & Calculate CRC
        Shard1->>Client: RDMA Write (Push Chunk 1 directly to Client Buffer)
        Shard1-->>Primary: MOSDECSubOpReadReply (rdma_result_t[rdma_crc_range_t: ofs=0, len=4K, crc=crc32c_1])
    and Shard 2 Read
        Primary->>Shard2: MOSDECSubOpRead (rdma_delivery_t[token_client, ofs=4K])
        Shard2->>Shard2: BlueStore Read Chunk 2 & Calculate CRC
        Shard2->>Client: RDMA Write (Push Chunk 2 directly to Client Buffer)
        Shard2-->>Primary: MOSDECSubOpReadReply (rdma_result_t[rdma_crc_range_t: ofs=4K, len=4K, crc=crc32c_2])
    end

    Note over Primary,Client: Step 3: Primary Folds CRCs & Acknowledges Client
    Primary->>Primary: fold_crc_ranges(CRC32C, [range_1, range_2])
    Primary->>Client: MOSDOpReply (rdma_results[opt<rdma_result_t>[bytes=8K, crc=combined, FLAG_LANDED]], data=empty)
```

##### 3. PG Recovery & Backfill Flows (Push vs. Pull Sequences)
PG recovery utilizes two distinct message sequences depending on whether the primary is pushing data to a recovering replica or pulling missing objects from a peer shard:
- **Sequence 1: Primary-Initiated Push (Backfill / Replica Recovery):** The Primary OSD pushes missing objects to a recovering replica. The Primary stages object chunks in memory, advertises memory window tokens in `MOSDPGPush` via `rdma_deliveries`, and the recovering replica pulls the chunks via RDMA Read (or the Primary RDMA-Writes to registered replica buffers), commits the data to local disk, and returns disk commit status and CRCs in `MOSDPGPushReply` via `rdma_results`.
- **Sequence 2: Primary-Initiated Pull (Primary Recovery):** When the Primary OSD is missing objects, it sends `MOSDPGPull` containing metadata request descriptors (`PullOp`s) to a peer shard. `MOSDPGPull` carries no bulk data and requires no RDMA structures. The peer shard processes the pull request, reads the requested object extents, and initiates a `MOSDPGPush` containing `rdma_deliveries` back to the Primary. The Primary pulls the data via RDMA Read, writes to local disk, and sends `MOSDPGPushReply` containing `rdma_results` back to the peer shard.

In both sequences, all bulk payload transfer and RDMA execution occur exclusively across the `MOSDPGPush` $\rightarrow$ `MOSDPGPushReply` message pair.

##### 4. Resent (Duplicate) Write Flow
If the reply to a pulled write is lost, the client resends the request with the same `reqid`. The primary recognizes it from the PG log and does not pull or execute it again. It replays the `rdma_result_t` stored in the PG log entry when the write first completed, so the client still learns the byte count, CRC and window state of the original attempt (Section 3.5).

```mermaid
sequenceDiagram
    autonumber
    participant Client as Client / RGW
    participant Primary as Primary OSD
    participant Log as PG Log (entry / dup)

    Client->>Primary: MOSDOp (pulled write, reqid R)
    Primary->>Client: RDMA Read (pull payload)
    Primary->>Log: Commit write + pull_results[op_index, bytes, crc, crc_type, flags]
    Primary--xClient: MOSDOpReply (lost)
    Client->>Primary: MOSDOp (resend, reqid R, rdma_delivery_t)
    Primary->>Log: get_request(R) -> version, return_code, pull_results
    Primary->>Client: MOSDOpReply (dup: original rdma_results replayed, no second pull)
```

#### Differences from Prototype Implementation
The prototype in branch `73164-rdma` demonstrated feasibility but evolved incrementally. Section 3.2 details the complete message comparison matrix, and Section 3.3 details the concrete architectural differences and required refactorings between the prototype and this production design.

### User Experience

Cluster administrators configure out-of-band RDMA transports via standard Ceph configuration options (`oob_client_transports`, `oob_cluster_transport`). Clients and storage gateways interact with standard APIs (librados and S3) with RDMA tokens automatically embedded into message envelopes. If RDMA endpoints are unreachable or mismatched, messages automatically and transparently fall back to standard in-band bufferlists without user intervention or client I/O errors.

### Limitations

- **Memory Registration Lifetime:** Client memory windows must remain registered and unchanged until the request reply is received or the delivery lease plus transport drain time (counted from the send, `rdma-lease-and-fencing.md` 3.2 and 3.9) expires. The same holds between OSDs for the memory a sender advertises (gather buffers, staging buffers, push buffers): the sender keeps it until its `quiet_at` (Section 3.9).
  - *Permanent design choice:* Required by the asynchronous hardware nature of RDMA.
- **Client Transport Compatibility:** Both communicating endpoints must share a common RDMA transport provider (e.g., `verbs;ofi_rxm` or `cuobj`).
  - *Permanent design choice:* Transports negotiate capabilities; mismatched endpoints automatically fall back to standard TCP inline messages.

### Delivery Target

- **Target Release:** Umbrella
- **Risk Level:** Medium (isolated to message codecs and out-of-band delivery handlers; fallback ensures zero regression on TCP paths).
- **Delivery:** Upstream first.

### Milestones

1. **Design Approved:** Message wire formats, multi-op indexing, and CRC rules finalized.
2. **Core Types & Codec Standardization:** `rdma_delivery_t`, `rdma_result_t`, and `rdma_crc_range_t` implemented and unit-tested in `ceph-dencoder`.
3. **Client $\leftrightarrow$ OSD Message Implementation:** `MOSDOp` / `MOSDOpReply` RDMA descriptors stabilized with ISA-L CRC support, `require_osd_release >= umbrella` gating, and the `pull_results` PG log fields for resent writes.
4. **Inter-OSD Message Implementation:** `MOSDECSubOp*`, `MOSDRepOp*`, and `MOSDPG*` messages updated with unified RDMA descriptors.
5. **Gateway & Multi-Node Validation:** RGW S3 zero-copy GET/PUT and PG recovery stress testing complete on multi-node RDMA testbeds.

### Standard Stories

- **DST Material:** Required. Provide deep-dive documentation on RDMA message formats, packet captures, and diagnostic procedures for field engineers.
- **Documentation:** Update developer documentation regarding Ceph wire protocols and message versioning.

### Risks

- **Risk:** Message encoding changes could break inter-version compatibility during rolling upgrades.
  - *Likelihood:* Low. *Impact:* High.
  - *Mitigation:* Gated by `require_osd_release >= umbrella` (clients send descriptors only after every OSD is upgraded and the release is raised) and trailing optional fields that legacy OSDs safely ignore.
- **Risk:** The PG log format change (`pull_results` in `pg_log_entry_t` and `pg_log_dup_t`) corrupts or loses log entries when decoded by an older OSD or by Crimson.
  - *Likelihood:* Low. *Impact:* High.
  - *Mitigation:* The existing compat versions are kept so older decoders skip the field; the monitor refuses to boot OSDs without `SERVER_UMBRELLA` after the bump; `ceph-dencoder` corpus and upgrade tests cover old and new versions; a missing result degrades to a safe reply (see "Upgrade & Backwards Compatibility").
- **Risk:** Hardware CRC calculation discrepancies between ISA-L, CPU SSE4.2/ARM CRC instructions, and BlueStore checksums.
  - *Likelihood:* Medium. *Impact:* High.
  - *Mitigation:* Exhaustive unit tests comparing ISA-L CRC-64/NVME and CRC-32C against canonical test vectors across all stripe and chunk boundary conditions.

---

## 2. Externally-Visible Changes

### New ways operations can be failed

A read with an RDMA descriptor never fails because of RDMA. The push is advisory: if it is refused or fails, the data is returned inline and the `rdma_result_t` reports `FLAG_DECLINED`. A write whose payload the primary pulls (RDMA Read) has no other copy of its data, so a pull that cannot be done fails the request. The table lists the new failures and their return codes. Where a code says "nothing was sent", the client may resend the write with the payload inline. A resent write that the PG log recognizes as a duplicate (Section 3.5) gets the original return code back.

| Failure Mode | Detection | Return Code | Client Action |
|---|---|---|---|
| **No RDMA transport can pull from the token** (OSD has no transport, was built without one, or does not recognize the token) | Primary OSD, before any transfer. | `-EOPNOTSUPP` (nothing was sent) | Resend with the payload inline. |
| **Delivery lease expired** (the request was sent more than the OSDMap delivery lease, `OSDMap::rdma_delivery_lease`, ago, including time spent queued in the PG; counted from the client send stamp when it has one, from receipt otherwise) | Primary OSD checks the lease before it starts the pull. | `-EOPNOTSUPP` (nothing was sent) | Resend with the payload inline. |
| **Client message throttle has no room** for the pulled bytes | Primary OSD reserves the pulled bytes against the client message throttle before pulling. | `-EOPNOTSUPP` (nothing was sent) | Resend with the payload inline, which the messenger throttles normally. |
| **Transport refuses the read before any data goes out** (payload larger than the transport stages, arena full, channel busy, too little of the lease left to start) | Executor refuses the pull. | `-EOPNOTSUPP` (nothing was sent) | Resend with the payload inline. |
| **Pull started and then failed or was cut off** (invalid address or key, hardware completion error, transfer past its lease plus drain time) | RDMA completion error or timeout after data may have been read. | `-EIO` | The OSD may have read the window; the client must fence the window before reuse. Nothing was written. |
| **Unsupported pull flags** in `rdma_delivery_t` | Primary OSD validates flags against the known set. | `-EOPNOTSUPP` | Correct the descriptor. |
| **Malformed pull descriptor** (pull on an op that is not `WRITE`/`WRITEFULL`, a pull op that also carries inline data, or a pull descriptor with an empty token) | Primary OSD; the Objecter also rejects an empty token before sending. | `-EINVAL` | Correct the request. |
| **Cluster cannot pull** (`require_osd_release` is below the release that understands descriptors, so the Objecter would send the write with no data) | Objecter, before sending. An older OSD that did receive the descriptor-less write fails it for its missing data. | `-EOPNOTSUPP` from the Objecter; `-EINVAL` from an older OSD | Send the payload inline. |
| **Request would fail whatever its payload** (append-only EC pool write at the wrong offset; offset plus length above `osd_max_object_size`; full pool with `FULL_TRY`; `ORDERSNAP` violation) | Primary OSD checks before it pulls anything, and declines the pulls. | The error the same write would get inline: `-EINVAL` (EC append-only), `-EFBIG`, `-ENOSPC` / `-EDQUOT`, `-EOLDSNAPC` | As for an inline write; nothing was read from the window. |
| **Pulled bytes plus inline bytes exceed `osd_max_write_size`** | `do_op()` counts pulled bytes as if they were inline. | `-EMSGSIZE` | Split the write. |
| **CRC mismatch on out-of-band delivery** | RGW or client compares the returned `rdma_result_t` CRC with object metadata or a supplied digest. | `-EIO` from librados; S3 `BadDigest` from RGW | Retry the operation or investigate transport corruption. |

---

## 3. Design

### External Changes / Interfaces

The RDMA message protocol introduces standardized serialization of delivery descriptors and execution results across all message classes handling bulk data.

### Detailed Design

#### 3.1 Message Architecture Overview

Bulk data transfer messages in Ceph are organized into two structural patterns:
1. **Multi-Op Messages (`MOSDOp`, `MOSDOpReply`, `MOSDPGPush`, `MOSDPGPushReply`):** Carry sparse vectors `std::vector<std::optional<rdma_delivery_t>>` and `std::vector<std::optional<rdma_result_t>>` maintaining 1:1 index alignment with sub-operations. Non-RDMA operations serialize as `std::nullopt` (a 1-byte boolean tag), eliminating struct allocation and bandwidth overhead. Note that `MOSDPGPull` carries only metadata recovery requests (`PullOp`s) and requires no RDMA structures.
2. **Single-Op Messages (`MOSDECSubOpRead/Write`, `MOSDRepOp` and their replies):** Embed singular `std::optional<rdma_delivery_t>` and `std::optional<rdma_result_t>` fields directly in the message or sub-op payload.

Data direction is determined directly by the operation opcode:
- **Write / Ingest:** Target OSD executes an RDMA Read pull from the sender's memory window into local storage buffers.
- **Read / Egress:** Sender OSD executes an RDMA Write push directly into the target's memory window.

PG recovery message sequences (`MOSDPGPull` as a metadata-only trigger, then all payload movement across `MOSDPGPush` $\rightarrow$ `MOSDPGPushReply`) are described in Section 1, Key Architectural Flows, flow 3. Resent writes are answered from the PG log (flow 4, Section 3.5).

---

#### 3.2 Message Comparison & Target RDMA State

The table below details all bulk data messages, comparing their legacy state, prototype implementation, and the target production design:

| Message Class | Purpose & Traffic Flow | Legacy State (In-Band) | Prototype State (73164-rdma) | Production Design (Standardized) |
|---|---|---|---|---|
| **`MOSDOp`** | Client $\rightarrow$ Primary OSD requests (Reads, Writes, Multi-ops) | Payload in `data` bufferlist; partitioned via `split_osd_op_vector_in_data()`. | Added trailing dense `std::vector<delivery_t>` with `FLAG_PULL`. | **Standardized Sparse Multi-Op:** `std::vector<std::optional<rdma_delivery_t>> rdma_deliveries` aligned 1:1 with `ops`. Gated by `require_osd_release >= umbrella`. Opcode determines direction (pull for writes, push for reads). Supports `FLAG_WANT_CRC`, `rdma_crc_type_t`, and `FLAG_PRIOR_SETTLED`. |
| **`MOSDOpReply`** | Primary OSD $\rightarrow$ Client replies (Read data, Write acks) | Read payload returned in `data` bufferlist; partitioned via `split_osd_op_vector_out_data()`. | Added trailing dense `std::vector<oob_result_t>`. | **Standardized Sparse Multi-Op:** `std::vector<std::optional<rdma_result_t>> rdma_results` aligned 1:1 with `ops`. Delivers byte counts, landed/declined flags, single unified CRC, and `vector<rdma_crc_range_t>`. |
| **`MOSDECSubOpRead`** / `ECSubRead` | Primary OSD $\rightarrow$ EC Shard OSD (read subchunk/gather) | Shard read data requested without tokens; data returned inline. | Added ad-hoc `std::string push_token` in `ECSubRead`. | **Standardized Single-Op:** Embed `std::optional<rdma_delivery_t> rdma_delivery` in `ECSubRead`. The token names either a **gather buffer** (a `REMOTE_WRITE` arena buffer that the primary allocated for this shard, `rdma-component-design.md` 14) or the client's window, forwarded directly. Carries the offset and requested CRC type. |
| **`MOSDECSubOpReadReply`** / `ECSubReadReply` | EC Shard OSD $\rightarrow$ Primary OSD (returned subchunk) | Shard data returned inline in `buffers_read` map. | Added ad-hoc `pushed` extent map, `uint32_t pushed_crc`, and `bool push_declined`. | **Standardized Single-Op:** Embed `std::optional<rdma_result_t> rdma_result` in `ECSubReadReply`. It carries the byte count, the unified CRC and the settled flags (`FLAG_LANDED`, `FLAG_DECLINED`). It does **not** say which object extents were pushed, because `rdma_result_t` has no object offsets: the reply keeps its own extent map for that (`pushed`, as in the prototype), next to `rdma_result`. See 3.3 item 10 for the CRC form. |
| **`MOSDECSubOpWrite`** / `ECSubWrite` | Primary OSD $\rightarrow$ EC Shard OSD (write subchunk/parity) | Full encoded shard data serialized in `ObjectStore::Transaction t` bufferlist. | In-band only. | **Standardized Single-Op:** Add `std::optional<rdma_delivery_t> rdma_delivery` in `ECSubWrite`. EC shard pulls stripe payload directly from primary OSD staging memory via RDMA Read. |
| **`MOSDECSubOpWriteReply`** / `ECSubWriteReply` | EC Shard OSD $\rightarrow$ Primary OSD (write commit ack) | Simple commit/applied booleans and `last_complete` eversion. | In-band only. | **Standardized Single-Op:** Add `std::optional<rdma_result_t> rdma_result` in `ECSubWriteReply` confirming pulled byte count, landed status, and CRC verification. |
| **`MOSDRepOp`** | Primary OSD $\rightarrow$ Replicated OSDs (replica write transaction) | Write transaction and raw object data serialized in `txn_payload` / `middle` buffer. | In-band only. | **Standardized Single-Op:** Add `std::optional<rdma_delivery_t> rdma_delivery` to `MOSDRepOp`. Replica pulls transaction payload directly from primary memory via RDMA Read. |
| **`MOSDRepOpReply`** | Replicated OSD $\rightarrow$ Primary OSD (replica write ack) | Return code, ack type (`CEPH_OSD_FLAG_ONDISK`), and `last_complete_ondisk`. | In-band only. | **Standardized Single-Op:** Add `std::optional<rdma_result_t> rdma_result` to `MOSDRepOpReply` reporting pull completion, CRC, and disk commit status. |
| **`MOSDPGPull`** / `PullOp` | Degraded Primary $\rightarrow$ Recovery Source OSD (request peer push) | Requests extents via `std::vector<PullOp> pulls`; data returned in `MOSDPGPush`. | In-band only. | **No RDMA Structures Needed:** Pure metadata request triggering recovery push. The peer OSD responds by initiating `MOSDPGPush` carrying `rdma_deliveries`. |
| **`MOSDPGPush`** / `PushOp` | Recovery Source OSD $\rightarrow$ Degraded OSD (pushed recovery extents) | Carries raw chunk in `PushOp::data` bufferlist alongside omap and xattrs. | In-band only. | **Standardized Sparse Multi-Op:** `PushOp::data` left empty; `MOSDPGPush` carries `std::vector<std::optional<rdma_delivery_t>> rdma_deliveries` aligned 1:1 with `pushes`, advertising source memory window tokens for receiver to pull via RDMA Read. |
| **`MOSDPGPushReply`** / `PushReplyOp` | Degraded OSD $\rightarrow$ Recovery Source OSD (push ack & commit confirmation) | Simple acknowledgments in `std::vector<PushReplyOp>`. | In-band only. | **Standardized Sparse Multi-Op:** Add `std::vector<std::optional<rdma_result_t>> rdma_results` aligned 1:1 with `replies` confirming pull completion, local disk commit, and returning computed CRCs. |

---

#### 3.3 Key Differences Between Prototype and Production Architecture

1. **Sparse Descriptors via `std::optional`:** Replaces dense `std::vector<delivery_t>` with `std::vector<std::optional<rdma_delivery_t>>` and `std::vector<std::optional<rdma_result_t>>`.
2. **Elimination of Redundant `FLAG_PULL`:** `FLAG_PULL` is removed from descriptors (Section 3.6).
3. **Unified CRC Model:** Replaces independent dual-CRC fields with a single `FLAG_WANT_CRC` flag, `rdma_crc_type_t` tag, and unified 64-bit `uint64_t crc` field.
4. **Renaming to Canonical Types:** `delivery_t` $\rightarrow$ `rdma_delivery_t`, `oob_result_t` $\rightarrow$ `rdma_result_t`, `crc_range_t` $\rightarrow$ `rdma_crc_range_t`.
5. **`require_osd_release` Gating:** Gates all RDMA message encoding behind `require_osd_release >= umbrella`, plus a per-connection `SERVER_UMBRELLA` check between OSDs (see "Upgrade & Backwards Compatibility").
6. **Performance Counter Segmentation & Renaming:** Replaces the single generic `osd_oob` counter group with two dedicated domains (`osd_rdma_client` and `osd_rdma_peer`), renamed to adhere to standard Ceph naming conventions (`op_rdma_*` and `subop_rdma_*`).
7. **Logging and Trace Prefixes:** Standardized debug logging prefix from `oob:` to `rdma:`.
8. **Dedicated PG Log Field for the Pull Result:** Replaces the prototype's use of `pg_log_entry_t::op_returns` (storage tied to `RETURNVEC`, several code paths, `update_log_only` not covered; see Section 1) with a `pull_results` field in `pg_log_entry_t` (v16) and `pg_log_dup_t` (v3), filled by one helper and independent of `RETURNVEC` (Section 3.5).
9. **One Write Job for Client Reads and EC Gather:** The OSD runs the RDMA write of a client read and of an `ECSubRead` push through one job and one sink interface, in place of two job classes (`rdma-component-design.md` 13). The messages do not change for this. `rdma_delivery_t` and `rdma_result_t` already describe both, and the sink decides where the reply goes (`MOSDOpReply` or `ECSubReadReply`).
10. **Gather Buffers Replace Gather Windows:** The destination of an `ECSubRead` push is an Arena buffer that the primary allocates with remote-write access via `Arena::alloc()` and exposes via `buffer_token()` ([`rdma-component-design.md` 3.7.4](doc/dev/osd_internals/rdma/rdma-component-design.md:1900), [`memory-pool.md` 7.4](memory-pool.md:440)). On completion or failure, the primary calls `buffer_rdma_complete(outcome)`. Consequences for this document:
    - The token in `ECSubRead::rdma_delivery` names a buffer of the size the primary asked for, and `base_offset` is relative to it. The shard sees no difference.
    - After a `LANDED` reply the primary checks the CRC and uses the data in place. On completion or error, `buffer_rdma_complete(outcome)` is invoked. If an error or lease expiry occurs, or on backends requiring key revocation on release, the buffer's region is marked `PENDING_REKEY` and quarantined until re-keyed. No time fence or copying out to fence applies to OSD-owned Arena buffers.
    - The CRC that the shard returns for a gather push is the CRC-32C of the pushed bytes. The production design uses the canonical form for every `rdma_result_t`.

---

#### 3.4 Unified Wire Protocol and Data Structures

All RDMA operations utilize three canonical structures defined in [`src/common/rdma_token.h`](src/common/rdma_token.h:18):

##### CRC Type Enumeration
```cpp
enum class rdma_crc_type_t : uint8_t {
  NONE      = 0,
  CRC32C    = 1,  // Canonical Castagnoli CRC-32C (S3 standard)
  CRC64NVME = 2   // Canonical CRC-64/NVME (NVMe-oF / RocksDB standard)
};
```

##### 1. `ceph::rdma::rdma_delivery_t` (Request Descriptor)
Carried on request messages to identify the remote memory window and transfer options:
```cpp
struct rdma_delivery_t {
  static constexpr uint32_t FLAG_WANT_CRC       = 1u << 0;  // Request CRC calculation in reply
  static constexpr uint32_t FLAG_PRIOR_SETTLED  = 1u << 1;  // Resent op: prior attempts settled
  static constexpr uint32_t KNOWN_FLAGS         = FLAG_WANT_CRC | FLAG_PRIOR_SETTLED;

  std::string token;                                // Opaque RDMA descriptor ("addr:size:rkey:...")
  uint64_t base_offset = 0;                         // Offset relative to token window start
  uint32_t flags = 0;                               // FLAG_* bitmask
  rdma_crc_type_t crc_type = rdma_crc_type_t::NONE; // Active CRC type requested
  int64_t send_stamp = 0;                           // Lease origin in the receiver's mnow; 0 = count from receipt (see 3.9)

  bool empty() const { return token.empty(); }

  void encode(ceph::buffer::list& bl) const;
  void decode(ceph::buffer::list::const_iterator& p);
};
WRITE_CLASS_ENCODER(rdma_delivery_t)
```

##### 2. `ceph::rdma::rdma_crc_range_t` (Contiguous Range CRC Breakdown)
Represents a single contiguous extent delivered via RDMA and its associated checksum:
```cpp
struct rdma_crc_range_t {
  uint64_t ofs = 0;  // Client-window offset (relative to token base)
  uint64_t len = 0;  // Contiguous byte length
  uint64_t crc = 0;  // CRC value (CRC-32C in low 32 bits, or full CRC-64/NVME)

  void encode(ceph::buffer::list& bl) const;
  void decode(ceph::buffer::list::const_iterator& p);
};
WRITE_CLASS_ENCODER(rdma_crc_range_t)
```

##### 3. `ceph::rdma::rdma_result_t` (Reply Result Descriptor)
Carried on reply messages to report byte counts, transfer settlement, and calculated checksum:
```cpp
struct rdma_result_t {
  static constexpr uint32_t FLAG_CRC_VALID  = 1u << 0;  // crc field holds valid checksum
  static constexpr uint32_t FLAG_COMBINABLE = 1u << 1;  // Extent is contiguous; CRC combinable
  static constexpr uint32_t FLAG_RANGES     = 1u << 2;  // ranges vector is populated
  static constexpr uint32_t FLAG_DECLINED   = 1u << 3;  // No transfer initiated; data sent inline
  static constexpr uint32_t FLAG_LANDED     = 1u << 4;  // Hardware transfer complete before reply
  static constexpr uint32_t FLAG_RESENT     = 1u << 5;  // Operation was resent by client

  uint64_t bytes = 0;                               // Bytes delivered out-of-band (0 = inline)
  uint64_t crc = 0;                                 // Computed CRC (CRC-32C or CRC-64/NVME)
  rdma_crc_type_t crc_type = rdma_crc_type_t::NONE; // Type of checksum returned
  uint32_t flags = 0;                               // FLAG_* bitmask
  std::vector<rdma_crc_range_t> ranges;             // Populated when FLAG_RANGES is set

  void encode(ceph::buffer::list& bl) const;
  void decode(ceph::buffer::list::const_iterator& p);
};
WRITE_CLASS_ENCODER(rdma_result_t)
```

---

#### 3.5 Duplicate (Resent) Write Handling and Persisting `rdma_result_t` in the PG Log

This section specifies how the OSD's existing idempotency mechanism for resent writes is extended so that the `rdma_result_t` of a pulled write is replayed to a client that resends the request. The problem is described in Section 1 ("Duplicate Write Detection and the `rdma_result_t` Problem") and the introduction of the new PG log fields into a running cluster in "Upgrade & Backwards Compatibility". It is based on a review of `src/osd/PrimaryLogPG.cc`, `src/osd/PGLog.h`/`.cc`, `src/osd/osd_types.h` and the prototype's `src/osd/oob_pull.cc`.

##### Which Results Are Persisted

- **Writes with an RDMA pull (RDMA Read):** A resend is answered from the PG log and the write is not re-executed, so the `rdma_result_t` of the pull (bytes, CRC, CRC type, flags) **is stored in the PG log**.
- **Reads with an RDMA push (RDMA Write):** The dup check in `PrimaryLogPG::do_op()` only runs for `op->may_write() || op->may_cache()` ([`PrimaryLogPG.cc:2346`](src/osd/PrimaryLogPG.cc:2346)). A resent read is re-executed and produces a fresh `rdma_result_t`. **Nothing is stored.**
- **Internal replies (`MOSDRepOpReply`, `ECSubWriteReply`, `MOSDECSubOpReadReply`, `MOSDPGPushReply`):** These are not retried by clients and do not go through dup detection. Nothing is stored.

##### How a Resent Write Is Answered

1. **Dup detection** ([`PrimaryLogPG.cc:2356`](src/osd/PrimaryLogPG.cc:2356)). `check_in_progress_op()` calls `PGLog::get_request()` ([`PGLog.h:404`](src/osd/PGLog.h:404)). This searches `caller_ops`, then `extra_caller_ops`, then `dup_index`, and returns `version`, `user_version`, `return_code`, `op_returns` and, new in this design, `pull_results`. Both `pg_log_entry_t` and `pg_log_dup_t` carry all of them.
2. **Reply.** If the write is already complete ([`PrimaryLogPG.cc:2361`](src/osd/PrimaryLogPG.cc:2361)), `OSDService::reply_op_error(op, return_code, version, user_version, op_returns, pull_results, dup=true)` answers immediately. Otherwise the op is parked in `waiting_for_ondisk[version]` together with its `op_returns` and `pull_results`, and answered from `eval_repop()` once the original commits ([`PrimaryLogPG.cc:12895`](src/osd/PrimaryLogPG.cc:12895)).
3. **Rebuilding the result** ([`OSD.cc:1858-1876`](src/osd/OSD.cc:1858)). `op_error_results()` is called with `dup = true` and:
   - marks every descriptor `FLAG_DECLINED`, which is correct because the original write pushed nothing ([`reply_error_results()`, `oob_xfer.h:67`](src/osd/oob_xfer.h:67));
   - resets pulled ops to an empty result, because the attempt that did the write may have pulled and must not be reported as declined;
   - calls `dup_pull_results()` ([`oob_pull.cc:601`](src/osd/oob_pull.cc:601)), which restores `bytes`, flags, CRC type and CRC from `pull_results`. The single range is rebuilt from the resent descriptor's `base_offset`.

##### The `pull_results` Field

`pg_log_entry_t` (`struct_v` 16) and `pg_log_dup_t` (`struct_v` 3) gain a `pull_results` field, a sparse list holding one entry per pulled op.:

```cpp
struct pg_log_rdma_result_t {
  uint8_t  op_index;            // index into MOSDOp::ops
  uint64_t bytes;
  uint8_t  flags;               // masked subset of rdma_result_t flags
  uint8_t  crc_type;
  uint64_t crc;
};
std::vector<pg_log_rdma_result_t> pull_results;   // in pg_log_entry_t and pg_log_dup_t
```

- **What is stored.** `op_index`, `bytes`, `crc`, `crc_type` and a masked subset of the `rdma_result_t` flags. All other `rdma_result_t` fields are dropped.
- **No `ranges`.** For a pull, the range is always the whole payload at the descriptor's `base_offset`, which a resend carries unchanged, so it is rebuilt on decode. Storing ranges would make log entries unbounded.
- **Sparse, not aligned with `ops`.** The list is keyed by `op_index`, is bounded by the number of ops in the request (each entry about 20 bytes), and is empty for every non-RDMA write. `op_returns` is not touched by pulls.
- **Versioned.** The field has its own version header (`ENCODE_START`), because these bytes are persisted in the PG log.
- **Validated on decode.** Flags must be within the pull-relevant set, `op_index` within `ops`, and `bytes != 0`. An entry that fails validation is ignored and the dup falls back as described in "Dup Reply Rules".
- **Same lifetime as the dup entry.** When the log is trimmed, `pg_log_dup_t(entry)` copies `pull_results` ([`PGLog::trim`](src/osd/PGLog.cc:90)), so the result survives trimming into the dups list (bounded by `osd_pg_log_dups_tracked`). The log entry is replicated to peers and persisted, so the result also survives failover to a new primary.
- **Cost.** One more vector (24 bytes in memory) per `pg_log_entry_t` and `pg_log_dup_t`.

##### When the Field Is Set

The field is filled by one helper, called on both paths that log a write: `finish_ctx()` and `record_write_error()` (for `update_log_only`). It runs for a write that pulled payload and whose result is `>= 0`. It does not depend on `CEPH_OSD_FLAG_RETURNVEC` or `osd_max_write_op_reply_len`, so the Objecter no longer sets `RETURNVEC` for pulled writes, and a client that sets `RETURNVEC` itself keeps exactly the legacy behavior. `pull_set::consume()` no longer encodes a record into `ops[i].outdata`.

Both paths are needed. A successful write that changes nothing takes the `update_log_only` path and is logged by `record_write_error()` ([`PrimaryLogPG.cc:9510-9516`](src/osd/PrimaryLogPG.cc:9510), [`PrimaryLogPG.cc:4631-4653`](src/osd/PrimaryLogPG.cc:4631)). A pulled write can reach it because the pull happens before the ops run and the ops can then turn out to do nothing:

- **Stale write after a truncate (CephFS `write_trunc_rdma`).** The object exists and has a non-zero `truncate_seq`. A write arrives with an older `truncate_seq` and an offset beyond the end of the object. `do_osd_ops()` cuts the write length to 0 and does nothing ([`PrimaryLogPG.cc:7217-7226`](src/osd/PrimaryLogPG.cc:7217), [`PrimaryLogPG.cc:7265-7270`](src/osd/PrimaryLogPG.cc:7265)). `check_pulled_write()` deliberately returns early for objects with a non-zero `truncate_seq` ([`PrimaryLogPG.cc:10196`](src/osd/PrimaryLogPG.cc:10196)), so the payload was already pulled and the client's window was read.
- **A failing write with `CEPH_OSD_OP_FLAG_FAILOK`.** The pull succeeds, the write op fails before it adds anything to the transaction (for example `-EFBIG`), and `FAILOK` turns the request result into 0 ([`PrimaryLogPG.cc:8668`](src/osd/PrimaryLogPG.cc:8668)).

A dup of either replays the original `bytes` and CRC, with or without `RETURNVEC`. A request that failed stores no pull result.

##### Dup Reply Rules

1. **Pulled ops** of a write answered as a dup replay their stored result.
2. **Other ops with a descriptor** are `FLAG_DECLINED` and carry `bytes = 0`, since the original attempt pushed nothing.
3. **Fallback when no result is available.** If the field is absent (an entry written before the field existed), was rejected on decode, or the original write failed, the dup reply reports `bytes = 0` and the op is **not** marked `FLAG_DECLINED`. The OSD cannot prove the original attempt did not read the window, so the client must continue to fence it. A resend that is executed rather than answered as a dup gets a fresh result (Section 3.6).

##### Code That Changes

- `pg_log_entry_t` and `pg_log_dup_t`: members, `encode`/`decode`/`dump`/`operator==`/`operator<<`, `generate_test_instances`, and the `pg_log_dup_t(entry)` constructor used by [`PGLog::trim`](src/osd/PGLog.cc:90).
- Dup lookup: [`PGLog::get_request`](src/osd/PGLog.h:404) and [`PG::check_in_progress_op`](src/osd/PG.cc:788) (one more output parameter); the dup branch of `PrimaryLogPG::do_op` ([`PrimaryLogPG.cc:2355-2368`](src/osd/PrimaryLogPG.cc:2355)) and the `waiting_for_ondisk` entry; [`OSDService::reply_op_error`](src/osd/OSD.cc:1828) and `op_error_results()` / `dup_pull_results()` ([`oob_pull.cc:601`](src/osd/oob_pull.cc:601)), which read `pull_results`.
- Recording: `keep_pull_records()` is replaced by the helper that fills `pull_results`. `wants_pull_records()` and the automatic `RETURNVEC` in [`Objecter.cc:3788`](src/osdc/Objecter.cc:3788) are removed.
- `ceph-dencoder` and the `ceph-object-corpus` need the new `pg_log_entry_t` and `pg_log_dup_t` versions ([`ceph-dencoder/osd_types.h:31-32`](src/tools/ceph-dencoder/osd_types.h:31)).
- Crimson also writes and reads `op_returns` ([`crimson/osd/pg.cc:1153`](src/crimson/osd/pg.cc:1153), [`pg.cc:1885-1966`](src/crimson/osd/pg.cc:1885), [`ops_executer.cc:965`](src/crimson/osd/ops_executer.cc:965)). It must encode, decode and preserve `pull_results` in its log entries (see "Crimson" in "Upgrade & Backwards Compatibility").

##### Documented Behavior (Unchanged by this Design)

- **Dups tracking window.** A resend is only recognized as a duplicate while its entry is in the PG log, or in the `pg_log_dup_t` list bounded by `osd_pg_log_dups_tracked`. A resend after the entry has aged out of both is executed as a new write. This is existing Ceph behavior, and the pull result has the same lifetime as the dup entry that holds it.
- **`extra_reqids` (flush and promote).** When one log entry covers several requests (`extra_reqids`), the `pg_log_dup_t` entries created for the extra requests at trim time do not receive `op_returns` (the existing FIXME at [`PGLog.cc:99`](src/osd/PGLog.cc:99)). `extra_reqids` is only set by cache-tier flush and promote operations, which are issued by the OSD itself and never carry client RDMA descriptors, so no pull result is ever lost here.

---

#### 3.6 Specific Wire Fields and Semantics

##### Why `base_offset` Exists in `rdma_delivery_t`
1. **Hardware Memory Keys (`rkey`):** Memory protection keys (`rkey`s) are cryptographically bounded to the **base virtual address** of the registered memory region. Modifying the starting virtual address in opaque token strings invalidates `rkey` validation on hardware RNICs.
2. **Zero-Parsing Gateway Forwarding:** Intermediate gateways (e.g. RGW) forward and slice tokens across stripes with zero string manipulation.
3. **Multi-Op Token Sharing:** Multiple batched sub-ops share a single registered memory window token at distinct sub-offsets cleanly.

##### Rationale for Removing `FLAG_PULL`
With `std::vector<std::optional<rdma_delivery_t>>`, `FLAG_PULL` is redundant:
- Write op + `rdma_delivery_t` $\rightarrow$ RDMA Read pull. (Write + `nullopt` $\rightarrow$ in-band data).
- Read op + `rdma_delivery_t` $\rightarrow$ RDMA Write push. (Read + `nullopt` $\rightarrow$ in-band data).
- The operation opcode unambiguously establishes transfer direction.

##### Explanation of `FLAG_PRIOR_SETTLED` and Client Retry Scenarios
In distributed RDMA storage, RDMA Writes (pushes) to client memory execute asynchronously via hardware DMA. If an op times out or an OSD crashes and the client retries to a new OSD, an unreplied prior attempt might still have an in-flight DMA write in transit across the fabric, creating a potential memory write collision.

- **Why a Client Resends WITHOUT `FLAG_PRIOR_SETTLED` (Immediate Failover):**  
  When an OSD crashes or disconnects, the client never receives a reply. Waiting for the worst-case lease (the OSDMap delivery lease plus drain and late tolerance, counted from the send) would cause massive client latency stalls. To ensure immediate failover, Objecter retries immediately **without `FLAG_PRIOR_SETTLED`**. The new OSD **refuses RDMA and safely delivers data in-band (inline)** (`FLAG_DECLINED`), preventing any collision risk while achieving sub-millisecond failover.
  This applies to a resent write that is executed. A resent write that the PG log recognizes as a duplicate is not executed again and is answered with the stored pull result instead (Section 3.5).
- **Why the Client Retains `rdma_delivery_t` Instead of Deleting It on Unsettled Retries:**  
  *Why doesn't the client simply delete `rdma_delivery_t` (set to `std::nullopt`) on an unsettled retry?*
  1. *Explicit Negative Result Confirmation:* If `rdma_delivery_t` is omitted, the OSD returns no `rdma_result_t` (`nullopt`). The client upper layer (librados / RGW) expects an explicit result structure confirming what happened to the registered window. By retaining `rdma_delivery_t` with `FLAG_PRIOR_SETTLED = 0`, the OSD explicitly returns `rdma_result_t` with `FLAG_DECLINED` and `bytes = 0`, signaling the client to copy the in-band payload into its registered buffer while confirming the OSD initiated no hardware DMA.
  2. *Preserving Hardware CRC Calculation:* If `FLAG_WANT_CRC` is set, the OSD still calculates and returns the hardware CRC in `rdma_result_t::crc`, enabling RGW to emit authoritative S3 checksum headers without CPU overhead even when data falls back inline.
- **When a Client DOES Resend WITH `FLAG_PRIOR_SETTLED`:**  
  Set only when the client received an explicit reply confirming the prior attempt landed (`FLAG_LANDED`) or declined (`FLAG_DECLINED`), or when the full lease time has elapsed. The OSD proceeds with normal out-of-band RDMA delivery.

---

#### 3.7 Multi-Request vs. Single-Request Message Protocols

##### Sparse Multi-Op Protocol (`MOSDOp` / `MOSDOpReply` / `MOSDPGPush` / `MOSDPGPushReply`)
In [`MOSDOp`](src/messages/MOSDOp.h:77), multiple `OSDOp` sub-operations are batched in a single request with `std::vector<std::optional<rdma_delivery_t>> rdma_deliveries`.
- **Encoding Rule:** If any sub-op uses RDMA, `rdma_deliveries.size()` equals `ops.size()`. In-band ops use `std::nullopt`. If no sub-ops use RDMA, the vector is empty and omitted from serialization.
- **Reply Alignment:** In [`MOSDOpReply`](src/messages/MOSDOpReply.h:56), `rdma_results` is 1:1 aligned with `ops`.
- **PG Recovery Alignment:** In `MOSDPGPush`, `rdma_deliveries` is 1:1 aligned with `pushes`. In `MOSDPGPushReply`, `rdma_results` is 1:1 aligned with `replies`.

```
MOSDOp Message Wire Structure:
+-----------------------------------------------------------------------------------------------+
| Header (HEAD_VERSION = 9)                                                                     |
+-----------------------------------------------------------------------------------------------+
| Standard OSDOp fields (pgid, hobj, snap, flags, ops[0..N-1], retry_attempt, ...)              |
+-----------------------------------------------------------------------------------------------+
| [Trailing Optional] rdma_deliveries (vector<optional<rdma_delivery_t>>, size = N)             |
|   ├── rdma_deliveries[0]: opt{ token: "0x1000...", base_offset: 0, flags: WANT_CRC, crc: CRC32C }   |
|   ├── rdma_deliveries[1]: nullopt (e.g. getxattr / inline op)                                        |
|   └── rdma_deliveries[N-1]: opt{ token: "0x2000...", base_offset: 4096, flags: 0, crc: CRC64NVME }   |
+-----------------------------------------------------------------------------------------------+
```

##### Single-Op Protocol (`MOSDECSubOp*` and `MOSDRepOp*`)
Embed singular `std::optional<rdma_delivery_t> rdma_delivery` and `std::optional<rdma_result_t> rdma_result` fields directly in message structs ([`ECSubRead`](src/osd/ECMsgTypes.h:118), [`ECSubReadReply`](src/osd/ECMsgTypes.h:149), [`ECSubWrite`](src/osd/ECMsgTypes.h:29), [`ECSubWriteReply`](src/osd/ECMsgTypes.h:103), [`MOSDRepOp`](src/messages/MOSDRepOp.h:26), [`MOSDRepOpReply`](src/messages/MOSDRepOpReply.h:31)). Each descriptor carries its own `send_stamp` (Section 3.9), so the lease of every peer is counted from its own send.

---

#### 3.8 End-to-End CRC Computation and Verification

##### Why OSDs Must Compute CRCs for Both Reads and Writes
Because RGW never touches payload bytes (Section 1), OSDs compute CRCs at line rate using ISA-L hardware acceleration:
- **Read Path (GET):** OSD computes CRC while reading from BlueStore/streaming to NIC, returning it in `rdma_result_t::crc`. RGW verifies against metadata and emits `x-amz-rdma-checksum-*` HTTP headers ([`src/rgw/rgw_op.cc`](src/rgw/rgw_op.cc:3512)).
- **Write Path (PUT):** OSD computes CRC over the pulled buffer, returning it in `MOSDOpReply`. RGW validates user-supplied checksum headers and commits the CRC to object xattrs ([`src/rgw/rgw_op.cc`](src/rgw/rgw_op.cc:5564)).

##### CRC Combining Across Striped & Scattered Placements
For multi-shard EC or sparse extents, `rdma_result_t` returns `std::vector<rdma_crc_range_t> ranges` (`FLAG_RANGES`). Gateways and clients combine these ranges in offset order using [`ceph::rdma::fold_crc32c_ranges()`](src/common/rdma_token.h:485) and [`ceph::rdma::fold_crc64_ranges()`](src/common/rdma_token.h:482).

```mermaid
graph TD
    subgraph OSD Shard 0 Transfer
        A1[Chunk 0: ofs=0, len=4K] -->|ISA-L| C1[rdma_crc_range_t: crc_0]
    end
    subgraph OSD Shard 1 Transfer
        A2[Chunk 1: ofs=4K, len=4K] -->|ISA-L| C2[rdma_crc_range_t: crc_1]
    end
    subgraph Gateway / Client Reassembly
        C1 --> D[fold_crc_ranges]
        C2 --> D
        D -->|crc_combine| E[Final Authoritative Object CRC]
    end
```

---

#### 3.9 Lease and Fence Between OSDs

Inter-OSD descriptors follow the rules defined in [`rdma-lease-and-fencing.md` 1.3 and 3.13](doc/dev/osd_internals/rdma/rdma-lease-and-fencing.md:200). The lease and fence behavior depends on the kind of token:

| Kind | Description | Lease & Fence Rule | Clock & Stamping |
|---|---|---|---|
| **Kind 1: Forwarded client token** | EC direct read: primary forwards client destination token to shards (Flow 2) | Client-side lease and fence apply ([`rdma-lease-and-fencing.md` 3.2, 3.8](doc/dev/osd_internals/rdma/rdma-lease-and-fencing.md:310)). Primary sends `MOSDOpReply` only after all shards reply. | `send_stamp` carries client stamp; receiver origin is `min(received, send_stamp)`. |
| **Kind 2: OSD-owned Arena buffer** | `ECSubRead` gather, `ECSubWrite`, `MOSDRepOp`, `MOSDPGPush` staging/gather buffers | Invalidation and region re-key on failure via `buffer_rdma_complete(outcome)` ([`rdma-component-design.md` 3.7.4](doc/dev/osd_internals/rdma/rdma-component-design.md:1900), [`memory-pool.md` 7.4](memory-pool.md:440)). No time fence (`quiet_at`) applies. | No stamp required (`send_stamp = 0`); receiver counts lease from receipt. |
| **Kind 3: OSD as Objecter client** | `PrimaryLogPG::_copy_some()` reading from another OSD via `Objecter` | Objecter-managed client lease and fence ([`rdma-lease-and-fencing.md` 3.14](doc/dev/osd_internals/rdma/rdma-lease-and-fencing.md:1670), [`librados-rdma-api-design.md` 3.4.1](doc/dev/osd_internals/rdma/librados-rdma-api-design.md:440)). Uses `rdma_quiet_t`. | `send_stamp` carries OSD-client stamp in target's `mnow`. |

##### Summary of Rules
- **`send_stamp` is in receiver's `mnow`:** A value of 0 means "count from receipt". When non-zero, the receiver applies `min(received, startup_time + send_stamp)`. A stamp can only shorten a lease, never extend it.
- **Kind 2 Buffers use Re-Key, not Time Fences:** For OSD-owned Arena buffers, the sender does not maintain a `quiet_at` timer. The buffer remains active until `buffer_rdma_complete(outcome)` is called upon reply or failure. If a transfer fails or times out, the buffer's region enters `PENDING_REKEY` and is re-keyed before any reuse.
- **Calibration & Heartbeat Set:** For stamped inter-OSD descriptors (Kind 1 forwarding or Kind 3), clock bounds are obtained from OSD heartbeats (`HeartbeatStamps`), per peer, with an age check (50 ppm) and incarnation check (`sample_up_from >= up_from`). The limit is `L` ([`rdma-lease-and-fencing.md` 3.13](doc/dev/osd_internals/rdma/rdma-lease-and-fencing.md:1640)). Every peer that can be sent or asked for one of these messages is in the heartbeat set (`PeeringState::update_heartbeat_peers()`).
- **A change to the values is an interval change:** The monitor publishes a change to the lease, drain or tolerance as one `OSDMap` epoch `E` in which every pool gets `last_force_op_resend = E`, and every PG starts a new interval ([`rdma-lease-and-fencing.md` 3.11](doc/dev/osd_internals/rdma/rdma-lease-and-fencing.md:1580)).
- **Proxied Operations:** An operation redirected or proxied through an OSD does not execute RDMA across proxy hops; it is served inline, and the RDMA result reports `FLAG_DECLINED` (or fails with `-EOPNOTSUPP` if write payload was not provided inline).

---

### Upgrade & Backwards Compatibility

The design changes two things that must survive a rolling upgrade: the messenger encoding (descriptors and results) and the persisted PG log encoding (`pull_results`, Section 3.5). Both are controlled by one gate, `require_osd_release >= umbrella`.

1. **Release Gating (`require_osd_release >= umbrella`), no new feature bit** (`CEPH_FEATURE_OSD_RDMA`, named in an earlier draft, is not defined anywhere in the source):
   - **Operator step:** Upgrade every OSD to an RDMA-capable release, then run `ceph osd require-osd-release umbrella`. The monitor requires every mon and every up OSD to advertise `SERVER_UMBRELLA` ([`OSDMonitor.cc:12616-12628`](src/mon/OSDMonitor.cc:12616)), and the setting cannot be lowered ([`OSDMonitor.cc:12634`](src/mon/OSDMonitor.cc:12634)). New clusters start at umbrella.
   - **Sender Rule (Requests):** The Objecter sends RDMA descriptors only when `osdmap->require_osd_release >= umbrella` ([`Objecter::rdma_delivery_sent()`](src/osdc/Objecter.h:2762), `MOSDOp::RDMA_DELIVERY_RELEASE = umbrella`). Request messages between OSDs (`MOSDECSubOp*`, `MOSDRepOp`, `MOSDPGPush`) include RDMA fields only when the release gate is open and the connection has `SERVER_UMBRELLA`. Between OSDs the connection features are available (for example [`OSD.cc:8180`](src/osd/OSD.cc:8180) tests `SERVER_TENTACLE`), so the peer check is stronger than the release gate alone. The inter-OSD `send_stamp` (Section 3.9) is a trailing field of `rdma_delivery_t`; a peer that does not read it counts the lease from receipt, as today. The sender stamps a descriptor only for a peer with a usable heartbeat sample.
   - **Receiver Rule (Replies):** Receiving an RDMA-bearing request guarantees the sender supports RDMA, allowing the OSD to safely include RDMA result fields in the reply message (`MOSDOpReply`, `MOSDECSubOp*Reply`, `MOSDRepOpReply`, `MOSDPGPushReply`).
   - **The gate is monotonic.** Because the release cannot be lowered, once clients send descriptors the cluster cannot return to a state where descriptors are refused.
   - **Limits of the monitor check.** `--yes-i-really-mean-it` bypasses the OSD check, and OSDs that are down at that moment are not checked. The enforcement below closes the second gap.
   - **Enforcement:** After the bump the monitor must refuse the boot of an OSD without `SERVER_UMBRELLA`, so an OSD that cannot decode `pull_results` can never join. A bug in this area has been fixed upstream, so this design relies on it as enforced behavior and adds no work for it.
   - **The gate is cluster-wide, not per OSD or pool.** Clients cannot tell which OSDs are Crimson, so Crimson must be able to accept every message the gate allows (see "Crimson" below).
2. **Trailing Optional Fields:** In `MOSDOp` and `MOSDOpReply`, RDMA descriptor vectors trail standard payload fields, allowing legacy OSDs to stop decoding at `p.end()`.
3. **PG Log Fields (`pull_results`):**
   - **Always encoded, gated in content.** `pg_log_entry_t::encode()` and `pg_log_dup_t::encode()` take no features argument, and entries are encoded for replication without features ([`ReplicatedBackend.cc:1250`](src/osd/ReplicatedBackend.cc:1250), [`ECMsgTypes.cc:52`](src/osd/ECMsgTypes.cc:52)), so the encoding cannot depend on the release. The new versions (`pg_log_entry_t` v16, `pg_log_dup_t` v3) always write the field, empty for non-RDMA writes. The gate controls whether the field is ever *non-empty*.
   - **Old decoders skip the field.** `pg_log_entry_t` is encoded with compat 4 ([`osd_types.cc:5660`](src/osd/osd_types.cc:5660)) and `pg_log_dup_t` with compat 1 ([`osd_types.cc:5893`](src/osd/osd_types.cc:5893)). The new versions keep these compat values, so old OSDs decode them and ignore the trailing field. Before the bump the field is empty anyway, because no descriptors are sent.
   - **Why the gate is still needed.** An old OSD that decoded a non-empty field would drop it on re-encode, and a dup answered by it would lose the pull result. The gate, with the boot enforcement above, guarantees every OSD that can hold a non-empty field understands it.
   - **Precedent.** Gating a PG log change on `require_osd_release >= umbrella` is already done for the `REPLACE` log op ([`PrimaryLogPG.cc:9534-9545`](src/osd/PrimaryLogPG.cc:9534)).
   - **A missing field degrades safely.** Entries written before the upgrade decode an older `struct_v` with the field empty, and a result can also be missing because validation failed or the original write failed. In every case the dup reply follows Section 3.5, "Dup Reply Rules": `bytes = 0` and not `FLAG_DECLINED`, so the client keeps fencing its window. A write sent inline before the bump and resent with a descriptor after it takes this path.
4. **Crimson:** The design assumes Crimson will support RDMA, and the intention is full RDMA support. The MVP for Crimson would be to support the message format and the PG log format only:
   - It decodes and encodes the descriptor and result fields in all messages in Section 3.2, and `pull_results` in `pg_log_entry_t` and `pg_log_dup_t`, so it can sit behind the `require_osd_release >= umbrella` gate, hold replicated log entries written by classic OSDs, and replicate them on.
   - It performs no RDMA transfers. For reads and inter-OSD messages it replies with the data in-band and the result reports `FLAG_DECLINED`. A write whose payload must be pulled cannot be served this way, since the request carries a descriptor and no data. It fails with `-EOPNOTSUPP` ("nothing was sent", Section 2) and the client resends the payload inline.
   - It stores no `pull_results`, as it never pulls. The dup reply rules (Section 3.5) apply unchanged.
   - Adding pull and push support later changes no wire or log format.
5. **Heterogeneous Clusters:** Until `require_osd_release` reaches umbrella, clients send payloads inline and OSDs communicate via standard in-band bufferlists.

---

### Limits and Config Settings

| Option Name | Type | Default | Description |
|---|---|---|---|
| `oob_client_transports` | `std::string` | `""` | Comma-separated list of enabled client RDMA transports (e.g., `"verbs_ofi_rxm, cuobj, rc"`). |
| `oob_cluster_transport` | `std::string` | `""` | Dedicated RDMA transport for inter-OSD cluster traffic (e.g., `"verbs_ofi_rxm"`). |
| `rgw_rdma_token_allow_anonymous`| `bool` | `false` | Security toggle: allow anonymous S3 requests to supply RDMA tokens. |
| `osd_ofi_force_idempotent_safe` | `bool` | `false` | Test only (dev level, at start-up). Register every remote-writable libfabric buffer with `IDEMPOTENT_SAFE` and re-key it, on any provider, so that those paths run where there is no hardware that uses RUDI. It never disables the safe path ([`rdma-component-design.md` 3.7.4](doc/dev/osd_internals/rdma/rdma-component-design.md:1900)). |

The delivery lease, drain and late tolerance are cluster-wide `OSDMap` fields populated by `mon_rdma_delivery_lease`, `mon_rdma_delivery_drain` and `mon_rdma_cutoff_late_tolerance` (`rdma-lease-and-fencing.md` 3.11). They replace the per-OSD `osd_rdma_delivery_lease` option of the prototype. Changing any of them re-peers every PG and force-resends every client op (Section 3.9), so it is an operator action to plan, not a tuning knob.

---

### Security & Packaging

- **Memory Window Protection:** RDMA tokens contain transport-specific remote memory keys (`rkey`) cryptographically bounded to client virtual address ranges and invalidated upon request completion or lease expiry.
- **Anonymous Token Rejection:** Anonymous S3 requests are barred from submitting RDMA tokens by default (`rgw_rdma_token_allow_anonymous = false`).
- **Buffer Bounding:** All incoming token strings are strictly bounded by `RDMA_TOKEN_MAX_LEN` (640 bytes).

---

### Debug Strategy & Performance Counters

Two distinct performance counter domains are maintained following standard Ceph naming conventions (`op_r`, `op_w`, `op_r_out_bytes`, `op_w_in_bytes`):

#### 1. Client-to-OSD Performance Counters (`osd_rdma_client`)
Tracks out-of-band RDMA activity between clients/gateways and OSDs (`MOSDOp` / `MOSDOpReply`):
- `op_rdma_r` / `op_rdma_r_out_bytes`: Client read sub-ops and bytes delivered via RDMA Write push.
- `op_rdma_w` / `op_rdma_w_in_bytes`: Client write sub-ops and bytes ingested via RDMA Read pull.
- `op_rdma_declined`: Client operations where RDMA was requested but declined (fell back to inline).
- `op_rdma_crc`: Client operations where OSD calculated CRC for clients.

#### 2. OSD-to-OSD Cluster Performance Counters (`osd_rdma_peer`)
Tracks internal cluster RDMA activity across peer OSDs (`MOSDECSubOp*`, `MOSDRepOp*`, `MOSDPGPush`, `MOSDPGPushReply`):
- `subop_rdma_r` / `subop_rdma_r_bytes`: Peer RDMA read / EC gather ops and bytes.
- `subop_rdma_w` / `subop_rdma_w_bytes`: Peer RDMA write / replication pull ops and bytes.
- `subop_rdma_recovery` / `subop_rdma_recovery_bytes`: PG recovery RDMA chunk ops and bytes.
- `subop_rdma_declined`: Inter-OSD operations falling back to inline messenger bufferlists.

#### Debug Logging & Trace Inspection
Set `debug_osd = 10` and `debug_ms = 1` to track RDMA message descriptors:
```
osd.1 100 osd_op(client.4101.1:1234 1.0 ... rdma_deliveries=[opt{token=0x7f..., crc_type=CRC32C}])
osd.1 100 rdma: pull completed 4194304 bytes, crc32c=0x83a21bcf in 112us
osd.1 100 osd_op_reply(client.4101.1:1234 ... rdma_results=[opt{bytes=4194304, crc=0x83a21bcf, landed=1}])
```

---

## 4. Test/Validation Strategy

### 4.1 Test Coverage Assessment & Prototype Inventory

The prototype branch `73164-rdma` validated the basic data path for client-to-OSD GET/PUT operations, but its test coverage is incomplete with respect to the standardized production protocol:
1. **Existing Prototype Tests:**
   - **Unit Tests:** [`src/test/common/test_rdma_token.cc`](src/test/common/test_rdma_token.cc), [`src/test/common/test_crc64nvme.cc`](src/test/common/test_crc64nvme.cc), [`src/test/osdc/test_rdma_delivery.cc`](src/test/osdc/test_rdma_delivery.cc), [`src/test/osd/test_oob_read_delivery.cc`](src/test/osd/test_oob_read_delivery.cc), [`src/test/osd/test_oob_pull.cc`](src/test/osd/test_oob_pull.cc), [`src/test/osd/test_ec_gather.cc`](src/test/osd/test_ec_gather.cc), [`src/test/rgw/test_rgw_cksum.cc`](src/test/rgw/test_rgw_cksum.cc), [`src/test/rgw/ofi/ofi_s3_get.cc`](src/test/rgw/ofi/ofi_s3_get.cc), [`src/test/rgw/ofi/ofi_s3_put.cc`](src/test/rgw/ofi/ofi_s3_put.cc).
   - **QA Suites:** `qa/standalone/osd/osd-oob-async.sh`, `qa/standalone/osd/osd-oob-resend.sh`, and `qa/rgw_oob/` teuthology suites.
2. **Coverage Gaps Addressed by this Document:**
   - Lack of dedicated message codec unit tests for multi-op sparse vector serialization (`std::vector<std::optional<rdma_delivery_t>>` with mixed `nullopt`/`opt` entries).
   - Lack of codec validation for newly standardized messages (`MOSDECSubOpWrite`, `MOSDRepOp`, `MOSDPGPush`, `MOSDPGPushReply`).
   - Need to validate removal of `FLAG_PULL`, canonical type renaming, and the single active CRC model.
   - The prototype tests the dup path (`DupReportsThePull`) only against the old `oob_result_t` record. The new `pull_results` field and its persistence, replay and fallback paths have no coverage (Section 4.3, item 5).

### 4.2 Prototype Tests Requiring Modification

The following test suites authored during prototype development must be updated to align with the standardized wire protocol:

| Test File | Current Prototype Logic | Required Modifications for Standardized Design |
|---|---|---|
| [`src/test/common/test_rdma_token.cc`](src/test/common/test_rdma_token.cc) | Tests dense `delivery_t` and `oob_result_t` with `FLAG_PULL` and dual CRC fields. | Update to test canonical `rdma_delivery_t`, `rdma_result_t`, `rdma_crc_type_t`, `FLAG_WANT_CRC`, `FLAG_PRIOR_SETTLED`, and removal of `FLAG_PULL`. |
| [`src/test/osdc/test_rdma_delivery.cc`](src/test/osdc/test_rdma_delivery.cc) | Encodes dense descriptor vectors in `MOSDOp`. | Update for sparse `std::vector<std::optional<rdma_delivery_t>> rdma_deliveries`, `require_osd_release >= umbrella` gating, and `FLAG_PRIOR_SETTLED` retry semantics. |
| [`src/test/osd/test_ec_gather.cc`](src/test/osd/test_ec_gather.cc) | Tests ad-hoc `push_token` and `pushed_crc` in `ECSubRead` / `ECSubReadReply`. | Refactor to construct and decode `std::optional<rdma_delivery_t> rdma_delivery` and `std::optional<rdma_result_t> rdma_result`, with the `pushed` extent map beside it. Replace the window tests with gather-buffer tests (4.3 item 6). |
| [`src/test/osd/test_oob_read_delivery.cc`](src/test/osd/test_oob_read_delivery.cc) & [`test_oob_pull.cc`](src/test/osd/test_oob_pull.cc) | Uses prototype descriptor naming and dense result arrays. | Update to parse sparse `std::optional<rdma_result_t>` structures and unified 64-bit CRC returns. |
| [`src/test/osd/test_oob_pull.cc`](src/test/osd/test_oob_pull.cc) (`DupReportsThePull`, `keep_pull_records` tests) | Encodes and decodes the prototype pull record with separate `crc64` / `crc32c` and the old `FLAG_CRC64NVME` / `FLAG_CRC32C` bits. | Replace the `op_returns`-based record with the `pull_results` field and sparse `std::optional` deliveries; remove the tests of `keep_pull_records()`'s `op_returns` alignment and `RETURNVEC` modes. See Section 4.3, item 5. |
| `qa/standalone/osd/osd-oob-resend.sh` | Tests dropped connection retries with legacy flags. | Update assertions to verify that retries without `FLAG_PRIOR_SETTLED` return explicit `FLAG_DECLINED` results with inline payload fallback. |

### 4.3 Additional Tests Required by this Design Document

The following new test suites must be implemented as part of this message design:

1. **Message Codec Unit Tests (`src/test/messages/test_rdma_message_codecs.cc`):**
   - Direct unit testing of `encode()` and `decode()` for all 10 RDMA-bearing message classes and sub-op structs:
     - `MOSDOp` and `MOSDOpReply`
     - `ECSubRead` and `ECSubReadReply`
     - `ECSubWrite` and `ECSubWriteReply`
     - `MOSDRepOp` and `MOSDRepOpReply`
     - `MOSDPGPush` and `MOSDPGPushReply`
   - **Sparse Vector Test Cases:** Verify correct binary serialization of sparse vectors containing all `nullopt`, all `opt`, and mixed interleaved entries (e.g., `[opt, nullopt, opt, nullopt]`).
   - **Backward Compatibility Truncation:** Encode messages with trailing RDMA fields and decode using legacy versions to ensure older daemons gracefully ignore new fields.
2. **Unified CRC Range Combining Tests (`src/test/common/test_rdma_crc_combine.cc`):**
   - Validate `ceph::rdma::fold_crc32c_ranges()` and `ceph::rdma::fold_crc64_ranges()` against known multi-chunk reference buffers with contiguous, sparse, and out-of-order chunk descriptors.
3. **`ceph-dencoder` Object Corpus Integration:**
   - Generate test object instances for all 10 upgraded message types in `src/tools/ceph-dencoder/` to ensure regression protection in Ceph's continuous integration corpus tests.
4. **Inter-OSD Lease and Fence Tests (`test_ec_gather.cc`, `test_oob_xfer.cc`, a `HeartbeatStamps` test):** covers Section 3.9.
   - **Stamp Codec:** Round-trip `rdma_delivery_t::send_stamp` in all six single-op and multi-op messages; a decoder that predates the field reads `0` and counts from receipt.
   - **Origin:** A shard that receives a sub-read, write, rep-op or push stamped before its receipt counts the lease from the stamp; a stamp later than receipt is ignored.
   - **Heartbeat Sample:** No sample, a sample older than `osd_heartbeat_grace`, a sample with invalid bounds, and a sample from before the peer's current `up_from` each give no descriptor; the data goes inline.
   - **Sender Invalidation & Completion:** A gather buffer released after a matching, declined or zero-byte reply is freed at once via `buffer_rdma_complete(outcome)`; after an inline reply following an attempted push, CRC mismatch, or timeout, `buffer_rdma_complete` marks the region `PENDING_REKEY` and initiates region re-key. Kind 1 and Kind 3 descriptors follow their respective client-side fence timers.
   - **Parameter Change:** An `OSDMap` epoch `E` that changes a value sets `last_force_op_resend = E` on every pool and starts a new interval in every PG. A descriptor-bearing message built before `E` is discarded by a PG that has `E`; one built after it is held by a PG that does not; an op sent before `E` is dropped and resent by the Objecter with a new stamp. The first publication of the fields is not a change, and nothing is compared below `umbrella`.
   - **Coverage of the Heartbeat Set:** A backfill target, an async-recovery target and a stray that is a recovery source each have a sample before the first descriptor is sent to them.
5. **Duplicate-Write / PG Log `pull_results` Tests (`src/test/osd/test_oob_pull.cc`, extending `DupReportsThePull`):** covers the design in Section 3.5 and the upgrade rules in "Upgrade & Backwards Compatibility".
   - **Field Codec:** Round-trip `pull_results` (`op_index`, `bytes`, `crc`, `crc_type`, masked flags) for both `CRC32C` and `CRC64NVME`; verify the field carries a version header; verify no `ranges` are stored; verify the single range is rebuilt from the resent `base_offset`.
   - **Validation:** Verify an entry with flags outside the pull-relevant set, an `op_index` beyond `ops`, or `bytes == 0` is ignored, and that the dup then reports `bytes = 0` and not `FLAG_DECLINED`.
   - **Recording:** Verify the single helper that fills `pull_results` stores one entry per pulled op for a sparse `std::vector<std::optional<rdma_delivery_t>>` (`nullopt` slots and non-pull ops have no entry), and leaves the field empty when nothing was pulled.
   - **Dup Reply Construction:** Verify `op_error_results()` with `dup = true` declines non-pulled descriptors, replays pulled results from `pull_results`, and falls back to `bytes = 0` when the field is absent or the original result was an error.
   - **Failed Write:** Verify that a write that fails after a successful pull stores no pull result, and that the error dup reply reports `bytes = 0` without `FLAG_DECLINED`.
   - **Persistence Across Trim:** Verify `pull_results` is preserved by `pg_log_entry_t` encode/decode, by `pg_log_dup_t(const pg_log_entry_t&)`, by `PGLog::IndexedLog::trim()` into the dups list, and by `PGLog::get_request()` lookup through `caller_ops` and `dup_index`. Verify replication to a replica and replay after failover, including for a request containing a `CALL` that returns data and is sent without `RETURNVEC`.
   - **No-Op Write Path:** Verify the result is stored for a successful pulled write that takes the `update_log_only` path, with and without `CEPH_OSD_FLAG_RETURNVEC`. Cover a stale write after a truncate (object has non-zero `truncate_seq`, write has an older `truncate_seq` and an offset past the end of the object) and a failing pulled write with `CEPH_OSD_OP_FLAG_FAILOK`. A dup reports the original `bytes` and CRC in both cases.
   - **Independence from `RETURNVEC`:** Verify the Objecter no longer sets `CEPH_OSD_FLAG_RETURNVEC` for a pulled write. For a single pulled write, a `CALL` plus pulled write, and a pulled write sent with a client-set `RETURNVEC`, verify the log entry holds `pull_results`, the reply carries no pull record in any op output, and a dup returns the same `rdma_results` as the original reply. Verify a `CALL` output over `osd_max_write_op_reply_len` does not fail a request sent without `RETURNVEC`, that `osd_max_write_op_reply_len` set below 30 bytes does not stop the result being stored, and that a client-set `RETURNVEC` with an over-limit `CALL` fails with `-EOVERFLOW` and does not mark the pulled op declined.
   - **Dencoder Corpus:** Add `pg_log_entry_t` (v16) / `pg_log_dup_t` (v3) corpus instances carrying `pull_results`, and verify decoding of the previous versions (field empty). See [`ceph-dencoder/osd_types.h:31-32`](src/tools/ceph-dencoder/osd_types.h:31).
   - **Upgrade Gate:** Verify that the monitor refuses `osd require-osd-release umbrella` while an up OSD lacks `SERVER_UMBRELLA`; that after the bump it refuses the boot of an OSD lacking `SERVER_UMBRELLA` (covered by the upstream fix and its tests; only an integration check is needed here); that the Objecter sends no descriptors before the bump; and, in an upgrade suite, that a write issued before the bump and resent after it is answered with the "no result stored" fallback.
   - **Crimson:** Verify the Crimson OSD encodes, decodes and preserves the new log versions and message fields (it uses `op_returns` in `crimson/osd/pg.cc` and `ops_executer.cc`), answers RDMA reads and inter-OSD requests in-band with `FLAG_DECLINED`, and fails a pulled write with `-EOPNOTSUPP`. Verify a classic OSD decodes a Crimson-replicated log entry carrying `pull_results`.
6. **Gather Buffer and Shared Write Job Tests (`test_ec_gather.cc`, `test_oob_read_delivery.cc`):** covers 3.3 items 9 and 10 and `rdma-component-design.md` 13 and 14.
   - **Buffer Completion & Outcome Handling:** After the reply, `buffer_rdma_complete(outcome)` runs. On successful landing, data is checked and used. On error/timeout, the buffer's region enters `PENDING_REKEY` and is re-keyed before reuse.
   - **No Revoke Needed on Success (cuObject; libfabric `tcp`, `shm`, `verbs`):** After a `LANDED` reply the data is checked and used in place with no revoke, and releasing the buffer (the last `ptr` reference) does not re-key. The buffer is registered without `IDEMPOTENT_SAFE`.
   - **Provider Match (a unit test on the function, no endpoint):** `tcp`, `shm`, `verbs` and `verbs;ofi_rxm` do not need the revoke on success; `uet`, a slingshot name, `efa`, an unknown name, `verbs_x` and the empty string do. With `osd_ofi_force_idempotent_safe` set, every name needs it, and registration sets bit 63 of the requested key (`IDEMPOTENT_SAFE`) on `tcp` and `shm`.
   - **Re-key on Failure:** Where `buffer_rdma_complete()` reports failure/timeout, the region is quarantined and re-keyed before subsequent reuse.
   - **Re-key Outcomes:** In place, re-registered, `-EOPNOTSUPP` (held for `key_quarantine_ms`) and `-EINPROGRESS` (`needs_rekey`, re-keyed again before the next use).
   - **Registered-Buffer Cache:** Hit, miss, eviction when `Arena::alloc()` fails, the cap on cached bytes, and a quarantined buffer that returns to the cache only when its time has passed.
   - **Admission:** Over `rdma_lent_bytes_max` the shard replies inline.
   - **One Job, Two Sinks:** The same job class produces `MOSDOpReply` for a client read and `ECSubReadReply` for a sub-read, with the same declined, landed and error results.
   - **CRC Form:** The CRC in a gather reply is the form that the primary expects (3.3 item 10).

### 4.4 Scope of Testing for Newly Standardized Messages

This design document standardizes the **wire protocol, message headers, and codec definitions** for all bulk data messages. However, several inter-OSD messages were not active in the prototype and have not yet been wired into daemon execution pipelines:
- **Newly Standardized Wire Messages:** [`MOSDECSubOpWrite`](src/messages/MOSDECSubOpWrite.h:22) / [`MOSDECSubOpWriteReply`](src/osd/ECMsgTypes.h:103), [`MOSDRepOp`](src/messages/MOSDRepOp.h:26) / [`MOSDRepOpReply`](src/messages/MOSDRepOpReply.h:31), [`MOSDPGPush`](src/messages/MOSDPGPush.h:20) / [`MOSDPGPushReply`](src/messages/MOSDPGPushReply.h:20).
- **Implementation & Testing Scope:**
  - *In Scope for this Epic:* Codec implementation, binary serialization, sparse vector encoding, `ceph-dencoder` test corpus generation, and standalone codec unit tests (`src/test/messages/test_rdma_message_codecs.cc`).
  - *Out of Scope (Covered in Downstream Epics):* Implementing the active daemon state machines and execution engines to initiate RDMA Read pulls in `ReplicatedBackend`, coordinate EC parity staging in `ECBackend`, or execute chunk transfers during PG recovery in `PG::RecoveryState`. The functional testing, stress validation, and performance benchmarks for those operational paths will be documented in their respective dedicated design documents (*Inter-OSD Replication RDMA Offload Design* and *Zero-Copy PG Recovery & Backfill Design*).

### 4.5 CI / Automation Suites

- Standalone suites in `qa/standalone/osd/`:
  - `osd-oob-async.sh`: Async out-of-band read/write delivery under load.
  - `osd-oob-resend.sh`: Injected network drops and `FLAG_PRIOR_SETTLED` / resend behavior.
  - `osd-oob-ec.sh`: Multi-chunk gathering, direct shard-to-client push, and range CRC combining on EC pools.

### 4.6 Configurations

- Replicated pools (size 3) and Erasure Coded pools (EC 4+2, EC 8+3).
- Transports: Soft-RoCE (`rdma_rxe`), hardware Mellanox ConnectX-6/ConnectX-7 (RoCEv2 & InfiniBand), and TCP fallback.

### 4.7 Functional Test Coverage Matrix

| Test Area | Scenario | Expected Outcome |
|---|---|---|
| **Sparse Multi-Op Mixed Requests** | `MOSDOp` containing 1 read (RDMA), 1 `getxattr` (nullopt), 1 write (RDMA) | Aligned `rdma_results` returned with `[opt{...}, nullopt, opt{...}]`. |
| **Write Pull CRC Generation** | S3 PUT with RDMA token and `x-amz-checksum-crc32c` | OSD pulls data, computes CRC-32C, matches client checksum, commits xattr. |
| **Read Push CRC Generation** | S3 GET with RDMA token | OSD pushes data, returns CRC-32C in `rdma_results`, RGW emits `x-amz-rdma-checksum-crc32c`. |
| **Direct EC Shard Push** | S3 GET on EC pool with client RDMA token | Shards push chunks directly to client buffer, primary folds CRCs into whole-object CRC. |
| **Inter-OSD Write Codecs** | Encode/decode `MOSDRepOp` and `MOSDECSubOpWrite` with `rdma_delivery` | Wire payloads verify clean round-trip serialization without data buffer corruption. |
| **Recovery Codecs** | Encode/decode `MOSDPGPush` (`rdma_deliveries`) and `MOSDPGPushReply` (`rdma_results`) | Sparse multi-chunk vectors decode with exact 1:1 index alignment. |
| **Duplicate Pulled Write (no result stored)** | Resend of an entry that has no `pull_results` (written before the field existed, or the stored entry failed validation) | Reply reports `bytes = 0`, not `FLAG_DECLINED`; client fences its window. |
| **Duplicate Pulled Write (no-op write)** | Resend of a pulled write that took the `update_log_only` path (Section 3.5, "When the Field Is Set"), with and without `RETURNVEC` | Original `bytes` and CRC replayed. |
| **Duplicate Pulled Write with a returning `CALL`** | Resend of `[CALL, pulled WRITEFULL]` whose `CALL` returns data, no `RETURNVEC` | Pulled op replays its stored result; the dup carries no `CALL` output, as the original reply did not. |
| **Duplicate Mixed-Op Write** | Pulled write combined with other ops, some carrying non-pulled descriptors, resent as a dup | Pulled ops replay their stored result; non-pulled descriptors are `FLAG_DECLINED`; sparse alignment with `ops` is preserved. |
| **Duplicate Read** | Resend a read with an RDMA descriptor | Not treated as a dup (dup check applies only to `may_write()`/`may_cache()` ops); read is re-executed and a fresh `rdma_result_t` is produced. |

### 4.8 I/O Path Stress & Error Injection

- **Lease Expiration Injection:** Delay OSD queue to trigger lease timeout; verify graceful inline fallback.
- **Memory Key Invalidation:** Revoke client memory window mid-transfer; verify clean `-EIO` abort without daemon crash.
- **CRC Corruption Injection:** Corrupt single byte in client buffer; verify client/RGW CRC validation catches mismatch.
- **Resend After Lost Reply:** Drop the `MOSDOpReply` of a pulled write (messenger fault injection) so the client resends the same `reqid`; verify the OSD answers from the PG log without re-pulling or re-executing the write, and that the reply carries the original `bytes`, `crc` and `crc_type` and is not `FLAG_DECLINED`.
- **Resend While Write Is In Flight:** Resend a pulled write while the original is still waiting for commit (`waiting_for_ondisk`); verify a single execution and a single, correct replayed `rdma_result_t` once the original commits.
- **Resend After Primary Failover:** Fail the primary after the write commits but before the reply is sent; verify the new primary replays the stored result from the replicated PG log entry.
- **Resend After Log Trim:** Trim the original entry into `pg_log_dup_t` (lower `osd_pg_log_dups_tracked` or force a trim) and resend; verify the replayed result is unchanged.

---

## 5. Maintenance (on Epic closure)

- **Ceph Developer Wire Protocol Documentation:**
  - Update [`doc/dev/network-encoding.rst`](doc/dev/network-encoding.rst) with wire serialization rules for `std::optional` sparse vector descriptors and `require_osd_release` gating.
  - Update [`doc/rados/operations/require-osd-release.rst`](doc/rados/operations/require-osd-release.rst) to list RDMA descriptors and the `pull_results` PG log fields among the features unlocked at `umbrella`.
  - Update [`doc/dev/rados-client-protocol.rst`](doc/dev/rados-client-protocol.rst) detailing `MOSDOp` and `MOSDOpReply` out-of-band descriptor protocols, lease semantics, and `FLAG_PRIOR_SETTLED` client retry rules.
  - Update [`doc/dev/messenger.rst`](doc/dev/messenger.rst) and [`doc/dev/msgr2.rst`](doc/dev/msgr2.rst) documenting the interaction between out-of-band RDMA delivery and standard messenger frame delivery.
  - Update [`doc/dev/osd_internals/erasure_coding/developer_notes.rst`](doc/dev/osd_internals/erasure_coding/developer_notes.rst) describing direct EC shard push and CRC range folding protocols.
- **Support & Troubleshooting Documentation:**
  - Update operational runbooks with performance counter definitions (`osd_rdma_client` and `osd_rdma_peer`) and troubleshooting procedures for diagnosing RDMA connection drops and fallback events.
- **Continuous Integration Corpus:**
  - Maintain and commit updated `ceph-dencoder` object corpora for all 10 upgraded message types to prevent future encoding regressions.

---

## Appendix A — Full Message Codec Inventory

The following table provides the comprehensive header, struct, and codec definitions for all messages supporting RDMA tokens:

```cpp
// 1. Client <-> OSD Multi-Op Request
class MOSDOp : public MOSDFastDispatchOp {
  std::vector<OSDOp> ops;
  std::vector<std::optional<ceph::rdma::rdma_delivery_t>> rdma_deliveries; // 1:1 aligned with ops
  ...
};

// 2. OSD -> Client Multi-Op Reply
class MOSDOpReply : public MOSDFastDispatchOp {
  std::vector<OSDOp> ops;
  std::vector<std::optional<ceph::rdma::rdma_result_t>> rdma_results;     // 1:1 aligned with ops
  ...
};

// 3. Primary -> EC Shard Read
struct ECSubRead {
  pg_shard_t from;
  ceph_tid_t tid;
  std::map<hobject_t, std::list<boost::tuple<uint64_t, uint64_t, uint32_t>>> to_read;
  std::optional<ceph::rdma::rdma_delivery_t> rdma_delivery;              // Gather buffer or client target window
  ...
};

// 4. EC Shard -> Primary Read Reply
struct ECSubReadReply {
  pg_shard_t from;
  ceph_tid_t tid;
  std::optional<ceph::rdma::rdma_result_t> rdma_result;                  // Shard delivery outcome & CRC
  // plus the existing `pushed` extent map: which object extents were pushed (rdma_result_t has no object offsets)
  ...
};

// 5. Primary -> EC Shard Write
struct ECSubWrite {
  pg_shard_t from;
  ceph_tid_t tid;
  std::optional<ceph::rdma::rdma_delivery_t> rdma_delivery;              // Primary staging buffer pull descriptor
  ...
};

// 6. EC Shard -> Primary Write Reply
struct ECSubWriteReply {
  pg_shard_t from;
  ceph_tid_t tid;
  std::optional<ceph::rdma::rdma_result_t> rdma_result;                  // Shard pull ack & CRC
  ...
};

// 7. Primary -> Replica Write
class MOSDRepOp : public MOSDFastDispatchOp {
  std::optional<ceph::rdma::rdma_delivery_t> rdma_delivery;              // Primary staging buffer pull descriptor
  ...
};

// 8. Replica -> Primary Write Reply
class MOSDRepOpReply : public MOSDFastDispatchOp {
  std::optional<ceph::rdma::rdma_result_t> rdma_result;                  // Replica pull ack & CRC
  ...
};

// 9. PG Recovery Pull Request (Recovering Primary -> Source OSD)
// Pure control/metadata request triggering recovery push. Requires no RDMA structures.
class MOSDPGPull : public MOSDFastDispatchOp {
  std::vector<PullOp> pulls;
  ...
};

// 10. PG Recovery Push Data (Source OSD -> Recovering OSD)
class MOSDPGPush : public MOSDFastDispatchOp {
  std::vector<PushOp> pushes;
  std::vector<std::optional<ceph::rdma::rdma_delivery_t>> rdma_deliveries; // 1:1 aligned with pushes (Source memory window tokens)
  ...
};

// 11. PG Recovery Push Reply (Recovering OSD -> Source OSD Ack)
class MOSDPGPushReply : public MOSDFastDispatchOp {
  std::vector<PushReplyOp> replies;
  std::vector<std::optional<ceph::rdma::rdma_result_t>> rdma_results;     // 1:1 aligned with replies (Disk commit status & CRCs)
  ...
};
```
