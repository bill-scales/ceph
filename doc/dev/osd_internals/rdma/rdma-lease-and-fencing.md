# RDMA Lease and Fencing — Design Document

Design document version 0.6, 20 Nov 2026
Author: bill_scales@uk.ibm.com, written by Bob

---

## Background

This section explains the terms and mechanisms that the rest of the document assumes. A
reader who knows the S3-over-RDMA prototype can go straight to Section 1. Each topic says
where it is designed.

### B.1 Windows, pushes, pulls and attempts

- **Window and token.** A client registers a region of its memory with the RDMA stack and
  gives the OSD an opaque *token* that names it (a cuObject descriptor or a libfabric `ofi1`
  token). The token travels in a per-op *delivery descriptor* (`delivery_t`,
  `common/rdma_token.h`).
- **Push (a read).** The OSD RDMA-writes the object data into the window instead of putting it
  in the reply. This is advisory: the OSD may instead return the data *inline* in the reply,
  as if no token had been sent.
- **Pull (a write).** The OSD RDMA-reads the payload out of the window. This is mandatory,
  because there is no other copy of the data: an OSD that cannot pull fails the op. With
  `-EOPNOTSUPP` nothing was read and the caller resends the payload inline; with `-EIO` the
  read failed partway.
- **The OSD starts the transfer, not the client.** The client learns the outcome only from
  the OSD's reply. If the reply never comes (the OSD or the network stops responding), the
  client does not know whether a write into its window is still going to happen.
- **Attempts.** Every send of an op is an *attempt*. An op is resent after a map change, an
  OSD failure or a connection reset, possibly to a different OSD, while the earlier attempt
  may still be queued or in flight. Each attempt may be the one that writes.
- **Why it matters.** If the client reuses the window (rewrites it with a fallback read,
  hands it to another user, or tells its own caller that it holds the data) while an OSD can
  still write into it, the data is silently corrupted. The wait that prevents this is the
  *fence* (B.4). The window is *quiet* once no OSD can still access it.

### B.2 Result flags: `DECLINED`, `LANDED` and `RESENT`

Each op that carries a descriptor gets a result (`oob_result_t`) with flags. Three of them
say whether bytes can still arrive in the window.

| Flag | Set by | Meaning | A scenario in which it is returned |
|---|---|---|---|
| `DECLINED` | The OSD, or the client library for an op whose descriptor it withheld | No transfer was started for this op, so nothing of it reached the window. A read's data is inline; a withheld pull fails with `-EOPNOTSUPP` | The request waited in the OSD's queue past its lease, so the OSD answers inline. Or no OSD executor serves this token type. Or the cluster is below `umbrella`, or the OSD has no clock calibration (3.8), so the client library sent the op without its descriptor. Or the op failed before the OSD read anything |
| `LANDED` | The OSD | Every write of this op completed (delivery-complete) before the OSD sent the reply, so nothing of it can land after the reply | A normal OSD-direct GET: the OSD writes each stripe into the window, waits for the writes to complete and replies |
| `RESENT` | The client library only. It is never on the wire | The op was sent more than once and an earlier attempt may have started a transfer that this result knows nothing of. It is not set when every earlier attempt was answered `DECLINED` or `LANDED` | Attempt 1 goes to osd.X, which stalls and sends no reply. A map change resends the op to osd.Y. Y delivers it inline, because attempt 1 is not settled, and replies `DECLINED`. The client library adds `RESENT` to that result, because X may still write into the window |

Three further points:

- **Neither `DECLINED` nor `LANDED`.** The OSD started a push, wrote some bytes, cut the push
  off at its deadline and answered with the data inline; or the OSD returned no flags (an
  older OSD); or there was no reply at all (this design reports that as `NO_REPLY`, Interface section).
  Some bytes may be in the window, or still in the fabric. This is the case that costs a
  fence after a reply.
- **Pulls.** A pull only reads the window, so its results carry neither flag, and it needs
  no fence after a reply (3.2).
- **Settled attempts.** An attempt is *settled* when every descriptor-bearing op in its reply
  was `DECLINED` or `LANDED` and none was `RESENT`: no write of it can land after its reply.
  The client library marks a resend of a settled attempt `FLAG_PRIOR_SETTLED`, and the OSD
  may then deliver it out of band like a first attempt. Otherwise the OSD delivers a resend
  inline, so that at most one attempt ever writes the window.

### B.3 Lease, drain and tolerance

Every request that carries a descriptor is given a *delivery lease*, and the OSD enforces
three bounds on its transfers. All are counted from one instant, the *lease origin*: in the
prototype the moment the OSD receives the request, in this design the moment the client sent
it (B.5).

```
 o (lease origin)       o + L (post_by)         o + L + Dr (land_by)        o + L + Dr + Tol
 |----------------------|------------------------|----------------------------|
 |  transfers may start |  none may start; those |  a libfabric cut-off may   |
 |                      |  started land or are   |  still be finishing        |
 |                      |  cut off               |                            |
```

| Name | `OSDMap` field (3.11) | What it bounds | Default (cap) |
|---|---|---|---|
| Lease `L` | `rdma_delivery_lease` | How long after the lease origin the OSD may still *start* a transfer. A request that gets to the front of the queue later is answered inline (`DECLINED`), or a pull fails with `-EOPNOTSUPP` | 5 s (6 s) |
| Drain `Dr` | `rdma_delivery_drain` | How long after the lease runs out the transfers that were already started may take. At `o + L + Dr` the OSD cuts off whatever is still in flight. (This design also caps each transfer's budget at `Dr` from when it was posted, 3.9) | 3 s (4 s) |
| Late tolerance `Tol` | `rdma_cutoff_late_tolerance` | How late a libfabric *cut-off* may end past `land_by`. Stopping a transfer is not instant, because the provider closes an endpoint. The cuObject executor does not use it | 1 s (2 s) |

Two durations are derived from them and used throughout the document:

| Symbol | Meaning | At defaults (caps) |
|---|---|---|
| `A = L + Dr + Tol` | The longest an OSD can still write into the window after the lease origin | 9 s (12 s) |
| `D = Dr` | The longest bytes already handed to the fabric can still land after the OSD *replied*. `Tol` is not added, because the OSD replies only after its cut-offs have ended | 3 s (4 s) |

**What the OSD checks.** The OSD measures how long its transfers and cut-offs actually
take, and reports a violation as a cluster health check (and in its log). A cut-off that
ends after `land_by` but within `Tol` raises `OOB_CUTOFF_LATE` (warning). One that ends
later than `Tol` raises `OOB_CUTOFF_PAST_TOLERANCE` (error), because a client that gave up
and reused its window after its fence may have had it written. A cut-off that fails
outright raises `OOB_DELIVERY_UNSAFE` (error), and libfabric delivery stops; the OSD's
reaction to a late or failed cut-off is set by `osd_oob_cutoff_policy` (`warn`, `disable` or
`abort`). Today the lease and drain are per-pool options and the tolerance is
an OSD option (`osd_oob_cutoff_late_tolerance`). This design publishes all three in the
`OSDMap` so that the client and every OSD use the same values (3.11).

### B.4 The fence

The *fence* is the client's wait before it reuses a window whose state it cannot otherwise
know. How long it must wait depends on what the client knows:

| What the client knows | Wait | Why |
|---|---|---|
| A reply in which every result is `DECLINED` or `LANDED` and none `RESENT` | None | No write can land |
| A reply, but a push was cut off or a result has no flags | `D`, from the reply (never more than `A` from the send) | The OSD has stopped starting transfers, and only bytes already in the fabric remain |
| No reply: a timeout, a cancel, or an attempt that a resend superseded | `A`, from the lease origin (the send) | The OSD may have received the request at any time, or never, so all three bounds apply |

The prototype waited a flat 12 s (the three caps) after the last stripe completed, in RGW.
This design computes the wait per attempt, from the send, with the cluster's actual values,
and has the Objecter apply it (3.2, 3.9, 3.11). The 1% skew margin of B.5 is added to every
wait.

### B.5 Counting the lease from the send: clocks, pings and drift

- **Why count from the send.** The client cannot see when an OSD received a request. If the
  OSD counts the lease from receipt, a request that was delayed in the network starts a
  fresh lease after the client has stopped waiting. If both count from the client's send,
  the client knows the deadline whatever happened to the request (3.7).
- **Two unrelated clocks.** The client and the OSD each use their own monotonic clock
  (`ceph::mono_clock`, `CLOCK_MONOTONIC`), with unrelated zero points and slightly different
  rates. They need not be synchronized. The client *measures* the offset (OSD clock minus
  client clock) and sends a reading of the OSD's clock, so the OSD needs no state and no
  knowledge of the client's clock. What the design does need is that the two clocks *run at*
  nearly the same rate (drift, below).
- **The ping.** A new message pair, `MOSDClockPing`, carries four timestamps as NTP does. One
  round trip gives a lower bound and an upper bound on the offset, and the interval is about
  one round trip wide. The client stamps each attempt with `send_stamp = s + lb`, which is
  never later than the OSD's clock at the real send. The OSD starts the lease at
  `min(receipt, send_stamp)`, so any error only shortens the OSD's lease (3.7, 3.8). The
  client pings when a session opens and sends no descriptor until the first reply.
- **Drift.** The rates differ, so a sample goes stale. The monotonic clocks are assumed to
  agree within 50 ppm. At that rate a sample can have drifted by 1% of the lease after
  `200 × L`, so a sample is valid for `200 × L` and the next ping is sent at about
  `199 × L`. Fence waits carry a 1% margin (3.8).
- **Borrowed from the OSDs.** The OSDs already measure this between themselves. The heartbeat
  (`MOSDPing`, `HeartbeatStamps` in `PeeringState.h`) gives each OSD bounds on its peers'
  clocks, which the PG read lease (`readable_until`, `PeeringState::proc_lease`) relies on.
  Clients cannot join that traffic, so the client ping reuses the algorithm in a new message.
  The same lease and fence then apply *between OSDs* when one lends another a window (the EC
  gather and, later, replicated and EC writes and pushes), with the heartbeat as the
  calibration (3.13).
- **Not the same lease.** The PG read lease is unrelated to the delivery lease of B.3. In
  this document "the lease" means the delivery lease.

### B.6 Other terms

| Term | Meaning |
|---|---|
| `umbrella` | The Ceph release from which these features exist. The client sends descriptors only when `require_osd_release >= umbrella`; below it they are *withheld* and the data goes inline |
| Inline | The data travels in the op or reply message as it does without RDMA |
| OSD-direct (passthrough) and relay | The two RGW modes that use these windows. In passthrough the window is the S3 client's memory, and the OSDs write straight into it. In a relay the window is a gateway buffer, which the gateway then pushes to the client (3.3) |
| Quiet, `quiet_at`, deferred and early completion | The library's contract for telling a caller that a window is safe to reuse (High-Level Solution, 3.2) |
| Objecter tick | The Objecter's periodic timer, `objecter_tick_interval`, 5 s by default |

> The release for this code isn't simple as we are staging code into 10.1 (umbrella deriviative) and 11.0 (vmpire derivative) downstream and into the whiplash release upstream. We'll have a
> separate design document to deal with that, for now we will pretend that require_osd_release >= umbrella is a sufficient gate. The important design point is that we require all OSDs to be
> upgraded before we start using RDMA, we do not attempt to use RDMA in a mixed cluster where some OSDs support RDMA and others do not.
---

## 1. Approach & Planning

### Goal

Any RADOS client can move object data to or from RDMA memory windows by giving the
client library a token and allocating memory. Only the S3 protocol work stays in RGW.
The rules for when a window is safe to reuse, how results are interpreted, and when
RDMA should not be attempted live in the Objecter and are written once. A client that
knows nothing about those rules is safe by default.

### Problem Statement

The S3-over-RDMA prototype lets a client pass an RDMA token instead of a buffer (Background,
B.1). The OSD can start or finish a transfer *after* the client has seen a failure, a resend
or a timeout, so the client must not reuse the window, nor tell its own client that the
window holds the data, until the transfer can no longer happen (the fence, B.4).

The librados API documents these rules (`set_rdma_delivery()`, `write_full_pulled()`) and
leaves the implementation to the caller. RGW is the only caller so far and implements them
in roughly 760 lines of source spread over `rgw_rdma_fence.h`, `rgw_op.cc`/`.h`,
`rgw_rados.cc`, `rgw_putobj_processor.cc`, `rgw_rdma_cksum.{h,cc}` and the SAL
interface. What it implements:

| RGW code | What it does | Why it belongs in the client |
|---|---|---|
| `delivery_fence()` | Flat 12 s cap (lease cap + drain cap + late tolerance) | Replaced by dynamic calculation in the library from OSDMap values (3.11) |
| `fence_needed()` | Reads `DECLINED` / `LANDED` / `RESENT` per result | The Objecter already tracks the same state |
| `note_rdma_reads()`, `rdma_fence_before()`, `rdma_window_hold_ms()` | Per-request fence state, the sleep, the relay quarantine time | All inputs are RADOS-level |
| `rados_op_timeout_set()` (3 call sites) | Refuses OSD-direct GET, relay and PUT when `rados_osd_op_timeout` is set | Workaround in prototype; removed in this design (3.10) |
| `landing_reports`, `passthrough_landing()` | Declines passthrough for 600 s after a GET whose writes did not report landed | Prototype only: not needed in this design. A libfabric provider without delivery-complete writes is unsupported (R12) and `rdma_advice()` refuses OSDs below `umbrella`, so "placed without `LANDED`" is a bug, not a state to probe for |
| `classify_stripe()`, `flush_rdma()` | Treats inline data after an RDMA request as "push cut off" | Duplicates decision D1 of the API design |
| `summarize()`, `results_summary` | Counts results for a log line | Generic |
| `delivered_crcs()`, `crc_fold` | Folds `COMBINABLE` / `RANGES` CRCs across stripes | Every striping client needs it |
| `process_pulled()` result checks | `bytes != len`, CRC valid flags | A mandatory op that succeeds should guarantee it |
| `rdma_osd_direct()`, `relay_lands()` | Can this process use the token type; do cluster writes report landed | Client-side transport capability |
| `pool_rdma_delivery_lease()/_drain()` | Public accessors added so callers can compute the fence | Removed: parameters moved to OSDMap (3.11) |

Notes on the table:

- The Objecter already tracks settlement (`rdma_attempt_unsettled`, `rdma_history_unsettled`,
  `rdma_retry_settled`) and sets `RESENT` itself.
- In the prototype, RGW refuses OSD-direct GET/PUT/relay under `rados_osd_op_timeout` because
  a timed-out op delivers no result flags. With the send-stamp lease origin (3.7) and Objecter
  timing, RDMA is fully supported with op timeouts (3.10).
- `crc64nvme_combine` and the range-fold primitives are already in `common/`.

If this stays in RGW, librbd (and the NVMe-oF gateway), CephFS and libradosstriper must each
re-implement and re-test it, and each risks getting a corner case wrong that corrupts a
client's memory.

#### How RGW uses the fence today

In the prototype, the fence (B.4) is a flat 12 s, the sum of the three caps of B.3
(`MAX_RDMA_DELIVERY_LEASE` 6 s + `MAX_RDMA_DELIVERY_DRAIN` 4 s + `MAX_CUTOFF_LATE_TOLERANCE`
2 s), counted from the last stripe's completion. It is skipped when every descriptor-bearing
read came back `DECLINED` or `LANDED` and none `RESENT`. The caps are used because the OSD that
serves an op may use another pool's settings, the tolerance was never published to clients,
and the values could change while requests were in flight. This design replaces the flat
cap with the cluster's actual values from the `OSDMap` (3.11).

| # | Use | Whose memory | Delays the S3 reply? |
|---|---|---|---|
| 1 | Relay: quarantine the RC session buffer for `rdma_window_hold_ms()` | RGW | No, only the buffer is held |
| 2 | Before a fallback rewrites the client window | Client | Yes |
| 3 | Before the success response | Client | Yes |
| 4 | Before the error response | Client | Yes |
| 5 | Relay: before pushing stripes that did not say `LANDED` | RGW buffer | Yes, defers the push |

- Use 1: [`rgw_op.cc:2950`](src/rgw/rgw_op.cc:2950), [`rgw_rest_rdma_rc.cc:718`](src/rgw/rgw_rest_rdma_rc.cc:718)
  and the `unclaim` guard at [`rgw_rest_rdma_rc.cc:625`](src/rgw/rgw_rest_rdma_rc.cc:625).
- Uses 2–4: [`rgw_op.cc:3558`](src/rgw/rgw_op.cc:3558), [`:3637`](src/rgw/rgw_op.cc:3637),
  [`:3663`](src/rgw/rgw_op.cc:3663). Use 5: [`rgw_rest_rdma_rc.cc:657`](src/rgw/rgw_rest_rdma_rc.cc:657).
- Uses 2–4 are the client's window: the protocol obligation is to tell the client when it
  may reuse it, so an arena or `shared_ptr` cannot solve them. Use 1 is RGW's own memory.
- Without a yield context the wait is `sleep_for`, which blocks a frontend thread.

When the fence is paid (the 12 s starts at the last stripe's completion):

| Scenario | Stall |
|---|---|
| Stripe resent after an OSD goes down or the map changes | +12 s |
| Push cut off and answered inline (OSD overran its 5 s + 3 s budget) | The late push, then +12 s, then a full re-read: 20 s or more |
| Stripe read fails after a transfer started, or an OSD reports no result | Error reply delayed 12 s |
| Store or filter streams inline data after descriptor reads (D4N) | 500 behind the fence |
| Relay with inline stripes before staged relay | +12 s before the data reaches the client |

- The prototype also paid +12 s on a *successful* GET when an OSD placed bytes without
  `LANDED` (libfabric without `FI_DELIVERY_COMPLETE`, or an older OSD), and RGW limited it by
  declining passthrough for 10 min (`HOLD` 600 s, `PROBE` 60 s): the landing tracker
  (`landing_reports`, `passthrough_landing()`). This design does not have the case:
  libfabric transports must support delivery-complete writes (R12), and `rdma_advice()`
  refuses OSDs below `umbrella`. The tracker existed only to avoid paying that fence on
  every GET, so it is not carried into the library.
- In the filter/D4N scenario: RGW allows SAL filters such as D4N to cache data and provide
  the data for a read instead of issuing requests to the OSD. With RDMA, there is a design
  rule: a SAL filter either needs to return no data and allow the OSD to RDMA data directly
  to the S3 client, or it needs to return data (optionally staging data from the OSDs into
  RGW). Because the SAL filter APIs allow this rule to be violated (by asking for data to
  be RDMA'ed directly to the client while also attempting to return data), RGW detects this
  conflict ([`rgw_op.cc:3533`](src/rgw/rgw_op.cc:3533)), logs an error, and fails the S3
  request returning HTTP 500. In the prototype, RGW had to fence the client window before
  returning the error; in this design, all fence logic is removed from RGW and Objecter
  handles any required fencing.
- A failed PUT pull waits for nothing and returns 501 at once, because a pull only reads
  the client window.

What RGW does at completion before it waits is small: passthrough success is a byte
count, CRC compare and counters ([`rgw_op.cc:3579`](src/rgw/rgw_op.cc:3579), microseconds).
On a failed or inline stripe it stops further submissions at once
([`rgw_rados.cc:9088`](src/rgw/driver/rados/rgw_rados.cc:9088)). The relay pushes each `LANDED`
stripe to the client as it completes ([`rgw_rest_rdma_rc.cc:554`](src/rgw/rgw_rest_rdma_rc.cc:554)),
which is progress independent of the fence. Nothing runs in parallel with the fallback.

### Why Is This Important?

- The prototype API is unreleased, so this is the cheapest moment to settle where the
  responsibility lies. After release the librados C and C++ ABIs are frozen.
- A fence bug is silent data corruption in client memory (or a stale read presented as
  fresh), not an error return. One implementation, tested once, is a much smaller
  exposure than one per client. A default in which a client cannot forget to wait removes
  the largest exposure.
- It removes limitations that exist only because RGW cannot see timeouts and cancels
  (the `rados_osd_op_timeout` refusals).
- It shrinks the public API: the lease and drain accessors (about 6 of the ~56 new
  functions in the API design) are no longer needed.

### Scope

#### In Scope (Requirements)

- R1. **Default (deferred completion).** When the completion of an RDMA-bearing op is
  delivered, no OSD can still access the window. This holds for ops that failed, were
  resent, timed out or were cancelled. A caller needs no knowledge of lease, drain,
  tolerance or result flags to be safe.
- R2. **Opt-in early completion.** A token flag `EARLY_COMPLETION` completes the op on
  the reply, with the result saying whether the window is already quiet (`QUIET`) or when
  it will be (`quiet_at`). The caller supplies a reference-counted `rdma_quiet_t`; the
  Objecter holds a reference per op until that op is quiet and then drops it. The release
  callback runs once per request, when the caller's reference and every op's reference are
  gone. One `rdma_quiet_t` covers all ops of a request; the notification is per request,
  not per op.
- R3. The same guarantees cover timeouts and cancels, with no assumption about how long a
  message takes to reach an OSD: the fence counts from the client's send stamp (3.7, 3.8).
- R4. A caller can ask, before submitting, whether RDMA is worth attempting for a token
  and direction, and gets a reason code when it is not.
- R5. Inline data returned for an RDMA request, and a short or unverified mandatory pull,
  are reported by the library as ordinary op errors, not by caller inspection of flags.
- R6. Folding the CRCs of several results into the CRC of their concatenation is
  provided by the library.
- R7. Everything in R1–R6 is available in the Objecter, librados C++, librados C (callback
  plus opaque pointer) and neorados, with the same semantics.
- R8. RGW's behaviour on the wire and to S3 clients does not change, apart from lifting
  the `rados_osd_op_timeout` refusals (possible because of 3.2, 3.7 and 3.10).
- R9. Upgrade and mixed-version behaviour is unchanged except for the new
  `delivery_t::send_stamp` field, the `MOSDClockPing` message pair (3.7, 3.8), the
  `OSDMap` fields for RDMA timing (3.11), and the send stamp on OSD-to-OSD messages (3.13).
  All are backward-compatible.
- R10. Shutdown has defined behaviour for completions and releases still pending: the
  caller drains or cancels first; `shutdown()` discards what is left and returns at once
  (3.2).
- R11. The fence is as short as the facts allow (3.9, 3.11): calculated dynamically from
  the `OSDMap`'s actual lease, drain, and tolerance, counted from the send, the delivery
  lease is not waited for once a reply has been received, and nothing is waited for when
  every result says `DECLINED` or `LANDED`.
- R12. **Delivery-complete transports only.** A libfabric transport must support
  delivery-complete writes (`FI_DELIVERY_COMPLETE`); one that does not is not supported. The
  OSD enforces it: it does not start libfabric delivery on a provider that does not promise
  it, so its reads are `DECLINED` and inline (3.12). This makes `LANDED` the answer for a
  write that completed and removes the need for a client to learn which transports report
  it. With `rdma_advice()` refusing OSDs below `umbrella`, a reply that is neither
  `DECLINED` nor `LANDED` is left only for a push that was cut off or a missing result
  (3.2).
- R13. **The same lease and fence between OSDs.** A message from one OSD to another that
  carries an RDMA window (`ECSubRead`, `ECSubWrite`, `MOSDRepOp`, `MOSDPGPush`) is counted
  from the sender's stamp, translated by the heartbeat clock bound of the receiver, and
  fenced by the sender at `quiet_at` counted from the send (3.13). No descriptor is sent to
  an OSD without a usable heartbeat sample, and the set of OSDs that are pinged covers every
  peer such a message can go to (3.13).

#### Not in Scope

- The `_rdma` call shapes, naming, copy-get, sparse reads, C struct layouts: see
  `librados-rdma-api-design.md`. This document adds fields to those structures and
  removes the lease/drain accessors from that list.
- OSD-side transport and placement, and the wire encoding of `oob_result_t`. The one change to `delivery_t` (the send stamp) and to OSD lease counting is in 3.7 and 3.12.
- The wire encoding of the `ECSubWrite`, `RepOp` and `Push` descriptors: see
  `message-rdma-design.md`. This document defines only their lease and fence (3.13).
- Window registration and token creation. These remain the caller's.
- S3 handling: headers, replies (`501`/`206`), ETag, stored-checksum verification,
  mode selection, GET fallback restart, rate limit accounting, cuObjServer, RC session.
- Crimson doesn't fully implement the OSD read lease, the OSD delivery fencing and lease
  depend on this so will not work, resulting in OSDs withholding descriptors and falling
  back to inline delivery for inter-OSD messages.

### Dependencies

- `librados-rdma-api-design.md` (the `rdma_token_t`/`rdma_result_t` structures that this
  extends).
- The Objecter's existing settlement tracking (commit 4 of the series) and `SplitOp`'s
  fold of sub-read results.
- Client–OSD clock-delta calibration (3.8): a periodic ping between the client and each
  OSD it talks to. It reuses the algorithm the OSDs run between each other
  (`HeartbeatStamps` in `src/osd/PeeringState.h`), not the code or the heartbeat messengers.
- An OSD change to cap each transfer's budget at the drain (3.9, 3.12).

### Customer Facing Story / High-Level User Stories

1. **As a** developer of a new RADOS client, **I want** to hand librados a token and treat
   every completion as "the window is mine again" **so that** I do not need to know the
   OSD delivery rules. *Acceptance:* a test client with no knowledge of
   `RESENT`/`LANDED`/lease/drain passes the error-injection tests of Section 4. **MVP.**
2. **As an** RGW operator, **I want** OSD-direct GET and PUT to remain available when
   `rados_osd_op_timeout` is set **so that** I need not choose between timeouts and RDMA.
   *Acceptance:* the `NoPassthroughWithAnOpTimeout` / `NoRelayWithAnOpTimeout` behaviours
   are replaced by a passing timed-out-op test that shows the window is not reused or
   answered before it is quiet. **MVP** (3.7).
3. **As an** RGW maintainer, **I want** the fence and CRC fold out of
   `rgw_op.cc` **so that** RGW contains only S3 logic. *Acceptance:* `rgw_rdma_fence.h`
   is deleted and RGW has no reference to `RESENT`, `LANDED`, `DECLINED`,
   `MAX_RDMA_DELIVERY_*`. **MVP.**
4. **As a** librados API reviewer, **I want** fewer public functions in the first release
   **so that** less ABI is frozen. *Acceptance:* the lease/drain accessors are not
   present in C++, C or neorados, and the additions for early completion are at most
   three C functions. **MVP.**
5. **As an** RGW developer of the relay path, **I want** to learn of a failed stripe when
   it fails and release the session buffer when the library says it is quiet **so that**
   the client reply is not stalled and no timing logic lives in RGW. *Acceptance:* a
   failure-injection test shows the error seen within the reply latency while the buffer
   release callback runs at `quiet_at`. **MVP for relay** (GET passthrough uses default mode, 3.3).

### Success Criteria

- RGW's fence logic is replaced by the library's completion contract, and by the release
  object in the relay path, with the existing RGW passthrough/relay/PUT tests passing.
- RGW production code added by the series shrinks by about 760 lines (about 10% of the
  total, about 60% of its OSD-interaction layer; Appendix A).
- A second client (the `test_rdma_delivery` harness or a librados test) uses RDMA reads
  and writes through the public interface only, with no knowledge of the delivery rules.

### High-Level Solution

```mermaid
flowchart LR
  subgraph Caller["RADOS client (RGW, librbd, ...)"]
    A[allocate window, build token] --> B[submit ops with token]
    B --> C{mode}
    C -- default --> D[completion arrives when quiet]
    C -- early --> E[completion on reply, release object kept]
    D --> F[reuse window or answer client]
    E --> G[fail fast, free memory in release callback]
  end
  subgraph Lib["Objecter / librados / neorados"]
    H[per-op reply, resend, timeout, cancel] --> I[compute quiet_at]
    I --> J[Objecter timer: deliver completion or drop release reference]
    K[transport and release checks] --> L[rdma_advice]
    I --> M[normalise result: placed / inline / failed]
  end
  B --> H
  J --> D
  J --> G
  A -. ask first .-> L
```

Key concepts:

- **Quiet.** No OSD can still access the window. `quiet_at` is the time after which that
  is true. The Objecter computes it per op as ops settle, resend, time out or are
  cancelled (3.2).
- **Deferred completion (default).** The Objecter completes the op at `max(reply, quiet_at)`.
  A completion is therefore the signal that the window is free, success or failure. A
  client that ignores everything else is correct.
- **Early completion (opt-in).** The op completes on the reply. The result carries
  `QUIET` (nothing pending) or `quiet_at`. A caller-owned `rdma_quiet_t` is released by
  the Objecter when the op is quiet; the release callback is where the caller frees or
  returns memory.
- **Advice.** A query answering "is it worth sending a token for this direction". It
  combines the process's configured transports and the cluster's `require_osd_release`.
- **Normalised outcome.** Inline data for an RDMA read without a sink, and short or
  unverified pulls, come back as `-EOPNOTSUPP` / `-EIO`, per the API design's D1.

Alternatives considered:

| Alternative | Why rejected or kept |
|---|---|
| Leave fencing to callers and publish a helper header | Needs lease/drain accessors, cannot see timeouts and cancels, one copy of the policy per client |
| Caller waits on a fence object the library raises (design 0.1) | Safe only if every client remembers to wait; a naive client is unsafe by default |
| Deferred completion only | Safe by default, but has the four costs below; kept as the default |
| Early completion only, with release callbacks | Unsafe by default for clients that do not read the result flags |
| Default deferred, opt-in early completion with a release object | **Chosen.** Safe by default; a client that needs fast failure or must not stall a reply can opt in |
| A per-window handle that owns the token and the release | Does not fit the C ABI and forces lifetime coupling. The release object rides in the token instead |

Why offer early completion at all, when deferral alone is the safe contract:

1. **Late failure.** With pure deferral a failure is learned up to 12 s late, so RGW keeps
   submitting descriptor-bearing reads into a doomed window, which wastes OSD reads and
   holds throttle slots.
2. **Relay would regress.** Today the client reply is not stalled, only the buffer is
   held. With deferral the stalled stripe would stall the relay's progress.
3. **Timeouts and cancels.** `-ETIMEDOUT` and cancel completions would arrive late.
4. **No overlap.** RGW could not overlap the fallback read with the quiet wait, though
   that gain is small.

### User Experience

For a library user, default mode:

1. Allocate a window; build `rdma_token_t` with a result.
2. Optionally ask `rdma_advice(token, dir)`; if it fails or does not say `OK`, use buffers.
3. Submit ops (one or many).
4. On each completion the window is safe to reuse. An op that failed with `-EOPNOTSUPP`
   can be resent with buffers at once.

Early mode (relay-style callers):

1. Create an `rdma_quiet_t` with a release callback (it frees or returns the memory).
   Set `EARLY_COMPLETION` and the `quiet` pointer in the token.
2. Submit ops. Drop your own reference to the `quiet` object after the last submission.
3. Completions arrive on reply. A result with `QUIET` needs nothing more. A result without
   it, and every failure or timeout, means the memory must not be reused until the
   release callback runs. Do not wait for it on the completion thread.

New terms: *quiet*, *deferred completion*, *early completion*, *release object*, *advice*.

### Limitations

- **What:** in default mode completions of failed, resent, timed-out and cancelled ops are
  late by up to `A` (`lease + drain + tolerance` from the `OSDMap`, at most 12 s at the caps),
  and a deferred completion cannot be cancelled.
  **Why:** the completion is the signal that the window is free.
  **Permanent or first-release restriction?** Permanent for default mode; early mode is
  the answer for callers that cannot accept it.

### Delivery Target

Same release as the S3-over-RDMA series (`umbrella`). Risk: Medium. The change touches
the Objecter reply path (shared by every client) and a frozen ABI, but it moves code that
has passing tests rather than inventing behaviour. Delivery: upstream first, as part of the
series.

### Milestones

- Design approved (this document, plus the update to `librados-rdma-api-design.md`).
- Quiet-time computation, deferral queue and timer merged with unit tests (3.2 / 3.9).
- Early completion and `rdma_quiet_t` merged (C++, C, neorados).
- `rdma_advice()` merged; `OP_TIMEOUT_SET` advice removed.
- CRC fold and normalised outcomes merged.
- Clock-delta calibration (3.8) merged; `delivery_t::send_stamp` wire field added (3.7).
- RGW converted; `rgw_rdma_fence.h` removed.

### Standard Stories

**Documentation:** the lease/drain pool options and the API documentation of
`set_rdma_delivery()` / `write_pulled()` lose their "caller must wait lease + drain..."
paragraphs. They are replaced by "a completion means the window is free" and the early-mode
description. `doc/radosgw/s3-rdma.rst` sections on fencing need review.

### Risks

- **Risk:** the Objecter quiet computation is on the reply path of every op.
  **Likelihood / Impact:** Low / High.
  **Mitigation:** do nothing unless the op carries a descriptor (`has_rdma_delivery()`
  is already checked on that path); micro-benchmark an Objecter op loop with and
  without the change.
- **Risk:** a `quiet_at` that is too early is silent corruption.
  **Likelihood / Impact:** Low / High.
  **Mitigation:** the correctness argument (3.2), the error-injection suite (Section 4), and
  keeping the conservative caps RGW uses today.
- **Risk:** deferral holds caller-side throttle slots longer. Under a failure storm RGW's
  Aio throttle can be held for up to `A` per failed request, as the relay quarantine
  holds buffers today.
  **Likelihood / Impact:** Medium / Medium.
  **Mitigation:** early mode for the relay, where it matters. GET passthrough stays in
  default mode: its reply waits for quiet in either mode (3.3), so early mode would only
  free the throttle slot sooner and stop submitting at the first failure.
- **Risk:** an early-mode caller drops the release object early or never drops it.
  **Likelihood / Impact:** Low / Medium.
  **Mitigation:** the object is a shared pointer, so the memory it guards is only
  freed by the release callback; a leaked reference leaks memory, it does not corrupt it.
  `EARLY_COMPLETION` without a `quiet` object is `-EINVAL`.
- **Risk:** release callbacks run on the Objecter timer thread and block it.
  **Likelihood / Impact:** Medium / Medium.
  **Mitigation:** document "must not block"; RGW's callback only drops an arena reference.
- **Risk:** shutdown with pending deferrals or releases (R10). `shutdown()` discards them
  without running completions or release callbacks, so memory that relies on a release
  callback is leaked, and an OSD may still write into a window the caller then frees.
  **Likelihood / Impact:** Medium / Low (shutdown is not a hot path; a leak is safe, a free is not).
  **Mitigation:** the contract is documented on `shutdown()` and the `rdma_quiet_t` /
  `EARLY_COMPLETION` API: drain or cancel first, and do not free window memory that is
  still awaiting its release.
- **Risk:** ABI of the added fields.
  **Likelihood / Impact:** Medium / Medium.
  **Mitigation:** review with the API design's C struct review; fields are added before the
  first release.
- **Risk:** the clock-offset lower bound `lb` is too *high* (the true offset is below it),
  so the OSD counts the lease from a stamp later than the real send and the client's fence
  ends too early. A bound that is too low only costs lease (more `DECLINED`).
  **Likelihood / Impact:** Low / High (silent corruption of client memory).
  **Mitigation:** `lb` comes from a measurement that cannot be too high unless the clocks
  drift faster than the allowance `ρ` (3.8). The allowance is multiplied into every wait
  and checked on every sample, and a failed check discards the session's samples. Unit
  tests inject offsets, drift beyond `ρ` and delayed or reordered pings (Section 4).
- **Risk:** the default `ρ` (1%) is not validated against how fast time daemons slew
  `CLOCK_MONOTONIC` on supported hosts.
  **Likelihood / Impact:** Low / High.
  **Mitigation:** validate before release; the consistency check detects a
  violation at the next sample, but not the fence it already shortened.
- **Risk:** an OSD heartbeat sample is too high, stale, or from a previous incarnation of
  the peer, so the shard counts a lease from a stamp later than the real send and the
  sender's fence ends too early (3.13).
  **Likelihood / Impact:** Low / High (silent corruption of an OSD's memory).
  **Mitigation:** the sample is aged by 50 ppm, rejected when older than
  `osd_heartbeat_grace`, when its width is `L` or more, or when it is from before the peer's
  `up_from`; the consistency check of 3.8 applies; unit tests inject each case (Section 4).
- **Risk:** changing the primary's gather quarantine to `quiet_at` (3.13) lengthens or
  shortens a hold that today is `L + Dr` from the release.
  **Likelihood / Impact:** Medium / Low (it is only longer where today's is too short).
  **Mitigation:** the table in 3.13 shows each outcome; `release_window()` and both
  executors keep their interface.
- **Risk:** a change to the lease, drain or tolerance re-peers every PG and force-resends every
  op in the cluster at once (3.11).
  **Likelihood / Impact:** Very low / Medium (a short I/O pause, then a burst of resends).
  **Mitigation:** the values are set at deployment and not meant to be tuned; the
  `mon_rdma_*` options are documented as "changing this re-peers the cluster"; a change is
  one epoch, not a rolling one.
- **Risk:** a code path accepts a peer message or a client op without the interval or
  force-resend check, so a sender's captured values and a receiver's differ (3.11).
  **Likelihood / Impact:** Low / High (silent corruption of an OSD's or a client's memory).
  **Mitigation:** the case table of 3.11 is a test (Section 4); the receiver reads the values
  from the PG's map at accept time and never from the OSD's newest map; a descriptor is
  never counted before `can_discard_request()` has passed.
- **Risk:** the OSD change that caps a transfer's budget at the drain (3.9) is refused or
  late.
  **Likelihood / Impact:** Medium / Low (the fence is longer, not wrong).
  **Mitigation:** fall back to `s_k + A` for replies that are neither `LANDED` nor `DECLINED`. Origin fix and
  timeouts are unaffected.

---

## 2. Externally-Visible Changes

### What Can Go Wrong

| Failure | How the caller finds out | What it does |
|---|---|---|
| Window access after the caller reused it (`quiet_at` too early) | Silent | Prevented by the rules in 3.2; covered by tests |
| Op timed out or was cancelled | Default: late completion. Early: `NO_REPLY` and `quiet_at` | Nothing (default); wait for release callback (early) |
| Op resent after a map change | Default: late completion. Early: result `RESENT`, `quiet_at` | As above |
| OSD declined or served inline | `-EOPNOTSUPP`, result `DECLINED` or inline | Resend with buffers; any partial placement is already covered |
| OSD started a push, cut it off and returned the data inline (neither flag) | Completion delayed by `D` after the reply, at most until `s + A` (early: `quiet_at`) | Nothing (default); wait for release callback (early) |
| No clock calibration yet for the OSD's session, or it aged out or failed its check (3.8) | Reads: `DECLINED`. Pulls: `-EOPNOTSUPP` before send | Use buffers; the next ping restores it |
| Pull short of `len` or CRC missing | `-EIO` from the library | Treat as a failed op |
| Cluster below `umbrella` | Reads: `DECLINED`. Writes: `-EOPNOTSUPP` before send | Use buffers |
| Shutdown with ops, deferrals or releases pending | Nothing: completions and release callbacks do not run | Drain or cancel before shutdown; otherwise leak the window memory rather than free it |

### Other API Interfaces

librados C++, C and neorados change (additions below). RADOS wire changes
only by two additions: `delivery_t` gains a `send_stamp` field (3.7) and the public
messenger gains the `MOSDClockPing` pair (3.8). No S3 interface change.

---

## 3. Design

### External Changes / Interfaces

All additions are to the structures proposed in `librados-rdma-api-design.md`, section 3.4.

**C++ librados (neorados has its own copy, below; C gets a callback plus opaque pointer):**

```cpp
namespace librados {

// Release object for EARLY_COMPLETION requests. Reference counted. The Objecter holds
// one reference per op until that op is quiet. When the last reference (the caller's
// included) is dropped, on_quiet runs once unless disarmed (e.g. during Objecter shutdown).
// It must not block.
class rdma_quiet_t {
 public:
  static std::shared_ptr<rdma_quiet_t> create(std::function<void()> on_quiet);
  ceph::mono_clock::time_point quiet_at() const;   // latest known; a hint, not the signal
  void cancel();                                   // disarms on_quiet so destruction does not invoke it
};

struct rdma_token_t {
  /* unchanged: token, base_offset, flags, result, fallback */
  static constexpr uint32_t EARLY_COMPLETION = ...;  // bit in flags, assigned in the API design
  std::shared_ptr<rdma_quiet_t> quiet;               // required with EARLY_COMPLETION
};

struct rdma_result_t {
  /* unchanged fields */
  static constexpr uint32_t NO_REPLY = 1u << 7;      // timed out/cancelled; no OSD report
  static constexpr uint32_t QUIET    = 1u << 8;      // early mode: nothing pending for this op
  // client-side only flags, never on the wire; bits 0-6 are taken in oob_result_t
  ceph::mono_clock::time_point quiet_at;             // early mode, when not QUIET
  std::optional<uint64_t> crc64() const;             // combinable CRC, if any, see below
  std::optional<uint32_t> crc32c() const;
};

// fold the CRCs of consecutive extents (in object order)
class rdma_crc_fold {
 public:
  rdma_crc_fold(uint32_t want_flags);
  void append(const rdma_result_t&);
  std::optional<uint64_t> crc64() const;
  std::optional<uint32_t> crc32c() const;
};

enum class rdma_advice_t {
  OK, NO_TRANSPORT, CLUSTER_TOO_OLD,
};
// Blocks until the first OSDMap has arrived (it returns at once when the client has one,
// as it always does for an IoCtx that was created from a pool name or id). Returns 0 and
// sets *advice, or a negative errno: -ENOTCONN, or -ETIMEDOUT after rados_mon_op_timeout.
int IoCtx::rdma_advice(const std::string& token, rdma_dir dir, rdma_advice_t *advice);
}
```

**C API (three functions; the token struct gains a `rados_rdma_quiet_t quiet` member):**

```c
typedef struct rados_rdma_quiet *rados_rdma_quiet_t;
typedef void (*rados_rdma_quiet_cb_t)(void *arg);   // must not block
int  rados_rdma_quiet_create(rados_rdma_quiet_cb_t cb, void *arg, rados_rdma_quiet_t *out);
void rados_rdma_quiet_put(rados_rdma_quiet_t q);    // drop the caller's reference
// Blocks for the first OSDMap as the C++ call does. Returns 0 and sets *advice (an
// rdma_advice_t value), or a negative errno.
int  rados_rdma_advice(rados_ioctx_t io, const char *token, int dir, int *advice);
```

**neorados.** neorados must not include `librados.hpp`, so it carries its own copy of the
librados C++ implementation: the same classes, fields, flag bits and behaviour, in the
`neorados` namespace, alongside the `neorados::rdma_token` / `rdma_result` of the API design (3.4.3).
Only the callback type differs.

```cpp
namespace neorados {

// Same contract as librados::rdma_quiet_t (shared by all ops of a request).
class rdma_quiet {
 public:
  static std::shared_ptr<rdma_quiet> create(fu2::unique_function<void()> on_quiet);
  ceph::mono_clock::time_point quiet_at() const;
  void cancel();
};

struct rdma_token {
  /* unchanged: token, base_offset, flags, result, fallback */
  static constexpr uint32_t EARLY_COMPLETION = ...;  // same bit as librados
  std::shared_ptr<rdma_quiet> quiet;                 // required with EARLY_COMPLETION
};

struct rdma_result {
  /* unchanged fields; NO_REPLY, QUIET, quiet_at, crc64(), crc32c() as librados::rdma_result_t */
};

class rdma_crc_fold { /* as librados::rdma_crc_fold */ };

enum class rdma_advice_t { OK, NO_TRANSPORT, CLUSTER_TOO_OLD };
// Asynchronous, because blocking for the first OSDMap on the caller's io_context can
// deadlock (the map arrives on the same context). The completion signature is
// void(boost::system::error_code, rdma_advice_t). When the client already has an
// OSDMap (epoch != 0) it completes at once (posted, not inline); otherwise it waits with
// Objecter::wait_for_latest_osdmap() and completes when that returns. See below.
template<typename CompletionToken>
auto RADOS::rdma_advice(const std::string& token, rdma_dir dir, CompletionToken&& c);
}
```

**neorados wait mechanism.** `RADOS::rdma_advice()` reads the epoch with
`Objecter::with_osdmap()`. If it is non-zero, the advice is computed and the completion is
posted on the executor. Otherwise it calls `Objecter::wait_for_latest_osdmap()`, the call
`RADOS::lookup_pool_` already uses, and computes the advice in its completion, with
the map the Objecter then holds. A non-zero error code from the wait is passed to the
caller's completion with no advice (`rdma_advice_t::NO_TRANSPORT` is not used for errors).
`wait_for_latest_osdmap()` asks the monitor for the newest map version and completes
once the Objecter holds that map, so one monitor round trip is paid, and only when the
client has no map. The Objecter has no narrower "first map" wait. There is no timeout
inside neorados: the wait ends when the monitor answers, as for `lookup_pool_`.

Deferral needs no neorados-specific form: the completion token simply fires later. The
Objecter's deferral queue, quiet-time computation and the normalised outcomes are shared, so
neorados adds only the types above, their conversion to the Objecter's descriptor and
handler, and the completion-side result checks (inline without sink, short pull). Its
`rdma_token` conversion is the neorados counterpart of the librados `rdma_result.h`
(`copy_rdma_result`) code.

**Removed from the API design:** `IoCtx::pool_rdma_delivery_lease()/_drain()`,
`RADOS::pool_rdma_delivery_lease()/_drain()` and the two C functions. They stay in
`RadosClient` as internal helpers if the Objecter needs them.

**Library behaviour changes:**

- **Default:** the Objecter delivers the op's `rdma_oob_handler` call and its completion
  at `max(reply, quiet_at)`. Callers that read the result see the same flags as before.
- **Early:** the handler and completion run on the reply. If `quiet_at` is later than the
  reply, the op's reference on `quiet` is dropped at `quiet_at`; otherwise the result has
  `QUIET` and the reference is dropped at once.
- On timeout or cancel the Objecter calls the handler with a result whose flags are
  `NO_REPLY` (and `RESENT` if applicable) and the completion carries `-ETIMEDOUT` or
  `-ECANCELED`. Default mode defers both until the bound in 3.2; early mode delivers
  them at once. Today `*result` is left untouched. A caller that tested "no flags" for
  "no reply" must test `NO_REPLY`.
- An RDMA read that returns inline data, with no fallback sink in the token, fails with
  `-EOPNOTSUPP` (D1 of the API design). A mandatory pull that succeeds is guaranteed
  to have `bytes == len` and the CRCs that were requested, otherwise the op fails with
  `-EIO`.
- `rdma_advice()`: see 3.1. It needs `require_osd_release` and so an `OSDMap`. In
  librados (C++ and C) it blocks through `RadosClient::wait_for_osdmap()` until the first
  map has arrived, the same call `get_min_compatible_osd()` uses, and returns an error
  instead of advice on `-ENOTCONN` or `-ETIMEDOUT`. An `IoCtx` is created from a pool name
  or id, which already waits for the first map, so in practice the call never waits. In
  neorados it is asynchronous, checks the epoch and, with no map, waits with
  `Objecter::wait_for_latest_osdmap()` (below). It never answers `OK` for want of a map.

### Detailed Design

#### 3.1 Components

| Component | Responsibility |
|---|---|
| Quiet-time computation (Objecter `handle_osd_op_reply`, `op_cancel`, timeout) | Per op, from the case table in 3.2; does nothing unless the op carries a descriptor |
| Deferral queue and timer | One min-heap keyed by `quiet_at`, one Objecter timer event for the earliest; holds deferred completions and release references |
| `rdma_quiet_t` | Reference-counted release object; its destructor runs the caller's `on_quiet` (unless disarmed during shutdown) |
| `SplitOp` | Each sub-op computes its own `quiet_at`; the parent op completes after all of them (default), or the parent holds one reference per sub-op (early) |
| `rdma_advice()` | Token kind is in the process's `oob::read_transports()`; `require_osd_release >= umbrella` (waits for the first `OSDMap` if there is none: blocking in librados, async in neorados). There is no landing tracker (R12). No longer refuses for `rados_osd_op_timeout` |
| Clock-offset tracker (per OSD session, in `Objecter`) | Holds the lower and upper bound on the OSD's clock offset from the last used `MOSDClockPing` reply; supplies the send stamp; says when a session is unsynced (3.8) |
| `rdma_crc_fold` / `rdma_result_t::crc64()` | Moves `delivered_crcs()` and `crc_fold` from RGW; uses `crc64nvme_combine` and `fold_*_ranges` in `common/` |
| Result normaliser | Applies the inline and short-pull rules in the librados wrappers (C++/C) and neorados completion |

#### 3.2 The quiet rule and why it is correct

Notation. All times are on the client's monotonic clock. `L`, `Dr`, `Tol`, `A = L + Dr + Tol`
and `D = Dr` are defined in B.3 (defaults 5 s, 3 s, 1 s, 9 s, 3 s; at the caps 6 s, 4 s, 2 s,
12 s, 4 s). An attempt captures `L`, `Dr` and `Tol` from the map it is stamped with and
uses those values until its `quiet_at` is known. A change to them force-resends every op and
starts a new interval in every PG (3.11), so no attempt is counted by the receiver under
different values.

| Symbol | Meaning | Code defaults |
|---|---|---|
| `s_k` | Send stamp of attempt `k` (3.7): the client's clock reading from which the OSD counts that attempt's lease | |
| `p_k` | The time the reply to attempt `k` was processed by the Objecter | |
| `ρ_wait` | Maximum skew margin added to fence wait times ($A \cdot (1 + \rho_{wait})$ and $D \cdot (1 + \rho_{wait})$, 3.8) | 1% (`RDMA_FENCE_SKEW_ALLOWANCE_PPM` = 10000 ppm) |
| `ρ_decay` | Clock accuracy constant for aging sample bounds (3.8) | 50 ppm (`RDMA_CLOCK_ACCURACY_PPM`) |
| `T_valid`, `T_ping` | Sample validity limit and ping interval, in multiples of `L` (3.8) | 200 and 199 (`RDMA_CLOCK_VALIDITY_LEASES`, `RDMA_CLOCK_PING_LEASES`), derived from the two constants above |

**Invariant.** For every op that carried a descriptor, `quiet_at` is not earlier than the
last instant at which an OSD, acting on any attempt of that op, can access the window.
In default mode the completion is delivered no earlier than `quiet_at`. In early mode the
op's reference on the release object is dropped no earlier than `quiet_at`, and `QUIET` is
set only when `quiet_at` has already passed.

**Rule.** The Objecter keeps one time point per op, `rdma_quiet_until`, which only grows.
Every attempt that went out with descriptors raises it once, according to how that attempt
ended. `quiet_at = max(now, rdma_quiet_until)`.

| How attempt `k` ended | Raises `rdma_quiet_until` to | Why it holds |
|---|---|---|
| Not sent with descriptors (withheld, calibration missing (3.8), or the op failed before send: `deliver_rdma_unsent`) | nothing | Nothing could write the window |
| Reply, every descriptor-bearing op `DECLINED` or `LANDED` | nothing | `DECLINED`: no transfer started. `LANDED`: all bytes were in the window before the reply |
| Reply to a pull | nothing | A pull only reads the client window and the OSD has finished its reads before it replies. Its results carry neither `LANDED` nor `DECLINED`, so it is not judged by the next row |
| Reply, some read op neither (cut off after writes went out, or no result flags) | `min(p_k + D, s_k + A)` | Two bounds hold, so the earlier is taken. `s_k + A`: the OSD's own deadline, counted from the lease origin (3.7). `p_k + D`: the OSD sends its reply only after its pushes are over, so no write starts after it and only what is already in the fabric remains. This needs the OSD to cap each write's budget at the drain (3.9, 3.12); without that change the row is `s_k + A` |
| No reply: superseded by a resend, timed out, or cancelled | `s_k + A` | The OSD may have received the attempt at any time, or never. Its lease counts from `s_k` whenever it was received (3.7), so every write of it lands or is cut off by `s_k + A` |

Consequences:

- **The wait is counted from the send, not from the completion.** An attempt that was sent
  more than `A` ago, and got no reply, needs no wait at all.
- **A reply is accounted once per attempt.** The Objecter records whether the reply of the
  attempt in flight was accounted, so that a resend after a `-EAGAIN` reply does not also
  add `s_k + A` for the same attempt.
- **Resends.** The OSD delivers a resend out of band only when every earlier attempt was
  settled (`FLAG_PRIOR_SETTLED`). An attempt that was not settled still fences the window
  from its own send stamp, through its row above, whatever the resend does afterwards. The
  `RESENT` result flag stays, for callers that want to know, but timing no longer reads it.
- **`SplitOp`.** Each sub-op has its own `rdma_quiet_until`. The parent's is the maximum of
  its children's, including across a split that ends in `-EAGAIN` and is retried.
- **Abandon.** A timeout or `op_cancel` of an op with an attempt in flight raises
  `rdma_quiet_until` to that attempt's `s_k + A` (3.10). A reply that arrives afterwards finds no
  op (the tid is gone) and is dropped, so it cannot be used to shorten the wait. No
  assumption about transit time is needed, so a caller may use `rados_osd_op_timeout` and
  `aio_cancel` on descriptor-bearing ops without asking `rdma_advice()` first.
- **The late `LANDED` duplicate.** `LANDED` says "every write completed before the reply";
  a transport's late duplicate of a completed write is stopped by retiring the window's key.
  That is existing OSD behaviour, noted at `FLAG_LANDED`.

The invariant holds if three things hold: the OSD counts the lease from the stamp (3.7), the
stamp's translation into the OSD's clock never overstates the offset between the clocks
(3.8), and bytes handed to the fabric before a reply land within `D` of it (3.9). The
timing state that carries this through the Objecter is listed in 3.12.

**Deferral mechanics.**

- The Objecter finishes its own resources (tid, op throttle, session) at the reply, as
  today. Only the caller-visible handler and completion, and the release reference, wait.
  The shared Objecter throttle is not held by deferral; caller-side throttles are.
- A deferred completion is past the point where the op can be cancelled. `aio_cancel` on
  it behaves as on an already completed op.
- Both modes share one timer and one heap, so the cost per deferred op is one heap entry.
- Ordering: ops that share a window may complete out of order in default mode, as they
  may today.
- Shutdown (R10): the caller is expected to drain or cancel in-flight requests before it
  shuts the client down. This is the contract today: `Objecter::shutdown()` moves every
  op to the homeless session, removes it and drops its reference, without running its
  completion, so the caller already gets no completion for an op it left in flight. This
  design keeps that behaviour and adds nothing to wait for:
  - `shutdown()` discards pending ops, deferred completions (default mode) and release
    references (early mode), and returns at once. It does not wait for any `quiet_at`, and
    the Objecter timer is stopped with its heap contents unrun.
  - For release references held in early mode, Objecter drops all held references to
    `rdma_quiet_t` objects upon shutdown, but disarms them (e.g., via `cancel()`) before
    dropping so that destruction skips executing the `on_quiet` notification.
  - No completion, handler or `on_quiet` callback runs for discarded work.
  - A caller that relies on `on_quiet` to free or return memory leaks that memory if it
    shuts down before the callback ran. Cleaning up is the caller's responsibility.
  - A caller must not free a window whose op was discarded, because an OSD may still write
    into it until `s + A`. Leaking it is the safe outcome; process exit also ends the
    registration.
  - To shut down without a leak, the caller cancels its ops (default-mode cancels complete
    at `s + A`, early-mode at once) and waits for the completions, or for the release
    callbacks in early mode, before calling `shutdown()`. The library offers no helper
    for this in the first release.

#### 3.3 What RGW looks like after the change

GET passthrough, default mode (the first conversion; no fence code left in RGW):

```mermaid
sequenceDiagram
  participant S3 as RGWGetObj
  participant R as rgw_rados (iterate)
  participant L as librados / Objecter
  S3->>L: rdma_advice(token, read)
  L-->>S3: OK / reason
  S3->>R: iterate(token)
  R->>L: aio_operate(read + token) per stripe
  L-->>R: completion, only once the window is quiet
  R-->>S3: result, bytes, crcs
  S3->>S3: if -EOPNOTSUPP: retry staged/HTTP at once
  S3->>S3: respond, no wait
```

Relay, early mode with the arena as keepalive:

```mermaid
sequenceDiagram
  participant Rl as relay (RC session)
  participant A as RDMA arena
  participant L as librados / Objecter
  Rl->>A: allocate buffer
  Rl->>L: aio_operate(token, EARLY_COMPLETION, quiet = create(release A ref))
  Rl->>Rl: drop own reference to quiet
  L-->>Rl: completion on reply (LANDED, error, or not yet quiet)
  Rl->>Rl: push LANDED stripes, stop submitting on failure
  L-->>A: Objecter timer drops last reference at quiet_at: buffer returns to the arena
```

- `select_rdma_mode()` replaces `rdma_osd_direct()`'s transport check, `landing_reports`,
  `rados_op_timeout_set()` and `relay_lands` with one `rdma_advice()` call per decision.
  RGW keeps its own policy option (`rgw_rdma_osd_direct`) and its window-fit check.
- `ReadOp::params.rdma_fence_needed` and the `handle_oob(..., landed)` argument in the
  SAL interface go; the filter/D4N/SAL RADOS plumbing shrinks accordingly.
- `RGWGetObj::rdma_fence_state` and its three methods are deleted. `rdma_window_hold_ms()`
  and the `unclaim` guard computation become the relay's `quiet` object.
- Relay pushes of stripes that did not say `LANDED` no longer need a fence wait: in early
  mode `QUIET` on the result is the "landed" test; default mode gives it by deferral.
- `flush_rdma()` keeps the slot-by-offset bookkeeping that tells `handle_oob()` where bytes
  went and keeps the `-EOPNOTSUPP`-restart; `classify_stripe()` and result logging go.
- `RadosWriter::process_pulled()` keeps the stripe loop and Aio throttle cost; it stops
  reading flags and CRC-valid bits, and uses `rdma_crc_fold` for the ETag/checksum input.
- Stays in RGW: S3 parsing and replies, `x-amz-rdma-checksum-*`, CRC to S3 `Cksum`
  encoding, ETag from stripe CRCs, stored-checksum verification, mode selection among
  passthrough/staged/relay/HTTP, GET restart-in-fallback, cuObjServer, RC session and
  wire, ratelimit and usage accounting, `rgw_*` options.
- Stall scenarios of section 1 keep their duration in default mode but move to the
  completion. The prototype's first scenario, a transport without `LANDED`, does not arise
  (R12).
- **GET passthrough uses default mode.** The window is the S3 client's memory, so the
  success reply, the error reply and the fallback rewrite must all wait for the window to
  be quiet, in either mode. Default mode gives that wait through deferral, with no
  fence code in RGW. Early mode would deliver the completion sooner but RGW would then
  have to wait for the release callback before replying, which puts the timing back in
  RGW. In none of the stall scenarios of section 1 does early mode make the passthrough
  reply sooner. What early mode would give a passthrough GET is secondary:
  stopping further submissions at the first failure, freeing the Aio throttle slot
  sooner under a failure storm, and starting the fallback read at the reply instead of
  at `quiet_at` (a gain bounded by the wait, small in the stall scenarios). These
  are not worth keeping fence handling in RGW, so GET passthrough does not use early
  mode in this design.
- **The relay uses early mode.** Its buffer is RGW's own memory, so only the buffer is
  held, not the reply. The relay pushes `LANDED` stripes as they complete and learns of
  a failed stripe at reply latency. Default mode would stall the relay behind its
  slowest stripe, which is the regression in section 1.

#### 3.4 Is there a simpler solution?

Two simpler forms were considered.

1. The per-op `quiesce` value on `rdma_result_t` and no other object. It fails R1 for a
   client that does not read it, and R2 for ops that return no result.
2. Deferred completion only. It is the simplest and is the default. It is not enough alone
   because of the four costs in section 1, the first of which (learning of a failure up to
   12 s late) is worst in the relay path. The early mode is the smallest addition that
   removes them: a flag, a reference-counted object and one callback.

#### 3.5 Debugging

- Each deferral and each release hold records its reason (enum: `NOT_LANDED`, `RESENT`,
  `NO_REPLY`, `SPLIT_RETRY`) and logs at Objecter debug level 4 with the op tid, the send
  stamp, which bound set `quiet_at` (`p + D` or `s + A`) and `quiet_at`.
- `ceph daemon <client> objecter_requests` shows the descriptor, the settle state, the
  send stamp and any pending `quiet_at` for in-flight and deferred ops.
- Perf counters (Objecter): `rdma_deferred_completions`, `rdma_deferred_ms` (total delay),
  `rdma_quiet_pending` (gauge), `rdma_noreply`, `rdma_advice_declined`,
  `rdma_clock_pings`, `rdma_clock_resets` (a sample failed the consistency check),
  `rdma_clock_wide` (a ping reply whose width was `L` or more and was not used; a
  steady rate means the lease is too low for the OSD or network latency),
  `rdma_clock_unsynced` (descriptors withheld for want of a calibration),
  `rdma_clock_width_us` (gauge, widest in use). RGW's existing counters for bytes stay.
- `ceph daemon <client> objecter_clock` (new) lists, per OSD session, the bounds, their
  age and the width. An OSD counts (`oob_xfer` perf counters) the descriptors it declined
  because the stamp was already past the lease, which shows a client whose calibration is
  poor or a network that is slow.

#### 3.6 Resources

- Memory: one heap entry per deferred op, plus the completion and handler it already held,
  for up to `A` (12 s with the caps). Under a failure storm that is the same buffer
  and completion memory the RGW quarantine holds today, now counted by the library.
  A release object is one small allocation per request.
- CPU: one timer event for the earliest `quiet_at`, one heap operation per deferred op;
  zero for ops that are quiet at the reply and for non-RDMA ops.
- Scalability: independent of object or OSD count.
- Caller-side throttles (RGW Aio, librbd in-flight limits) are held for the deferral in
  default mode; early mode does not hold them.

#### 3.7 Lease origin: the client's send stamp (Issue 1)

**What the prototype does and why it is wrong.** The OSD counts the delivery lease from the
moment it *receives* the request (`OpRequest::get_mono_recv_stamp()` is the `received`
argument of `make_bounds()` at `PrimaryLogPG.cc:9943`, `oob_pull.cc:450`). The client cannot
observe that moment. Two consequences:

1. *The fence is longer than it needs to be.* A client can only start counting when it
   learns the outcome: the reply, or its own decision that the OSD has failed. The time
   the request spent in transit and queued in the OSD before the lease started is counted
   again.
2. *The fence can be violated.* A request that is delayed in the network (a stalled or
   retransmitting connection, an OSD that is slow to read its socket) is received after the
   client has stopped waiting. Example: attempt 1 goes to osd.X and stalls; a map change
   resends the op to osd.Y; Y replies, the client fences from Y's reply and reuses the
   window; osd.X then receives attempt 1, its lease starts *now*, and it writes into a
   window the client reused. Nothing in the prototype prevents this, which is why RGW
   refuses OSD-direct I/O whenever `rados_osd_op_timeout` is set.

**The change.** The client stamps every attempt that carries descriptors with the
time it was sent. The OSD counts the lease from that stamp, or from receipt if that is
earlier. The lease, the drain and the tolerance are measured from the same instant on
both sides, so the client can time the fence from the send.

The stamp has to cross two unrelated clocks (B.5), so the client does not put its own
reading on the wire. It adds a calibrated *lower bound* on the offset between the clocks
(3.8) and sends the result, which is a reading of the **OSD's** clock:

```
client:  s            = mono_clock::now() at the moment the attempt is built      (client clock)
         send_stamp   = s + lb(s)                                                  (OSD clock)
OSD:     origin       = min(received, send_stamp)                                  (OSD clock)
         post_by      = origin + lease                  (was: received + lease)
         land_by      = origin + lease + drain          (was: received + lease + drain)
```

`lb(s)` is a value that the true offset (OSD clock minus client clock) is not below at
time `s`. Then `send_stamp <= s + offset`, which is what the OSD's clock read when the
client's clock read `s`. So `origin` is, in real time, not later than the send, and the
OSD's last write lands or is cut off by `s + A` on the client's clock (plus the drift
allowance, 3.8). That is the quantity 3.2 uses for the fence. The error of `lb` only
ever moves `origin` *earlier*, which shortens what the OSD may do and never lengthens it.

Properties:

- **Safe against a wrong or hostile stamp.** `origin <= received`, so the OSD's deadline is
  never later than today's. A stamp in the future is clamped to receipt; a stamp in the
  past makes the lease expire early and the OSD declines (`lease_expired()`), or fails a
  pull with `-EOPNOTSUPP`, exactly as for a request that waited too long today.
- **A late-arriving attempt is harmless.** In the example above, osd.X sees a `send_stamp`
  that is already past its lease and declines, so the fence never has to cover an attempt
  that was received late.
- **Availability cost.** The lease an OSD has left on arrival is `lease - transit -
  (ub - lb)`, where `ub - lb` is the width of the calibration (about one round trip, 3.8).
  With RTTs of a few hundred microseconds against a lease of 5 s this is not measurable. A
  large width or a slow link shows up as more `DECLINED` results, which are correct and
  inline.
- **No wall clock.** Neither side reads wall time, so a step of the wall clock cannot move
  a lease. This keeps the property the OSD's bounds already have.
- **Per attempt.** Every attempt is built with its own stamp, so a resend has a fresh
  lease origin and the earlier attempt keeps its own. `FLAG_PRIOR_SETTLED` is unchanged.

**Wire change.** `delivery_t` (`common/rdma_token.h`) gains `int64_t send_stamp`, the same
value in every descriptor of an attempt, `0` meaning absent. `ENCODE_START(2, 1, ...)`: an
OSD that decodes version 1 skips the field, and a version 1 descriptor decodes as `0`
(count from receipt). `MOSDOp::HEAD_VERSION` is unchanged. No flag bit is used, because an
OSD that does not know a flag bit delivers inline.

**Who sends descriptors to whom.** An OSD that ignores the field would count from receipt,
which is later than the client's fence. So the client sends a descriptor only to an OSD
session that has answered the clock ping (3.8), and only when `require_osd_release` is at
least `umbrella` (`rdma_delivery_sent()`). Both ship in the same release, so there is no
supported mix of an OSD that takes descriptors and does not honour the stamp.

**Between OSDs.** The EC gather windows an OSD lends to its peer shards, and the staging
memory of `ECSubWrite`, `MOSDRepOp` and `MOSDPGPush`, follow the same rule with the OSD
heartbeat as the calibration: the shard counts from `min(receipt, send stamp)`, and the
sender's fence counts from its own send stamp (3.13).

#### 3.8 Clock-delta calibration (client to OSD) and drift

**Why it is needed.** The send stamp of 3.7 has to be translated into the OSD's clock, and
the OSD's lease must not start before the client's send. Both need bounds on
`offset = OSD clock - client clock`, with the property that errors only ever shorten the
OSD's lease (3.7).

**Why not reuse the OSD ping as it is.** The OSDs measure exactly this between each other
(B.5; `MOSDPing`, `HeartbeatStamps::sent_ping/got_ping/got_ping_reply` in `PeeringState.h`):
the receiver of a ping computes `peer_send_stamp -
now`, a lower bound on the peer's offset, and hands the other bound back on the next
message. Clients cannot take part: that traffic runs on the OSDs' heartbeat messengers
(`hb_front_*`, `hb_back_*`), which clients do not connect to, and its stamps are relative
to each OSD's `startup_time`. The algorithm is reused, not the code. Because the client
does the arithmetic, it needs one round trip to obtain both bounds (four timestamps, as
NTP) rather than the OSD's one and a half. Between OSDs, where the heartbeat is available,
the heartbeat stamps are used as they are, with an age and an incarnation check (3.13).

**The exchange.** A new message pair `MOSDClockPing` (`PING`, `PING_REPLY`), on the public
messenger, fast-dispatched by the OSD:

```mermaid
sequenceDiagram
  participant C as Client Objecter (session to osd.N)
  participant O as osd.N
  Note over C: c1 = client mono_clock
  C->>O: PING { c1 }
  Note over O: o1 = OSD raw mono_clock at dispatch
  Note over O: o2 = OSD raw mono_clock just before send
  O-->>C: PING_REPLY { c1 echoed, o1, o2 }
  Note over C: c2 = client mono_clock at receipt
  Note over C: ub = o1 - c1, lb = o2 - c2
```

The OSD keeps no state: it stamps and echoes. The OSD's clock is its raw
`ceph::mono_clock`, the same clock `make_bounds()` uses (not `get_mnow()`, which
subtracts `startup_time`).

With `d_out`, `d_back >= 0` the transit times, true offset `δ = o - c` at one instant:

- The request arrived at OSD time `o1 - q1` (`q1 >= 0`: queueing before the stamp), so
  `o1 - q1 = c1 + δ + d_out` and `δ <= o1 - c1`. **`ub = o1 - c1`**.
- The reply left after `o2` (`q2 >= 0`) and arrived at `c2 = o2 + q2 + d_back - δ`, so
  `δ >= o2 - c2`. **`lb = o2 - c2`**.
- The width is `ub - lb = (c2 - c1) - (o2 - o1)`: the round trip minus the time the OSD
  held the message. Queueing on either side only widens the interval and never makes it
  wrong.

**What each bound is for.**

| Bound | Used for |
|---|---|
| `lb` | The stamp: `send_stamp = s + lb(s)` (3.7). Safe because it can only be too small. |
| `ub` | The quality of the calibration, `ub - lb`: it is the lease the OSD may lose to the uncertainty (3.7). A reply whose width is `L` or more is not used (see "Ping schedule" below). It also drives the consistency check below. |

**Drift and Clock Accuracy.** Both client and OSD use `CLOCK_MONOTONIC`. `CLOCK_MONOTONIC`
is accurate to within **50 ppm** ($50 \times 10^{-6}$), accounting for hardware crystal
frequency variation and time daemon slewing.

**Rationale for 50 ppm:**
- Two bare-metal Linux servers running a well-tuned NTP or Chrony disciplined clock typically
  maintain a relative clock skew of about **1 ppm**.
- Under worst-case NTP/Chrony tolerance and environmental temperature variations on physical
  hardware, skew is typically within **15 ppm**.
- Virtual machines (VMs) running under heavy compute or I/O load can experience hypervisor scheduling
  jitter, virtual timer interrupt latency, and CPU stealing, which can increase relative skew up to
  **50 ppm**.
- Choosing 50 ppm establishes a safe, conservative upper bound that comfortably accommodates heavily
  loaded virtualized deployments without requiring runtime configuration, while remaining small enough
  to keep background ping overhead negligible.

This 50 ppm accuracy is a code constant, rather than a user configuration option. It is one of
four constants in `common/rdma_token.h` that fix the clock arithmetic of this section. The first
two are numeric. The other two are calculated from them, so they cannot drift out of step with
the assumptions they come from:

```cpp
// Relative accuracy of CLOCK_MONOTONIC between two hosts (50 ppm).
constexpr uint32_t RDMA_CLOCK_ACCURACY_PPM = 50;

// Skew margin added to every fence wait, and the most drift a held clock
// sample may accumulate, as a fraction of the lease (1% = 10000 ppm).
constexpr uint32_t RDMA_FENCE_SKEW_ALLOWANCE_PPM = 10000;

// Validity limit of a clock sample, in leases: the age at which drift at
// RDMA_CLOCK_ACCURACY_PPM reaches RDMA_FENCE_SKEW_ALLOWANCE_PPM of L (= 200).
constexpr uint32_t RDMA_CLOCK_VALIDITY_LEASES =
    RDMA_FENCE_SKEW_ALLOWANCE_PPM / RDMA_CLOCK_ACCURACY_PPM;
static_assert(RDMA_CLOCK_VALIDITY_LEASES * RDMA_CLOCK_ACCURACY_PPM ==
              RDMA_FENCE_SKEW_ALLOWANCE_PPM, "validity limit must be exact");

// Ping interval, in leases: one lease before the validity limit (= 199).
constexpr uint32_t RDMA_CLOCK_PING_LEASES = RDMA_CLOCK_VALIDITY_LEASES - 1;
```

Changing either numeric constant changes `T_valid` and `T_ping`, and the figures `200`, `199`
and `1%` below and elsewhere in this document are the values these constants have today.

A sample taken by a ping sent at client time `c1` bounds the offset at a later time `c` by
decaying at the constant rate $\rho_{decay} = 50\text{ ppm}$:

```
lb(c) = lb0 - ρ_decay·(c - c1)          ub(c) = ub0 + ρ_decay·(c - c1)
```

- The age of a sample is measured from `c1`, the send time of its ping, not from the reply.
  That is slightly pessimistic for `lb` and exact for `ub`, and it makes the round trip count
  against the validity limit below.
- The Objecter keeps one sample per OSD session: `lb0`, `ub0` and `c1` from the same exchange.
  A reply that is used **replaces** the held sample, whether or not it is tighter. This
  is what the OSD heartbeat does (`HeartbeatStamps::got_ping_reply()` overwrites both bounds).
  With one ping per validity period there is no benefit in keeping the best bound of
  several, and replacing keeps the two bounds from one exchange.

**1% Skew Allowance on Fence Wait Times.**
To provide complete protection against clock divergence over the fence period, the client
adds a **1% maximum skew margin** (`RDMA_FENCE_SKEW_ALLOWANCE_PPM`, 10000 ppm) to the fence durations:
the client waits $A \cdot (1 + \rho_{wait})$ and $D \cdot (1 + \rho_{wait})$.
- For a 12 s fence wait (at the caps), this adds an extra 120 ms (total wait = 12.12 s).
- For a 9 s fence wait (cluster defaults), this adds an extra 90 ms (total wait = 9.09 s).
- For a 2.5 s fence wait (fast fabric), this adds an extra 25 ms (total wait = 2.525 s).

**Validity limit and ping schedule.**
Pinging every few seconds incurs unnecessary background messaging and timer overhead on large
clusters with hundreds of OSD sessions. A sample is therefore kept for as long as the drift it
can have accumulated stays within 1% of the lease duration $L$, and the next ping is sent early
enough that its reply arrives before the held sample reaches that limit. Two intervals are
derived from `L`:

- **Validity limit $T_{valid}$.** At a drift rate of 50 ppm ($50 \times 10^{-6}$,
  `RDMA_CLOCK_ACCURACY_PPM`), the age at which the accumulated skew reaches the 1% allowance
  (`RDMA_FENCE_SKEW_ALLOWANCE_PPM`) of `L` is
  $$T_{valid} = \frac{1\%}{50\text{ ppm}} \times L = \frac{0.01}{0.00005} \times L = 200 \times L$$
  that is, `RDMA_CLOCK_VALIDITY_LEASES` $\times L$. A sample older than $T_{valid}$ is dropped,
  and the session is unsynced until a new sample arrives.
- **Ping interval $T_{ping}$.** A ping is sent when the held sample reaches
  $T_{ping} = 199 \times L$ (`RDMA_CLOCK_PING_LEASES` $\times L$), one lease before the limit,
  so that the reply replaces the held sample
  before it expires. This relies on a ping completing in less than `L`. A ping that takes `L`
  or longer means reads and writes to that OSD do not complete within a lease either, so
  no RDMA transfer would be possible on that session in any case.

`Objecter::tick()` (every `objecter_tick_interval`, 5 s by default) makes the decisions, so a
ping is not sent at exactly `T_ping`. For each session `tick()` sends a ping when

```
age(held sample) >= 199·L - objecter_tick_interval
```

The first tick at which this holds is at an age in `[199·L - tick_interval, 199·L)`, so a ping
is never sent later than `199·L`, and its reply arrives before `200·L` when the round trip is
under `L`. Sending up to one tick early costs nothing measurable. There is at most one ping in flight
per session.

**Replies that are too wide.** A reply is used when its width `ub - lb` is less than `L`. The
width is bounded by the round trip, so this is the "a ping completes in less than `L`"
assumption above, checked on every reply instead of assumed. A used reply replaces both bounds
of the held sample. A reply with width `L` or more is not used: the held sample (if any) keeps
aging, the counter `rdma_clock_wide` is incremented, and the Objecter sends the next ping at
the first tick at which

```
time since the last ping was sent >= L - objecter_tick_interval
```

and again at each such tick until a reply with width below `L` arrives. When
`objecter_tick_interval` is at least `L` (the default tick is 5 s, the leases 1 to 6 s), this
means the next tick. Otherwise pings are less than `L` apart. If the held sample reaches
$T_{valid}$ in the meantime the session is unsynced, and stays so until a usable reply
arrives. A width close to `L` is usable but leaves the OSD almost no lease on arrival
(3.7), so such transfers decline; that is the counter's purpose too.

`rdma_clock_wide` counts replies where the width is `L` or more. A non-zero rate means `L` is
too low for the OSD's or the network's latency: raise the lease (`mon_rdma_delivery_lease`) or find the slow OSD.

The intervals across minimum, default and maximum lease durations, with the default tick of 5 s:

| Lease Duration $L$ | Sample valid for ($T_{valid} = 200 \times L$) | Ping sent at sample age ($199 \times L$ − tick) | Max Accumulated Skew at $T_{valid}$ | Retry after a too-wide reply |
|---|---|---|---|---|
| **Minimum: 1 s** | 200 s (~3.33 min) | 194 s up to 199 s | 10 ms (1.0% of lease) | next tick (5 s) |
| **Default: 5 s** | 1000 s (~16.67 min) | 990 s up to 995 s | 50 ms (1.0% of lease) | next tick (5 s) |
| **Maximum: 6 s** | 1200 s (20.0 min) | 1189 s up to 1194 s | 60 ms (1.0% of lease) | next tick (5 s) |

A lease change in the `OSDMap` (3.11) changes `L`, and with it both intervals, at the next
tick. The held sample is not discarded: its age is compared with the new limits.

- **Consistency check.** Bounds that are sound make every new sample's interval overlap the
  aged interval of the held one. If they do not, the drift assumption was violated (a host
  reboot, abnormal clock step, or suspend). The Objecter then drops the held sample for that
  session, increments `rdma_clock_resets`, and logs at level 1; the session is unsynced until
  a fresh sample arrives. The check runs before a used reply replaces the held sample.

**Session lifecycle.**

| Event | Effect |
|---|---|
| Session to an OSD opens (`_get_session`) | Ping at once. Descriptors are withheld until the first used reply (below) |
| Connection reset, session reopened (`ms_handle_reset`, `_reopen_session`) | Drop the sample, and any ping in flight is void. A new OSD instance, or a rebooted host, has a different clock origin. Ping at once on the new connection |
| Ping reply with width below `L` | Replaces the held sample (after the consistency check). The next ping is due at age `199·L - tick` |
| Ping reply with width `L` or more | Not used; `rdma_clock_wide` is incremented. Next ping at the first tick `>= L - tick` after the last send, repeated until a reply is used |
| No reply to a ping | Cannot go unnoticed on a live connection: if the ping is lost, the connection resets and the row above applies. The held sample keeps aging to $T_{valid}$ meanwhile. No ping is sent to an OSD below `umbrella` (it would not know the message), so such a session stays unsynced and is never sent descriptors |
| Sample older than $T_{valid}$, or consistency check failed | Unsynced: descriptors are withheld |
| Client or OSD host suspended | `CLOCK_MONOTONIC` stops during suspend. A suspended client over-waits (safe). A suspended OSD is not covered by this design, nor by the receipt-based lease it replaces |

**What "withheld" means.** The attempt goes out as it does today for a cluster below
`umbrella` (`stamp_rdma_attempt(op, send=false)`): reads come back inline and read
`DECLINED`; a pull fails with `-EOPNOTSUPP` before it is sent, through the existing
`_check_op_pull_refused()`, and the caller sends the payload inline. The same applies to a
session whose sample has expired or whose replies have all been too wide.

**First request to a new OSD session.** Descriptors are withheld until the first used ping
reply. The Objecter does not hold the first op for the reply: that would put a wait on the op
path and an extra timer in the Objecter for a case that costs one inline transfer. So, for
the first operation to an OSD that arrives before the reply:

| First operation to the OSD | Result |
|---|---|
| A read with an RDMA descriptor | The data comes back inline, and the read is `DECLINED` (3.4). The caller gets the data as for any inline read |
| A write that would be pulled by the OSD out of client memory | Fails with `-EOPNOTSUPP` before it is sent. The caller (for example the RGW) sends the payload inline, or staged or over HTTP, as for any `-EOPNOTSUPP` |

Both are correct and safe, and happen once per session: the ping is sent when the session
opens (`_get_session`), so the reply normally arrives within a round trip, usually under a
millisecond, and later operations use RDMA. The same happens after a connection reset, which
drops the sample (lifecycle table above). Both results are visible in `rdma_clock_unsynced`
(3.5). A caller that expects to use an OSD can open its session ahead of the first I/O.

#### 3.9 Duration of the fence (Issue 2)

**What the prototype does.** After the last stripe completes it waits the flat
`delivery_fence()` = `L + Dr + Tol` (12 s at the caps). It does so whether or not a reply
was received, and counts from the completion rather than from the send.

**What each part of that is for.** The three terms are defined in B.3, and which of them a
client must wait for is the table in B.4. After a reply, `L` and `Tol` are spent: a reply
is sent when the OSD's pushes are over, so none starts after it (`L`), and the reply
follows the cut-off, so the cut-off has already ended (`Tol`). Only `Dr` remains.

Without a reply the client does not know whether the OSD received the request, when, or
what it did, so all three apply, counted from the lease origin: `s + A`. This covers the
attempt that timed out, was cancelled, and the earlier attempt of a resend that never got
a reply. With a reply, the lease is already spent: the fence is `D = Dr` counted from
the reply. Both bounds hold at once for a reply, so the earlier one is taken: `min(p + D,
s + A)`. A reply whose results are all `DECLINED` or `LANDED` still needs nothing, as
today.

The result, from the table in 3.2 (using typical cluster defaults `A = 9 s, D = 3 s`; caps `A = 12 s, D = 4 s`):

| Situation | Prototype (RGW) | This design (at defaults / caps) |
|---|---|---|
| Push started, then cut off and answered inline (neither flag); reply after 50 ms | 12 s after the stripe completes | `min(p + D, s + A)` = 3 s (caps: 4 s) after the reply |
| Resend after an OSD went away; attempt 1 sent at `t=0` with no reply, the map changed at `t=3 s`, attempt 2 answered at `t=3.2 s` | 12 s after `t=3.2 s`, so `t=15.2 s` | `s1 + A` = `t=9 s` (caps: `t=12 s`; answered attempt adds nothing if all declined/landed) |
| Op timeout of 30 s, no reply | Not allowed: RDMA refused when `rados_osd_op_timeout` is set | `s + A`, already past at the timeout: the `-ETIMEDOUT` completes at once |
| Op cancelled by the caller 2 s after sending | Not allowed to cancel safely | Completes at `s + A`, 7 s (caps: 10 s) after the cancel |
| Push cut off by the OSD and answered inline (reply after about 8 s) | Late push, then 12 s, then the re-read | Reply at `p`; `min(p + D, s + A)` = `s + A`: 1 s (caps: 4 s) after the reply |

**The premise behind `p + D`, and the OSD change that makes it hold.** The option text of
`osd_oob_cutoff_late_tolerance` says a client that receives a reply is not affected by the
tolerance, because the reply follows the cut-off. The design adopts that: `Tol` is waited
only when the client does not know whether the OSD has finished (no reply, `s + A`). After a
reply the OSD has already finished or cut off its transfers, so only the drain remains, for
bytes that were handed to the fabric before the reply. Because libfabric transports must
support delivery-complete writes (R12), a write the OSD has seen complete has its bytes in
the window, so the reply cannot overtake it. What can still arrive is a write that was cut
off or was in the fabric when the OSD gave up on it. For `p + Dr` to bound those bytes, such
a write must land or be cut off within the drain *of when it was posted*. The contract
today is looser: the pool option says every write has landed or been cut
off by `post_by + Dr`, which is counted from the lease, and `execute_plan()` is given
`budget_left()` = `land_by - now`, up to the whole `L + Dr` for a write posted early.

So the OSD change is: a push's budget is `min(land_by - now, Dr)`. Every write is then
landed or cut off within `Dr` of being posted, hence within `Dr` of any reply sent after it.
The cost is that a transfer that needs more than the drain
(3 s by default, 4 s at the cap) is cut off where it could have used the rest of the
lease. Such a transfer is already abnormal. If the OSD owners decline the change, the
fallback is `s + A` for every reply that is neither `LANDED` nor `DECLINED`: the origin fix
of 3.7 still applies and the reply bound is lost.

**Why the tracking is worth its complexity.** The extra state per op is one fine-grained
send stamp for the attempt in flight, a flag for whether its reply was accounted, and one
accumulator (`rdma_quiet_until`, 3.12). Against that, every scenario of the stall table in
section 1 shortens: a push that was cut off and answered inline falls from 12 s (plus the re-read) to at most 3 s at the defaults, a resend after a
failure is paid once and counted from the first send, and timeouts and cancels, which could
not be used at all, cost nothing beyond the time already spent. Under a failure storm the
deferral also holds caller-side throttle slots for less time (Risks). The fence is on the
path of every failed request, so the saving is paid on every request in the situations
that matter most.

#### 3.10 RDMA with operation timeouts (`rados_osd_op_timeout`) (Issue 3)

**What the prototype does and why it is wrong.** The prototype in RGW (`rados_op_timeout_set()`)
unconditionally refuses OSD-direct RDMA GET, PUT, and relay transfers whenever `rados_osd_op_timeout`
is configured (> 0), falling back to inline or staged transfers.

The prototype's rationale was two-fold:
1. When an operation times out on the client, no reply or result flags (`oob_result_t`) are received
   from the OSD, leaving the client uncertain whether the OSD received the request or when its lease
   might expire.
2. The prototype assumed that setting `rados_osd_op_timeout` represented a strict end-to-end guarantee
   that client-side buffers and requests would be completely finished and reusable within that timeout
   duration. Because fencing an unconfirmed or failed request requires waiting for `lease + drain + tolerance`
   (`A`), the prototype concluded that timeouts and RDMA fencing were fundamentally incompatible.

**Why this is wrong.** We can and should use RDMA even when `rados_osd_op_timeout` is set.
- The true purpose of `rados_osd_op_timeout` is to put an upper bound on how long a request can be
  outstanding from the client to the OSD so that the client does not hang indefinitely if an OSD is
  unresponsive, network traffic stalls, or a connection fails silently.
- The timeout guarantees that the *OSD interaction* will not block the client beyond the configured
  duration; it does not guarantee that RADOS clients will complete all internal asynchronous cleanup
  or buffer recycling within the timeout window.
- When an op times out and is failed on the client side with `-ETIMEDOUT`, the client must fence the
  memory window for `lease + drain + tolerance` (`A`) before the window can be reused or modified.
  There is no problem with this additional fence delay on failure — it safely prevents memory corruption
  while achieving the timeout's goal of bounding OSD wait time.

**How the design handles timeouts safely.**
With the lease origin fix (Issue 1; 3.7), the OSD counts its delivery lease from the client's
`send_stamp` `s_k` rather than from receipt. Consequently, the absolute deadline for any OSD write
for that attempt is `s_k + A`.
- If `rados_osd_op_timeout >= A`, then by the time the timeout fires, `s_k + A` has already elapsed
  on the client's monotonic clock. The fence has already expired, so the op is immediately quiet at
  timeout expiry (0 ms additional wait).
- If `rados_osd_op_timeout < A`, the client still needs to fence until `s_k + A`:
  - **Default mode:** The `-ETIMEDOUT` error completion is deferred in the Objecter timer queue until
    `s_k + A`. The caller's completion handler fires at `s_k + A`, at which point the caller is
    guaranteed the window is quiet and safe to free or rewrite.
  - **Early completion mode:** The `-ETIMEDOUT` completion is delivered immediately to the caller at
    timeout expiry so the caller can fail fast (e.g. abort an S3 request or start an alternate fallback
    stream), while the caller's `rdma_quiet_t` release reference is retained by the Objecter until
    `s_k + A`. When `s_k + A` arrives, the release callback executes, allowing the underlying buffer
    or arena slot to be safely recycled.

**Changes required.**
- Remove `rados_op_timeout_set()` and all timeout-based RDMA refusals from RGW and client code.
- Ensure `rdma_advice()` does not refuse RDMA for `rados_osd_op_timeout`.
- In Objecter's timeout handling (`_maybe_arm_op_timeout()` / timeout firing), raise `rdma_quiet_until`
  to `s_k + A` for any attempt in flight with descriptors.

#### 3.11 Dynamic fence calculation via OSDMap parameters (Issue 4)

**What the prototype does and why it is wrong.** The prototype always computes the fence using
a flat, hardcoded 12 seconds (`MAX_RDMA_DELIVERY_LEASE` 6 s + `MAX_RDMA_DELIVERY_DRAIN` 4 s +
`MAX_CUTOFF_LATE_TOLERANCE` 2 s), and the same flat value is used whether or not a reply was received.

The prototype justified this conservative flat cap because:
1. `lease` and `drain` were per-pool settings (`rdma_delivery_lease`, `rdma_delivery_drain` on
   `pg_pool_t`). With pool tiering (e.g. read tiers), an op submitted to a base pool might be
   processed by an OSD using a cache/tier pool's settings, so the client could not know which
   pool's parameters governed the transfer.
2. `osd_oob_cutoff_late_tolerance` was an OSD-local option that could vary per OSD and was
   never published to clients.
3. The parameters could change while requests were in flight, so the OSD and client might
   not agree on the timing values.

**Why this is wrong.**
- Using the maximum possible caps forces all clients to wait a full 12 seconds on errors/abandons (and
  4 seconds on replies that are neither `LANDED` nor `DECLINED`), even when the cluster's actual configured values are substantially
  lower (e.g., standard defaults 5 s + 3 s + 1 s = 9 s, or high-performance RDMA fabrics configured with
  1 s + 1 s + 0.5 s = 2.5 s).
- There is no real operational value in per-pool settings for RDMA delivery lease and drain. RDMA transfer
  bounds and NIC cut-off timings are properties of the cluster network fabric and OSD deployment, not
  individual object pools.
- Per-OSD divergence of cutoff tolerance creates uncoordinated timing and cannot be safely reasoned about
  by clients.

**The change: Centralize parameters in the OSDMap.**
The lease, drain, and cutoff late tolerance are moved from pool settings and local OSD configs into
cluster-wide fields in the `OSDMap`:
- `rdma_delivery_lease` (uint32_t)
- `rdma_delivery_drain` (uint32_t)
- `rdma_cutoff_late_tolerance` (uint32_t)

**MON Responsibility.**
The Monitor (MON) is responsible for reading `lease`, `drain`, and `tolerance` from cluster configuration
options (`mon_rdma_delivery_lease`, `mon_rdma_delivery_drain`, `mon_rdma_cutoff_late_tolerance`) and
populating them into the `OSDMap`. Whenever an administrator updates these configuration settings, the
MON embeds the updated values into the next `OSDMap` epoch.

**Handling Map Changes and In-Flight Requests.**
Administrators are not expected to change these timing parameters after initial cluster
deployment; any change will be very rare. Multi-second I/O stalls are likely when these
parameters are changed. The design makes a change *an event that no request can straddle*,
instead of making every party reason about two sets of values.

When the MON publishes an `OSDMap` epoch `E` in which any of the three values differs from
the previous epoch's:
1. **Every pool is force-resent.** The same epoch sets `last_force_op_resend = E` on every pool
   (`pg_pool_t::set_last_force_op_resend()`, as `OSDMonitor` already does for other pool
   changes). An op sent from a map older than `E` is dropped by the OSD
   (`PG::can_discard_op()`, `PG.cc:1995`; the client is given the new map by
   `maybe_share_map()` in `dequeue_op()`), and the Objecter resends every op of the pool as
   soon as it processes epoch `E` (`Objecter::_calc_target()`, `Objecter.cc:3316`; a client
   that skips maps resends everything, `skipped_map`). The resend carries a new stamp and the
   values of `E`.
2. **Every PG starts a new interval.** The values are added to the `OSDMap` overload of
   `PastIntervals::is_new_interval()` (`osd_types.cc:4727`), so `same_interval_since` and
   `last_peering_reset` of every PG become `E`. It is not enough to add it to
   `PeeringState::should_restart_peering()`: that does not move `same_interval_since`, which
   is what the senders of peer messages use as `min_epoch` (below). The Objecter's overload
   of `is_new_interval()` is not changed. An interval change re-peers every PG, so I/O
   pauses briefly; this is accepted for a change that should happen about never.
3. **Nothing is compared across epochs.** Each attempt, whether a client op or an
   inter-OSD message, captures `L`, `Dr` and `Tol` from the map it is stamped with, and its
   `quiet_at` uses the captured values for the life of the attempt (3.2, 3.13). Nobody keeps
   a "previous map" or a 12 s window.

**Why the receiver and the sender always use the same values.** Let `c` be the epoch of the
map the sender used and `e` the epoch of the map the receiving PG holds when it accepts the
message. Let `E` be the latest epoch at or below `max(c, e)` at which the values changed.

| Case | What the existing checks do |
|---|---|
| `c < E <= e` (the receiver is ahead of a change) | Client op: `c < last_force_op_resend` (`PG.cc:1995`), dropped. Peer message: the receiver's PG has `last_peering_reset >= E > c`, so `old_peering_msg()` discards it (`can_discard_replica_op()`, `PG.cc:2059`). Nothing is counted |
| `e < E <= c` (the receiver is behind a change) | Client ops carry `min_epoch = c`: the PG holds the op until it has `c` (`PrimaryLogPG.cc:1880`). Peer messages carry `min_epoch = same_interval_since` or `last_peering_reset` of the sender, which is `>= E` because the change was an interval change: the PG holds the message until it has `E` |
| no change in `(min(c, e), max(c, e)]` | The values at `c` and at `e` are equal |

So a message that is accepted was stamped under the values the receiver counts it with. The
receiver reads them from the PG's own map (`pg->get_osdmap()`, under the PG lock) when it
accepts the message, never from the OSD's newest map, which may be ahead of the PG's.
The sender stamps `map_epoch` from the same map it captured the values from.

**Attempts in flight at `E`.** An attempt stamped before `E` is fenced with the `A` and `D`
it captured. Either the receiver accepted it before it reached `E`, in which case it counted
its lease and drain under the same old values and its bounds are fixed at that point (a
later interval change does not lengthen them), or the receiver had `E` and dropped it
without writing. The old values are never needed after the attempt ends, so no "previous
map" is kept.

**Gating.** The fields are written and compared only when `require_osd_release >= umbrella`.
The epoch that first publishes them is not a change: no descriptor can be in flight below
`umbrella`, because no sender emits one.

**Consequences:**
- **Tolerance source:** the cutoff late tolerance is published cluster-wide in the `OSDMap`.
- **Caps vs pool values:** the client dynamically calculates `A = L + Dr + Tol`
  and `D = Dr` from the `OSDMap`, eliminating the 12 s flat cap penalty.
- **Cost of a change:** Big! One interval change in every PG, one resend of every outstanding
  RDMA and non-RDMA op in every pool, and the `OSDMap` encoding of three fields. RDMA I/O
  could stall for 12s, non-RDMA I/O will still stall for several seconds due to all the
  peering and resends.
- **API Simplification:** Public pool accessors `pool_rdma_delivery_lease()` and `pool_rdma_delivery_drain()`
  are completely eliminated from `librados` C/C++ and `neorados` APIs.

#### 3.12 Changes to the prototype code

The changes below are in addition to the library and interface changes of this document
(Objecter deferral queue, `rdma_quiet_t`, advice, CRC fold). They are the ones that
issues 1, 2, 3, and 4 require, with the reason for each.

**MON / OSDMap**

| Where | Change | Why |
|---|---|---|
| `mon/OSDMonitor.cc`, `osd/OSDMap.{h,cc}` | Add `rdma_delivery_lease`, `rdma_delivery_drain`, `rdma_cutoff_late_tolerance` to `OSDMap`; encode/decode with versioning. In `OSDMonitor`, read `mon_rdma_delivery_lease`, `mon_rdma_delivery_drain`, `mon_rdma_cutoff_late_tolerance` from cluster configuration and populate the pending `OSDMap` | Centralizes RDMA timing parameters cluster-wide in the OSDMap; eliminates per-pool complexity and per-OSD config divergence (3.11, Issue 4) |
| `mon/OSDMonitor.cc` | When the pending map changes any of the three values, set `set_last_force_op_resend(pending_inc.epoch)` on every pool in the same epoch (as for the other pool changes in this file) | Every op stamped under the old values is dropped by the OSD and resent by the client with the new ones (3.11) |
| `osd/osd_types.cc`: `PastIntervals::is_new_interval()` (the `OSDMap` overload, line 4727), `osd/PeeringState.cc` | Compare the three values of `lastmap` and `osdmap`; a difference is a new interval. The Objecter's overload is not changed | Every PG gets `same_interval_since = last_peering_reset = E`, so peer messages from before `E` are discarded and those after it wait for `E` (3.11). Adding it only to `should_restart_peering()` would not move `same_interval_since` |
| `osd/osd_types.h` (`pg_pool_t`) | Remove `rdma_delivery_lease` and `rdma_delivery_drain` from `pg_pool_t` (or mark deprecated) | RDMA delivery timing is a cluster-wide transport characteristic, not per-pool (3.11) |

**OSD**

| Where | Change | Why |
|---|---|---|
| `osd/osd_ofi.cc`: `OSDOfi::init()` (line 230), `osd/OSD.cc` (4364-4374) | Fail `init()` with `-EOPNOTSUPP` when `ep->delivery_complete()` is false, in place of the "does not promise delivery-complete writes" warning. `OSD.cc` already logs "libfabric delivery disabled on this osd" and does not register the executor | R12: an OSD reports `LANDED` only for writes it knows are in the window, so no client has to learn which OSDs do. The cuobj executor already reports it (`osd_cuobj.h:90`) |
| `common/rdma_token.h`: `delivery_t` | Add `int64_t send_stamp`; `ENCODE_START(2, 1, ...)`; update `dump()`, `generate_test_instances()` and the comment at lines 146-160, 209-210 | Carries the lease origin to the OSD (3.7). Version 1 peers stay compatible |
| `osd/oob_xfer.{h,cc}` | Add `lease_origin(received, send_stamp)` = `min(received, send_stamp)` (`received` if the stamp is 0). Pass its result as the first argument of `make_bounds()`. Update the comments on `bounds_t` and `make_bounds()` | One place for the rule, so the read push, the pull and any later user cannot disagree. `make_bounds()` keeps its shape, so its tests only change their input |
| `osd/PrimaryLogPG.cc:9943` (`oob_read_declined`), `osd/oob_pull.cc:450` (`pull_payloads`) | Compute the origin from `ctx->op->get_mono_recv_stamp()` and the request's descriptors (`m->get_rdma_deliveries()`) and pass it | These are the two places where a client's lease is counted. `ECBackend.cc:878` (the EC gather) is the OSD-to-OSD case and changes in 3.13 |
| `osd/PrimaryLogPG.cc`, `osd/oob_xfer.{h,cc}`, `osd/oob_pull.cc` | Obtain `lease`, `drain`, and `cutoff_late_tolerance` from the PG's own map (`get_osdmap()`, under the PG lock) at the time the message is accepted, instead of `pg_pool_t` or local OSD config. Never from the OSD's newest map | Ensures OSDs use authoritative cluster-wide bounds matching what MON published and clients read; the PG's map is the one the accept-or-drop checks of 3.11 were made against |
| `osd/oob_xfer.{h,cc}`: `bounds_t`, `budget_left()` | Add the drain to `bounds_t`; `budget_left()` returns `min(land_by - now, drain)` | Makes "a posted write lands or is cut off within `Dr` of being posted" true, which is the premise of `p + D` (3.9) |
| `osd/OSD.{h,cc}`: `ms_can_fast_dispatch()`, `ms_fast_dispatch()` | Handle `MOSDClockPing::PING`: stamp `o1` at dispatch, `o2` just before `send_message()`, reply with `c1` echoed. No PG, no state | One round trip gives both bounds (3.8). Fast dispatch keeps it off the PG queues, which would only widen the interval |
| `messages/MOSDClockPing.h`, `msg/Message.{h,cc}` | New message and type number; add it to the OSD's and the Objecter's dispatch lists | The OSD heartbeat messengers are not available to clients (3.8) |
| `osd/osd_types.h` (`RDMA_DELIVERY_LEASE`, `RDMA_DELIVERY_DRAIN`), `common/options/osd.yaml.in` (`osd_oob_cutoff_late_tolerance`, and the descriptions at lines 1935 and 1969) | Reword "from receipt" to "from the lease origin: the client's send stamp, or receipt if earlier" | The documented contract is what clients and operators plan against |

**Client (Objecter, librados, neorados)**

| Where | Change | Why |
|---|---|---|
| `osdc/Objecter.{h,cc}`: `OSDMap` handling | Read `L`, `Dr`, `Tol` from the current map when an attempt is stamped, and keep them on the `Op` for that attempt (with `rdma_attempt_stamp`). No previous-map state and no timer. A map with `last_force_op_resend = E` already resends the op through `_calc_target()` | Dynamically calculates fence from actual cluster values; the force-resend of 3.11 makes the old values unnecessary once an attempt ends |
| `osdc/Objecter.h`: `OSDSession` | Add the clock-sample state (the lower and upper bound and the client send time `c1` of the ping that gave them, last ping sent, ping in flight), reset in `_reopen_session()` | The calibration is per OSD session (3.8) |
| `osdc/Objecter.{h,cc}`: `tick()`, `_get_session()`, `ms_can_fast_dispatch()`, `ms_fast_dispatch2()` | Send the ping on session open (and at once after a connection reset); in `tick()` send it when the sample's age is `>= 199 x lease - objecter_tick_interval`, or, after a reply of width `>= lease`, when `>= lease - objecter_tick_interval` has passed since the last ping; drop a sample older than `200 x lease`; handle reply (use when width `< lease`, run the consistency check, replace the sample), count and log | Derives ping frequency from lease duration to minimize background message overhead while keeping drift bounded (3.8) |
| `osdc/Objecter.h`: `Op` | Add `rdma_attempt_stamp` (client `mono_clock` reading, one per attempt), `rdma_attempt_accounted`, `rdma_quiet_until`. `rdma_attempt_unsettled`, `rdma_history_unsettled`, `rdma_retry_settled` stay | These decide `FLAG_PRIOR_SETTLED` on the wire and the `RESENT` result flag. Timing no longer reads them |
| `Objecter::_prepare_osd_op()` / `stamp_rdma_attempt()` (`Objecter.cc:3837`, `4332`) | Take the stamp from `ceph::mono_clock`, not `Op::stamp`. Write `send_stamp = s + lb(s)` into every descriptor of the attempt. When the session is unsynced, set `send = false` (withhold). When a new attempt supersedes one whose reply was not accounted, add that attempt's `s_k + A` to `rdma_quiet_until` | `Op::stamp` is a `coarse_mono_clock` reading that is overwritten on each send, and has the wrong resolution and clock for the calibration. This is the point where "an attempt that never got a reply" becomes known |
| `Objecter::handle_osd_op_reply()` (`Objecter.cc:4135`) | Next to the existing settled check, account the reply: nothing if every descriptor-bearing op is `DECLINED` or `LANDED`, else raise `rdma_quiet_until` to `min(p + D, s_k + A)` (3.2) | Replaces the flat fence by the per-attempt dynamic bound of 3.9 and 3.11 |
| `Objecter::op_cancel()`, the op timeout (`_maybe_arm_op_timeout()`), `_op_cancel()` | When an attempt is in flight without a reply, raise `rdma_quiet_until` to `s_k + A` before completing; do not disable RDMA when `rados_osd_op_timeout > 0` | An abandoned op's wait now depends on the send time and safely supports RDMA with op timeouts (3.10, Issue 3) |
| `SplitOp` (`Objecter.cc:2536-2556`) | Child ops keep their own `rdma_quiet_until`; the parent takes the maximum, across a split that ends in `-EAGAIN` and its retry | The sub-reads are separate attempts to separate OSDs |
| `Objecter::_check_op_pull_refused()` / `_rdma_pull_error()` | Also refuse a pull (`-EOPNOTSUPP`) when its session is unsynced | A pull has no inline fallback inside the OSD, so the caller must be told before the send |
| `Objecter::deliver_rdma_oob_result()` | Unchanged for flags (`RESENT` stays); `NO_REPLY` as in the interface section | Callers that look at flags keep working |
| `rdma_advice()` (new in this design) | No `OP_TIMEOUT_SET` reason; `rados_osd_op_timeout` is not a refusal | The timeout is now safe (3.10, Issue 3). The prototype's refusal is RGW's `rados_op_timeout_set()` (RGW row below) |
| `librados` / `neorados` APIs | Delete `pool_rdma_delivery_lease()` and `pool_rdma_delivery_drain()` | Parameters are in OSDMap and internal to the library (3.11, Issue 4) |

**RGW**

| Where | Change | Why |
|---|---|---|
| `rgw_rdma_fence.h`, `rados_op_timeout_set()` and its three call sites | Delete, as already planned (Appendix A). The op-timeout refusals go with them | The library now owns the fence and the timeout case (3.10) |

**OSD to OSD** (3.13)

| Where | Change | Why |
|---|---|---|
| `osd/PeeringState.h`: `HeartbeatStamps` | Add `lb_time` (the sender's `mnow` when the held lower bound was taken) and `sample_up_from` (the peer's `up_from` in the message that gave it) next to `peer_clock_delta_lb/ub`. `got_ping()` and `got_ping_reply()` set both; add `get_send_offset(mnow, osdmap_up_from, lease, *lb)` that returns the lower bound aged by 50 ppm, or nothing when there is no sample, it is older than `osd_heartbeat_grace`, its width is `lease` or more, or `sample_up_from < osdmap_up_from` | A sample has no age and does not know which incarnation of the peer it came from, because `OSDService::hb_stamps` entries live as long as the process (3.13, "Heartbeat stamps as the calibration") |
| `osd/OSD.cc`: `handle_osd_ping()` | Pass `m->up_from` to `got_ping_reply()` (it already reaches `got_ping()`) | The reply path has no guard today |
| `osd/ECMsgTypes.{h,cc}`, `messages/MOSDECSubOpRead.h` | `ECSubRead` carries `send_stamp` with the push token (in the standardized `rdma_delivery_t` of `message-rdma-design.md` it is the `delivery_t` v2 field of 3.7) | Carries the lease origin to the shard (3.13) |
| `osd/ECBackend.cc:849` (`prepare_sub_read_push`) | Compute `origin = lease_origin(received, startup_time + send_stamp)` and pass it to `make_bounds()` in place of `received`; take `lease` and `drain` from the PG's map (3.11) | The receiving side of 3.7 for the gather |
| `osd/ECCommon.cc:581-628`, `osd/ReplicatedBackend.cc:549`, `:2202`, `:2239`, `osd/ECCommon.cc:1564`, `:1580` | Capture `L`, `Dr`, `Tol` and `map_epoch` from the PG's map when a descriptor-bearing message is built, and use them for that message's `quiet_at`. No change to `min_epoch`: it is already `same_interval_since` or `last_peering_reset`, which the interval change of 3.11 raises to `E` | The sender's half of the argument in 3.11 |
| `osd/ECCommon.cc:581-612` (`do_read_op`) | Take the send stamp `s = mnow + lb(shard)` for each lent window; lend no window to a shard for which `get_send_offset()` gives nothing. Store `s` with the window | The lender's half of 3.7 for the gather |
| `osd/ECCommon.h`: `gather_windows_t` | Replace `quarantine_ms` by a per-window send stamp and an outcome at release (`clean`, `answered`, `abandoned`). `release()` and the destructor compute the remaining wait from `quiet_at` (3.13) and pass it to `OSDOobExecutor::release_window(id, ms)`. Remove the `min(L + Dr)` quarantine from `do_read_op()` | The quarantine becomes the per-window `quiet_at` of 3.2, and gets the tolerance it lacks today. `release_window()` and both executors are unchanged |
| `osd/ECBackend.cc:977-1046` (`handle_sub_read_reply`) | Pass the outcome of each branch to `release()`: matching push, declined push and a read of zero bytes are `clean`; an inline reply after an attempted push, a CRC mismatch and an overrun are `answered`; a window still held when the `ReadOp` is destroyed is `abandoned` | Maps the flags of 3.2 onto the existing branches |
| `osd/ReplicatedBackend.cc`, `osd/ECCommon.cc` (`MOSDRepOp`, `ECSubWrite`, `MOSDPGPush` senders) | When these carry descriptors (`message-rdma-design.md`): stamp each peer's descriptor with `s_i + lb(peer_i)`, and keep the staging memory until `quiet_at = max_i(quiet_i)`, with `quiet_i` as in 3.13. Send no descriptor to a peer without a usable sample | The sender's fence for the pull direction |
| `osd/PeeringState.cc`, `osd/OSD.cc` | No change to which OSDs are pinged (3.13, "Which OSDs are pinged"). Optional: wake `heartbeat_cond` in `_add_heartbeat_peer()` | The set already covers every peer a descriptor goes to or comes from; the wake only shortens the time to the first sample |

**Tests** (details in section 4): `test_oob_xfer.cc` (`make_bounds`, the new origin and
the budget cap), `test_oob_read_delivery.cc:1296,1536`, `test_oob_pull.cc` (late stamp
declines or fails with `-EOPNOTSUPP`), `test_osd_*` for `MOSDClockPing`,
`test_rdma_delivery.cc` (case table of 3.2), `test_ec_gather.cc` and a `HeartbeatStamps`
test (3.13), and new tests for the calibration of 3.8.

#### 3.13 OSD-to-OSD lease and fence

This section applies the concepts of 3.2, 3.7, 3.8 and 3.9 to the messages between OSDs
that carry, or will carry, a memory window: the EC gather (`ECSubRead` with a push
token, in the code today), and `ECSubWrite`, `MOSDRepOp` and `MOSDPGPush` (in
`message-rdma-design.md`). The implementation differs. The concepts do not.

**What the OSDs do today, and why it is not enough.** For the EC gather the primary lends
each shard a window of its own memory and the shard writes into it. The shard counts its
lease from the sub-read's receipt (`ECBackend.cc:878`), and the primary keeps a window it
could not account for out of use for `L + Dr` from the moment it releases it
(`ECCommon.cc:581-593`, `ECCommon.h:334-351`). That has the three defects the client
prototype had:

1. *A late sub-read is dangerous.* A sub-read held up in the network or in the shard's
   queue is received after the primary released the window and its quarantine ran out. The
   shard starts a new lease and writes into a window that may belong to another gather.
   This is the osd.X example of 3.7.
2. *The wait is counted from the wrong instant.* `L + Dr` counts from the release, not from
   the send, so it is both longer than needed after a quick reply and meaningless for an
   attempt that was sent long before the release.
3. *The tolerance is missing.* A libfabric cut-off can end up to
   `osd_oob_cutoff_late_tolerance` after `land_by`. For a gather with no reply (cancelled, or
   restarted by an interval change) 3.9 requires `L + Dr + Tol`, and the quarantine is
   `L + Dr` only (`delivery_window()`, `oob_xfer.h:110`).

**The same concepts.**

| Concept | Client to OSD | OSD to OSD |
|---|---|---|
| Who fences | The client, for its window | The *sender of the descriptor*: the primary for a gather window, for the staging memory a replica, shard or recovery target reads, and the pull-response source for its push memory |
| Lease origin | `origin = min(received, send_stamp)` (3.7) | The same, in `prepare_sub_read_push()` and in the receiver of a descriptor-bearing write or push |
| Clock calibration | `MOSDClockPing`, four timestamps, per session (3.8) | The OSD heartbeat, `HeartbeatStamps`, per peer (below) |
| Stamp | `s + lb(s)`, a reading of the OSD's clock | `mnow + lb(peer)`, a reading of the peer's `mnow` |
| Fence | `quiet_at` from the table of 3.2 | The same table, per peer, and per window |
| Parameters | `L`, `Dr`, `Tol` from the `OSDMap` (3.11), captured per attempt | The same, from the PG's map, captured per message. A change is an interval change, so sender and receiver always agree (3.11) |
| Unsynced peer | Descriptors withheld (3.8) | The same: the data goes inline |

**Heartbeat stamps as the calibration.** The OSDs already measure what 3.8 builds for
clients, and `PeeringState::proc_lease` already relies on it. `HeartbeatStamps`
(`PeeringState.h:124`) holds, per peer, `peer_clock_delta_lb` and `peer_clock_delta_ub`: a
lower and upper bound on `peer mnow - local mnow`. Both ends take a sample on every ping:
the pinger in `got_ping_reply()`, the pinged OSD in `got_ping()`. So an OSD that
sends a descriptor to a peer has a lower bound for it whenever pings flow in either
direction. It is exactly the `lb` of 3.7: the stamp `s + lb` is a reading of the peer's
clock that cannot be later than the real send. This needs five changes to the class:

1. *Clock frame.* The bounds are on `mnow = mono_clock::now() - startup_time`, not on the raw
   clock `make_bounds()` uses. The wire carries the stamp as a value of the *receiver's*
   `mnow`, and the receiver adds its own `startup_time`:
   `origin = min(received, startup_time + send_stamp)`.
2. *Age.* A sample has no time. Add `lb_time`, and age the bound by 50 ppm
   (`RDMA_CLOCK_ACCURACY_PPM`, 3.8): `lb(c) = lb0 - ρ_decay·(c - lb_time)`. A sample older
   than `osd_heartbeat_grace` (20 s by default, far inside the `200 × L` validity limit of
   3.8, which is 200 s at the 1 s minimum lease) is treated as absent. A healthy peer is
   pinged every 0.5 to 6 s by default, so at 50 ppm the aging is under 1 ms and the 3.8
   ping schedule (`199 × L`) is not needed here.
   `OSDService::hb_stamps` entries are never erased, so a peer that leaves the heartbeat set
   keeps its last sample; the age check is what stops it being used.
3. *Incarnation.* A restarted peer has a later `startup_time`, so the true offset is lower
   than a sample from before the restart: that old `lb` is too high, which is the unsafe
   direction (3.8, session lifecycle). `got_ping()` already tracks `up_from` and
   `MOSDPing` carries it in replies, but `got_ping_reply()` ignores it. Store the
   `up_from` of each sample (`sample_up_from`) and accept a sample only if
   `sample_up_from >= osdmap->get_up_from(peer)`. The old instance's `up_epoch` is below the
   `up_from` the map gives the new one, and the new instance's is not.
4. *Width.* `peer_clock_delta_ub` arrives with the second exchange. A sample whose
   `ub - lb` is `L` or more, or has no `ub`, is not used, with `L` the lease of the map the
   message is built from (3.11), the same rule as the client's ping reply (3.8). There is no
   separate OSD width option. The width only costs availability; the lower bound is safe
   alone, as in 3.7.
5. *Consistency.* The check of 3.8 applies: a new sample whose interval does not overlap
   the aged held one drops both, logs at level 1 and makes the peer unsynced until the next
   sample.

A sender that has no usable sample for a peer sends it nothing out of band. The data goes
inline, as for any peer below `umbrella`. The OSD also needs
`require_osd_release >= umbrella` and, per connection, `SERVER_UMBRELLA`
(`message-rdma-design.md`, Upgrade). Both ship in the release that introduces the stamp, so
there is no supported peer that takes descriptors and does not honour it.

**Lender and receiver, per message.** The direction of the transfer decides what is
fenced, as in 3.2:

| Message | Memory fenced | The peer | Transfer |
|---|---|---|---|
| `ECSubRead` (gather) | The primary's window | Shard | The shard writes into it (a push, like a client read) |
| `ECSubWrite`, `MOSDRepOp` | The primary's staging memory | Shard or replica | The peer reads it (a pull, like a client write) |
| `MOSDPGPush` (recovery, backfill, a pull's response) | The sender's chunk memory | Receiver | The receiver reads it (a pull) |

The sender stamps each peer's descriptor with its own `s_i` and applies the table of 3.2
per peer:

| How the attempt to peer `i` ended | Gather window (the peer writes) | Staging or chunk memory (the peer reads) |
|---|---|---|
| Descriptor not sent (no sample, or the data went inline) | nothing | nothing |
| Reply: matching push, declined push, or a read of zero bytes | nothing | nothing (the peer finished its reads before it replied: a commit ack) |
| Reply, a push attempted but the data came inline, or the CRC or length did not match | `min(p_i + D, s_i + A)` | not applicable |
| No reply: the gather was cancelled or restarted, the op was abandoned on an interval change, or the peer went down | `s_i + A` | `s_i + A` |

The window or memory is quiet at the maximum over the peers it was shown to, and the waits
carry the 1% skew margin of 3.8. A reply that arrives after the abandon finds no `ReadOp` or
op (its tid is gone), so it cannot shorten the wait. The existing mapping from the shard's
reply to the window state in `handle_sub_read_reply()` is kept; only its outcome, and thus
the duration of the quarantine, changes:

- *matching push, `push_declined` or zero bytes read:* the existing "released clean"
  branches (`release(from, true)`);
- *inline reply that attempted a push, CRC mismatch, overrun:* the existing quarantined
  branches, now for `min(p + Dr, s + A)` instead of `L + Dr`;
- *a `ReadOp` destroyed with windows still held (cancel, interval change):* the destructor of
  `gather_windows_t`, now for `s + A`.

`OSDOobExecutor::release_window(id, quarantine_ms)` keeps its signature. The caller
computes the remaining time from `quiet_at` at the moment of release, so `osd_ofi.cc` and
`osd_cuobj.cc` do not change. The shard's push uses `make_bounds()` and so the budget cap
of 3.9: `p + Dr` holds for the gather only with that change. Without it, the row "a push
attempted but the data came inline" is `s_i + A`, as for clients.

**A forwarded client window.** `message-rdma-design.md` has the primary forward the client's
descriptor to the shards, which then write into client memory. The client fences, not the
primary, so the shard's lease must count from the client's send, not from the primary's.
The client's `send_stamp` is a value of the primary's raw clock (3.7). The primary converts
it to its `mnow` (subtracting its `startup_time`) and adds `lb(shard)`. The sum of two lower
bounds is a lower bound of the sum of the offsets, so the shard's `origin` is still no later
than the client's send. The primary, which never wrote, adds nothing to its own fence. A shard
that cannot be calibrated gets the sub-read inline, and the primary relays the data.

**Which OSDs are pinged.** The sender of a descriptor needs a sample for each peer it may
send to or take one from, in the interval in which it does so. The primary's heartbeat set,
built by `PeeringState::update_heartbeat_peers()` (`PeeringState.cc:534`), is the union of
`acting`, `up` and `peer_info`, plus the PG's `probe_targets` while it is peering
(`PG::with_heartbeat_peers()`, `PG.cc:2500`), and `OSD::maybe_update_heartbeat_peers()`
adds neighbours and random peers on top (`OSD.cc:6163`). As far as read, the set covers every
peer of the four messages:

| Peer | Messages | Why it is in the set |
|---|---|---|
| Acting shard or replica | gather (acting only, `for_recovery` false), `ECSubWrite`, `MOSDRepOp`, `MOSDPGPush` | `acting` |
| Backfill target | `ECSubWrite`, `MOSDRepOp`, `MOSDPGPush` | `up`: backfill targets are taken only from `up` (`PeeringState.cc:1829, 1970`) |
| Async recovery target | the same | `up`: `choose_async_recovery_ec/_replicated()` skip an OSD that is not up (`:2406, :2466`) |
| A stray chosen into the acting set | the same | `peer_info`: only an OSD with info can be chosen, and `acting_recovery_backfill` is set only once `want == acting` (`:2704`) |
| A stray or replica that is the source of a pulled object | `MOSDPGPush` to the primary | `peer_info`: `missing_loc` sources come from `peer_info` and `peer_missing` (`PeeringState.cc:3243`, `MissingLoc::add_source_info()`). The source gets its sample from the primary's ping (`got_ping()`), even though it does not ping the primary |
| `might_have_unfound` before its info arrives | nothing yet | `probe_targets`. It becomes a source only after its log arrives, and by then it is in `peer_info` |

So the set of pinged OSDs does not need to grow. Four points qualify this:

1. *The first sample.* A peer enters the set at the next `OSD::tick()` (about 1 s). Its
   first ping then goes out at the next wake-up of the heartbeat thread, up to
   `osd_heartbeat_interval` later, and the width check needs a second exchange. For up to
   about a round of pings the peer is unsynced and traffic to it is inline. That is safe,
   and is the OSD form of the first-request rule of 3.8. It matters most when a new primary starts pulling from
   its sources: the first recovery pushes go inline. Waking `heartbeat_cond` when
   `_add_heartbeat_peer()` adds a peer shortens it.
2. *Trimming.* `maybe_update_heartbeat_peers()` trims only entries whose `epoch` is older
   than the current map and are not neighbours; PG peers are re-added first and are not
   trimmed. This is a reading of the code, not something the design relies on without a
   test: the sample age check turns any gap into an inline transfer, not into a violation.
3. *Replica-side updates.* `proc_replica_log()` does not call `update_heartbeat_peers()`
   (`PeeringState.cc:3634`); `proc_replica_notify()` does (`:493`). A peer is expected to be
   in `peer_info` from its notify, but the sender checks for a usable sample rather than
   for membership, so the case is covered either way.
4. *Crimson.* does not fully implement the OSD read lease yet, and this lease depends on
   that code. The missing code will need to be added, before Crimson will be able to
   perform RDMAs between OSDs. Without this code, OSDs will withold descriptors.

**A sample taken before the sender's map shows the restart.** A sender whose map still has
the old `up_from` of a peer accepts a sample from the old instance, but its messages are
addressed to the old instance's address and do not reach the new one. When the map arrives,
`up_from` rises and the check of change 3 rejects the old sample.

**Parameters from the map.** The sender takes `L`, `Dr`, `Tol` from its PG's map when it
builds the message and keeps them for that message's `quiet_at`. The receiver takes them from
its PG's map when it accepts the message. A change to the values is an interval change for
every PG, so a message from before it is discarded by a receiver that has it, and a message
from after it waits at a receiver that does not (3.11). Between the two they are the same
values, and no transition window is needed.

**Cost.** One more field pair in `HeartbeatStamps` (about 24 bytes per peer), no new
message and no new timer: the pings already run. The per-message work is one aged lower
bound, under the `HeartbeatStamps` mutex, per descriptor sent.


### Upgrade & Backwards Compatibility

- **Wire additions** (both in the release that introduces descriptors, so none is a change to
  a released protocol): `delivery_t::send_stamp` (struct version 2, readable by version 1
  decoders) and the `MOSDClockPing` message pair (3.7, 3.8).
- **New client, OSD that does not know the ping.** It never answers, the session stays
  unsynced and no descriptor is sent to it (3.8). Reads are inline, pulls fail with
  `-EOPNOTSUPP`. No fence is needed because nothing was sent out of band.
- **Old client, new OSD.** The client has no stamp, so `send_stamp` is `0` and the OSD counts
  from receipt, as before. The OSD's drain cap (3.9) applies to all clients.
- **A libfabric provider without delivery-complete writes.** After the upgrade its OSD no
  longer starts libfabric delivery (R12, 3.12). Reads for that token kind come back
  `DECLINED` with the data inline, as for any OSD with no transport. There is nothing for
  the client to detect and no fence to pay.
- **Mixed OSD versions.** Descriptors are already withheld below `umbrella`
  (`rdma_delivery_sent()`). A client also requires the OSD's ping reply, so an OSD that takes
  descriptors but predates the ping is not sent any.
- **Changing the values (3.11).** The force-resend and the interval change apply only when
  `require_osd_release >= umbrella`. An OSD below `umbrella` does not compare the values, so
  the MON does not publish a change while one is up; below `umbrella` no descriptor exists.
  The first publication of the three fields is not a change.
- **OSD to OSD (3.13).** An OSD sends a descriptor to a peer only when the connection has
  `SERVER_UMBRELLA` and `require_osd_release >= umbrella`. The calibration is the existing
  heartbeat, so no new message is needed. Today's prototype gather is chosen by `push_token`
  and an executor, with no release check (`ECBackend.cc:296, 807`); the send stamp ships
  together with that gate. A peer that does not read the stamp counts from receipt, as now.
- An OSD that takes descriptors but returns no result flags for an op is accounted like any
  reply that is neither declined nor landed (3.2). OSDs below `umbrella` get no descriptors.
- The prototype API is unreleased; removing the lease/drain accessors and changing the
  "no reply" behaviour is free now and breaking later.

### Limits and Config Settings

New MON / cluster options (used by MON to populate `OSDMap` fields, 3.11). A change to any of
the three values is one `OSDMap` epoch in which every pool gets `last_force_op_resend` and
every PG starts a new interval: it re-peers the whole cluster, so it is an operator action to
plan, not a tuning knob:

| Option | Default | Meaning |
|---|---|---|
| `mon_rdma_delivery_lease` | 5 s | Cluster RDMA delivery lease populated into `OSDMap::rdma_delivery_lease` |
| `mon_rdma_delivery_drain` | 3 s | Cluster RDMA delivery drain populated into `OSDMap::rdma_delivery_drain` |
| `mon_rdma_cutoff_late_tolerance` | 1 s | Cluster cutoff late tolerance populated into `OSDMap::rdma_cutoff_late_tolerance` |

There is no client or OSD option for the clock calibration: a ping reply (client) or
heartbeat sample (OSD) is used when its width is below the lease `L`, and the client's ping
interval follows from `L` and `objecter_tick_interval` (3.8, 3.13).

- Clock accuracy (50 ppm, `RDMA_CLOCK_ACCURACY_PPM`) and the fence skew allowance (1%, `RDMA_FENCE_SKEW_ALLOWANCE_PPM` = 10000 ppm) are code constants. The client's sample validity limit ($T_{valid} = 200 \times L$, `RDMA_CLOCK_VALIDITY_LEASES`) and ping interval ($T_{ping} = 199 \times L$, `RDMA_CLOCK_PING_LEASES`) are code constants calculated from those two. The width limit on both the client and the OSD (`L`) is derived from the lease. Together this eliminates separate drift, interval and width config options (3.8, 3.13).
- The prototype's landing constants (`HOLD` 600 s, `PROBE` 60 s) go with the landing tracker
  and have no replacement.

---

## 4. Test/Validation Strategy

### Unit Tests

Moved and extended from RGW:

- `test_rgw_rdma_fence.cc` (about 425 lines) becomes the quiet-time and advice
  tests of the client library (its landing-tracker cases are dropped). It tests the same cases through the new
  interface.
- The `delivered_crcs` / `crc_fold` tests in `test_rgw_cksum.cc` (about 100 lines) move
  to the library's CRC-fold tests.
- `test_rdma_delivery.cc` (`src/test/osdc`) gets the case table of 3.2 as a table-driven
  test, run in both modes: first attempt declined/landed/neither flag, a pull, resend settled
  and unsettled, split `-EAGAIN`, timeout, cancel, and unsent. Default mode asserts the
  completion time is not before `quiet_at`; early mode asserts the completion time is the
  reply time and the release callback time is not before `quiet_at`.
- New tests for: `QUIET` set only when quiet; release runs once per request when the
  caller's and all op references are dropped; release not run while the caller holds its
  reference; `EARLY_COMPLETION` without `quiet` is `-EINVAL`; `aio_cancel` of a deferred
  completion; shutdown with pending deferrals and releases discards them without running
  any completion or `on_quiet` callback, returns at once; the C
  callback/opaque pointer path.
- New tests for the normalised outcomes (inline without sink, short pull, missing CRC).
- **Lease origin (3.7).** `test_oob_xfer.cc`: `lease_origin()` is `min(received, send_stamp)`,
  `received` for a stamp of `0`, and never later than `received` for a stamp in the future;
  `make_bounds()` from a stamp earlier than receipt shortens `post_by` and `land_by` by
  the difference. `test_oob_read_delivery.cc` and `test_oob_pull.cc`: a stamp already past
  the lease declines a read and fails a pull with `-EOPNOTSUPP`, nothing placed.
- **Budget cap (3.9).** `budget_left()` never exceeds the drain; an executor given a write
  posted at `post_by` is cut off at `post_by + Dr`, not later.
- **Calibration and drift (3.8),** a table-driven test of the Objecter's clock tracker with a fake
  clock pair and a fake `tick()`: the offset bounds from a ping with symmetric, asymmetric and queued
  delays contain the true offset; the held sample ages at the 50 ppm constant rate from `c1`; the fence
  wait includes the 1% skew margin; with a held sample, `tick()` sends the next ping at the first tick
  where `age >= 199 x L - tick_interval` (so at an age in `[199 x L - tick_interval, 199 x L)`), for
  1 s, 5 s and 6 s leases and for `objecter_tick_interval` below and above `L`, and the reply
  replaces the held sample before it reaches the $200 \times L$ validity limit when the round trip is
  under `L`; a reply with width `< L` replaces both bounds even when it is wider than the held
  sample; a reply with width `>= L` is not used, increments `rdma_clock_wide`, leaves the held sample
  to age, and the next ping goes at the first tick with `elapsed >= L - tick_interval` and repeats
  until a reply with width `< L` arrives; a connection reset drops the sample and re-pings at once; a
  later sample that does not overlap the aged one resets the session; a reply from an earlier
  incarnation is ignored; no ping is sent while `require_osd_release < umbrella`; a session with no
  sample, a sample aged past $200 \times L$, or only wide replies withholds descriptors and fails a
  pull with `-EOPNOTSUPP`. The stamp `s + lb(s)` never exceeds the OSD clock at `s` for any true drift
  within 50 ppm; the same test with drift beyond 50 ppm shows the consistency check catching it at the
  next sample.
- **Fence length and OSDMap updates (3.9, 3.11)** in the case table of 3.2: a reply with
  neither flag after 50 ms completes at `p + D`; one after `A` completes at once; a resend
  after a no-reply attempt completes at the first attempt's `s + A`; a timeout and a cancel
  complete at `s + A` of the attempt in flight; a late reply after an abandon changes
  nothing; a split read with one slow child completes at that child's bound. An `OSDMap` update
  changing lease/drain/tolerance (3.11): every pool gets `last_force_op_resend = E`; an op sent
  before `E` is dropped by the OSD and resent with the new values and a new stamp; every PG's
  `same_interval_since` and `last_peering_reset` become `E`; an inter-OSD message built before
  `E` is discarded by a PG that has `E`, and a message built after it is held by a PG that does
  not; an attempt in flight at `E` is fenced with the values it captured; a change that is
  skipped over by a client that jumps maps resends everything.
- **Operation timeouts (3.10).** Verify that an op with `rados_osd_op_timeout > 0` uses RDMA;
  upon timeout expiry, default mode delivers `-ETIMEDOUT` at `s + A` and early mode delivers
  `-ETIMEDOUT` immediately while holding the release object until `s + A`.
- **OSD-to-OSD lease and fence (3.13).** `test_ec_gather.cc`: a shard that receives a
  sub-read whose `send_stamp` is already past the lease replies inline with
  `push_declined`; the primary's window is returned with `quiet_at = s + A` when the gather
  is cancelled, `min(p + Dr, s + A)` after an inline reply that attempted a push, and at
  once for a matching push, a declined push and a read of zero bytes; a CRC mismatch is
  quiet at `min(p + Dr, s + A)`, not at an open-ended quarantine. A gather with no
  peer sample, a sample older than `osd_heartbeat_grace`, a sample whose width is `L` or
  more (`L` from the PG's map), or a sample from before the peer's current `up_from` lends no
  window. `HeartbeatStamps` unit tests: the sample time and `up_from` guard on
  `got_ping_reply`, decay of the lower bound at 50 ppm, a reply from the peer's earlier
  incarnation is ignored. Peer coverage: for each of acting, up-only backfill target, async
  recovery target, a stray that is a pull source and a stray that became acting, the
  primary's heartbeat set contains the peer in the same interval in which a descriptor
  could be sent to or received from it.

### CI / Automation

- The existing `s3-oob*` suites keep running and cover RGW end to end.
- `ceph_test_osd_oob_read` and `test_oob_read.sh` get a reuse check: reuse the window
  after the completion (default) or the release callback (early) and verify with a
  pattern that no late write lands.

### Functional Test Coverage

| Story | Test |
|---|---|
| 1 | Test client using only the public API, default mode, passes all error-injection cases |
| 2 | Op-timeout GET/PUT test, with the OSD's lease started by the stamp (3.7) |
| 3 | Source check: no `RESENT`/`LANDED`/`DECLINED`/`MAX_RDMA_DELIVERY_` in `src/rgw` |
| 4 | API listing check against `librados.map` |
| 5 | Relay failure test: error seen at reply latency; buffer returned to the arena at `quiet_at` |

### I/O Path Stress & Data Integrity

The `s3-oob-thrash` suite (OSD thrashing, delivery faults, network faults) remains the
principal integrity test. Add a variant with `rados_osd_op_timeout` set, and one with the
fault that holds a request in the network past its lease, so that it is received after the
client's fence has ended and must be declined (3.7, the example). A third variant skews the
clients' and OSDs' clocks in rate by the allowed `ρ` and by twice it. For OSD to OSD (3.13)
the same three variants run on EC pools with `fast_read` off (gather windows): delay a
sub-read past the primary's `quiet_at`, restart a gather (interval change) while a shard's
push is in flight, and skew the OSD hosts' clocks.
Data integrity: the end-to-end CRC checks in RGW remain.

### Upgrade Testing

Mixed-version cluster: old OSD with new client (no flags, so full cap) and the reverse.

### Error Recovery / RAS Testing

Inject: OSD marked down mid-read, map change causing resend, replica bounce, message
delay past the lease (`hold-late-writes`, `hold-late-responses` faults of the uet-host suite),
op timeout, caller cancel, a ping lost or delayed, an OSD restarted between pings (new clock
origin), a heartbeat sample that ages out while a gather is in flight, an OSD that leaves
the PG's heartbeat set while it holds a lent window (3.13), shutdown during a hold (nothing
runs after `shutdown()`; the test leaks the window). Verify with window pattern checks that the
window is never changed after a completion (default) or release callback (early), and
never reused earlier. Also verify that after a failed stripe in early mode RGW submits no
further reads for that request.

### Performance

Objecter micro-benchmark for non-RDMA ops (no regression) and for RDMA reads (no
deferral on the quiet path). Compare RGW GET/PUT throughput before and after the
conversion, and the relay's time to first byte with an inline stripe.

---

## 5. Maintenance (on Epic closure)

- Update release notes and `doc/radosgw/s3-rdma.rst`; update the librados API docs. The
  S3-RDMA guide currently says a libfabric provider without delivery-complete writes works
  and that the gateway declines passthrough for 10 minutes; it must say the provider is not
  supported (R12) and that the OSD does not offer it.
- `librados-rdma-api-design.md` still lists fencing as caller-owned and plans the lease/drain
  accessors; it needs a matching revision.
- `message-rdma-design.md` needs the matching OSD-to-OSD lease and fence rules (3.13): the
  send stamp in the standardized `rdma_delivery_t`, and the sender's `quiet_at` for staging
  and gather memory.
- Related future epics: librbd and CephFS adoption; scatter-gather tokens (noted in the API design).

---

## Appendix A — How much of the RGW code moves

**Method.** `git diff --numstat 8bdd50b29a1^..1971d0c3f82 -- src/rgw` (the ten commits of
`rdma.md`; the vendored `madler/` and `spdk/` renames and `lancedb-c` excluded) gives the
added lines. The split of `rgw_op.cc`, `rgw_rados.cc` and the other mixed files was done by
reading the hunks and counting the lines of the functions listed in section 1, so
the figures below are estimates of about ±15%. Test-file figures come from per-test line
ranges. The stall analysis in section 1 is based on `doc/radosgw/s3-rdma.rst`.

**Total RGW production code added by the series: about 7,500 lines** (+7,512 / −330).

| Part of it | Lines added | Share |
|---|---:|---:|
| RC client transport: `rgw_rdma_rc_{session,transport,wire}`, `rgw_rest_rdma_rc`, `rgw_rdma_dc_target` | ~4,860 | ~65% |
| Everything else (S3 ops, cuObj frontend, SAL, ETag, logging, build, config) | ~2,650 | ~35% |

The RC transport is how the *S3 client* talks to RGW. It is RGW-specific and does not move.

**Estimated lines that move to the client library:**

| File / area | Added in RGW | Moves | Notes |
|---|---:|---:|---|
| `rgw_rdma_fence.h` | 229 | 229 | all of it: `delivery_fence`, `fence_needed`, `landing_reports` (dropped, R12), `classify_stripe`, `summarize` |
| `rgw_op.cc` | 941 | ~195 | `rados_op_timeout_set` and its uses, fence state and sleeps, landing checks in `select_rdma_mode` (dropped), PUT result checks |
| `rgw_op.h` | 154 | ~55 | `rdma_fence_t`, `rdma_placed`, `relay_lands`, `note_placed` |
| `rgw_rados.cc` / `rgw_rados.h` | 197 | ~110 | `flush_rdma` classification and logging, `note_rdma` lambda, CRC fold, flag slot bookkeeping |
| `rgw_putobj_processor.{cc,h}` | 129 | ~20 | CRC/bytes extraction from results |
| `rgw_rdma_cksum.{h,cc}` | 251 | ~95 | `crcs`, `delivered_crcs`, `crc_fold`; the S3 header and `Cksum` encoding stay |
| SAL: `rgw_sal.h`, `rgw_sal_filter.{cc,h}`, `rgw_sal_rados.{cc,h}`, d4n | 142 | ~21 | `rdma_fence_needed`, the `landed` plumbing and its comments |
| `rgw_rest_rdma_rc.cc`, `rgw_rdma_rc_session.cc` | (in the 4,860) | ~30 | `rdma_window_hold_ms` use, the unclaim fence computation, `relay_lands()`/`osd_direct()` |
| **Total** | | **~755** | |

**Tests.** About 670 of the ~6,900 lines of RGW test code added (about 10%) test
logic that moves and would be ported to the client library's tests: `test_rgw_rdma_fence.cc`
(425), the fence/timeout cases of `test_rgw_rdma_get.cc` (about 145), and the CRC fold
cases of `test_rgw_cksum.cc` (about 100).

**New code on the library side.** The moved logic is mostly rewritten against Objecter and
librados types, plus new code that does not exist in RGW today: the quiet-time computation
in the Objecter and `SplitOp`, the deferral queue and timer, `rdma_quiet_t`, the
`NO_REPLY` delivery on timeout and cancel, C and neorados bindings, and the advice
function. Estimate: 700–900 lines of production code in `src/osdc`, `src/librados`,
`src/neorados`, `src/include/rados`, `src/common`, so the total across the tree stays about
the same and RGW falls by about 760 lines. The bigger gain is that the next client starts
with about 760 fewer lines to write and review, and cannot forget to wait.

**Added by the lease-origin, fence-length, timeout, and OSDMap changes (3.7–3.12).** Not in the 700-900 above,
and not counted in the RGW figures: about 280-400 more lines of production code, split as
follows (estimates by the same method, ±30%, as nothing is written).

| Area | Lines | What |
|---|---:|---|
| Objecter clock tracker, ping send and receive, options, perf counters, admin command | 150-200 | 3.8 |
| Objecter per-attempt stamp, dynamic OSDMap fence tracking, and `rdma_quiet_until` accounting (reply, resend, timeout/abandon, `SplitOp`) | 80-130 | 3.2, 3.9, 3.10, 3.11 |
| MON & OSDMap: fields, encoding, config population in OSDMonitor | 20-30 | 3.11, 3.12 |
| OSD: ping handler, `delivery_t` field, `lease_origin()`, budget cap, OSDMap timing lookup, comment and option text | 50-70 | 3.7, 3.9, 3.11, 3.12 |

Tests add about 500 lines (the fake-clock calibration test and the case table are the bulk).
