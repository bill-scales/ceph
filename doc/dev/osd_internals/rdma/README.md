# A set of design documents looking at how to convert Kyle's prototype code for RDMA into production code.

## 1. High level TODOs

1. Rename oob (out of band) to rdma
2. Make PRs for all the branch 0 bug fixes
3. Create a PR for the branch 1 CRC code moving to common, look at tidying up the API. I expect that
   we will add further APIs to process the vectors of CRCs returned in MOSDOpReply messages combining
   these to form an overall CRC, moving this code from RGW into this CRC library.
4. Need to think about what we want to do with hipObject (Service) in RGW - does this just exist as a
   separate S3 front end as it does in the prototype, or do we try and increase its commonality with
   the rest of the RDMA code?

## 2. Background: RC RDMA versus DC RDMA

RC (Reliable Connected) RDMA uses static, one-to-one connections between nodes, while DC (Dynamically Connected) RDMA uses hardware-managed, on-demand connections so a single endpoint can reliably talk to thousands of nodes without exhausting network adapter memory. Both transports provide guaranteed packet delivery, strict ordering, and full support for one-sided RDMA operations (READ, WRITE, and Atomic). The core difference lies in how they manage Queue Pairs (QPs)—the virtual communication channels stored in the Network Interface Card's (NIC) hardware cache.

### Reliable Connected (RC) RDMA

RC works like a dedicated phone line between two processes.

* 1-to-1 Architecture. Every pair of communicating processes requires its own dedicated Queue Pair (QP). If you have a cluster of N nodes doing all-to-all communication, each node must maintain N - 1 active connections.
* Zero Connection Overhead at Runtime. Because the connection is established upfront via a software handshake, data transfers happen immediately with the lowest possible latency.
* The Scalability Bottleneck. NICs have a limited amount of fast onboard SRAM to cache QP state information. In massive clusters (thousands of nodes), maintaining thousands of static RC QPs causes "QP cache thrashing," forcing the NIC to fetch connection states from slower host RAM and degrading performance.

### Dynamically Connected (DC) RDMA

Introduced by Mellanox/NVIDIA (as Dynamically Connected Transport, or DCT), DC combines the reliability of RC with the massive scalability of connectionless datagrams.
* 1-to-Many Architecture. Instead of dedicating a QP per peer, a node uses a DC Initiator (DCI) to send data and a DC Target (DCT) to receive data. A single DCI can dynamically connect to any remote DCT, transmit data, and disconnect in hardware in under a microsecond.
* Constant Memory Footprint. Because a few DCIs can cycle through thousands of targets on the fly, the number of QPs stays small and fixed regardless of how big the cluster grows.
* Slight Switching Penalty. While hardware handles the connect/disconnect handshake automatically (bypassing the CPU), switching targets still introduces a tiny latency overhead compared to a pre-warmed RC connection. Additionally, DC is vendor-specific (supported primarily on NVIDIA/Mellanox mlx5 hardware) rather than an open standard.

### When to Use Which

* Choose RC for small-to-medium clusters, storage networks (like NVMe-oF), or workloads where a node talks persistently to a fixed set of neighbors and needs absolute minimum latency.
* Choose DC for massive AI/HPC clusters (thousands of GPUs/nodes), all-to-all collective communications (like MPI or NCCL), or sparse/bursty traffic patterns where nodes briefly talk to many different peers.

## 3. Documents

### doc/radosgw/s3rdma.rst

Old - Describes the cuObject interface between an S3 client and RGW

### doc/radosgw/s3-rdma.rst

READ THIS FIRST!

Describes Kyle's code - a cuObject + libfabric + hipObject implementation of RDMA both
between S3 clients and RGW, but also a passthrough or direct mode where OSDs transfer
data directly to the S3 clients, and a staged mode where OSDs RDMA data to RGW and
RGW then returns this to the S3 client.

cuObject implements DC RDMA using Nvidia hardware.

https://docs.nvidia.com/gpudirect-storage/cuobject/product-architecture-and-design-philosophy.html

libfabric (ofi) implements RC RDMA using any vendors RDMA capable hardware but can emulate DC RDMA
by temporarily creating connections as required so still supports the OSD transferring data
directly to the S3 client. It also supports Ultra Ethernet which is an open equivalent of DC
RDMA (although its too new for most NIC vendors to support yet), and can emulate its interfaces
(for testing only as the performance is dire) using TCP/IP.

https://ofiwg.github.io/libfabric/

hipObject is AMDs alternative to cuObject, it is an S3 over RC RDMA interface, data has to
be staged through RGW. It uses a different set of http endpoints to the normal S3 API.

https://github.com/ROCm/hipObject

https://github.com/ROCm/hipObject/blob/develop/docs/architecture.rst

### rdma.md

Statistics on all the files that were changed by the prototype code, by commit and by component.
Has ideas on an "OOB" component (will probably call this src/rdma) and what files to move there.
Has some ideas on how to refactor/clean up the code.

### librados-rdma-api-design.md

Design for changing the librados C,C++, neorados and objector interfaces to add RDMA support.

Ready for review.

### message-rdma-design.md

Design for changes to RADOS messages - both MOSDOp/MOSDOpReply which are the client->OSD messages
that need to support RDMA and the inter-OSD messages ECSubRead,ECSubWrite and Push that are the OSD->OSD messages
which need to support RDMA.

Ready for review.

### rdma-lease-and-fencing.md

Design looking at the lease and fencing and fixing several issues in the prototype. This started off as an
attempt to move functionality out of RGW into the librados layer and evolved into dealing with the lease
and fencing.

I think this suggests moving the CRC interfaces from RGW into librados. They should be moved, but probably into
common as an informal APi for Ceph client code to use rather than as a formal librados API.

Ready for review.

### rdma-component-design.md

Work in progress, looking at how to have a src/rdma component and trying to reduce the amount of code in the
OSD/EC and RGW. Also looking at having src/rdma/ofi and src/rdma/cuobj to contain the libfabric and cuobject backends.
Aim is to move all the RDMA initialization/shutdown code into this component so we have a single init and shutdown
API called from OSD and RGW. Aim is to create a clean facade for starting async RDMAs (OSD) or sync RDMAs (RGW) and
remove duplication of code in OSD and RGW (e.g. merge RGWCuObjServer and OSDOobExecutor).

I think the naming convention in this document is going in the wrong direction - will probably revert this to use push/pull everywhere

Looking at the executor and below wasn't quite enough code, the actual APIs from the OSD to the rdma component are the push and pull jobs.
I think we need helpers in the rdma component to help create the placement plans and then a clean interface for creating and submitting
push and pull jobs. Need to look at the async notifications for push and pull jobs and think about making them futures. I suspect the
push and pull jobs are too entangled with the Ops in MOSDOp requests to be reused for the inter-OSD RDMAs so we probably need another
pair of push/pull interfaces for this code to use. Need to look at the EC Gather code in more detail as well.

### rdma-arena.md

Concept - needs loads of work. Trying to look at memory management. Thought is that we need something better here that supports
Classic OSD/RGW with one Arena of DRAM memory, Crimson OSD with one Arena of DRAM memory split into per reactor pools,
NVMeGW which wants the SPDK to provide the DRAM memory (and possibly manage allocations) but for Ceph to register and
use it, and a future use case of an Arena of Drive CMB memory where Ceph needs to register it and manage allocations,
but needs to avoid reading/writing to it.

There are design patterns in the SPDK/DPDK which we should consider reusing.

Cephs memory management doesn't have the idea of fixed sized pools and queuing if memory isn't available, which has
resulted in the arena failing allocations if memory isn't immediately available and falling back to not using RDMA.

The memory management for the gather windows (used for ECSubRead) needs more investigation. I suspect we will need
a better way of separating memory that is used for inter-osd messages from memory that is used for client I/Os.

At least for write I/Os it would not be infeasible to queue the requests until memory becomes available as there
is already an async break as we start processing the I/O to wait for the RDMAs to fetch all the data. We could
use this same async break to allocate the memory as well.

### rdma-aware-bufferlist-design.html

Rejected - looked at extending bufferlist to describe both local and remote buffers, and having a bufferlist pool
based memory allocator.

### rdma-aware-read-path-design-analysis.html

Rejected - looked at making BlueStore/KernelDevice allocate a single contiguous buffer for reads (even if fragmented)
and to perform the RDMA work from the completion thread that polls for AIO completions.

Prototype design/implementaiton of changing BlueStore to accept a pre-allocated buffer for a read is simpler,
the polling for AIO completions and RDMA completions isn't really compatible and doing this on a single thread
becomes a mess.
