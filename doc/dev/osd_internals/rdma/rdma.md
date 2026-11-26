# S3 over RDMA: `wip-s3rdma-p0-fixes...wip-s3rdma-p10-qa`

Source: https://github.com/mmgaggle/ceph/compare/wip-s3rdma-p0-fixes...wip-s3rdma-p10-qa

Line counts are GitHub's per-file additions (+) and deletions (-). Changed = additions + deletions. Files within each commit are sorted by path in ASCII order.

## Summary

| # | Commit | Subject | Files | + | - | Changed |
|---|---|---|---:|---:|---:|---:|
| 1 | `7212f3218` | common: compute CRC-64/NVME with ISA-L, and combine CRCs | 22 | 554 | 25 | 579 |
| 2 | `74d1a985f` | common: the out-of-band delivery layer | 11 | 1831 | 0 | 1831 |
| 3 | `614d996ef` | build: add ofi-rma and WITH_OOB_OFI | 20 | 193 | 7 | 200 |
| 4 | `264634120` | osd,osdc,librados,messages,mon: delivery descriptors for out-of-band reads and writes | 35 | 3914 | 19 | 3933 |
| 5 | `3496d657c` | osd: deliver reads out of band | 68 | 13461 | 66 | 13527 |
| 6 | `4c9c3e668` | osd: pull a write's payload out of client memory | 33 | 5780 | 107 | 5887 |
| 7 | `19edd3aec` | rgw: S3 over RDMA with OSD-direct GET and PUT | 58 | 8533 | 488 | 9021 |
| 8 | `7217a6122` | os/bluestore,osd: read straight into the out-of-band arena | 41 | 3634 | 235 | 3869 |
| 9 | `8ca843315` | rgw: serve S3 over RDMA to RC clients | 45 | 8082 | 153 | 8235 |
| 10 | `138e516b0` | qa: S3 over RDMA workunits and suites | 155 | 6059 | 6 | 6065 |
| | | **Total** | **488** | **52041** | **1106** | **53147** |

File counts are summed per commit, so a file touched by several commits is counted once per commit.

## 1. common: compute CRC-64/NVME with ISA-L, and combine CRCs

- Commit: [`7212f321838d6519d6d8f43f756a4ea3e9301a80`](https://github.com/mmgaggle/ceph/commit/7212f321838d6519d6d8f43f756a4ea3e9301a80)
- Author: Kyle Bader, 2026-10-17T12:00:00Z
- Files: 22, +554 / -25, 579 changed lines

| File | Status | + | - | Changed |
|---|---|---:|---:|---:|
| `COPYING` | modified | 5 | 1 | 6 |
| `src/common/CMakeLists.txt` | modified | 11 | 2 | 13 |
| `src/common/crc64nvme.cc` | added | 160 | 0 | 160 |
| `src/common/crc64nvme.h` | added | 55 | 0 | 55 |
| `src/common/madler/LICENSE` | renamed | 0 | 0 | 0 |
| `src/common/madler/crc32iscsi.c` | renamed | 0 | 0 | 0 |
| `src/common/madler/crc32iscsi.h` | renamed | 0 | 0 | 0 |
| `src/common/madler/crc32iso_hdlc.c` | renamed | 0 | 0 | 0 |
| `src/common/madler/crc32iso_hdlc.h` | renamed | 0 | 0 | 0 |
| `src/common/madler/crc64nvme.c` | renamed | 0 | 0 | 0 |
| `src/common/madler/crc64nvme.h` | renamed | 0 | 0 | 0 |
| `src/common/spdk/crc64.c` | renamed | 0 | 0 | 0 |
| `src/common/spdk/crc64.h` | renamed | 0 | 0 | 0 |
| `src/common/spdk/crc_internal.h` | renamed | 0 | 0 | 0 |
| `src/crypto/isa-l/CMakeLists.txt` | modified | 0 | 2 | 2 |
| `src/rgw/CMakeLists.txt` | modified | 0 | 9 | 9 |
| `src/rgw/rgw_cksum.cc` | modified | 3 | 4 | 7 |
| `src/rgw/rgw_crc_digest.h` | modified | 4 | 2 | 6 |
| `src/test/common/CMakeLists.txt` | modified | 9 | 0 | 9 |
| `src/test/common/test_crc64nvme.cc` | added | 299 | 0 | 299 |
| `src/test/rgw/CMakeLists.txt` | modified | 4 | 1 | 5 |
| `src/test/rgw/test_rgw_cksum.cc` | modified | 4 | 4 | 8 |

## 2. common: the out-of-band delivery layer

- Commit: [`74d1a985f0838c456c3151db0364813d054231c7`](https://github.com/mmgaggle/ceph/commit/74d1a985f0838c456c3151db0364813d054231c7)
- Author: Kyle Bader, 2026-10-17T12:00:00Z
- Files: 11, +1831 / -0, 1831 changed lines

| File | Status | + | - | Changed |
|---|---|---:|---:|---:|
| `src/common/CMakeLists.txt` | modified | 9 | 0 | 9 |
| `src/common/oob_arena.cc` | added | 204 | 0 | 204 |
| `src/common/oob_arena.h` | added | 94 | 0 | 94 |
| `src/common/oob_config.cc` | added | 379 | 0 | 379 |
| `src/common/oob_config.h` | added | 94 | 0 | 94 |
| `src/common/options/global.yaml.in` | modified | 109 | 0 | 109 |
| `src/common/rdma_token.cc` | added | 176 | 0 | 176 |
| `src/common/rdma_token.h` | added | 104 | 0 | 104 |
| `src/test/common/CMakeLists.txt` | modified | 14 | 0 | 14 |
| `src/test/common/test_oob_gid.cc` | added | 78 | 0 | 78 |
| `src/test/common/test_rdma_token.cc` | added | 570 | 0 | 570 |

## 3. build: add ofi-rma and WITH_OOB_OFI

- Commit: [`614d996eff436e5a1d17082b370081b95f72396f`](https://github.com/mmgaggle/ceph/commit/614d996eff436e5a1d17082b370081b95f72396f)
- Author: Kyle Bader, 2026-10-17T12:00:00Z
- Files: 20, +193 / -7, 200 changed lines

| File | Status | + | - | Changed |
|---|---|---:|---:|---:|
| `.gitmodules` | modified | 3 | 0 | 3 |
| `CMakeLists.txt` | modified | 33 | 0 | 33 |
| `COPYING` | modified | 4 | 0 | 4 |
| `Dockerfile.build` | modified | 2 | 0 | 2 |
| `ceph.spec.in` | modified | 8 | 0 | 8 |
| `debian/control` | modified | 1 | 0 | 1 |
| `debian/copyright` | modified | 4 | 0 | 4 |
| `debian/rules` | modified | 3 | 0 | 3 |
| `install-deps.sh` | modified | 17 | 0 | 17 |
| `src/CMakeLists.txt` | modified | 33 | 0 | 33 |
| `src/common/ofi_rma.h` | added | 17 | 0 | 17 |
| `src/common/ofi_rma_fwd.h` | added | 9 | 0 | 9 |
| `src/common/rdma_token.cc` | modified | 5 | 0 | 5 |
| `src/common/rdma_token.h` | modified | 7 | 5 | 12 |
| `src/include/config-h.in.cmake` | modified | 3 | 0 | 3 |
| `src/ofi-rma` | added | 1 | 0 | 1 |
| `src/script/build-with-container.py` | modified | 22 | 1 | 23 |
| `src/script/run-make.sh` | modified | 7 | 0 | 7 |
| `src/test/common/CMakeLists.txt` | modified | 12 | 0 | 12 |
| `src/test/common/test_rdma_token.cc` | modified | 2 | 1 | 3 |

## 4. osd,osdc,librados,messages,mon: delivery descriptors for out-of-band reads and writes

- Commit: [`2646341206aed465ad488fcd7378f811ff02e435`](https://github.com/mmgaggle/ceph/commit/2646341206aed465ad488fcd7378f811ff02e435)
- Author: Kyle Bader, 2026-10-17T12:00:00Z
- Files: 35, +3914 / -19, 3933 changed lines

| File | Status | + | - | Changed |
|---|---|---:|---:|---:|
| `doc/rados/operations/health-checks.rst` | modified | 23 | 0 | 23 |
| `doc/rados/operations/pools.rst` | modified | 20 | 0 | 20 |
| `qa/standalone/mon/osd-pool-create.sh` | modified | 30 | 0 | 30 |
| `qa/workunits/cephtool/test.sh` | modified | 14 | 0 | 14 |
| `src/common/rdma_token.cc` | modified | 128 | 0 | 128 |
| `src/common/rdma_token.h` | modified | 379 | 0 | 379 |
| `src/crimson/osd/osd_operations/client_request.cc` | modified | 46 | 0 | 46 |
| `src/include/rados/librados.hpp` | modified | 185 | 0 | 185 |
| `src/librados/RadosClient.cc` | modified | 40 | 0 | 40 |
| `src/librados/RadosClient.h` | modified | 2 | 0 | 2 |
| `src/librados/librados_cxx.cc` | modified | 116 | 0 | 116 |
| `src/librados/rdma_result.h` | added | 28 | 0 | 28 |
| `src/messages/MOSDOp.h` | modified | 52 | 0 | 52 |
| `src/messages/MOSDOpReply.h` | modified | 22 | 0 | 22 |
| `src/mon/MonCommands.h` | modified | 4 | 0 | 4 |
| `src/mon/OSDMonitor.cc` | modified | 38 | 1 | 39 |
| `src/osd/OSD.cc` | modified | 15 | 2 | 17 |
| `src/osd/OSD.h` | modified | 4 | 1 | 5 |
| `src/osd/OSDMap.cc` | modified | 23 | 0 | 23 |
| `src/osd/PrimaryLogPG.cc` | modified | 42 | 2 | 44 |
| `src/osd/oob_xfer.h` | added | 43 | 0 | 43 |
| `src/osd/osd_types.cc` | modified | 5 | 1 | 6 |
| `src/osd/osd_types.h` | modified | 109 | 0 | 109 |
| `src/osdc/Objecter.cc` | modified | 261 | 6 | 267 |
| `src/osdc/Objecter.h` | modified | 177 | 1 | 178 |
| `src/osdc/SplitOp.cc` | modified | 194 | 5 | 199 |
| `src/osdc/SplitOp.h` | modified | 36 | 0 | 36 |
| `src/test/common/test_rdma_token.cc` | modified | 53 | 0 | 53 |
| `src/test/librados/librados.cc` | modified | 73 | 0 | 73 |
| `src/test/librados/misc_cxx.cc` | modified | 334 | 0 | 334 |
| `src/test/osd/TestOSDMap.cc` | modified | 34 | 0 | 34 |
| `src/test/osd/types.cc` | modified | 93 | 0 | 93 |
| `src/test/osdc/CMakeLists.txt` | modified | 7 | 0 | 7 |
| `src/test/osdc/test_rdma_delivery.cc` | added | 1279 | 0 | 1279 |
| `src/tools/ceph-dencoder/common_types.h` | modified | 5 | 0 | 5 |

## 5. osd: deliver reads out of band

- Commit: [`3496d657c90db3256ab6d4b23bb8c5dfbb043cc5`](https://github.com/mmgaggle/ceph/commit/3496d657c90db3256ab6d4b23bb8c5dfbb043cc5)
- Author: Kyle Bader, 2026-10-17T12:00:00Z
- Files: 68, +13461 / -66, 13527 changed lines

| File | Status | + | - | Changed |
|---|---|---:|---:|---:|
| `CMakeLists.txt` | modified | 12 | 3 | 15 |
| `doc/rados/operations/pools.rst` | modified | 1 | 1 | 2 |
| `qa/standalone/osd/osd-oob-async.sh` | added | 966 | 0 | 966 |
| `qa/standalone/osd/osd-oob-resend.sh` | added | 158 | 0 | 158 |
| `src/ceph_osd.cc` | modified | 26 | 0 | 26 |
| `src/common/oob_config.cc` | modified | 163 | 0 | 163 |
| `src/common/oob_config.h` | modified | 87 | 0 | 87 |
| `src/common/options/global.yaml.in` | modified | 55 | 6 | 61 |
| `src/common/options/osd.yaml.in` | modified | 201 | 1 | 202 |
| `src/common/rdma_dc_target.h` | added | 188 | 0 | 188 |
| `src/common/rdma_token.cc` | modified | 17 | 0 | 17 |
| `src/common/rdma_token.h` | modified | 11 | 0 | 11 |
| `src/extblkdev/ExtBlkDevPlugin.cc` | modified | 19 | 0 | 19 |
| `src/extblkdev/ExtBlkDevPlugin.h` | modified | 4 | 0 | 4 |
| `src/global/global_init.cc` | modified | 26 | 3 | 29 |
| `src/include/config-h.in.cmake` | modified | 6 | 1 | 7 |
| `src/include/rados/librados.hpp` | modified | 5 | 4 | 9 |
| `src/mon/PGMap.cc` | modified | 14 | 1 | 15 |
| `src/osd/CMakeLists.txt` | modified | 18 | 0 | 18 |
| `src/osd/ECBackend.cc` | modified | 176 | 1 | 177 |
| `src/osd/ECBackend.h` | modified | 20 | 0 | 20 |
| `src/osd/ECCommon.cc` | modified | 62 | 3 | 65 |
| `src/osd/ECCommon.h` | modified | 69 | 1 | 70 |
| `src/osd/ECListener.h` | modified | 31 | 0 | 31 |
| `src/osd/ECMsgTypes.cc` | modified | 94 | 15 | 109 |
| `src/osd/ECMsgTypes.h` | modified | 26 | 2 | 28 |
| `src/osd/ECSwitch.h` | modified | 4 | 0 | 4 |
| `src/osd/OSD.cc` | modified | 364 | 4 | 368 |
| `src/osd/OSD.h` | modified | 74 | 0 | 74 |
| `src/osd/OpRequest.cc` | modified | 10 | 0 | 10 |
| `src/osd/OpRequest.h` | modified | 18 | 0 | 18 |
| `src/osd/PG.h` | modified | 6 | 0 | 6 |
| `src/osd/PGBackend.h` | modified | 6 | 0 | 6 |
| `src/osd/PrimaryLogPG.cc` | modified | 429 | 15 | 444 |
| `src/osd/PrimaryLogPG.h` | modified | 92 | 0 | 92 |
| `src/osd/ec_gather.h` | added | 98 | 0 | 98 |
| `src/osd/oob_abandoned.h` | added | 112 | 0 | 112 |
| `src/osd/oob_executor.h` | added | 160 | 0 | 160 |
| `src/osd/oob_placement.cc` | added | 156 | 0 | 156 |
| `src/osd/oob_placement.h` | added | 116 | 0 | 116 |
| `src/osd/oob_read_delivery.cc` | added | 388 | 0 | 388 |
| `src/osd/oob_read_delivery.h` | added | 506 | 0 | 506 |
| `src/osd/oob_xfer.cc` | added | 349 | 0 | 349 |
| `src/osd/oob_xfer.h` | modified | 218 | 2 | 220 |
| `src/osd/osd_cuobj.cc` | added | 821 | 0 | 821 |
| `src/osd/osd_cuobj.h` | added | 244 | 0 | 244 |
| `src/osd/osd_dc_target.cc` | added | 96 | 0 | 96 |
| `src/osd/osd_dc_target.h` | added | 55 | 0 | 55 |
| `src/osd/osd_ofi.cc` | added | 504 | 0 | 504 |
| `src/osd/osd_ofi.h` | added | 127 | 0 | 127 |
| `src/osd/osd_types.h` | modified | 2 | 2 | 4 |
| `src/osd/scheduler/OpSchedulerItem.cc` | modified | 12 | 0 | 12 |
| `src/osd/scheduler/OpSchedulerItem.h` | modified | 35 | 0 | 35 |
| `src/test/common/CMakeLists.txt` | modified | 10 | 0 | 10 |
| `src/test/common/test_oob_caps.cc` | added | 399 | 0 | 399 |
| `src/test/common/test_rdma_token.cc` | modified | 81 | 0 | 81 |
| `src/test/osd/CMakeLists.txt` | modified | 59 | 0 | 59 |
| `src/test/osd/MockMessenger.h` | modified | 11 | 0 | 11 |
| `src/test/osd/MockPGBackendListener.h` | modified | 12 | 0 | 12 |
| `src/test/osd/TestBackendBasics.cc` | modified | 477 | 0 | 477 |
| `src/test/osd/ceph_test_osd_oob_read.cc` | added | 374 | 0 | 374 |
| `src/test/osd/test_ec_gather.cc` | added | 841 | 0 | 841 |
| `src/test/osd/test_oob_abandoned.cc` | added | 232 | 0 | 232 |
| `src/test/osd/test_oob_placement.cc` | added | 359 | 0 | 359 |
| `src/test/osd/test_oob_read_delivery.cc` | added | 1911 | 0 | 1911 |
| `src/test/osd/test_oob_xfer.cc` | added | 875 | 0 | 875 |
| `src/test/osd/test_osd_ofi.cc` | added | 362 | 0 | 362 |
| `src/tools/ceph-dencoder/osd_types.h` | modified | 1 | 1 | 2 |

## 6. osd: pull a write's payload out of client memory

- Commit: [`4c9c3e668f2dbc3f1a52642baa76f455b0193063`](https://github.com/mmgaggle/ceph/commit/4c9c3e668f2dbc3f1a52642baa76f455b0193063)
- Author: Kyle Bader, 2026-10-17T12:00:00Z
- Files: 33, +5780 / -107, 5887 changed lines

| File | Status | + | - | Changed |
|---|---|---:|---:|---:|
| `doc/rados/operations/pools.rst` | modified | 2 | 2 | 4 |
| `qa/standalone/osd/osd-oob-async.sh` | modified | 830 | 4 | 834 |
| `src/common/options/osd.yaml.in` | modified | 19 | 16 | 35 |
| `src/messages/MOSDOp.h` | modified | 154 | 0 | 154 |
| `src/osd/CMakeLists.txt` | modified | 4 | 0 | 4 |
| `src/osd/OSD.cc` | modified | 54 | 4 | 58 |
| `src/osd/OSD.h` | modified | 20 | 0 | 20 |
| `src/osd/OpRequest.cc` | modified | 46 | 0 | 46 |
| `src/osd/OpRequest.h` | modified | 28 | 0 | 28 |
| `src/osd/PG.h` | modified | 4 | 0 | 4 |
| `src/osd/PrimaryLogPG.cc` | modified | 533 | 42 | 575 |
| `src/osd/PrimaryLogPG.h` | modified | 91 | 0 | 91 |
| `src/osd/oob_executor.h` | modified | 32 | 0 | 32 |
| `src/osd/oob_placement.h` | modified | 7 | 5 | 12 |
| `src/osd/oob_pull.cc` | added | 643 | 0 | 643 |
| `src/osd/oob_pull.h` | added | 452 | 0 | 452 |
| `src/osd/oob_xfer.cc` | modified | 9 | 4 | 13 |
| `src/osd/oob_xfer.h` | modified | 22 | 9 | 31 |
| `src/osd/osd_cuobj.cc` | modified | 17 | 0 | 17 |
| `src/osd/osd_cuobj.h` | modified | 15 | 3 | 18 |
| `src/osd/osd_ofi.cc` | modified | 73 | 0 | 73 |
| `src/osd/osd_ofi.h` | modified | 19 | 0 | 19 |
| `src/osd/scheduler/OpSchedulerItem.cc` | modified | 10 | 0 | 10 |
| `src/osd/scheduler/OpSchedulerItem.h` | modified | 37 | 0 | 37 |
| `src/osdc/Objecter.cc` | modified | 9 | 0 | 9 |
| `src/test/librados/misc_cxx.cc` | modified | 86 | 0 | 86 |
| `src/test/osd/CMakeLists.txt` | modified | 12 | 2 | 14 |
| `src/test/osd/ceph_test_osd_oob_read.cc` | modified | 255 | 7 | 262 |
| `src/test/osd/test_oob_placement.cc` | modified | 2 | 2 | 4 |
| `src/test/osd/test_oob_pull.cc` | added | 2002 | 0 | 2002 |
| `src/test/osd/test_oob_xfer.cc` | modified | 11 | 3 | 14 |
| `src/test/osd/test_osd_ofi.cc` | modified | 66 | 1 | 67 |
| `src/test/osdc/test_rdma_delivery.cc` | modified | 216 | 3 | 219 |

## 7. rgw: S3 over RDMA with OSD-direct GET and PUT

- Commit: [`19edd3aec9ee71772f4127af3ac16da5d43adc84`](https://github.com/mmgaggle/ceph/commit/19edd3aec9ee71772f4127af3ac16da5d43adc84)
- Author: Kyle Bader, 2026-10-17T12:00:00Z
- Files: 58, +8533 / -488, 9021 changed lines

| File | Status | + | - | Changed |
|---|---|---:|---:|---:|
| `PendingReleaseNotes` | modified | 47 | 0 | 47 |
| `doc/rados/operations/pools.rst` | modified | 1 | 1 | 2 |
| `doc/radosgw/index.rst` | modified | 1 | 0 | 1 |
| `doc/radosgw/s3-rdma.rst` | added | 2590 | 0 | 2590 |
| `src/common/oob_config.cc` | modified | 7 | 0 | 7 |
| `src/common/oob_config.h` | modified | 4 | 0 | 4 |
| `src/common/options/global.yaml.in` | modified | 4 | 2 | 6 |
| `src/common/options/osd.yaml.in` | modified | 3 | 2 | 5 |
| `src/common/options/rgw.yaml.in` | modified | 55 | 0 | 55 |
| `src/osd/oob_xfer.cc` | modified | 1 | 1 | 2 |
| `src/osd/osd_cuobj.cc` | modified | 2 | 2 | 4 |
| `src/rgw/CMakeLists.txt` | modified | 3 | 0 | 3 |
| `src/rgw/driver/d4n/rgw_sal_d4n.h` | modified | 8 | 0 | 8 |
| `src/rgw/driver/rados/rgw_etag_verifier.cc` | modified | 11 | 1 | 12 |
| `src/rgw/driver/rados/rgw_etag_verifier.h` | modified | 10 | 1 | 11 |
| `src/rgw/driver/rados/rgw_putobj_processor.cc` | modified | 105 | 0 | 105 |
| `src/rgw/driver/rados/rgw_putobj_processor.h` | modified | 24 | 4 | 28 |
| `src/rgw/driver/rados/rgw_rados.cc` | modified | 172 | 3 | 175 |
| `src/rgw/driver/rados/rgw_rados.h` | modified | 25 | 0 | 25 |
| `src/rgw/driver/rados/rgw_sal_rados.cc` | modified | 21 | 1 | 22 |
| `src/rgw/driver/rados/rgw_sal_rados.h` | modified | 5 | 0 | 5 |
| `src/rgw/rgw_appmain.cc` | modified | 33 | 7 | 40 |
| `src/rgw/rgw_cksum.cc` | modified | 18 | 10 | 28 |
| `src/rgw/rgw_cksum.h` | modified | 7 | 0 | 7 |
| `src/rgw/rgw_cuobj.cc` | modified | 135 | 110 | 245 |
| `src/rgw/rgw_cuobj.h` | modified | 29 | 6 | 35 |
| `src/rgw/rgw_etag.h` | added | 36 | 0 | 36 |
| `src/rgw/rgw_log.cc` | modified | 18 | 9 | 27 |
| `src/rgw/rgw_main.h` | modified | 4 | 0 | 4 |
| `src/rgw/rgw_op.cc` | modified | 875 | 22 | 897 |
| `src/rgw/rgw_op.h` | modified | 122 | 0 | 122 |
| `src/rgw/rgw_perf_counters.cc` | modified | 5 | 0 | 5 |
| `src/rgw/rgw_perf_counters.h` | modified | 2 | 0 | 2 |
| `src/rgw/rgw_process.cc` | modified | 14 | 0 | 14 |
| `src/rgw/rgw_rdma_cksum.cc` | added | 102 | 0 | 102 |
| `src/rgw/rgw_rdma_cksum.h` | added | 129 | 0 | 129 |
| `src/rgw/rgw_rdma_fence.h` | added | 229 | 0 | 229 |
| `src/rgw/rgw_rest_s3.cc` | modified | 121 | 123 | 244 |
| `src/rgw/rgw_rest_s3.h` | modified | 4 | 11 | 15 |
| `src/rgw/rgw_rest_swift.cc` | modified | 7 | 0 | 7 |
| `src/rgw/rgw_sal.h` | modified | 73 | 0 | 73 |
| `src/rgw/rgw_sal_filter.cc` | modified | 27 | 1 | 28 |
| `src/rgw/rgw_sal_filter.h` | modified | 6 | 0 | 6 |
| `src/test/librados/misc_cxx.cc` | modified | 4 | 3 | 7 |
| `src/test/rgw/CMakeLists.txt` | modified | 56 | 0 | 56 |
| `src/test/rgw/ofi/ofi_s3_cksum.h` | added | 103 | 0 | 103 |
| `src/test/rgw/ofi/ofi_s3_get.cc` | added | 258 | 0 | 258 |
| `src/test/rgw/ofi/ofi_s3_put.cc` | added | 363 | 0 | 363 |
| `src/test/rgw/ofi/ofi_s3_sigv4.h` | added | 255 | 0 | 255 |
| `src/test/rgw/ofi/test_ofi_s3_sigv4.cc` | added | 126 | 0 | 126 |
| `src/test/rgw/test_rgw_cksum.cc` | modified | 153 | 0 | 153 |
| `src/test/rgw/test_rgw_cuobj.cc` | modified | 110 | 58 | 168 |
| `src/test/rgw/test_rgw_cuobj_get.cc` | modified | 183 | 96 | 279 |
| `src/test/rgw/test_rgw_cuobj_put.cc` | modified | 69 | 14 | 83 |
| `src/test/rgw/test_rgw_etag_verifier.cc` | added | 88 | 0 | 88 |
| `src/test/rgw/test_rgw_rdma_fence.cc` | added | 398 | 0 | 398 |
| `src/test/rgw/test_rgw_rdma_get.cc` | added | 1041 | 0 | 1041 |
| `src/test/rgw/test_rgw_sal_filter_rdma.cc` | added | 231 | 0 | 231 |

## 8. os/bluestore,osd: read straight into the out-of-band arena

- Commit: [`7217a61225feddc1d39275001b064a9401fa6d64`](https://github.com/mmgaggle/ceph/commit/7217a61225feddc1d39275001b064a9401fa6d64)
- Author: Kyle Bader, 2026-10-17T12:00:00Z
- Files: 41, +3634 / -235, 3869 changed lines

| File | Status | + | - | Changed |
|---|---|---:|---:|---:|
| `ceph.spec.in` | modified | 1 | 0 | 1 |
| `debian/ceph-test.install` | modified | 1 | 0 | 1 |
| `doc/radosgw/s3-rdma.rst` | modified | 36 | 2 | 38 |
| `qa/standalone/osd/osd-oob-copies.sh` | added | 474 | 0 | 474 |
| `src/blk/BlockDevice.h` | modified | 21 | 0 | 21 |
| `src/blk/kernel/KernelDevice.cc` | modified | 48 | 0 | 48 |
| `src/blk/kernel/KernelDevice.h` | modified | 4 | 0 | 4 |
| `src/common/oob_arena.cc` | modified | 50 | 0 | 50 |
| `src/common/oob_arena.h` | modified | 32 | 2 | 34 |
| `src/common/options/osd.yaml.in` | modified | 37 | 0 | 37 |
| `src/os/ObjectStore.h` | modified | 72 | 0 | 72 |
| `src/os/bluestore/BlueStore.cc` | modified | 567 | 168 | 735 |
| `src/os/bluestore/BlueStore.h` | modified | 131 | 0 | 131 |
| `src/osd/ECBackend.cc` | modified | 126 | 8 | 134 |
| `src/osd/ECBackend.h` | modified | 28 | 1 | 29 |
| `src/osd/ECCommon.cc` | modified | 7 | 3 | 10 |
| `src/osd/ECCommon.h` | modified | 10 | 2 | 12 |
| `src/osd/ECListener.h` | modified | 13 | 0 | 13 |
| `src/osd/ECSwitch.h` | modified | 14 | 2 | 16 |
| `src/osd/OSD.cc` | modified | 3 | 0 | 3 |
| `src/osd/OSD.h` | modified | 8 | 0 | 8 |
| `src/osd/PGBackend.h` | modified | 17 | 1 | 18 |
| `src/osd/PrimaryLogPG.cc` | modified | 186 | 6 | 192 |
| `src/osd/PrimaryLogPG.h` | modified | 30 | 0 | 30 |
| `src/osd/ReplicatedBackend.cc` | modified | 14 | 1 | 15 |
| `src/osd/ReplicatedBackend.h` | modified | 10 | 1 | 11 |
| `src/osd/ec_gather.h` | modified | 17 | 2 | 19 |
| `src/osd/oob_direct_read.h` | added | 132 | 0 | 132 |
| `src/osd/oob_direct_read_cacher.h` | added | 64 | 0 | 64 |
| `src/osd/oob_executor.h` | modified | 6 | 0 | 6 |
| `src/osd/osd_ofi.cc` | modified | 161 | 6 | 167 |
| `src/osd/osd_ofi.h` | modified | 5 | 0 | 5 |
| `src/test/common/test_rdma_token.cc` | modified | 54 | 0 | 54 |
| `src/test/objectstore/store_test.cc` | modified | 454 | 0 | 454 |
| `src/test/osd/CMakeLists.txt` | modified | 14 | 0 | 14 |
| `src/test/osd/MockPGBackend.h` | modified | 2 | 1 | 3 |
| `src/test/osd/ceph_test_osd_oob_read.cc` | modified | 21 | 16 | 37 |
| `src/test/osd/copycount.c` | added | 382 | 0 | 382 |
| `src/test/osd/test_ec_gather.cc` | modified | 66 | 0 | 66 |
| `src/test/osd/test_oob_read_delivery.cc` | modified | 156 | 1 | 157 |
| `src/test/osd/test_osd_ofi.cc` | modified | 160 | 12 | 172 |

## 9. rgw: serve S3 over RDMA to RC clients

- Commit: [`8ca843315ffbce17151b82a643e493e7cc013fee`](https://github.com/mmgaggle/ceph/commit/8ca843315ffbce17151b82a643e493e7cc013fee)
- Author: Kyle Bader, 2026-10-17T12:00:00Z
- Files: 45, +8082 / -153, 8235 changed lines

| File | Status | + | - | Changed |
|---|---|---:|---:|---:|
| `CMakeLists.txt` | modified | 15 | 3 | 18 |
| `PendingReleaseNotes` | modified | 11 | 4 | 15 |
| `doc/radosgw/s3-rdma.rst` | modified | 482 | 64 | 546 |
| `src/common/oob_config.cc` | modified | 54 | 0 | 54 |
| `src/common/oob_config.h` | modified | 18 | 0 | 18 |
| `src/common/options/global.yaml.in` | modified | 8 | 5 | 13 |
| `src/common/options/rgw.yaml.in` | modified | 143 | 4 | 147 |
| `src/common/rdma_dc_target.h` | modified | 3 | 2 | 5 |
| `src/common/rdma_token.cc` | modified | 6 | 1 | 7 |
| `src/common/rdma_token.h` | modified | 5 | 3 | 8 |
| `src/include/config-h.in.cmake` | modified | 6 | 0 | 6 |
| `src/osd/osd_dc_target.h` | modified | 2 | 1 | 3 |
| `src/rgw/CMakeLists.txt` | modified | 35 | 0 | 35 |
| `src/rgw/rgw_appmain.cc` | modified | 68 | 12 | 80 |
| `src/rgw/rgw_asio_frontend.cc` | modified | 34 | 0 | 34 |
| `src/rgw/rgw_log.cc` | modified | 1 | 1 | 2 |
| `src/rgw/rgw_main.cc` | modified | 8 | 0 | 8 |
| `src/rgw/rgw_main.h` | modified | 2 | 2 | 4 |
| `src/rgw/rgw_op.cc` | modified | 92 | 26 | 118 |
| `src/rgw/rgw_op.h` | modified | 37 | 5 | 42 |
| `src/rgw/rgw_process.cc` | modified | 5 | 3 | 8 |
| `src/rgw/rgw_ratelimit.h` | modified | 13 | 6 | 19 |
| `src/rgw/rgw_rdma_cksum.cc` | modified | 16 | 0 | 16 |
| `src/rgw/rgw_rdma_cksum.h` | modified | 4 | 0 | 4 |
| `src/rgw/rgw_rdma_dc_target.cc` | added | 57 | 0 | 57 |
| `src/rgw/rgw_rdma_dc_target.h` | added | 62 | 0 | 62 |
| `src/rgw/rgw_rdma_fence.h` | modified | 1 | 1 | 2 |
| `src/rgw/rgw_rdma_rc_session.cc` | added | 1286 | 0 | 1286 |
| `src/rgw/rgw_rdma_rc_session.h` | added | 583 | 0 | 583 |
| `src/rgw/rgw_rdma_rc_transport.cc` | added | 696 | 0 | 696 |
| `src/rgw/rgw_rdma_rc_transport.h` | added | 248 | 0 | 248 |
| `src/rgw/rgw_rdma_rc_wire.cc` | added | 469 | 0 | 469 |
| `src/rgw/rgw_rdma_rc_wire.h` | added | 278 | 0 | 278 |
| `src/rgw/rgw_rest_rdma_rc.cc` | added | 1141 | 0 | 1141 |
| `src/rgw/rgw_rest_rdma_rc.h` | added | 37 | 0 | 37 |
| `src/rgw/rgw_rest_s3.h` | modified | 2 | 0 | 2 |
| `src/test/common/test_oob_caps.cc` | modified | 91 | 1 | 92 |
| `src/test/common/test_rdma_token.cc` | modified | 8 | 3 | 11 |
| `src/test/rgw/CMakeLists.txt` | modified | 14 | 0 | 14 |
| `src/test/rgw/test_rgw_cksum.cc` | modified | 3 | 3 | 6 |
| `src/test/rgw/test_rgw_ratelimit.cc` | modified | 82 | 0 | 82 |
| `src/test/rgw/test_rgw_rdma_fence.cc` | modified | 27 | 0 | 27 |
| `src/test/rgw/test_rgw_rdma_get.cc` | modified | 89 | 3 | 92 |
| `src/test/rgw/test_rgw_rdma_rc_session.cc` | added | 922 | 0 | 922 |
| `src/test/rgw/test_rgw_rdma_rc_wire.cc` | added | 918 | 0 | 918 |

## 10. qa: S3 over RDMA workunits and suites

- Commit: [`138e516b07a67f41d5a3705e38b2545d9819cf2d`](https://github.com/mmgaggle/ceph/commit/138e516b07a67f41d5a3705e38b2545d9819cf2d)
- Author: Kyle Bader, 2026-10-17T12:00:00Z
- Files: 155, +6059 / -6, 6065 changed lines

| File | Status | + | - | Changed |
|---|---|---:|---:|---:|
| `doc/radosgw/s3-rdma.rst` | modified | 114 | 0 | 114 |
| `qa/rgw_oob/.qa` | added | 1 | 0 | 1 |
| `qa/rgw_oob/ceph.yaml` | added | 18 | 0 | 18 |
| `qa/rgw_oob/direct-read/$` | added | 0 | 0 | 0 |
| `qa/rgw_oob/direct-read/cached.yaml` | added | 6 | 0 | 6 |
| `qa/rgw_oob/direct-read/nocache.yaml` | added | 6 | 0 | 6 |
| `qa/rgw_oob/direct-read/off.yaml` | added | 6 | 0 | 6 |
| `qa/rgw_oob/distro/$` | added | 0 | 0 | 0 |
| `qa/rgw_oob/distro/.qa` | added | 1 | 0 | 1 |
| `qa/rgw_oob/distro/centos_9.stream.yaml` | added | 1 | 0 | 1 |
| `qa/rgw_oob/install.yaml` | added | 15 | 0 | 15 |
| `qa/rgw_oob/pool/ec-2-1.yaml` | added | 17 | 0 | 17 |
| `qa/rgw_oob/pool/ec-4-2.yaml` | added | 17 | 0 | 17 |
| `qa/rgw_oob/pool/replicated.yaml` | added | 3 | 0 | 3 |
| `qa/rgw_oob/read-policy/balance.yaml` | added | 7 | 0 | 7 |
| `qa/rgw_oob/read-policy/primary.yaml` | added | 6 | 0 | 6 |
| `qa/rgw_oob/transport/rnic-cluster.yaml` | added | 14 | 0 | 14 |
| `qa/rgw_oob/transport/rnic.yaml` | added | 16 | 0 | 16 |
| `qa/rgw_oob/transport/rxe-cluster.yaml` | added | 18 | 0 | 18 |
| `qa/rgw_oob/transport/rxe.yaml` | added | 19 | 0 | 19 |
| `qa/rgw_oob/transport/tcp-cluster.yaml` | added | 10 | 0 | 10 |
| `qa/rgw_oob/transport/tcp.yaml` | added | 10 | 0 | 10 |
| `qa/suites/rgw/s3-oob-rnic/%` | added | 0 | 0 | 0 |
| `qa/suites/rgw/s3-oob-rnic/.qa` | added | 1 | 0 | 1 |
| `qa/suites/rgw/s3-oob-rnic/0-install.yaml` | added | 1 | 0 | 1 |
| `qa/suites/rgw/s3-oob-rnic/1-transport/.qa` | added | 1 | 0 | 1 |
| `qa/suites/rgw/s3-oob-rnic/1-transport/rnic-cluster.yaml` | added | 1 | 0 | 1 |
| `qa/suites/rgw/s3-oob-rnic/1-transport/rnic.yaml` | added | 1 | 0 | 1 |
| `qa/suites/rgw/s3-oob-rnic/2-ceph.yaml` | added | 1 | 0 | 1 |
| `qa/suites/rgw/s3-oob-rnic/3-workload.yaml` | added | 1 | 0 | 1 |
| `qa/suites/rgw/s3-oob-rnic/4-elbencho.yaml` | added | 9 | 0 | 9 |
| `qa/suites/rgw/s3-oob-rnic/clusters` | added | 1 | 0 | 1 |
| `qa/suites/rgw/s3-oob-rnic/direct-read` | added | 1 | 0 | 1 |
| `qa/suites/rgw/s3-oob-rnic/distro` | added | 1 | 0 | 1 |
| `qa/suites/rgw/s3-oob-rnic/frontend` | added | 1 | 0 | 1 |
| `qa/suites/rgw/s3-oob-rnic/ignore-pg-availability.yaml` | added | 1 | 0 | 1 |
| `qa/suites/rgw/s3-oob-rnic/objectstore` | added | 1 | 0 | 1 |
| `qa/suites/rgw/s3-oob-rnic/pool` | added | 1 | 0 | 1 |
| `qa/suites/rgw/s3-oob-rnic/read-policy` | added | 1 | 0 | 1 |
| `qa/suites/rgw/s3-oob-standalone/%` | added | 0 | 0 | 0 |
| `qa/suites/rgw/s3-oob-standalone/.qa` | added | 1 | 0 | 1 |
| `qa/suites/rgw/s3-oob-standalone/0-install.yaml` | added | 1 | 0 | 1 |
| `qa/suites/rgw/s3-oob-standalone/1-workload.yaml` | added | 27 | 0 | 27 |
| `qa/suites/rgw/s3-oob-standalone/distro` | added | 1 | 0 | 1 |
| `qa/suites/rgw/s3-oob-thrash/%` | added | 0 | 0 | 0 |
| `qa/suites/rgw/s3-oob-thrash/.qa` | added | 1 | 0 | 1 |
| `qa/suites/rgw/s3-oob-thrash/0-install.yaml` | added | 1 | 0 | 1 |
| `qa/suites/rgw/s3-oob-thrash/1-transport/.qa` | added | 1 | 0 | 1 |
| `qa/suites/rgw/s3-oob-thrash/1-transport/rxe-cluster.yaml` | added | 1 | 0 | 1 |
| `qa/suites/rgw/s3-oob-thrash/1-transport/tcp-cluster.yaml` | added | 1 | 0 | 1 |
| `qa/suites/rgw/s3-oob-thrash/2-ceph.yaml` | added | 1 | 0 | 1 |
| `qa/suites/rgw/s3-oob-thrash/3-thrasher/.qa` | added | 1 | 0 | 1 |
| `qa/suites/rgw/s3-oob-thrash/3-thrasher/careful.yaml` | added | 19 | 0 | 19 |
| `qa/suites/rgw/s3-oob-thrash/3-thrasher/default.yaml` | added | 13 | 0 | 13 |
| `qa/suites/rgw/s3-oob-thrash/3-thrasher/pggrow.yaml` | added | 16 | 0 | 16 |
| `qa/suites/rgw/s3-oob-thrash/4-faults/$` | added | 0 | 0 | 0 |
| `qa/suites/rgw/s3-oob-thrash/4-faults/.qa` | added | 1 | 0 | 1 |
| `qa/suites/rgw/s3-oob-thrash/4-faults/delivery.yaml` | added | 36 | 0 | 36 |
| `qa/suites/rgw/s3-oob-thrash/4-faults/network.yaml` | added | 26 | 0 | 26 |
| `qa/suites/rgw/s3-oob-thrash/5-workload.yaml` | added | 32 | 0 | 32 |
| `qa/suites/rgw/s3-oob-thrash/clusters/.qa` | added | 1 | 0 | 1 |
| `qa/suites/rgw/s3-oob-thrash/clusters/fixed-2.yaml` | added | 1 | 0 | 1 |
| `qa/suites/rgw/s3-oob-thrash/direct-read` | added | 1 | 0 | 1 |
| `qa/suites/rgw/s3-oob-thrash/distro` | added | 1 | 0 | 1 |
| `qa/suites/rgw/s3-oob-thrash/frontend` | added | 1 | 0 | 1 |
| `qa/suites/rgw/s3-oob-thrash/ignore-pg-availability.yaml` | added | 1 | 0 | 1 |
| `qa/suites/rgw/s3-oob-thrash/objectstore` | added | 1 | 0 | 1 |
| `qa/suites/rgw/s3-oob-thrash/pool` | added | 1 | 0 | 1 |
| `qa/suites/rgw/s3-oob-thrash/thrashosds-health.yaml` | added | 1 | 0 | 1 |
| `qa/suites/rgw/s3-oob-uet-ernic/%` | added | 0 | 0 | 0 |
| `qa/suites/rgw/s3-oob-uet-ernic/.qa` | added | 1 | 0 | 1 |
| `qa/suites/rgw/s3-oob-uet-ernic/0-distro/.qa` | added | 1 | 0 | 1 |
| `qa/suites/rgw/s3-oob-uet-ernic/0-distro/ubuntu_26.04.yaml` | added | 1 | 0 | 1 |
| `qa/suites/rgw/s3-oob-uet-ernic/1-cluster/.qa` | added | 1 | 0 | 1 |
| `qa/suites/rgw/s3-oob-uet-ernic/1-cluster/ernic-5-nodes.yaml` | added | 23 | 0 | 23 |
| `qa/suites/rgw/s3-oob-uet-ernic/2-security/.qa` | added | 1 | 0 | 1 |
| `qa/suites/rgw/s3-oob-uet-ernic/2-security/cluster.yaml` | added | 7 | 0 | 7 |
| `qa/suites/rgw/s3-oob-uet-ernic/2-security/none.yaml` | added | 4 | 0 | 4 |
| `qa/suites/rgw/s3-oob-uet-ernic/3-pds/.qa` | added | 1 | 0 | 1 |
| `qa/suites/rgw/s3-oob-uet-ernic/3-pds/rud.yaml` | added | 6 | 0 | 6 |
| `qa/suites/rgw/s3-oob-uet-ernic/3-pds/rudi.yaml` | added | 5 | 0 | 5 |
| `qa/suites/rgw/s3-oob-uet-ernic/4-install.yaml` | added | 29 | 0 | 29 |
| `qa/suites/rgw/s3-oob-uet-ernic/5-workload/.qa` | added | 1 | 0 | 1 |
| `qa/suites/rgw/s3-oob-uet-ernic/5-workload/get.yaml` | added | 14 | 0 | 14 |
| `qa/suites/rgw/s3-oob-uet-ernic/5-workload/put.yaml` | added | 12 | 0 | 12 |
| `qa/suites/rgw/s3-oob-uet-ernic/5-workload/soak.yaml` | added | 13 | 0 | 13 |
| `qa/suites/rgw/s3-oob-uet-ernic/ignore-pg-availability.yaml` | added | 1 | 0 | 1 |
| `qa/suites/rgw/s3-oob-uet-ernic/overrides.yaml` | added | 32 | 0 | 32 |
| `qa/suites/rgw/s3-oob-uet-host/%` | added | 0 | 0 | 0 |
| `qa/suites/rgw/s3-oob-uet-host/.qa` | added | 1 | 0 | 1 |
| `qa/suites/rgw/s3-oob-uet-host/0-distro` | added | 1 | 0 | 1 |
| `qa/suites/rgw/s3-oob-uet-host/1-cluster/5-nodes.yaml` | added | 13 | 0 | 13 |
| `qa/suites/rgw/s3-oob-uet-host/2-pds/rud.yaml` | added | 6 | 0 | 6 |
| `qa/suites/rgw/s3-oob-uet-host/2-pds/rudi.yaml` | added | 5 | 0 | 5 |
| `qa/suites/rgw/s3-oob-uet-host/3-faults/hold-late-responses.yaml` | added | 12 | 0 | 12 |
| `qa/suites/rgw/s3-oob-uet-host/3-faults/hold-late-writes.yaml` | added | 14 | 0 | 14 |
| `qa/suites/rgw/s3-oob-uet-host/3-faults/none.yaml` | added | 1 | 0 | 1 |
| `qa/suites/rgw/s3-oob-uet-host/4-install.yaml` | added | 22 | 0 | 22 |
| `qa/suites/rgw/s3-oob-uet-host/5-workload/elbencho.yaml` | added | 10 | 0 | 10 |
| `qa/suites/rgw/s3-oob-uet-host/5-workload/get.yaml` | added | 12 | 0 | 12 |
| `qa/suites/rgw/s3-oob-uet-host/5-workload/put.yaml` | added | 10 | 0 | 10 |
| `qa/suites/rgw/s3-oob-uet-host/5-workload/soak.yaml` | added | 11 | 0 | 11 |
| `qa/suites/rgw/s3-oob-uet-host/ignore-pg-availability.yaml` | added | 1 | 0 | 1 |
| `qa/suites/rgw/s3-oob-uet-host/overrides.yaml` | added | 29 | 0 | 29 |
| `qa/suites/rgw/s3-oob-verbs-ernic/%` | added | 0 | 0 | 0 |
| `qa/suites/rgw/s3-oob-verbs-ernic/.qa` | added | 1 | 0 | 1 |
| `qa/suites/rgw/s3-oob-verbs-ernic/0-distro` | added | 1 | 0 | 1 |
| `qa/suites/rgw/s3-oob-verbs-ernic/1-cluster/ernic-5-nodes.yaml` | added | 20 | 0 | 20 |
| `qa/suites/rgw/s3-oob-verbs-ernic/2-install.yaml` | added | 18 | 0 | 18 |
| `qa/suites/rgw/s3-oob-verbs-ernic/3-workload/get.yaml` | added | 11 | 0 | 11 |
| `qa/suites/rgw/s3-oob-verbs-ernic/3-workload/put.yaml` | added | 9 | 0 | 9 |
| `qa/suites/rgw/s3-oob-verbs-ernic/3-workload/soak.yaml` | added | 10 | 0 | 10 |
| `qa/suites/rgw/s3-oob-verbs-ernic/ignore-pg-availability.yaml` | added | 1 | 0 | 1 |
| `qa/suites/rgw/s3-oob-verbs-ernic/overrides.yaml` | added | 32 | 0 | 32 |
| `qa/suites/rgw/s3-oob/%` | added | 0 | 0 | 0 |
| `qa/suites/rgw/s3-oob/.qa` | added | 1 | 0 | 1 |
| `qa/suites/rgw/s3-oob/0-install.yaml` | added | 1 | 0 | 1 |
| `qa/suites/rgw/s3-oob/1-transport/.qa` | added | 1 | 0 | 1 |
| `qa/suites/rgw/s3-oob/1-transport/rxe-cluster.yaml` | added | 1 | 0 | 1 |
| `qa/suites/rgw/s3-oob/1-transport/rxe.yaml` | added | 1 | 0 | 1 |
| `qa/suites/rgw/s3-oob/1-transport/tcp-cluster.yaml` | added | 1 | 0 | 1 |
| `qa/suites/rgw/s3-oob/1-transport/tcp.yaml` | added | 1 | 0 | 1 |
| `qa/suites/rgw/s3-oob/2-ceph.yaml` | added | 1 | 0 | 1 |
| `qa/suites/rgw/s3-oob/3-workload.yaml` | added | 33 | 0 | 33 |
| `qa/suites/rgw/s3-oob/clusters/.qa` | added | 1 | 0 | 1 |
| `qa/suites/rgw/s3-oob/clusters/fixed-2.yaml` | added | 1 | 0 | 1 |
| `qa/suites/rgw/s3-oob/direct-read` | added | 1 | 0 | 1 |
| `qa/suites/rgw/s3-oob/distro` | added | 1 | 0 | 1 |
| `qa/suites/rgw/s3-oob/frontend` | added | 1 | 0 | 1 |
| `qa/suites/rgw/s3-oob/ignore-pg-availability.yaml` | added | 1 | 0 | 1 |
| `qa/suites/rgw/s3-oob/objectstore` | added | 1 | 0 | 1 |
| `qa/suites/rgw/s3-oob/pool/.qa` | added | 1 | 0 | 1 |
| `qa/suites/rgw/s3-oob/pool/ec-2-1.yaml` | added | 1 | 0 | 1 |
| `qa/suites/rgw/s3-oob/pool/replicated.yaml` | added | 1 | 0 | 1 |
| `qa/suites/rgw/s3-oob/read-policy` | added | 1 | 0 | 1 |
| `qa/tasks/ceph.py` | modified | 13 | 0 | 13 |
| `qa/tasks/ceph_manager.py` | modified | 62 | 0 | 62 |
| `qa/tasks/ernic.py` | added | 556 | 0 | 556 |
| `qa/tasks/netem.py` | modified | 138 | 6 | 144 |
| `qa/tasks/oob_check.py` | added | 248 | 0 | 248 |
| `qa/tasks/rdma_rxe.py` | added | 245 | 0 | 245 |
| `qa/tasks/rgw.py` | modified | 13 | 0 | 13 |
| `qa/tasks/rgw_thrash.py` | added | 193 | 0 | 193 |
| `qa/tasks/tests/test_ernic.py` | added | 325 | 0 | 325 |
| `qa/tasks/tests/test_oob_tasks.py` | added | 518 | 0 | 518 |
| `qa/tasks/tests/test_uet_host.py` | added | 203 | 0 | 203 |
| `qa/tasks/thrashosds.py` | modified | 10 | 0 | 10 |
| `qa/tasks/uet_host.py` | added | 339 | 0 | 339 |
| `qa/workunits/rados/test_oob_read.sh` | added | 153 | 0 | 153 |
| `qa/workunits/rgw/run-s3-oob-elbencho.sh` | added | 148 | 0 | 148 |
| `qa/workunits/rgw/run-s3-oob-soak.sh` | added | 191 | 0 | 191 |
| `qa/workunits/rgw/run-s3-oob.sh` | added | 150 | 0 | 150 |
| `qa/workunits/rgw/s3-oob-common.sh` | added | 190 | 0 | 190 |
| `src/test/rgw/CMakeLists.txt` | modified | 7 | 0 | 7 |
| `src/test/rgw/ofi/ofi_s3_soak.cc` | added | 1383 | 0 | 1383 |

# Changes by component

Each file is assigned to the first matching component, checked in this order: QA, TEST, OOB, EC, CORE, OBJECT STORE, CLIENT, COMMON, DOC, RGW, OTHER.
- QA: path starts with `qa/`
- TEST: path starts with `src/test` or `src/tools/`
- OOB: path contains `oob_`; also `src/osd/osd_cuobj.cc`, `src/osd/osd_cuobj.h`, `src/osd/osd_ofi.cc`, `src/osd/osd_ofi.h`, `src/osd/osd_dc_target.cc`, `src/osd/osd_dc_target.h`, `src/common/rdma_token.h`, `src/common/rdma_token.cc`, `src/common/ofi_rma.h` and `src/common/ofi_rma_fwd.h`
- EC: path starts with `src/osd/` and contains `EC` (case-sensitive); also `src/osd/ec_gather.h`
- CORE: path starts with `src/osd/` and does not contain `EC`; also `src/mon/*`, `src/crimson/*`, `src/messages/*` and `src/ceph_osd.cc`
- OBJECT STORE: path starts with `src/os/`; also `src/blk/*` and `src/extblkdev/*`
- CLIENT: path starts with `src/osdc` or `src/librados`; also `src/include/rados/librados.hpp`
- COMMON: path starts with `src/include` or `src/common`; also `src/global/*`
- DOC: path starts with `doc/`
- RGW: path starts with `src/rgw/`
- OTHER: anything else

Line counts are additions + deletions, summed across all 10 commits. The "Commits" column gives the commit numbers that touch the file. Files within each component are sorted by path in ASCII order.

## Summary by component

| Component | Unique files | + | - | Changed lines | % of total |
|---|---:|---:|---:|---:|---:|
| QA | 157 | 7027 | 10 | 7037 | 13.2% |
| TEST | 46 | 19815 | 236 | 20051 | 37.7% |
| OOB | 26 | 7607 | 44 | 7651 | 14.4% |
| EC | 9 | 795 | 40 | 835 | 1.6% |
| CORE | 23 | 2715 | 84 | 2799 | 5.3% |
| OBJECT STORE | 8 | 866 | 168 | 1034 | 1.9% |
| CLIENT | 9 | 1053 | 16 | 1069 | 2.0% |
| COMMON | 19 | 1101 | 44 | 1145 | 2.2% |
| DOC | 4 | 3270 | 70 | 3340 | 6.3% |
| RGW | 46 | 7562 | 380 | 7942 | 14.9% |
| OTHER | 16 | 230 | 14 | 244 | 0.5% |
| **Total** | **363** | **52041** | **1106** | **53147** | 100% |

## Changed lines by component and commit

| Component | C1 | C2 | C3 | C4 | C5 | C6 | C7 | C8 | C9 | C10 |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| QA | 0 | 0 | 0 | 44 | 1124 | 834 | 0 | 474 | 0 | 4561 |
| TEST | 321 | 662 | 15 | 1878 | 6005 | 2668 | 3609 | 1339 | 2164 | 1390 |
| OOB | 0 | 1051 | 43 | 550 | 4132 | 1310 | 17 | 458 | 90 | 0 |
| EC | 0 | 0 | 0 | 0 | 602 | 0 | 0 | 233 | 0 | 0 |
| CORE | 0 | 0 | 0 | 367 | 1128 | 1027 | 0 | 277 | 0 | 0 |
| OBJECT STORE | 0 | 0 | 0 | 0 | 23 | 0 | 0 | 1011 | 0 | 0 |
| CLIENT | 0 | 0 | 0 | 1051 | 9 | 9 | 0 | 0 | 0 | 0 |
| COMMON | 228 | 118 | 3 | 0 | 487 | 35 | 66 | 37 | 171 | 0 |
| DOC | 0 | 0 | 0 | 43 | 2 | 4 | 2593 | 38 | 546 | 114 |
| RGW | 22 | 0 | 0 | 0 | 0 | 0 | 2689 | 0 | 5231 | 0 |
| OTHER | 8 | 0 | 139 | 0 | 15 | 0 | 47 | 2 | 33 | 0 |
| **Total** | **579** | **1831** | **200** | **3933** | **13527** | **5887** | **9021** | **3869** | **8235** | **6065** |

C1 to C10 are the commit numbers used in the sections above.

## QA

157 files, +7027 / -10, 7037 changed lines

| File | + | - | Changed | Commits |
|---|---:|---:|---:|---|
| `qa/rgw_oob/.qa` | 1 | 0 | 1 | 10 |
| `qa/rgw_oob/ceph.yaml` | 18 | 0 | 18 | 10 |
| `qa/rgw_oob/direct-read/$` | 0 | 0 | 0 | 10 |
| `qa/rgw_oob/direct-read/cached.yaml` | 6 | 0 | 6 | 10 |
| `qa/rgw_oob/direct-read/nocache.yaml` | 6 | 0 | 6 | 10 |
| `qa/rgw_oob/direct-read/off.yaml` | 6 | 0 | 6 | 10 |
| `qa/rgw_oob/distro/$` | 0 | 0 | 0 | 10 |
| `qa/rgw_oob/distro/.qa` | 1 | 0 | 1 | 10 |
| `qa/rgw_oob/distro/centos_9.stream.yaml` | 1 | 0 | 1 | 10 |
| `qa/rgw_oob/install.yaml` | 15 | 0 | 15 | 10 |
| `qa/rgw_oob/pool/ec-2-1.yaml` | 17 | 0 | 17 | 10 |
| `qa/rgw_oob/pool/ec-4-2.yaml` | 17 | 0 | 17 | 10 |
| `qa/rgw_oob/pool/replicated.yaml` | 3 | 0 | 3 | 10 |
| `qa/rgw_oob/read-policy/balance.yaml` | 7 | 0 | 7 | 10 |
| `qa/rgw_oob/read-policy/primary.yaml` | 6 | 0 | 6 | 10 |
| `qa/rgw_oob/transport/rnic-cluster.yaml` | 14 | 0 | 14 | 10 |
| `qa/rgw_oob/transport/rnic.yaml` | 16 | 0 | 16 | 10 |
| `qa/rgw_oob/transport/rxe-cluster.yaml` | 18 | 0 | 18 | 10 |
| `qa/rgw_oob/transport/rxe.yaml` | 19 | 0 | 19 | 10 |
| `qa/rgw_oob/transport/tcp-cluster.yaml` | 10 | 0 | 10 | 10 |
| `qa/rgw_oob/transport/tcp.yaml` | 10 | 0 | 10 | 10 |
| `qa/standalone/mon/osd-pool-create.sh` | 30 | 0 | 30 | 4 |
| `qa/standalone/osd/osd-oob-async.sh` | 1796 | 4 | 1800 | 5, 6 |
| `qa/standalone/osd/osd-oob-copies.sh` | 474 | 0 | 474 | 8 |
| `qa/standalone/osd/osd-oob-resend.sh` | 158 | 0 | 158 | 5 |
| `qa/suites/rgw/s3-oob-rnic/%` | 0 | 0 | 0 | 10 |
| `qa/suites/rgw/s3-oob-rnic/.qa` | 1 | 0 | 1 | 10 |
| `qa/suites/rgw/s3-oob-rnic/0-install.yaml` | 1 | 0 | 1 | 10 |
| `qa/suites/rgw/s3-oob-rnic/1-transport/.qa` | 1 | 0 | 1 | 10 |
| `qa/suites/rgw/s3-oob-rnic/1-transport/rnic-cluster.yaml` | 1 | 0 | 1 | 10 |
| `qa/suites/rgw/s3-oob-rnic/1-transport/rnic.yaml` | 1 | 0 | 1 | 10 |
| `qa/suites/rgw/s3-oob-rnic/2-ceph.yaml` | 1 | 0 | 1 | 10 |
| `qa/suites/rgw/s3-oob-rnic/3-workload.yaml` | 1 | 0 | 1 | 10 |
| `qa/suites/rgw/s3-oob-rnic/4-elbencho.yaml` | 9 | 0 | 9 | 10 |
| `qa/suites/rgw/s3-oob-rnic/clusters` | 1 | 0 | 1 | 10 |
| `qa/suites/rgw/s3-oob-rnic/direct-read` | 1 | 0 | 1 | 10 |
| `qa/suites/rgw/s3-oob-rnic/distro` | 1 | 0 | 1 | 10 |
| `qa/suites/rgw/s3-oob-rnic/frontend` | 1 | 0 | 1 | 10 |
| `qa/suites/rgw/s3-oob-rnic/ignore-pg-availability.yaml` | 1 | 0 | 1 | 10 |
| `qa/suites/rgw/s3-oob-rnic/objectstore` | 1 | 0 | 1 | 10 |
| `qa/suites/rgw/s3-oob-rnic/pool` | 1 | 0 | 1 | 10 |
| `qa/suites/rgw/s3-oob-rnic/read-policy` | 1 | 0 | 1 | 10 |
| `qa/suites/rgw/s3-oob-standalone/%` | 0 | 0 | 0 | 10 |
| `qa/suites/rgw/s3-oob-standalone/.qa` | 1 | 0 | 1 | 10 |
| `qa/suites/rgw/s3-oob-standalone/0-install.yaml` | 1 | 0 | 1 | 10 |
| `qa/suites/rgw/s3-oob-standalone/1-workload.yaml` | 27 | 0 | 27 | 10 |
| `qa/suites/rgw/s3-oob-standalone/distro` | 1 | 0 | 1 | 10 |
| `qa/suites/rgw/s3-oob-thrash/%` | 0 | 0 | 0 | 10 |
| `qa/suites/rgw/s3-oob-thrash/.qa` | 1 | 0 | 1 | 10 |
| `qa/suites/rgw/s3-oob-thrash/0-install.yaml` | 1 | 0 | 1 | 10 |
| `qa/suites/rgw/s3-oob-thrash/1-transport/.qa` | 1 | 0 | 1 | 10 |
| `qa/suites/rgw/s3-oob-thrash/1-transport/rxe-cluster.yaml` | 1 | 0 | 1 | 10 |
| `qa/suites/rgw/s3-oob-thrash/1-transport/tcp-cluster.yaml` | 1 | 0 | 1 | 10 |
| `qa/suites/rgw/s3-oob-thrash/2-ceph.yaml` | 1 | 0 | 1 | 10 |
| `qa/suites/rgw/s3-oob-thrash/3-thrasher/.qa` | 1 | 0 | 1 | 10 |
| `qa/suites/rgw/s3-oob-thrash/3-thrasher/careful.yaml` | 19 | 0 | 19 | 10 |
| `qa/suites/rgw/s3-oob-thrash/3-thrasher/default.yaml` | 13 | 0 | 13 | 10 |
| `qa/suites/rgw/s3-oob-thrash/3-thrasher/pggrow.yaml` | 16 | 0 | 16 | 10 |
| `qa/suites/rgw/s3-oob-thrash/4-faults/$` | 0 | 0 | 0 | 10 |
| `qa/suites/rgw/s3-oob-thrash/4-faults/.qa` | 1 | 0 | 1 | 10 |
| `qa/suites/rgw/s3-oob-thrash/4-faults/delivery.yaml` | 36 | 0 | 36 | 10 |
| `qa/suites/rgw/s3-oob-thrash/4-faults/network.yaml` | 26 | 0 | 26 | 10 |
| `qa/suites/rgw/s3-oob-thrash/5-workload.yaml` | 32 | 0 | 32 | 10 |
| `qa/suites/rgw/s3-oob-thrash/clusters/.qa` | 1 | 0 | 1 | 10 |
| `qa/suites/rgw/s3-oob-thrash/clusters/fixed-2.yaml` | 1 | 0 | 1 | 10 |
| `qa/suites/rgw/s3-oob-thrash/direct-read` | 1 | 0 | 1 | 10 |
| `qa/suites/rgw/s3-oob-thrash/distro` | 1 | 0 | 1 | 10 |
| `qa/suites/rgw/s3-oob-thrash/frontend` | 1 | 0 | 1 | 10 |
| `qa/suites/rgw/s3-oob-thrash/ignore-pg-availability.yaml` | 1 | 0 | 1 | 10 |
| `qa/suites/rgw/s3-oob-thrash/objectstore` | 1 | 0 | 1 | 10 |
| `qa/suites/rgw/s3-oob-thrash/pool` | 1 | 0 | 1 | 10 |
| `qa/suites/rgw/s3-oob-thrash/thrashosds-health.yaml` | 1 | 0 | 1 | 10 |
| `qa/suites/rgw/s3-oob-uet-ernic/%` | 0 | 0 | 0 | 10 |
| `qa/suites/rgw/s3-oob-uet-ernic/.qa` | 1 | 0 | 1 | 10 |
| `qa/suites/rgw/s3-oob-uet-ernic/0-distro/.qa` | 1 | 0 | 1 | 10 |
| `qa/suites/rgw/s3-oob-uet-ernic/0-distro/ubuntu_26.04.yaml` | 1 | 0 | 1 | 10 |
| `qa/suites/rgw/s3-oob-uet-ernic/1-cluster/.qa` | 1 | 0 | 1 | 10 |
| `qa/suites/rgw/s3-oob-uet-ernic/1-cluster/ernic-5-nodes.yaml` | 23 | 0 | 23 | 10 |
| `qa/suites/rgw/s3-oob-uet-ernic/2-security/.qa` | 1 | 0 | 1 | 10 |
| `qa/suites/rgw/s3-oob-uet-ernic/2-security/cluster.yaml` | 7 | 0 | 7 | 10 |
| `qa/suites/rgw/s3-oob-uet-ernic/2-security/none.yaml` | 4 | 0 | 4 | 10 |
| `qa/suites/rgw/s3-oob-uet-ernic/3-pds/.qa` | 1 | 0 | 1 | 10 |
| `qa/suites/rgw/s3-oob-uet-ernic/3-pds/rud.yaml` | 6 | 0 | 6 | 10 |
| `qa/suites/rgw/s3-oob-uet-ernic/3-pds/rudi.yaml` | 5 | 0 | 5 | 10 |
| `qa/suites/rgw/s3-oob-uet-ernic/4-install.yaml` | 29 | 0 | 29 | 10 |
| `qa/suites/rgw/s3-oob-uet-ernic/5-workload/.qa` | 1 | 0 | 1 | 10 |
| `qa/suites/rgw/s3-oob-uet-ernic/5-workload/get.yaml` | 14 | 0 | 14 | 10 |
| `qa/suites/rgw/s3-oob-uet-ernic/5-workload/put.yaml` | 12 | 0 | 12 | 10 |
| `qa/suites/rgw/s3-oob-uet-ernic/5-workload/soak.yaml` | 13 | 0 | 13 | 10 |
| `qa/suites/rgw/s3-oob-uet-ernic/ignore-pg-availability.yaml` | 1 | 0 | 1 | 10 |
| `qa/suites/rgw/s3-oob-uet-ernic/overrides.yaml` | 32 | 0 | 32 | 10 |
| `qa/suites/rgw/s3-oob-uet-host/%` | 0 | 0 | 0 | 10 |
| `qa/suites/rgw/s3-oob-uet-host/.qa` | 1 | 0 | 1 | 10 |
| `qa/suites/rgw/s3-oob-uet-host/0-distro` | 1 | 0 | 1 | 10 |
| `qa/suites/rgw/s3-oob-uet-host/1-cluster/5-nodes.yaml` | 13 | 0 | 13 | 10 |
| `qa/suites/rgw/s3-oob-uet-host/2-pds/rud.yaml` | 6 | 0 | 6 | 10 |
| `qa/suites/rgw/s3-oob-uet-host/2-pds/rudi.yaml` | 5 | 0 | 5 | 10 |
| `qa/suites/rgw/s3-oob-uet-host/3-faults/hold-late-responses.yaml` | 12 | 0 | 12 | 10 |
| `qa/suites/rgw/s3-oob-uet-host/3-faults/hold-late-writes.yaml` | 14 | 0 | 14 | 10 |
| `qa/suites/rgw/s3-oob-uet-host/3-faults/none.yaml` | 1 | 0 | 1 | 10 |
| `qa/suites/rgw/s3-oob-uet-host/4-install.yaml` | 22 | 0 | 22 | 10 |
| `qa/suites/rgw/s3-oob-uet-host/5-workload/elbencho.yaml` | 10 | 0 | 10 | 10 |
| `qa/suites/rgw/s3-oob-uet-host/5-workload/get.yaml` | 12 | 0 | 12 | 10 |
| `qa/suites/rgw/s3-oob-uet-host/5-workload/put.yaml` | 10 | 0 | 10 | 10 |
| `qa/suites/rgw/s3-oob-uet-host/5-workload/soak.yaml` | 11 | 0 | 11 | 10 |
| `qa/suites/rgw/s3-oob-uet-host/ignore-pg-availability.yaml` | 1 | 0 | 1 | 10 |
| `qa/suites/rgw/s3-oob-uet-host/overrides.yaml` | 29 | 0 | 29 | 10 |
| `qa/suites/rgw/s3-oob-verbs-ernic/%` | 0 | 0 | 0 | 10 |
| `qa/suites/rgw/s3-oob-verbs-ernic/.qa` | 1 | 0 | 1 | 10 |
| `qa/suites/rgw/s3-oob-verbs-ernic/0-distro` | 1 | 0 | 1 | 10 |
| `qa/suites/rgw/s3-oob-verbs-ernic/1-cluster/ernic-5-nodes.yaml` | 20 | 0 | 20 | 10 |
| `qa/suites/rgw/s3-oob-verbs-ernic/2-install.yaml` | 18 | 0 | 18 | 10 |
| `qa/suites/rgw/s3-oob-verbs-ernic/3-workload/get.yaml` | 11 | 0 | 11 | 10 |
| `qa/suites/rgw/s3-oob-verbs-ernic/3-workload/put.yaml` | 9 | 0 | 9 | 10 |
| `qa/suites/rgw/s3-oob-verbs-ernic/3-workload/soak.yaml` | 10 | 0 | 10 | 10 |
| `qa/suites/rgw/s3-oob-verbs-ernic/ignore-pg-availability.yaml` | 1 | 0 | 1 | 10 |
| `qa/suites/rgw/s3-oob-verbs-ernic/overrides.yaml` | 32 | 0 | 32 | 10 |
| `qa/suites/rgw/s3-oob/%` | 0 | 0 | 0 | 10 |
| `qa/suites/rgw/s3-oob/.qa` | 1 | 0 | 1 | 10 |
| `qa/suites/rgw/s3-oob/0-install.yaml` | 1 | 0 | 1 | 10 |
| `qa/suites/rgw/s3-oob/1-transport/.qa` | 1 | 0 | 1 | 10 |
| `qa/suites/rgw/s3-oob/1-transport/rxe-cluster.yaml` | 1 | 0 | 1 | 10 |
| `qa/suites/rgw/s3-oob/1-transport/rxe.yaml` | 1 | 0 | 1 | 10 |
| `qa/suites/rgw/s3-oob/1-transport/tcp-cluster.yaml` | 1 | 0 | 1 | 10 |
| `qa/suites/rgw/s3-oob/1-transport/tcp.yaml` | 1 | 0 | 1 | 10 |
| `qa/suites/rgw/s3-oob/2-ceph.yaml` | 1 | 0 | 1 | 10 |
| `qa/suites/rgw/s3-oob/3-workload.yaml` | 33 | 0 | 33 | 10 |
| `qa/suites/rgw/s3-oob/clusters/.qa` | 1 | 0 | 1 | 10 |
| `qa/suites/rgw/s3-oob/clusters/fixed-2.yaml` | 1 | 0 | 1 | 10 |
| `qa/suites/rgw/s3-oob/direct-read` | 1 | 0 | 1 | 10 |
| `qa/suites/rgw/s3-oob/distro` | 1 | 0 | 1 | 10 |
| `qa/suites/rgw/s3-oob/frontend` | 1 | 0 | 1 | 10 |
| `qa/suites/rgw/s3-oob/ignore-pg-availability.yaml` | 1 | 0 | 1 | 10 |
| `qa/suites/rgw/s3-oob/objectstore` | 1 | 0 | 1 | 10 |
| `qa/suites/rgw/s3-oob/pool/.qa` | 1 | 0 | 1 | 10 |
| `qa/suites/rgw/s3-oob/pool/ec-2-1.yaml` | 1 | 0 | 1 | 10 |
| `qa/suites/rgw/s3-oob/pool/replicated.yaml` | 1 | 0 | 1 | 10 |
| `qa/suites/rgw/s3-oob/read-policy` | 1 | 0 | 1 | 10 |
| `qa/tasks/ceph.py` | 13 | 0 | 13 | 10 |
| `qa/tasks/ceph_manager.py` | 62 | 0 | 62 | 10 |
| `qa/tasks/ernic.py` | 556 | 0 | 556 | 10 |
| `qa/tasks/netem.py` | 138 | 6 | 144 | 10 |
| `qa/tasks/oob_check.py` | 248 | 0 | 248 | 10 |
| `qa/tasks/rdma_rxe.py` | 245 | 0 | 245 | 10 |
| `qa/tasks/rgw.py` | 13 | 0 | 13 | 10 |
| `qa/tasks/rgw_thrash.py` | 193 | 0 | 193 | 10 |
| `qa/tasks/tests/test_ernic.py` | 325 | 0 | 325 | 10 |
| `qa/tasks/tests/test_oob_tasks.py` | 518 | 0 | 518 | 10 |
| `qa/tasks/tests/test_uet_host.py` | 203 | 0 | 203 | 10 |
| `qa/tasks/thrashosds.py` | 10 | 0 | 10 | 10 |
| `qa/tasks/uet_host.py` | 339 | 0 | 339 | 10 |
| `qa/workunits/cephtool/test.sh` | 14 | 0 | 14 | 4 |
| `qa/workunits/rados/test_oob_read.sh` | 153 | 0 | 153 | 10 |
| `qa/workunits/rgw/run-s3-oob-elbencho.sh` | 148 | 0 | 148 | 10 |
| `qa/workunits/rgw/run-s3-oob-soak.sh` | 191 | 0 | 191 | 10 |
| `qa/workunits/rgw/run-s3-oob.sh` | 150 | 0 | 150 | 10 |
| `qa/workunits/rgw/s3-oob-common.sh` | 190 | 0 | 190 | 10 |

## TEST

46 files, +19815 / -236, 20051 changed lines

| File | + | - | Changed | Commits |
|---|---:|---:|---:|---|
| `src/test/common/CMakeLists.txt` | 45 | 0 | 45 | 1, 2, 3, 5 |
| `src/test/common/test_crc64nvme.cc` | 299 | 0 | 299 | 1 |
| `src/test/common/test_oob_caps.cc` | 490 | 1 | 491 | 5, 9 |
| `src/test/common/test_oob_gid.cc` | 78 | 0 | 78 | 2 |
| `src/test/common/test_rdma_token.cc` | 768 | 4 | 772 | 2, 3, 4, 5, 8, 9 |
| `src/test/librados/librados.cc` | 73 | 0 | 73 | 4 |
| `src/test/librados/misc_cxx.cc` | 424 | 3 | 427 | 4, 6, 7 |
| `src/test/objectstore/store_test.cc` | 454 | 0 | 454 | 8 |
| `src/test/osd/CMakeLists.txt` | 85 | 2 | 87 | 5, 6, 8 |
| `src/test/osd/MockMessenger.h` | 11 | 0 | 11 | 5 |
| `src/test/osd/MockPGBackend.h` | 2 | 1 | 3 | 8 |
| `src/test/osd/MockPGBackendListener.h` | 12 | 0 | 12 | 5 |
| `src/test/osd/TestBackendBasics.cc` | 477 | 0 | 477 | 5 |
| `src/test/osd/TestOSDMap.cc` | 34 | 0 | 34 | 4 |
| `src/test/osd/ceph_test_osd_oob_read.cc` | 650 | 23 | 673 | 5, 6, 8 |
| `src/test/osd/copycount.c` | 382 | 0 | 382 | 8 |
| `src/test/osd/test_ec_gather.cc` | 907 | 0 | 907 | 5, 8 |
| `src/test/osd/test_oob_abandoned.cc` | 232 | 0 | 232 | 5 |
| `src/test/osd/test_oob_placement.cc` | 361 | 2 | 363 | 5, 6 |
| `src/test/osd/test_oob_pull.cc` | 2002 | 0 | 2002 | 6 |
| `src/test/osd/test_oob_read_delivery.cc` | 2067 | 1 | 2068 | 5, 8 |
| `src/test/osd/test_oob_xfer.cc` | 886 | 3 | 889 | 5, 6 |
| `src/test/osd/test_osd_ofi.cc` | 588 | 13 | 601 | 5, 6, 8 |
| `src/test/osd/types.cc` | 93 | 0 | 93 | 4 |
| `src/test/osdc/CMakeLists.txt` | 7 | 0 | 7 | 4 |
| `src/test/osdc/test_rdma_delivery.cc` | 1495 | 3 | 1498 | 4, 6 |
| `src/test/rgw/CMakeLists.txt` | 81 | 1 | 82 | 1, 7, 9, 10 |
| `src/test/rgw/ofi/ofi_s3_cksum.h` | 103 | 0 | 103 | 7 |
| `src/test/rgw/ofi/ofi_s3_get.cc` | 258 | 0 | 258 | 7 |
| `src/test/rgw/ofi/ofi_s3_put.cc` | 363 | 0 | 363 | 7 |
| `src/test/rgw/ofi/ofi_s3_sigv4.h` | 255 | 0 | 255 | 7 |
| `src/test/rgw/ofi/ofi_s3_soak.cc` | 1383 | 0 | 1383 | 10 |
| `src/test/rgw/ofi/test_ofi_s3_sigv4.cc` | 126 | 0 | 126 | 7 |
| `src/test/rgw/test_rgw_cksum.cc` | 160 | 7 | 167 | 1, 7, 9 |
| `src/test/rgw/test_rgw_cuobj.cc` | 110 | 58 | 168 | 7 |
| `src/test/rgw/test_rgw_cuobj_get.cc` | 183 | 96 | 279 | 7 |
| `src/test/rgw/test_rgw_cuobj_put.cc` | 69 | 14 | 83 | 7 |
| `src/test/rgw/test_rgw_etag_verifier.cc` | 88 | 0 | 88 | 7 |
| `src/test/rgw/test_rgw_ratelimit.cc` | 82 | 0 | 82 | 9 |
| `src/test/rgw/test_rgw_rdma_fence.cc` | 425 | 0 | 425 | 7, 9 |
| `src/test/rgw/test_rgw_rdma_get.cc` | 1130 | 3 | 1133 | 7, 9 |
| `src/test/rgw/test_rgw_rdma_rc_session.cc` | 922 | 0 | 922 | 9 |
| `src/test/rgw/test_rgw_rdma_rc_wire.cc` | 918 | 0 | 918 | 9 |
| `src/test/rgw/test_rgw_sal_filter_rdma.cc` | 231 | 0 | 231 | 7 |
| `src/tools/ceph-dencoder/common_types.h` | 5 | 0 | 5 | 4 |
| `src/tools/ceph-dencoder/osd_types.h` | 1 | 1 | 2 | 5 |

## OOB

26 files, +7607 / -44, 7651 changed lines

| File | Categories | + | - | Changed | Commits |
|---|---|---:|---:|---:|---|
| `src/common/ofi_rma.h` | 3, 6 | 17 | 0 | 17 | 3 |
| `src/common/ofi_rma_fwd.h` | 6 | 9 | 0 | 9 | 3 |
| `src/common/oob_arena.cc` | 2 | 254 | 0 | 254 | 2, 8 |
| `src/common/oob_arena.h` | 2 | 126 | 2 | 128 | 2, 8 |
| `src/common/oob_config.cc` | 1 | 603 | 0 | 603 | 2, 5, 7, 9 |
| `src/common/oob_config.h` | 1 | 203 | 0 | 203 | 2, 5, 7, 9 |
| `src/common/rdma_token.cc` | 1, 3, 7 | 332 | 1 | 333 | 2, 3, 4, 5, 9 |
| `src/common/rdma_token.h` | 1, 3, 7 | 506 | 8 | 514 | 2, 3, 4, 5, 9 |
| `src/osd/oob_abandoned.h` | 2, 5 | 112 | 0 | 112 | 5 |
| `src/osd/oob_direct_read.h` | 1, 2 | 132 | 0 | 132 | 8 |
| `src/osd/oob_direct_read_cacher.h` | 1, 2 | 64 | 0 | 64 | 8 |
| `src/osd/oob_executor.h` | 1, 2, 4 | 198 | 0 | 198 | 5, 6, 8 |
| `src/osd/oob_placement.cc` | 4, 7 | 156 | 0 | 156 | 5 |
| `src/osd/oob_placement.h` | 4, 7 | 123 | 5 | 128 | 5, 6 |
| `src/osd/oob_pull.cc` | 4 | 643 | 0 | 643 | 6 |
| `src/osd/oob_pull.h` | 4 | 452 | 0 | 452 | 6 |
| `src/osd/oob_read_delivery.cc` | 4 | 388 | 0 | 388 | 5 |
| `src/osd/oob_read_delivery.h` | 4 | 506 | 0 | 506 | 5 |
| `src/osd/oob_xfer.cc` | 1, 4 | 359 | 5 | 364 | 5, 6, 7 |
| `src/osd/oob_xfer.h` | 1, 4 | 283 | 11 | 294 | 4, 5, 6 |
| `src/osd/osd_cuobj.cc` | 5 | 840 | 2 | 842 | 5, 6, 7 |
| `src/osd/osd_cuobj.h` | 5 | 259 | 3 | 262 | 5, 6 |
| `src/osd/osd_dc_target.cc` | 2, 3, 5 | 96 | 0 | 96 | 5 |
| `src/osd/osd_dc_target.h` | 2, 3, 5 | 57 | 1 | 58 | 5, 9 |
| `src/osd/osd_ofi.cc` | 6 | 738 | 6 | 744 | 5, 6, 8 |
| `src/osd/osd_ofi.h` | 6 | 151 | 0 | 151 | 5, 6, 8 |

## EC

9 files, +795 / -40, 835 changed lines

| File | + | - | Changed | Commits |
|---|---:|---:|---:|---|
| `src/osd/ECBackend.cc` | 302 | 9 | 311 | 5, 8 |
| `src/osd/ECBackend.h` | 48 | 1 | 49 | 5, 8 |
| `src/osd/ECCommon.cc` | 69 | 6 | 75 | 5, 8 |
| `src/osd/ECCommon.h` | 79 | 3 | 82 | 5, 8 |
| `src/osd/ECListener.h` | 44 | 0 | 44 | 5, 8 |
| `src/osd/ECMsgTypes.cc` | 94 | 15 | 109 | 5 |
| `src/osd/ECMsgTypes.h` | 26 | 2 | 28 | 5 |
| `src/osd/ECSwitch.h` | 18 | 2 | 20 | 5, 8 |
| `src/osd/ec_gather.h` | 115 | 2 | 117 | 5, 8 |

## CORE

23 files, +2715 / -84, 2799 changed lines

| File | + | - | Changed | Commits |
|---|---:|---:|---:|---|
| `src/ceph_osd.cc` | 26 | 0 | 26 | 5 |
| `src/crimson/osd/osd_operations/client_request.cc` | 46 | 0 | 46 | 4 |
| `src/messages/MOSDOp.h` | 206 | 0 | 206 | 4, 6 |
| `src/messages/MOSDOpReply.h` | 22 | 0 | 22 | 4 |
| `src/mon/MonCommands.h` | 4 | 0 | 4 | 4 |
| `src/mon/OSDMonitor.cc` | 38 | 1 | 39 | 4 |
| `src/mon/PGMap.cc` | 14 | 1 | 15 | 5 |
| `src/osd/CMakeLists.txt` | 22 | 0 | 22 | 5, 6 |
| `src/osd/OSD.cc` | 436 | 10 | 446 | 4, 5, 6, 8 |
| `src/osd/OSD.h` | 106 | 1 | 107 | 4, 5, 6, 8 |
| `src/osd/OSDMap.cc` | 23 | 0 | 23 | 4 |
| `src/osd/OpRequest.cc` | 56 | 0 | 56 | 5, 6 |
| `src/osd/OpRequest.h` | 46 | 0 | 46 | 5, 6 |
| `src/osd/PG.h` | 10 | 0 | 10 | 5, 6 |
| `src/osd/PGBackend.h` | 23 | 1 | 24 | 5, 8 |
| `src/osd/PrimaryLogPG.cc` | 1190 | 65 | 1255 | 4, 5, 6, 8 |
| `src/osd/PrimaryLogPG.h` | 213 | 0 | 213 | 5, 6, 8 |
| `src/osd/ReplicatedBackend.cc` | 14 | 1 | 15 | 8 |
| `src/osd/ReplicatedBackend.h` | 10 | 1 | 11 | 8 |
| `src/osd/osd_types.cc` | 5 | 1 | 6 | 4 |
| `src/osd/osd_types.h` | 111 | 2 | 113 | 4, 5 |
| `src/osd/scheduler/OpSchedulerItem.cc` | 22 | 0 | 22 | 5, 6 |
| `src/osd/scheduler/OpSchedulerItem.h` | 72 | 0 | 72 | 5, 6 |

## OBJECT STORE

8 files, +866 / -168, 1034 changed lines

| File | + | - | Changed | Commits |
|---|---:|---:|---:|---|
| `src/blk/BlockDevice.h` | 21 | 0 | 21 | 8 |
| `src/blk/kernel/KernelDevice.cc` | 48 | 0 | 48 | 8 |
| `src/blk/kernel/KernelDevice.h` | 4 | 0 | 4 | 8 |
| `src/extblkdev/ExtBlkDevPlugin.cc` | 19 | 0 | 19 | 5 |
| `src/extblkdev/ExtBlkDevPlugin.h` | 4 | 0 | 4 | 5 |
| `src/os/ObjectStore.h` | 72 | 0 | 72 | 8 |
| `src/os/bluestore/BlueStore.cc` | 567 | 168 | 735 | 8 |
| `src/os/bluestore/BlueStore.h` | 131 | 0 | 131 | 8 |

## CLIENT

9 files, +1053 / -16, 1069 changed lines

| File | + | - | Changed | Commits |
|---|---:|---:|---:|---|
| `src/include/rados/librados.hpp` | 190 | 4 | 194 | 4, 5 |
| `src/librados/RadosClient.cc` | 40 | 0 | 40 | 4 |
| `src/librados/RadosClient.h` | 2 | 0 | 2 | 4 |
| `src/librados/librados_cxx.cc` | 116 | 0 | 116 | 4 |
| `src/librados/rdma_result.h` | 28 | 0 | 28 | 4 |
| `src/osdc/Objecter.cc` | 270 | 6 | 276 | 4, 6 |
| `src/osdc/Objecter.h` | 177 | 1 | 178 | 4 |
| `src/osdc/SplitOp.cc` | 194 | 5 | 199 | 4 |
| `src/osdc/SplitOp.h` | 36 | 0 | 36 | 4 |

## COMMON

19 files, +1101 / -44, 1145 changed lines

| File | + | - | Changed | Commits |
|---|---:|---:|---:|---|
| `src/common/CMakeLists.txt` | 20 | 2 | 22 | 1, 2 |
| `src/common/crc64nvme.cc` | 160 | 0 | 160 | 1 |
| `src/common/crc64nvme.h` | 55 | 0 | 55 | 1 |
| `src/common/madler/LICENSE` | 0 | 0 | 0 | 1 |
| `src/common/madler/crc32iscsi.c` | 0 | 0 | 0 | 1 |
| `src/common/madler/crc32iscsi.h` | 0 | 0 | 0 | 1 |
| `src/common/madler/crc32iso_hdlc.c` | 0 | 0 | 0 | 1 |
| `src/common/madler/crc32iso_hdlc.h` | 0 | 0 | 0 | 1 |
| `src/common/madler/crc64nvme.c` | 0 | 0 | 0 | 1 |
| `src/common/madler/crc64nvme.h` | 0 | 0 | 0 | 1 |
| `src/common/options/global.yaml.in` | 176 | 13 | 189 | 2, 5, 7, 9 |
| `src/common/options/osd.yaml.in` | 260 | 19 | 279 | 5, 6, 7, 8 |
| `src/common/options/rgw.yaml.in` | 198 | 4 | 202 | 7, 9 |
| `src/common/rdma_dc_target.h` | 191 | 2 | 193 | 5, 9 |
| `src/common/spdk/crc64.c` | 0 | 0 | 0 | 1 |
| `src/common/spdk/crc64.h` | 0 | 0 | 0 | 1 |
| `src/common/spdk/crc_internal.h` | 0 | 0 | 0 | 1 |
| `src/global/global_init.cc` | 26 | 3 | 29 | 5 |
| `src/include/config-h.in.cmake` | 15 | 1 | 16 | 3, 5, 9 |

## DOC

4 files, +3270 / -70, 3340 changed lines

| File | + | - | Changed | Commits |
|---|---:|---:|---:|---|
| `doc/rados/operations/health-checks.rst` | 23 | 0 | 23 | 4 |
| `doc/rados/operations/pools.rst` | 24 | 4 | 28 | 4, 5, 6, 7 |
| `doc/radosgw/index.rst` | 1 | 0 | 1 | 7 |
| `doc/radosgw/s3-rdma.rst` | 3222 | 66 | 3288 | 7, 8, 9, 10 |

## RGW

46 files, +7562 / -380, 7942 changed lines

| File | + | - | Changed | Commits |
|---|---:|---:|---:|---|
| `src/rgw/CMakeLists.txt` | 38 | 9 | 47 | 1, 7, 9 |
| `src/rgw/driver/d4n/rgw_sal_d4n.h` | 8 | 0 | 8 | 7 |
| `src/rgw/driver/rados/rgw_etag_verifier.cc` | 11 | 1 | 12 | 7 |
| `src/rgw/driver/rados/rgw_etag_verifier.h` | 10 | 1 | 11 | 7 |
| `src/rgw/driver/rados/rgw_putobj_processor.cc` | 105 | 0 | 105 | 7 |
| `src/rgw/driver/rados/rgw_putobj_processor.h` | 24 | 4 | 28 | 7 |
| `src/rgw/driver/rados/rgw_rados.cc` | 172 | 3 | 175 | 7 |
| `src/rgw/driver/rados/rgw_rados.h` | 25 | 0 | 25 | 7 |
| `src/rgw/driver/rados/rgw_sal_rados.cc` | 21 | 1 | 22 | 7 |
| `src/rgw/driver/rados/rgw_sal_rados.h` | 5 | 0 | 5 | 7 |
| `src/rgw/rgw_appmain.cc` | 101 | 19 | 120 | 7, 9 |
| `src/rgw/rgw_asio_frontend.cc` | 34 | 0 | 34 | 9 |
| `src/rgw/rgw_cksum.cc` | 21 | 14 | 35 | 1, 7 |
| `src/rgw/rgw_cksum.h` | 7 | 0 | 7 | 7 |
| `src/rgw/rgw_crc_digest.h` | 4 | 2 | 6 | 1 |
| `src/rgw/rgw_cuobj.cc` | 135 | 110 | 245 | 7 |
| `src/rgw/rgw_cuobj.h` | 29 | 6 | 35 | 7 |
| `src/rgw/rgw_etag.h` | 36 | 0 | 36 | 7 |
| `src/rgw/rgw_log.cc` | 19 | 10 | 29 | 7, 9 |
| `src/rgw/rgw_main.cc` | 8 | 0 | 8 | 9 |
| `src/rgw/rgw_main.h` | 6 | 2 | 8 | 7, 9 |
| `src/rgw/rgw_op.cc` | 967 | 48 | 1015 | 7, 9 |
| `src/rgw/rgw_op.h` | 159 | 5 | 164 | 7, 9 |
| `src/rgw/rgw_perf_counters.cc` | 5 | 0 | 5 | 7 |
| `src/rgw/rgw_perf_counters.h` | 2 | 0 | 2 | 7 |
| `src/rgw/rgw_process.cc` | 19 | 3 | 22 | 7, 9 |
| `src/rgw/rgw_ratelimit.h` | 13 | 6 | 19 | 9 |
| `src/rgw/rgw_rdma_cksum.cc` | 118 | 0 | 118 | 7, 9 |
| `src/rgw/rgw_rdma_cksum.h` | 133 | 0 | 133 | 7, 9 |
| `src/rgw/rgw_rdma_dc_target.cc` | 57 | 0 | 57 | 9 |
| `src/rgw/rgw_rdma_dc_target.h` | 62 | 0 | 62 | 9 |
| `src/rgw/rgw_rdma_fence.h` | 230 | 1 | 231 | 7, 9 |
| `src/rgw/rgw_rdma_rc_session.cc` | 1286 | 0 | 1286 | 9 |
| `src/rgw/rgw_rdma_rc_session.h` | 583 | 0 | 583 | 9 |
| `src/rgw/rgw_rdma_rc_transport.cc` | 696 | 0 | 696 | 9 |
| `src/rgw/rgw_rdma_rc_transport.h` | 248 | 0 | 248 | 9 |
| `src/rgw/rgw_rdma_rc_wire.cc` | 469 | 0 | 469 | 9 |
| `src/rgw/rgw_rdma_rc_wire.h` | 278 | 0 | 278 | 9 |
| `src/rgw/rgw_rest_rdma_rc.cc` | 1141 | 0 | 1141 | 9 |
| `src/rgw/rgw_rest_rdma_rc.h` | 37 | 0 | 37 | 9 |
| `src/rgw/rgw_rest_s3.cc` | 121 | 123 | 244 | 7 |
| `src/rgw/rgw_rest_s3.h` | 6 | 11 | 17 | 7, 9 |
| `src/rgw/rgw_rest_swift.cc` | 7 | 0 | 7 | 7 |
| `src/rgw/rgw_sal.h` | 73 | 0 | 73 | 7 |
| `src/rgw/rgw_sal_filter.cc` | 27 | 1 | 28 | 7 |
| `src/rgw/rgw_sal_filter.h` | 6 | 0 | 6 | 7 |

## OTHER

16 files, +230 / -14, 244 changed lines

| File | + | - | Changed | Commits |
|---|---:|---:|---:|---|
| `.gitmodules` | 3 | 0 | 3 | 3 |
| `CMakeLists.txt` | 60 | 6 | 66 | 3, 5, 9 |
| `COPYING` | 9 | 1 | 10 | 1, 3 |
| `Dockerfile.build` | 2 | 0 | 2 | 3 |
| `PendingReleaseNotes` | 58 | 4 | 62 | 7, 9 |
| `ceph.spec.in` | 9 | 0 | 9 | 3, 8 |
| `debian/ceph-test.install` | 1 | 0 | 1 | 8 |
| `debian/control` | 1 | 0 | 1 | 3 |
| `debian/copyright` | 4 | 0 | 4 | 3 |
| `debian/rules` | 3 | 0 | 3 | 3 |
| `install-deps.sh` | 17 | 0 | 17 | 3 |
| `src/CMakeLists.txt` | 33 | 0 | 33 | 3 |
| `src/crypto/isa-l/CMakeLists.txt` | 0 | 2 | 2 | 1 |
| `src/ofi-rma` | 1 | 0 | 1 | 3 |
| `src/script/build-with-container.py` | 22 | 1 | 23 | 3 |
| `src/script/run-make.sh` | 7 | 0 | 7 | 3 |

# Out-of-Band (OOB) RDMA Architecture: Classes, Dependencies, and APIs

This section provides an architectural breakdown of the Out-of-Band (OOB) RDMA subsystem (`## OOB`), detailing its functional categories, classes, structures, APIs, and the interactions with callers in the **CORE**, **EC**, and **RGW** subsystems.

---

## 1. Functional Categories Definition

To enforce strict division of functionality and modularity across the OOB subsystem, the implementation is partitioned into seven functional categories:

1. **Category 1: Initialization / Shutdown / Configuration**: Lifecycle and setup logic (excluding C++ constructors/destructors) including parsing daemon configuration options (`oob_addr`, `oob_network`, `oob_client_transports`, `oob_cluster_transport`, `osd_oob_direct_read`), discovering network interface / RoCE GID bindings via sysfs, process capability management (`CAP_NET_RAW` elevation and dropping), starting/stopping transfer thread pools, and dynamic configuration observation.
2. **Category 2: Managing Memory**: Pinned memory lifecycle management including buddy allocator operations (`alloc`, `free`), reference-counted shared buffer management (`alloc_shared`, `alloc_shared_ptr`, `hold`), persistent window reservation (`reserve`, `unreserve`), gather memory window allocation, release, and quarantine (`acquire_window`, `release_window`), storage direct-read layout geometry (`arena_layout`), and timed-out buffer tracking and reclamation (`abandoned_plans`).
3. **Category 3: RDMA Tokens & Results**: Serialization, deserialization, and manipulation of wire tokens and descriptors, including parsing client window tokens (`parse_rdma_token`), formatting cuObject DCT descriptors (`format_cuobj_descriptor`), per-op request delivery descriptors (`delivery_t`), and reply outcome evaluation and flag folding (`oob_result_t`, `attempt_flags`, `fold_transfer_flags`, `attempt_settled`).
4. **Category 4: Generic Executor & Placement Plan Orchestration**: Generic, transport-agnostic RDMA execution infrastructure including pure placement plan builders (`linear_plan`, `ec_direct_plan`, `sparse_plan`), the abstract `OSDOobExecutor` interface, read push preparation, execution, and fencing (`plan_read_push`, `submit_pushes`, `oob_reply`), pulled write coordination, throttling, and request parking (`pull_payloads`, `pull_set`, `PGOobPullKick`), background transfer thread scheduling (`transfer_service`), and transfer timing bounds (`make_bounds`, `bounds_t`).
5. **Category 5: cuObject Executor Backend**: Hardware- and library-specific implementation for NVIDIA cuObject (Dynamically Connected Transport / DCT) including `OSDCuObj`, DC Initiator channel pooling (DCI per worker thread), `OSDDcTarget` (DCT endpoint for incoming gather windows), cuObject descriptor generation, and handle polling for abandoned write reclamation.
6. **Category 6: libfabric Executor Backend**: Hardware- and library-specific implementation for Open Fabrics Interfaces (OFI / Libfabric) including `OSDOfi`, endpoint initialization, `ofi::WindowPool` management for gather windows, provider-specific cutoff, late tolerance, and fail-safe abort policies.
7. **Category 7: Checksum & CRC Calculation / Combination**: Checksum calculation and combination routines including canonical CRC-64/NVME and CRC-32C computation (`crc32c_canonical`, `crc32c_combine`), per-placement-triple checksum calculation (`checksum_plan`), and multi-range CRC folding (`fold_crc64_ranges`, `fold_crc32c_ranges`) across interleaved erasure-coded stripes and sparse extents.

---

## 2. Class Structure and Subsystem Interactions

### Class Hierarchy and Core Abstractions

```mermaid
classDiagram
    direction TB

    namespace ceph_oob {
        class Arena {
            +create(size, err) shared_ptr~Arena~
            +alloc(len) slice_t
            +free(offset, len)
            +alloc_shared(len) slice_t
            +hold(p, n, s) bool
            +alloc_shared_ptr(len) buffer::ptr
            +reserve(len) char*
            +unreserve(p, len)
            +stats() stats_t
            +dump(Formatter*)
        }
        class location_t {
            +string addr
            +string source
            +string iface
            +string rdma_device
            +unsigned rdma_port
            +int gid_index
            +describe() string
        }
        class direct_read_cacher_t {
            +get() direct_read_t
            +handle_conf_change()
        }
        class arena_read_t {
            +uint64_t off
            +uint64_t len
            +uint64_t read_off
            +uint64_t read_len
            +uint64_t pos
            +uint64_t pad
            +data_len(r) uint64_t
        }
    }

    namespace ceph_rdma {
        class delivery_t {
            +string token
            +uint64_t base_offset
            +uint32_t flags
            +empty() bool
            +is_pull() bool
            +encode(bl)
            +decode(p)
        }
        class oob_result_t {
            +uint64_t bytes
            +uint64_t crc64
            +uint32_t flags
            +vector~crc_range_t~ ranges
            +uint32_t crc32c
            +encode(bl)
            +decode(p)
        }
        class oob_transports {
            +vector~string~ client
            +string cluster
            +string ofi_provider
            +client_cuobj() bool
            +client_rc() bool
            +client_ofi() bool
            +cluster_cuobj() bool
            +cluster_ofi() bool
        }
        class token_window {
            +uint64_t addr
            +uint64_t size
        }
        class crc_range_t {
            +uint64_t ofs
            +uint64_t len
            +uint64_t crc64
            +uint32_t crc32c
        }
    }

    namespace ceph_osd_oob {
        class OSDOobExecutor {
            <<abstract>>
            +is_available()* bool
            +handles(token)* bool
            +execute_plan(key, token, data, plan, budget, started)* ssize_t
            +delivery_complete() bool
            +stages_from_arena() bool
            +pulls(token) bool
            +execute_pull(key, token, plan, total, out, budget, started) ssize_t
            +acquire_window(size) optional~window_t~
            +release_window(id, quarantine_ms)
            +window_sync()
            +dump_stats(Formatter*)*
            +get_alerts(alerts)
        }

        class OSDOfi {
            -Endpoint ep
            -WindowPool windows
            -Arena* arena
            +init(provider, loc, lend_windows, arena) int
            +is_available() bool
            +handles(token) bool
            +execute_plan(...) ssize_t
            +execute_pull(...) ssize_t
            +acquire_window(size) optional~window_t~
            +release_window(id, quarantine_ms)
        }

        class OSDCuObj {
            -cuObjServer server
            -OSDDcTarget dct
            -Arena* arena
            +is_available() bool
            +handles(token) bool
            +execute_plan(...) ssize_t
            +execute_pull(...) ssize_t
            +acquire_window(size) optional~window_t~
            +release_window(id, quarantine_ms)
        }

        class OSDDcTarget {
            -dc_target m_dct
            +open(cct, rdma_ip, pool, pool_size, dc_key) int
            +token(ofs, len) string
        }

        class transfer_service {
            +start(threads)
            +stop()
            +submit(job)
        }

        class placement_triple {
            +uint64_t local_ofs
            +uint64_t client_ofs
            +uint64_t len
        }

        class pull_set {
            +bool settled
            +vector~pull_result~ results
            +park(spg_t, head, epoch) bool
            +consume(PrimaryLogPG*, vector~pull_result~*) int
        }

        class abandoned_plans~Buf~ {
            +abandon(first, posted, buf)
            +credit(h, buf) credit_t
            +drop() vector~Buf~
        }
    }

    OSDOobExecutor <|-- OSDOfi : implements
    OSDOobExecutor <|-- OSDCuObj : implements
    OSDCuObj *-- OSDDcTarget : owns for gather
    OSDOfi o-- Arena : stages & windows
    OSDCuObj o-- Arena : stages & windows
    OSDCuObj *-- abandoned_plans : tracks timeouts
    transfer_service ..> OSDOobExecutor : dispatches to
    pull_set ..> OSDOobExecutor : executes via
```

---

### Caller Component Interaction Diagram

```mermaid
sequenceDiagram
    autonumber
    actor Client as S3 / Librados Client
    participant RGW as RGW Subsystem (rgw_op / rgw_rdma_rc)
    participant OSD as OSD / PrimaryLogPG (CORE)
    participant EC as ECBackend / ec_gather (EC)
    participant Xfer as Transfer Service / Executor (OOB)
    participant Arena as OOB Arena (Memory)

    rect rgb(240, 248, 255)
    note over Client, OSD: 1. Read Path (Read Push / Direct Read)
    Client->>OSD: MOSDOp (READ, delivery_t descriptor)
    OSD->>Arena: alloc_shared_ptr() [Direct Read from BlueStore]
    OSD->>OSD: plan_read_push() -> linear_plan / sparse_plan
    OSD->>Xfer: submit_pushes() -> execute_plan()
    Xfer->>Client: RDMA Write payload into client memory window
    Xfer->>OSD: Completion + checksums (CRC64-NVME / CRC32C)
    OSD->>Client: MOSDOpReply (oob_result_t: bytes, CRC, FLAG_LANDED)
    end

    rect rgb(255, 250, 240)
    note over Client, OSD: 2. Write Path (Pulled Write / Zero-Copy Ingest)
    Client->>OSD: MOSDOp (WRITE/WRITEFULL, delivery_t with FLAG_PULL)
    OSD->>OSD: pull_payloads() -> pull_set created, OpRequest parked
    OSD->>Xfer: submit pull_job -> execute_pull()
    Xfer->>Client: RDMA Read payload from client memory window
    Xfer->>OSD: Payload in bufferlist + CRC verification -> PGOobPullKick
    OSD->>OSD: pull_set::consume(), unpark & run normal write pipeline
    OSD->>Client: MOSDOpReply (oob_result_t with checksum)
    end

    rect rgb(245, 255, 245)
    note over OSD, EC: 3. EC Shard Gather & Shard-Direct Read
    OSD->>Xfer: acquire_window() -> window_t with OOB token
    OSD->>EC: MOSDECSubOpRead (delivery_t token) to peer shard OSDs
    EC->>Xfer: Shard OSD runs execute_plan() (ec_direct_plan)
    Xfer-->>Arena: Shards RDMA Write data directly into primary gather window
    EC->>OSD: MOSDECSubOpReadReply (oob_result_t)
    OSD->>Xfer: window_sync(), verify CRC32C, release_window()
    end

    rect rgb(255, 245, 255)
    note over Client, RGW: 4. RGW S3 RDMA Session & Gateway Ingest
    Client->>RGW: S3 GET / PUT (REST RDMA headers: token, offset, crc)
    RGW->>Arena: alloc_shared() / relay window staging
    RGW->>OSD: Librados op with delivery_t
    OSD-->>Client: OSD-direct RDMA data transfer
    RGW->>Client: S3 HTTP Response with RDMA completion & checksums
    end
```

---

## 3. OOB Classes and Data Structures

| Header File | Class / Struct / Enum | Categories | Description & Key Responsibilities |
|---|---|---|---|
| `src/common/oob_arena.h` | `ceph::oob::Arena` | 2 | Dedicated pinned memory arena registered with RDMA transports for zero-copy transfers. Implements buddy allocator (orders 1 MiB to 64 MiB), shared reference-counted buffer allocations (`alloc_shared`, `alloc_shared_ptr`), and persistent lifetime window reservations (`reserve`, `unreserve`). |
| `src/common/oob_arena.h` | `ceph::oob::Arena::slice_t` | 2 | Identifies an allocated region within the arena by `offset` and `len`. |
| `src/common/oob_arena.h` | `ceph::oob::Arena::stats_t` | 2 | Accounting metrics for the arena (`size`, `in_use`, `reserved`, `allocs`, `failed`). |
| `src/common/oob_config.h` | `ceph::oob::location_t` | 1 | Resolves and stores a daemon's out-of-band network bindings: IP address, source option, network interface name, RDMA device name, port, and RoCE GID index. |
| `src/common/rdma_token.h` | `ceph::rdma::token_window` | 3 | Decoded base virtual address (`addr`) and buffer size (`size`) from an RDMA token descriptor. |
| `src/common/rdma_token.h` | `ceph::rdma::delivery_t` | 3 | Per-op out-of-band delivery descriptor attached to `MOSDOp`. Carries remote `token`, `base_offset`, and flags (`FLAG_CRC64NVME`, `FLAG_CRC32C`, `FLAG_PULL`, `FLAG_PRIOR_SETTLED`). |
| `src/common/rdma_token.h` | `ceph::rdma::crc_range_t` | 3, 7 | Checksum information (`crc64`, `crc32c`) for a contiguous offset/length slice within a client memory window. |
| `src/common/rdma_token.h` | `ceph::rdma::oob_result_t` | 3 | Per-op delivery result carried in `MOSDOpReply`. Reports transferred `bytes`, `crc64`, `crc32c`, status flags (`FLAG_LANDED`, `FLAG_DECLINED`, `FLAG_COMBINABLE`, `FLAG_RANGES`, `FLAG_RESENT`), and vector of `crc_range_t`. |
| `src/common/rdma_token.h` | `ceph::rdma::oob_transports` | 1 | Parsed configuration for client and cluster transports (`client`, `cluster`, `ofi_provider`, `warnings`). |
| `src/common/ofi_rma.h` | `ceph::ofi::*` | 3, 6 | Header bridging Ceph to the `ofi-rma` (`libfabric`) library; validates token size and format compatibility at compile time. |
| `src/common/ofi_rma_fwd.h` | Forward declarations | 6 | Forward declarations for `ceph::ofi` types (`Endpoint`, `WindowPool`, `config_t`). |
| `src/osd/oob_executor.h` | `OSDOobExecutor` | 1, 2, 4 | Abstract base class defining the RDMA transport interface for OSD operations (`execute_plan`, `execute_pull`, `acquire_window`, `release_window`, `stages_from_arena`, `delivery_complete`, `quiesce`). |
| `src/osd/oob_executor.h` | `OSDOobExecutor::window_t` | 2, 4 | A registered memory window slice (`id`, `ptr`, `size`, `token`) lent out to peer OSDs for incoming RDMA pushes during EC gather operations. |
| `src/osd/osd_ofi.h` | `OSDOfi` | 6 | Implements `OSDOobExecutor` over Libfabric (OFI) supporting providers such as `verbs;ofi_rxm`, `uet`, `efa`, `tcp`, and `shm`. Manages `ofi::Endpoint` and `ofi::WindowPool`. |
| `src/osd/osd_cuobj.h` | `OSDCuObj` | 5 | Implements `OSDOobExecutor` over NVIDIA cuObject (Dynamically Connected Transport / DCT). Manages per-thread DC Initiator channels (DCIs) and staging buffers. |
| `src/osd/osd_dc_target.h` | `OSDDcTarget` | 2, 3, 5 | Manages an `ibv_dct` (Dynamically Connected Target) over registered memory for cuObject gather windows. |
| `src/osd/oob_placement.h` | `ceph::osd::oob::placement_triple` | 4 | Tuple (`local_ofs`, `client_ofs`, `len`) specifying the correspondence between local buffer extents and remote client window offsets. |
| `src/osd/oob_placement.h` | `ceph::osd::oob::ec_chunk` | 4 | Logical-to-shard mapping (`ro_off`, `shard_off`, `len`) for erasure-coded stripe walks. |
| `src/osd/oob_direct_read.h` | `ceph::osd::oob::direct_read_t` | 1, 2 | Enum representing direct read mode: `off`, `cached`, `nocache`. |
| `src/osd/oob_direct_read.h` | `ceph::osd::oob::arena_read_t` | 2 | Geometry descriptor for reading block-aligned storage data directly into arena memory slices without intermediate staging. |
| `src/osd/oob_direct_read_cacher.h`| `ceph::osd::oob::direct_read_cacher_t` | 1, 2 | Dynamic `md_config_obs_t` configuration observer caching the `osd_oob_direct_read` setting to avoid lock contention on read paths. |
| `src/osd/oob_read_delivery.h`| `ceph::osd::oob::read_push` | 4 | Encapsulates a prepared read push operation: index, placement plan, bufferlist payload, sparse maps, executor, token, bounds, and CRC requests. |
| `src/osd/oob_read_delivery.h`| `ceph::osd::oob::oob_reply` | 4 | Tracks completion of asynchronous RDMA pushes for an in-flight read reply before transmitting `MOSDOpReply`. |
| `src/osd/oob_pull.h` | `ceph::osd::oob::pull_op` | 4 | Validated parameters for a pulled write op (index, length, base offset, token, executor, requested CRCs). |
| `src/osd/oob_pull.h` | `ceph::osd::oob::pull_result` | 4 | Result container for an individual pulled write op (status code, started flag, payload `bufferlist`, and `oob_result_t`). |
| `src/osd/oob_pull.h` | `ceph::osd::oob::pull_set` | 4 | Thread-safe state container tracking the collection of pulled writes for a `OpRequest`; manages request parking, kick notifications, and payload consumption. |
| `src/osd/oob_pull.h` | `ceph::osd::oob::PGOobPullKick` | 4 | Op queue kick item dispatched to wake a parked PG request once RDMA read transfers complete on background transfer threads. |
| `src/osd/oob_xfer.h` | `ceph::osd::oob::bounds_t` | 4 | Monotonic timestamps defining time windows for transfer start (`post_by`) and completion deadline (`land_by`) based on pool delivery lease. |
| `src/osd/oob_xfer.h` | `ceph::osd::oob::transfer_service` | 1, 4 | Thread pool managing asynchronous background execution of RDMA pushes and pulls, isolating PG workers from fabric blocking. |
| `src/osd/oob_abandoned.h` | `ceph::osd::oob::abandoned_plans<Buf>` | 2, 5 | Bookkeeping template tracking timed-out cuObject RDMA writes to safely reclaim staging buffers once late hardware completions arrive. |

---

## 4. OOB APIs and Key Functions

| Functional Category | Subsystem / Header | Function / Method Signature | Purpose & Description |
|---|---|---|---|
| **Cat 1: Init / Shutdown / Config** | `common/oob_config.h` | `resolve(CephContext*, string_view, location_t*, string*)` | Discovers daemon's RDMA network binding from `oob_addr`, `oob_network`, `oob_network_interface`, and sysfs RoCE/IB tables. |
| **Cat 1: Init / Shutdown / Config** | `common/oob_config.h` | `find_rdma_gid(...)` / `find_rdma_port(...)` | Inspects sysfs tables to locate RoCE GID index or InfiniBand/IPoIB device port. |
| **Cat 1: Init / Shutdown / Config** | `common/oob_config.h` | `with_net_raw(const function<void()>&, string*)` | Elevates `CAP_NET_RAW` privileges temporarily when opening raw-socket-based endpoints (e.g., Ultra Ethernet `uet` provider). |
| **Cat 1: Init / Shutdown / Config** | `common/oob_config.h` | `keep_caps(...)`, `keep_only_net_raw(...)`, `drop_net_raw(...)` | Linux capability retention and trimming helpers for `--setuser` privilege separation. |
| **Cat 1: Init / Shutdown / Config** | `common/oob_config.h` | `read_transports(CephContext* cct)` | Parses `oob_client_transports` and `oob_cluster_transport` into `oob_transports`. |
| **Cat 1: Init / Shutdown / Config** | `common/oob_config.h` | `memory(CephContext*)`, `dc_key(...)`, `parse_dc_key(...)` | Parses `oob_memory` and cuObject DC key configuration parameters. |
| **Cat 1: Init / Shutdown / Config** | `common/rdma_token.h` | `parse_transport_list(...)`, `libfabric_name(...)`, `is_libfabric_provider(...)` | Configuration string tokenizers for transport lists and provider naming. |
| **Cat 1: Init / Shutdown / Config** | `osd/oob_xfer.h` | `transfer_service::start(int threads)`, `transfer_service::stop()` | Starts and stops the OSD background transfer worker threads. |
| **Cat 1: Init / Shutdown / Config** | `osd/oob_executor.h` | `OSDOobExecutor::quiesce(mono_clock::time_point until)` | Drains active transfers and refuses new submissions prior to executor shutdown. |
| **Cat 1: Init / Shutdown / Config** | `osd/oob_direct_read_cacher.h` | `direct_read_cacher_t::get()`, `handle_conf_change(...)` | Dynamic configuration observer caching `osd_oob_direct_read` setting. |
| **Cat 2: Managing Memory** | `common/oob_arena.h` | `Arena::create(uint64_t size, std::string* err)` | Allocates and initializes the pinned OOB memory arena backing RDMA window registrations. |
| **Cat 2: Managing Memory** | `common/oob_arena.h` | `Arena::alloc(uint64_t len)`, `Arena::free(uint64_t offset, uint64_t len)` | Allocates and releases power-of-two slices (1 MiB to 64 MiB) from the buddy allocator. |
| **Cat 2: Managing Memory** | `common/oob_arena.h` | `Arena::alloc_shared(uint64_t len)`, `Arena::hold(...)` | Allocates reference-counted shared buffers for zero-copy handoff across layers. |
| **Cat 2: Managing Memory** | `common/oob_arena.h` | `Arena::alloc_shared_ptr(uint64_t len)` | Allocates an arena slice wrapped in a `ceph::buffer::ptr` with automatic refcount cleanup. |
| **Cat 2: Managing Memory** | `common/oob_arena.h` | `Arena::reserve(uint64_t len)`, `Arena::unreserve(...)` | Reserves permanent contiguous blocks (multiples of 64 MiB) for persistent gather window pools. |
| **Cat 2: Managing Memory** | `osd/oob_direct_read.h` | `arena_layout(span<arena_read_t>, uint64_t align, ...)` | Calculates block-aligned offsets for direct ObjectStore reads into arena buffers without intermediate data copies. |
| **Cat 2: Managing Memory** | `osd/oob_executor.h` | `OSDOobExecutor::acquire_window(size_t size)` | Lends a registered memory slice from the persistent gather window pool for peer EC shard pushes. |
| **Cat 2: Managing Memory** | `osd/oob_executor.h` | `OSDOobExecutor::release_window(uint64_t id, uint64_t quarantine_ms)` | Returns a gather window to the pool, holding it in quarantine to guard against late fabric writes. |
| **Cat 2: Managing Memory** | `osd/oob_abandoned.h` | `abandoned_plans::abandon(...)`, `credit(...)`, `drop()` | Bookkeeping template tracking and reclaiming timed-out staging buffers on completion. |
| **Cat 3: RDMA Tokens & Results** | `common/rdma_token.h` | `parse_rdma_token(string_view token)` | Extracts virtual memory address and size from opaque cuObject / OFI RDMA token strings. |
| **Cat 3: RDMA Tokens & Results** | `common/rdma_token.h` | `is_ofi_token(...)`, `is_cuobj_descriptor(...)` | Classifies token string formats (Libfabric `ofi1` vs cuObject DCT). |
| **Cat 3: RDMA Tokens & Results** | `common/rdma_token.h` | `delivery_t::is_pull()`, `empty()`, `encode()`, `decode()` | Request delivery descriptor methods determining pull vs push and serializing across wire. |
| **Cat 3: RDMA Tokens & Results** | `common/rdma_token.h` | `attempt_flags(bool placed, bool started, bool landed_promise)` | Translates low-level transfer outcomes into reply flags (`FLAG_LANDED`, `FLAG_DECLINED`). |
| **Cat 3: RDMA Tokens & Results** | `common/rdma_token.h` | `fold_transfer_flags(const vector<uint32_t>&, uint64_t)` | Aggregates sub-read results (e.g., split/striped reads) into combined status flags. |
| **Cat 3: RDMA Tokens & Results** | `common/rdma_token.h` | `attempt_settled(const vector<uint32_t>& parts)` | Validates whether retried attempts have completely landed or declined before permitting retransmission. |
| **Cat 3: RDMA Tokens & Results** | `common/rdma_token.h` | `prior_attempts_settled(...)`, `any_pull(...)` | Inspects per-op delivery lists for `FLAG_PRIOR_SETTLED` and active pulled writes. |
| **Cat 4: Generic Executor** | `osd/oob_placement.h` | `linear_plan(uint64_t base_offset, uint64_t data_len)` | Generates a contiguous placement plan for replicated reads and simple extents. |
| **Cat 4: Generic Executor** | `osd/oob_placement.h` | `ec_direct_plan(...)` | Computes interleaved stripe chunk placements for direct client reads from individual EC shards. |
| **Cat 4: Generic Executor** | `osd/oob_placement.h` | `sparse_plan(...)` | Builds a placement plan mapping sparse extent maps to client window offsets. |
| **Cat 4: Generic Executor** | `osd/oob_placement.h` | `plan_bytes(const placement_plan& plan)` | Calculates total byte count across all triples in a placement plan. |
| **Cat 4: Generic Executor** | `osd/oob_read_delivery.h`| `read_push_possible(...)`, `plan_read_push(...)` | Validates read push prerequisites and constructs prepared `read_push` object under PG lock. |
| **Cat 4: Generic Executor** | `osd/oob_read_delivery.h`| `submit_pushes(...)` | Submits prepared read pushes to `transfer_service` or executes them synchronously. |
| **Cat 4: Generic Executor** | `osd/oob_pull.h` | `pull_payloads(...)` | Validates write pull descriptors, charges the client throttle, and initializes `pull_set`. |
| **Cat 4: Generic Executor** | `osd/oob_pull.h` | `pull_set::park(...)`, `pull_set::consume(...)` | Manages request parking, kick targets, and payload consumption for pulled writes. |
| **Cat 4: Generic Executor** | `osd/oob_xfer.h` | `make_bounds(mono_clock::time_point received, double lease, ...)` | Establishes transfer posting and landing deadlines based on PG pool lease configuration. |
| **Cat 4: Generic Executor** | `osd/oob_xfer.h` | `transfer_service::submit(job)` | Dispatches push or pull jobs to background transfer threads. |
| **Cat 4: Generic Executor** | `osd/oob_xfer.h` | `decline_all(...)`, `reply_error_results(...)` | Fills declined flags for descriptor-bearing ops when an OSD op fails prior to data transfer. |
| **Cat 4: Generic Executor** | `osd/oob_executor.h` | `OSDOobExecutor::execute_plan(...)` | Virtual method executing an RDMA Write push of plan data to the target client window. |
| **Cat 4: Generic Executor** | `osd/oob_executor.h` | `OSDOobExecutor::execute_pull(...)` | Virtual method executing an RDMA Read pull of client payload into a local `bufferlist`. |
| **Cat 4: Generic Executor** | `osd/oob_executor.h` | `OSDOobExecutor::window_sync()` | Orders CPU memory reads after transport RDMA writes. |
| **Cat 5: cuObject Backend** | `osd/osd_cuobj.h` | `OSDCuObj::OSDCuObj(...)`, `execute_plan(...)`, `execute_pull(...)` | NVIDIA cuObject DC initiator executor managing per-thread DCIs and asynchronous batch polling. |
| **Cat 5: cuObject Backend** | `osd/osd_dc_target.h` | `OSDDcTarget::open(...)`, `token(...)`, `close()` | Initializes and manages an `ibv_dct` target over registered memory for cuObject gather windows. |
| **Cat 5: cuObject Backend** | `common/rdma_token.h` | `format_cuobj_descriptor(...)` | Serializes DCT connection parameters and window extents into cuObject descriptor format. |
| **Cat 6: libfabric Backend** | `osd/osd_ofi.h` | `OSDOfi::init(...)`, `execute_plan(...)`, `execute_pull(...)` | Libfabric (OFI) executor managing endpoint initialization, provider negotiation, and cut-off policies. |
| **Cat 6: libfabric Backend** | `osd/osd_ofi.h` | `OSDOfi::acquire_window(...)`, `release_window(...)` | Manages `ofi::WindowPool` for gather windows, re-keying memory registrations on release. |
| **Cat 7: Checksums & CRCs** | `common/rdma_token.h` | `fold_crc64_ranges(...)`, `fold_crc32c_ranges(...)` | Concatenates and combines per-range checksums into a canonical CRC covering non-contiguous plans. |
| **Cat 7: Checksums & CRCs** | `common/rdma_token.h` | `crc32c_canonical(...)`, `crc32c_combine(...)` | Calculates canonical Castagnoli CRC-32C and combines two CRC-32C values. |
| **Cat 7: Checksums & CRCs** | `osd/oob_placement.h` | `checksum_plan(...)` | Calculates per-triple `crc_range_t` values and combined checksums (`crc64`, `crc32c`) for executed plans. |

---

## 5. Caller Invocations and Interactions

### CORE Calls into OOB

| Caller File & Function / Context | OOB Class / API Called | Categories | Interaction & Purpose |
|---|---|---|---|
| `src/osd/OSD.cc`<br>`OSD::init()` | `ceph::oob::resolve()`, `ceph::oob::Arena::create()`, `ceph::oob::read_transports()`, `OSDOfi::init()`, `OSDCuObj`, `transfer_service::start()` | 1, 2, 5, 6 | Initializes OOB infrastructure: resolves network/GID bindings, instantiates memory arena, starts OFI and/or cuObject executors, and spawns `transfer_service` threads. |
| `src/osd/OSD.cc`<br>`OSD::shutdown()` | `OSDOobExecutor::quiesce()`, `transfer_service::stop()` | 1, 4 | Drains posted transfers, stops transfer worker threads, and releases RDMA resources cleanly. |
| `src/osd/OSD.h`<br>`OSDService::oob_executor_for()` | `OSDOobExecutor::handles()` | 4 | Routes an incoming delivery token to the appropriate executor (`OSDOfi` vs `OSDCuObj`). |
| `src/osd/PrimaryLogPG.cc`<br>`PrimaryLogPG::do_op()` | `ceph::rdma::any_pull()`, `ceph::osd::oob::pull_payloads()` | 3, 4 | Detects write pull ops; coordinates with `pull_set` to park the request and initiate background RDMA reads. |
| `src/osd/PrimaryLogPG.cc`<br>`PrimaryLogPG::complete_read_ctx()` | `read_push_possible()`, `plan_read_push()`, `submit_pushes()` | 4 | Prepares and dispatches RDMA push operations for completed client reads; fences conflicting writes until transfer finishes. |
| `src/osd/PrimaryLogPG.cc`<br>`PrimaryLogPG::do_osd_op_effects()` | `direct_read_cacher_t::get()`, `Arena::alloc_shared_ptr()`, `arena_layout()` | 1, 2 | When direct read is enabled (`osd_oob_direct_read`), reads data directly from BlueStore into arena buffers for zero-copy staging. |
| `src/osd/OpRequest.cc`<br>`OpRequest::init_oob()` | `MOSDOp::oob_deliveries`, `ceph::rdma::delivery_t` | 3 | Copies per-op delivery descriptors from incoming message into `OpRequest` execution context. |
| `src/messages/MOSDOp.h`<br>`MOSDOp::peek_pulled_len()` | `ceph::rdma::delivery_t::is_pull()` | 3 | Decodes pulled write extents early to calculate message cost for OSD weighted scheduling. |

### EC (Erasure Code) Calls into OOB

| Caller File & Function / Context | OOB Class / API Called | Categories | Interaction & Purpose |
|---|---|---|---|
| `src/osd/ec_gather.h`<br>`ec_gather_t::start()` | `OSDOobExecutor::acquire_window()` | 2, 4 | Primary OSD reserves an OOB gather window and attaches the window's RDMA token to `MOSDECSubOpRead`. |
| `src/osd/ec_gather.h`<br>`ec_gather_t::handle_sub_read_reply()` | `OSDOobExecutor::window_sync()`, `ceph::rdma::crc32c_canonical()`, `release_window()` | 2, 4, 7 | Synchronizes memory ordering after peer shards complete RDMA write pushes, verifies payload CRC32C, and returns the window to the pool. |
| `src/osd/ECBackend.cc`<br>`ECBackend::handle_sub_read()` | `OSDOobExecutor::execute_plan()`, `ec_direct_plan()` | 4 | Shard peer OSD pushes requested chunk bytes directly into primary's gather window via RDMA Write. |
| `src/osd/ECBackend.cc`<br>`ECBackend::extent_to_shard_extent()` | `ec_shard_chunks()`, `ec_direct_geometry` | 4 | Calculates stripe chunk geometry and bounds for direct client reads against individual EC data shards. |
| `src/osd/ECListener.h` | `ceph::osd::oob::direct_read_t` | 1, 2 | Propagates OOB direct read flags and configuration across EC backend event listeners. |

### RGW Calls into OOB

| Caller File & Function / Context | OOB Class / API Called | Categories | Interaction & Purpose |
|---|---|---|---|
| `src/rgw/rgw_appmain.cc`<br>`main()` / `rgw_init()` | `ceph::oob::read_transports()`, `ceph::oob::Arena::create()`, `rgw_keeps_net_raw()`, `keep_only_net_raw()`, `drop_net_raw()` | 1, 2 | Scaffolds RGW out-of-band environment, manages Linux process capabilities (`CAP_NET_RAW` for UET), and configures RC transport session handlers. |
| `src/rgw/rgw_op.cc`<br>`RGWGetObj::execute()` | `ceph::rdma::delivery_t`, `ceph::rdma::parse_rdma_token()`, `rgw_rdma_fence` | 3 | Parses S3 client RDMA request headers (`x-amz-meta-rdma-token`, base offset), attaches `delivery_t` to librados read operations, and fences client memory windows. |
| `src/rgw/rgw_op.cc`<br>`RGWPutObj::execute()` | `delivery_t::FLAG_PULL`, `ceph::rdma::oob_result_t` | 3, 7 | Initiates OSD-direct PUT operations via pulled writes; validates returned CRC64-NVME and CRC32C checksums against client expectations. |
| `src/rgw/rgw_rdma_rc_session.cc` | `ceph::oob::Arena`, `ceph::ofi::*`, `ceph::rdma::oob_transports` | 1, 2, 6 | Manages point-to-point Reliable Connection (RC) RDMA sessions for high-performance S3 client connections. |
| `src/rgw/driver/rados/rgw_rados.cc` | `librados::ObjectReadOperation::set_oob_delivery()` | 3 | Forwards OOB delivery descriptors down into the librados / Objecter pipeline for dispatch to OSDs. |


---

## 6. Recommendations for Encapsulation & Code Reduction

A detailed review of the prototype code across **CORE**, **EC**, and **RGW** reveals several opportunities to improve modular encapsulation, eliminate duplication, and reduce the volume of modified code outside `src/common/oob_*` and `src/osd/oob_*`.

The recommendations below identify specific logic in caller modules that can be moved into the appropriate OOB functional categories (Categories 1–7), along with estimates of code movement and implementation difficulty.

---

### Recommendation 1: Consolidate Client Window Validation & Transport Resolution

- **Current Location**: `src/rgw/rgw_op.cc` (`rdma_osd_direct`, `RGWGetObj::select_rdma_mode`, `RGWGetObj::rdma_write_staged`, `RGWPutObj::execute`).
- **Target Category**: **Category 1 (Config)** & **Category 3 (RDMA Tokens)**.
- **Problem**: RGW manually parses tokens, checks window bounds against object lengths, tests token format (`is_ofi_token`, `is_cuobj_descriptor`), and verifies if cluster/client transport configuration supports OSD-direct transfers. This logic is repeated across GET and PUT execution paths.
- **Proposed Refactoring**:
  - Introduce `ceph::rdma::validate_window(string_view token, uint64_t offset, uint64_t len, token_window* out = nullptr)` in `src/common/rdma_token.h`.
  - Introduce `ceph::oob::transport_supports_token(CephContext* cct, string_view token, bool osd_direct_enabled)` in `src/common/oob_config.h`.
- **Code Moved / Reduced from RGW**: ~120–180 lines.
- **Difficulty / Effort**: **Easy** (pure parameter extraction and validation helper functions).

---

### Recommendation 2: Move RDMA Fencing & Landing State Machine to Common OOB

- **Current Location**: `src/rgw/rgw_rdma_fence.h` (`delivery_fence()`, `fence_needed()`, `landing_reports`, `passthrough_landing()`).
- **Target Category**: **Category 3 (RDMA Tokens & Results)** & **Category 4 (Generic Executor)**.
- **Problem**: `rgw_rdma_fence.h` defines transport fence bounds (`MAX_CUTOFF_LATE_TOLERANCE`), evaluates whether client results require waiting (`fence_needed()`), and implements the `landing_reports` probe/hold state machine. These rules reflect generic OSD RDMA transport guarantees (e.g. `FI_DELIVERY_COMPLETE` vs delayed landing) rather than S3-specific logic.
- **Proposed Refactoring**:
  - Relocate `landing_reports` and `fence_needed()` to a new common header `src/common/rdma_fence.h` or into `src/common/rdma_token.h` / `src/osd/oob_xfer.h`.
  - RGW simply instantiates or queries the common `landing_reports` tracker.
- **Code Moved / Reduced from RGW**: ~200–240 lines.
- **Difficulty / Effort**: **Easy** (self-contained state machine with no RGW-internal dependencies).

---

### Recommendation 3: Encapsulate Direct Storage Read Layout & Buffer Acquisition

- **Current Location**: `src/osd/PrimaryLogPG.cc` (`oob_direct_read_buffer`, `oob_read_into_arena`, `oob_async_reads_into_arena`).
- **Target Category**: **Category 2 (Managing Memory)** & **Category 4 (Generic Executor)**.
- **Problem**: `PrimaryLogPG.cc` contains ~150 lines of boilerplate verifying whether direct read is enabled, looking up the executor, checking `stages_from_arena()`, verifying `read_push_possible()`, aligning geometry with `arena_layout()`, and allocating shared buffer pointers from `Arena`.
- **Proposed Refactoring**:
  - Create a helper `ceph::osd::oob::prepare_direct_read(Arena* arena, OSDOobExecutor* exec, const delivery_t& delivery, const osd_req_op& op, uint64_t block_size, arena_read_t* layout, ceph::buffer::ptr* out_ptr)` in `src/osd/oob_read_delivery.h`.
  - `PrimaryLogPG` invokes this single entry point during read preparation.
- **Code Moved / Reduced from CORE**: ~100–150 lines.
- **Difficulty / Effort**: **Easy** (encapsulates read setup into an existing OOB translation unit).

---

### Recommendation 4: Modularize Pulled Write Parking & Hold State Management

- **Current Location**: `src/osd/PrimaryLogPG.cc` (`hold_for_oob_pull`, `maybe_wait_for_oob_pull`, `dump_oob_holds`, `oob_pull_holds` container).
- **Target Category**: **Category 4 (Generic Executor & Orchestration)**.
- **Problem**: `PrimaryLogPG` manages object-level hold queues (`oob_pull_holds`) where concurrent client requests on the same object wait while an in-flight pulled write finishes RDMA read transfers. The map insertion, waiter queue traversal, and kick dispatch logic are embedded directly in `PrimaryLogPG.cc`.
- **Proposed Refactoring**:
  - Encapsulate the hold queue into a `class pull_hold_manager` in `src/osd/oob_pull.h`.
  - `PrimaryLogPG` delegates hold registration, wakeups, and JSON formatting to `pull_hold_manager`.
- **Code Moved / Reduced from CORE**: ~120–160 lines.
- **Difficulty / Effort**: **Moderate** (requires careful preservation of PG locking and kick queue interactions).

---

### Recommendation 5: Move MOSDOp Pulled Extent Stream Scanning to Token Module

- **Current Location**: `src/messages/MOSDOp.h` (`MOSDOp::peek_pulled_len()`).
- **Target Category**: **Category 3 (RDMA Tokens & Results)**.
- **Problem**: `MOSDOp.h` contains a ~75-line low-level binary buffer decoding function (`peek_pulled_len`) that parses Ceph wire structures (locators, snaps, ops, and `delivery_t` descriptors) to calculate scheduler cost for pulled writes prior to full message decode.
- **Proposed Refactoring**:
  - Move the buffer iterator decoding logic to `ceph::rdma::decode_pulled_extents_len(ceph::buffer::list::const_iterator&)` in `src/common/rdma_token.h` / `src/common/rdma_token.cc`.
  - `MOSDOp::peek_pulled_len()` becomes a one-line forwarder.
- **Code Moved / Reduced from CORE**: ~60–80 lines.
- **Difficulty / Effort**: **Very Easy** (pure wire decode logic extraction).

---

### Recommendation 6: Encapsulate EC Shard Gather Window Lifecycle into RAII Session

- **Current Location**: `src/osd/ec_gather.h` (`ec_gather_t::start`, `handle_sub_read_reply`), `src/osd/ECBackend.cc`.
- **Target Category**: **Category 2 (Managing Memory)**, **Category 4 (Generic Executor)** & **Category 7 (Checksums)**.
- **Problem**: `ec_gather_t` directly calls `acquire_window`, serializes tokens into `MOSDECSubOpRead`, orders memory barriers via `window_sync()`, calculates Castagnoli CRC-32C, and manages quarantine timeouts upon error.
- **Proposed Refactoring**:
  - Introduce an RAII wrapper `class oob_gather_receiver` in `src/osd/oob_executor.h` / `src/osd/ec_gather.h`.
  - `oob_gather_receiver` manages window acquisition, token generation, memory synchronization, CRC validation against `oob_result_t`, and automatic release with appropriate quarantine delay upon destruction.
- **Code Moved / Reduced from EC**: ~80–120 lines.
- **Difficulty / Effort**: **Easy** (standard RAII encapsulation around `OSDOobExecutor` window methods).

---

### Recommendation 7: Unify RGW and OSD Dynamically Connected Target (DCT) Management

- **Current Location**: `src/rgw/rgw_rdma_dc_target.cc` / `.h` and `src/osd/osd_dc_target.cc` / `.h`.
- **Target Category**: **Category 5 (cuObject Executor Backend)** & **Category 2 (Memory)**.
- **Problem**: Both RGW (for S3 RDMA relay targets) and OSD (for cuObject EC gather targets) create an `ibv_dct` using `common/rdma_dc_target.h`, register memory buffers, bring the DCT to RTR state, and format cuObject descriptor tokens. Much of this code is duplicated between `rgw_rdma_dc_target.*` and `osd_dc_target.*`.
- **Proposed Refactoring**:
  - Consolidate common DCT initialization and lifecycle logic into `ceph::rdma::dc_target_pool` in `src/common/rdma_dc_target.h` / `.cc`.
  - Both `OSDDcTarget` and `rgw_rdma_dc_target` become thin adapters over this shared class.
- **Code Moved / Deduplicated**: ~100–140 lines.
- **Difficulty / Effort**: **Easy** (straightforward deduplication of Verbs DCT setup logic).

---

### Summary of Recommendations

| # | Recommendation | Source Area | Target Categories | Est. Lines Moved / Reduced | Implementation Difficulty |
|---|---|---|---|---|---|
| **1** | Client Window Validation & Transport Resolution Helper | RGW (`rgw_op.cc`) | Cat 1, Cat 3 | ~120–180 lines | **Easy** |
| **2** | Move RDMA Fencing & Landing State Machine to Common | RGW (`rgw_rdma_fence.h`) | Cat 3, Cat 4 | ~200–240 lines | **Easy** |
| **3** | Direct Read Staging & Arena Allocation Helper | CORE (`PrimaryLogPG.cc`) | Cat 2, Cat 4 | ~100–150 lines | **Easy** |
| **4** | Modularize Pulled Write Parking & Hold State Management | CORE (`PrimaryLogPG.cc`) | Cat 4 | ~120–160 lines | **Moderate** |
| **5** | Move `MOSDOp` Pulled Extent Scanning to Token Module | CORE (`MOSDOp.h`) | Cat 3 | ~60–80 lines | **Very Easy** |
| **6** | Encapsulate EC Gather Window Lifecycle into RAII Session | EC (`ec_gather.h`) | Cat 2, Cat 4, Cat 7 | ~80–120 lines | **Easy** |
| **7** | Unify RGW and OSD DC Target Management | RGW / OSD DC Targets | Cat 2, Cat 5 | ~100–140 lines | **Easy** |
| | **Total Estimated Code Reduction in CORE, EC, and RGW** | | | **~780–1,070 lines** | |
