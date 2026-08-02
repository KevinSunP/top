`local_compat/` is the only repo-local compatibility shim directory used for
headers-only builds on machines that do not have DOCA, DPDK, `libbsd`, or
rdma-core installed.

Build paths:

- Remote/default build:
  `make`
  Uses `pkg-config` and expects the real vendor SDKs/libraries to be installed.

- Local compile-only check:
  `make compile-local`
  Uses headers from `/home/ksun/Desktop/code/.lib/...` plus shims from
  `local_compat/include/`, and does not try to link vendor libraries.

Relevant local-build overrides:

- `TOP_LOCAL_VENDOR_ROOT`
- `TOP_LOCAL_DOCA_ROOT`
- `TOP_LOCAL_DPDK_ROOT`
- `TOP_LOCAL_RDMA_ROOT`
- `TOP_LOCAL_LINK`

The forwarding headers under `local_compat/include/infiniband/` exist only to
map `<infiniband/...>` includes onto the local rdma-core header checkout. No
compatibility files are added under the top-level `bsd/`, `infiniband/`, or
`rdma_compat/` directories.
