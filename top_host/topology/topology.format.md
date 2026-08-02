# TOP Topology Format

`topology_load()` reads a line-oriented topology description that is
authoritative for node identity, mapper/reducer placement, and local device
selection during initialization.

Blank lines and `#` comments are ignored.

## Node lines

Each node must be declared with:

```text
node <node_id> eid <eid> host <host_ipv4> host_port <tcp_port> \
    dpu <dpu_ipv4> dpu_port <rnet_oob_port> \
    comch <pci_bdf> rep <pci_bdf> dma <pci_bdf> [local]
```

Rules:

- Exactly one node must include the trailing `local` marker.
- `node_id` and `eid` must be unique across the file.
- `host` and `dpu` IPs must each be unique within their own namespace.
- `eid` is the executor id of that DPU node.
- `host` and `host_port` are used by host-to-host TCP transport.
- `dpu` and `dpu_port` are used by DPU-side RNET peer registration.
- For `top_dpu`, `comch` and `dma` are the local PF BDFs and `rep` is the
  local Comch representor BDF.
- For `top_host` in DPU transport mode, `rep` is used as the host-side DOCA
  device BDF for both Comch client setup and DMA setup. This matches the
  deployment where the host reaches the DPU through the DPU-visible
  representor-facing function rather than the PF strings used on the DPU.
- The topology file owns local PCI addresses and per-node RNET OOB ports. The
  manual config file no longer accepts overlapping keys for those settings.
- Legacy aliases `host_ip`, `tcp_port`, `dpu_ip`, `ip`, `dpu_port`, and
  `port` are still accepted by the parser, but new files should use the
  explicit `host`/`host_port` and `dpu`/`dpu_port` spelling.

## Mapper and reducer placement

Mapper and reducer ownership is expressed separately:

```text
mapper <expr> node <node_id>
reducer <expr> node <node_id>
```

Aliases `mappers` and `reducers` are also accepted.

`<expr>` is a comma-separated list of items, where each item is either a single
id or an inclusive range:

```text
mapper 0 node 0
mapper 0-15 node 0
mapper 0,2,4,6,8,10,12,14 node 0
mapper 0-7,16-23 node 0
reducer 0, 1, 4-7 node 1
```

Rules:

- Mapper ids must be contiguous from `0`.
- Reducer ids must be contiguous from `0`.
- Every mapper and reducer must be assigned exactly once.
- Every assignment must reference a declared node.

## Initialization semantics

During `top_init()`:

1. The topology is parsed before Comch/DMA setup.
2. The local node selects `ctx->eid`, local device PCI addresses, and local
   RNET bind parameters.
3. The mapper/reducer counts seed local control structures before host traffic.
4. Startup then waits for one `MSG_INIT` and the required `MSG_MMAP_EXPORT`
   messages (`write`, `read`, and optional `spill`) in any order.
5. `MSG_INIT` is validated against topology for `eid`, `num_mapper`, and
   `num_reducer`.

For `top_host`, the same topology file is also authoritative for:

- which host IP/port each node listens on in TCP mode
- which DPU IP/port each node exposes to the DPU-side transport
