# TOP Config Format

`top_config_load_file()` reads a plain `key = value` file and writes the
manual, non-topology-owned portion of `top_config_t`. Blank lines are ignored.
`#` starts a comment unless it is inside quotes.

String values may be unquoted when they contain no `#`, or quoted with `'...'`
or `"..."`. Use `null` or `none` for a NULL string pointer. Integer sizes accept
plain bytes or `B`, `K`, `KB`, `KiB`, `M`, `MB`, `MiB`, `G`, `GB`, `GiB`
suffixes.
Booleans accept `true/false`, `yes/no`, `on/off`, or `1/0`.

This parser treats `KB`, `MB`, and `GB` as binary aliases of `KiB`, `MiB`, and
`GiB`. For example, `1MiB = 1048576B`, and `1MB` is parsed the same way.

Topology-owned keys are intentionally excluded from the file format:

- `comch.dev_pci_addr`
- `comch.dev_rep_pci_addr`
- `dma.dev_pci_addr`
- `rnet.local_ip`
- `rnet.oob_port`
- `rnet.local_oob_port`
- `rnet.peer_oob_port`

Those values come from the local and peer node entries in `topology_path`.

All remaining manual config fields are addressable:

```ini
mode = reduce                  # none/exchange/bypass, reduce, distinct, sort, or 0..3
transport = dpu                # parsed for shared host/DPU configs, ignored by top_dpu
partitioner = hash             # parsed for shared host/DPU configs, ignored by top_dpu
block_size = 1MiB
num_worker_lcore = 4
enable_host_mapper_compute = false  # parsed for shared host/DPU configs, ignored by top_dpu
computation_ratio = 0.75
enable_spill_back = true
analysis.log_level = block
worker_mapper_call_ratio = 3
worker_read_aggr_call_ratio = 1

topology_path = "topology/topology.example.txt"

input.total_entries = 4194304
input.pairs_per_mapper = 1048576   # optional when total_entries is divisible
input.num_mapper = 4               # should match topology / MSG_INIT
input.num_reducer = 4              # should match topology / MSG_INIT
input.distinct_keys = 65536
input.distribution = uniform       # uniform or zipf
input.uniform_mode = 0
input.order_mode = 0               # zipf-only ordering mode
input.zipf_skew = 1.1
input.seed = 1

output.dir = "output"          # parsed for shared host/DPU configs, ignored by top_dpu
output.prefix = "reducer"      # parsed for shared host/DPU configs, ignored by top_dpu
analysis.log_level = block     # off|block; controls DPU block-analysis logs only

comch.server_name = cc_default

rnet.dev_name = mlx5_0
rnet.port_num = 1
rnet.chunk_size = 1MiB
rnet.total_size = 128MiB
rnet.max_queue_depth = 64
rnet.max_retry = 7
rnet.gid_index = auto          # auto, ib, or explicit integer index
```

Use explicit mapper sections in new configs:

```ini
host_mapper.type = hashmap_stable
host_mapper.nrows = 0
host_mapper.ncols = 0
host_mapper.hm_num_buckets = 65537
host_mapper.hm_max_entries = 32749
host_mapper.hm_bucket_ratio = 2.0
host_mapper.arr_table_size = 0
host_mapper.cms_depth = 2
host_mapper.cms_width = 0
host_mapper.cms_aging_interval = 1024
host_mapper.cms_estimate_interval = 128
host_mapper.gcms_depth = 2
host_mapper.gcms_width = 65536
host_mapper.gcms_aging_interval = 1024
host_mapper.gcms_estimate_interval = 128
host_mapper.gcms_split_by_rid = false
host_mapper.use_auto_size = false
host_mapper.max_aggregator_size = 64MiB
host_mapper.auto_cms_ratio = 0.20
host_mapper.op_mode = reduce
host_mapper.reduce_fn = sum

dpu_mapper.type = hashmap_stable
dpu_mapper.op_mode = reduce
dpu_mapper.reduce_fn = sum

reducer.type = hashmap_unlimited
reducer.op_mode = reduce
reducer.reduce_fn = sum
```

`dpu_mapper.*` is the mapper aggregation config consumed by `top_dpu`.
`host_mapper.*` is accepted for shared-file compatibility so the same file can
also be consumed by `top_host`. Legacy `mapper.*` / `mapper_aggr_config.*`
aliases are still accepted and copied into both mapper roles when the explicit
role-specific blocks are absent.

Aggregator type names:

`hashmap_unlimited`, `hashmap_stable`, `hashmap_flush`, `array_fifo`,
`array_cms`, `array_global_cms`. Short aliases `unlimited`, `stable`, `flush`,
`fifo`, `cms`, `global_cms`, and letters `a` through `f` are also accepted.

For `array_global_cms`, `gcms_split_by_rid = true` changes the shared CMS from
one array-wide sketch to one sketch per reducer column (`rid`). In that mode,
`gcms_width` is the total width before equal division across `ncols`, so it
must be divisible by `ncols`.

Aggregator operator names:

`reduce`, `distinct`. `distinct` means deduplicate exact `(key, val)` pairs.
When top-level `mode = distinct`, `top_init()` forces both mapper and reducer
aggregators into `distinct` regardless of the per-aggregator setting.

`reduce_fn` is a C function pointer, so the file format supports only named
built-ins: `none`, `sum`, `max`, `min`, `replace`, and `keep`. It is used only
for `reduce` mode; `distinct` mode ignores it.

For hashmap auto-size mode, `hm_bucket_ratio` controls the target bucket count
relative to entries. `2.0` means roughly two buckets per entry (load factor
about `0.5`). It is ignored unless `use_auto_size = true`.

Unmentioned fields are left zero/NULL. This is intentional: `top_init()` and
topology loading still normalize defaultable runtime fields such as RNET chunk
and total sizes.

The `input.*` block is accepted for host/DPU config alignment and for
benchmark-style experiment bookkeeping. The DPU runtime still derives the
authoritative mapper/reducer placement from topology plus `MSG_INIT`.

`topology_path` is mandatory. The topology file is authoritative for:

- which node is local
- the local node's `eid`
- mapper and reducer placement
- local `comch.*` device PCI addresses
- local `dma.*` device PCI address
- local `rnet.local_ip`
- all per-node RNET OOB ports

`MSG_INIT` is still required, but `top_init()` now validates its `eid`,
`num_mapper`, and `num_reducer` against the topology instead of treating those
fields as the primary source of truth.

The startup Comch handshake is now explicit:

- one `MSG_INIT`
- one `MSG_MMAP_EXPORT` for the host write mmap
- one `MSG_MMAP_EXPORT` for the host read mmap
- one additional `MSG_MMAP_EXPORT` for the host spill mmap when
  `enable_spill_back = true`

These messages may arrive in any order after the Comch connection is accepted.
Duplicate, missing, or unexpected export regions are treated as initialization
errors.
