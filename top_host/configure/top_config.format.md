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

The host runtime adds four groups of fields on top of the shared DPU-aligned
structure:

- `transport = tcp|dpu`
- `partitioner = hash|range`
- `enable_host_mapper_compute` plus `computation_ratio`
- `input.*` for local mapper input generation
- `output.*` for local reducer result files

All remaining manual config fields are addressable:

```ini
mode = reduce                  # bypass, reduce, distinct, sort, or 0..3
transport = tcp                # tcp or dpu
partitioner = hash             # hash or range
block_size = 1MiB
num_worker_lcore = 4
enable_host_mapper_compute = false
computation_ratio = 0.75
enable_spill_back = true
analysis.log_level = off
worker_mapper_call_ratio = 3
worker_read_aggr_call_ratio = 1

topology_path = "topology/topology.example.txt"

input.total_entries = 4194304
input.pairs_per_mapper = 1048576   # optional when total_entries is divisible
input.num_mapper = 4               # must match topology
input.num_reducer = 4              # must match topology
input.distinct_keys = 65536
input.distribution = uniform   # uniform or zipf
input.uniform_mode = 0         # forwarded to kv_generator
input.order_mode = 0           # zipf-only ordering mode
input.zipf_skew = 1.1
input.seed = 1

output.dir = "output"
output.prefix = "reducer"
analysis.log_level = off     # parsed for shared configs, used only by top_dpu

comch.server_name = cc_default

# Parsed for compatibility, ignored by the host runtime:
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

`host_mapper.*` is used by the optional host-side mapper compute layer:

- `enable_host_mapper_compute = true` turns it on for `reduce`, `distinct`,
  and `sort`
- `computation_ratio` controls how much of each mapper block is consumed by
  that local compute stage before the remainder is forwarded
- for `reduce` and `distinct`, `host_mapper.*` selects the host-side mapper
  aggregator type and sizing
- for `sort`, the host-side compute path uses the shared sorter implementation,
  while `computation_ratio` still controls how much data is sorted on the
  mapper before transport

`dpu_mapper.*` is accepted so a single shared config file can also be consumed
by `top_dpu`. Legacy `mapper.*` / `mapper_aggr_config.*` aliases are still
accepted and copied into both mapper roles when the explicit role-specific
blocks are absent.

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
When top-level `mode = distinct`, the host final reducer aggregator is forced
into `distinct` regardless of the per-aggregator setting.

`reduce_fn` is a C function pointer, so the file format supports only named
built-ins: `none`, `sum`, `max`, `min`, `replace`, and `keep`. It is used only
for `reduce` mode; `distinct` mode ignores it.

For hashmap auto-size mode, `hm_bucket_ratio` controls the target bucket count
relative to entries. `2.0` means roughly two buckets per entry (load factor
about `0.5`). It is ignored unless `use_auto_size = true`.

Unmentioned fields are left zero/NULL. This is intentional: the host runtime
normalizes defaultable fields such as sort-mode partitioning, input
distribution, Zipf skew, output directory, and reducer aggregation defaults.

`topology_path` is mandatory. The topology file is authoritative for:

- which node is local
- the local node's `eid`
- mapper and reducer placement
- local `comch.*` device PCI addresses
- local `dma.*` device PCI address
- local `rnet.local_ip`
- all per-node RNET OOB ports

`MSG_INIT` is still required in DPU transport mode, but the host runtime
validates its `eid`, `num_mapper`, and `num_reducer` against the topology
instead of treating those fields as the primary source of truth.

The startup Comch handshake is now explicit:

- one `MSG_INIT`
- one `MSG_MMAP_EXPORT` for the host write mmap
- one `MSG_MMAP_EXPORT` for the host read mmap
- one additional `MSG_MMAP_EXPORT` for the host spill mmap when
  `enable_spill_back = true`

These messages may arrive in any order after the Comch connection is accepted.
Duplicate, missing, or unexpected export regions are treated as initialization
errors.
