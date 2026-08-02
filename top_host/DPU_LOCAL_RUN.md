# One-Node DPU Run Notes

These files are prepared for the one-host plus one-DPU workload:

- `distinct_keys = 524288`
- `total_entries = 16777216`
- `num_mapper = 4`
- `num_reducer = 4`
- `distribution = uniform`
- `uniform_mode = 1`

Prepared shared DPU-backed configs:

- `configure/top.dpu_local.none.conf`
- `configure/top.dpu_local.reduce.conf`
- `configure/top.dpu_local.distinct.conf`
- `configure/top.dpu_local.sort.conf`

The same four files also exist in the DPU tree:

- `.sync/top_dpu/configure/top.dpu_local.none.conf`
- `.sync/top_dpu/configure/top.dpu_local.reduce.conf`
- `.sync/top_dpu/configure/top.dpu_local.distinct.conf`
- `.sync/top_dpu/configure/top.dpu_local.sort.conf`

Prepared host-only TCP configs:

- `configure/top.host_local.none.conf`
- `configure/top.host_local.reduce.conf`
- `configure/top.host_local.distinct.conf`
- `configure/top.host_local.sort.conf`

Prepared topology template:

- `topology/topology_one_node_dpu.txt`

## Fields you must fill before running

Edit `topology/topology_one_node_dpu.txt` on both the host tree and the DPU
tree:

- `host`: the IPv4 address on `gpu1`
- `dpu`: the RDMA/OOB IPv4 address on `dpu1`
- `comch`: the DPU-side PF BDF used by the DPU Comch server
- `dma`: the DPU-side PF BDF used by the DPU DMA engine
- `rep`: the DPU-side representor BDF used by the DPU Comch server, and also
  the host-side DOCA device BDF used by `top_host` in DPU transport mode

## Discovery commands

On `dpu1`:

```bash
cd /path/to/top_dpu
pkg-config --modversion doca-common
make -C lib_wrappers/device_discovery
./lib_wrappers/device_discovery/build/wrapper_device_discovery
ip -4 addr
```

Use the discovery output for `comch`, `rep`, `dma`, and the `ibdev` name for
`rnet.dev_name`. Use the DPU RDMA IP as the `dpu` field in topology.

On `gpu1`:

```bash
ip -4 addr
```

Use the host-side reachable IPv4 as the `host` field in topology.

## Run order

Build on `dpu1`:

```bash
cd /path/to/top_dpu
pkg-config --modversion doca-common
make clean
make
```

Build on `gpu1`:

```bash
cd /path/to/top_host
make clean
make
```

Start the DPU side first, then the host side. Example for `reduce`:

On `dpu1`:

```bash
cd /path/to/top_dpu
sudo ./build/top_dpu -l 0-7 -n 4 -- configure/top.dpu_local.reduce.conf
```

On `gpu1`:

```bash
cd /path/to/top_host
./build/top_host configure/top.dpu_local.reduce.conf
```

Repeat with the matching `none`, `distinct`, and `sort` config names.

`top_dpu` still does not auto-exit after one shuffle round, so stop it
manually with `Ctrl-C` or `kill -INT` after `top_host` finishes.
