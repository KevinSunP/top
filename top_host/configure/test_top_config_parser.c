#include "top_config_parser.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

#define CHECK(cond) do { \
    if(!(cond)) { \
        fprintf(stderr, "CHECK failed at %s:%d: %s\n", __FILE__, __LINE__, #cond); \
        return 1; \
    } \
} while(0)

static int
write_temp_file(char *path, size_t path_size, const char *contents)
{
    FILE *fp;
    int fd;

    snprintf(path, path_size, "/tmp/top_config_parser_test_XXXXXX");
    fd = mkstemp(path);
    if(fd < 0) {
        return -1;
    }

    fp = fdopen(fd, "w");
    if(fp == NULL) {
        close(fd);
        return -1;
    }

    fputs(contents, fp);
    return fclose(fp);
}

int
main(void)
{
    top_config_t cfg;
    char path[128];
    const char *smoke_config =
        "# parser smoke test\n"
        "mode = reduce\n"
        "transport = dpu\n"
        "partitioner = hash\n"
        "block_size = 1048576B\n"
        "num_worker_lcore = 4\n"
        "computation_ratio = 0.5\n"
        "enable_host_mapper_compute = true\n"
        "enable_spill_back = yes\n"
        "topology_path = \"/tmp/topology.txt\"\n"
        "worker_mapper_call_ratio = 5\n"
        "worker_read_aggr_call_ratio = 2\n"
        "input.total_entries = 4096\n"
        "input.num_mapper = 4\n"
        "input.num_reducer = 4\n"
        "input.distinct_keys = 1024\n"
        "input.distribution = uniform\n"
        "input.uniform_mode = 1\n"
        "input.seed = 7\n"
        "output.dir = out\n"
        "output.prefix = rid\n"
        "comch.server_name = cc_default\n"
        "rnet.send_pool_blocks = 128\n"
        "rnet.recv_slots_per_peer = 64\n"
        "rnet.initial_credits = 16\n"
        "rnet.send_queue_depth = 128\n"
        "rnet.recv_queue_depth = 128\n"
        "rnet.max_pending_per_peer = 128\n"
        "host_mapper.type = stable\n"
        "host_mapper.nrows = 1\n"
        "host_mapper.ncols = 4\n"
        "host_mapper.hm_num_buckets = 257\n"
        "host_mapper.hm_max_entries = 128\n"
        "host_mapper.hm_bucket_ratio = 1.5\n"
        "host_mapper.arr_table_size = 512\n"
        "host_mapper.cms_depth = 2\n"
        "host_mapper.cms_width = 1024\n"
        "host_mapper.cms_aging_interval = 11\n"
        "host_mapper.cms_estimate_interval = 12\n"
        "host_mapper.gcms_depth = 3\n"
        "host_mapper.gcms_width = 2048\n"
        "host_mapper.gcms_aging_interval = 13\n"
        "host_mapper.gcms_estimate_interval = 14\n"
        "host_mapper.gcms_split_by_rid = true\n"
        "host_mapper.use_auto_size = true\n"
        "host_mapper.max_aggregator_size = 8192KB\n"
        "host_mapper.auto_cms_ratio = 0.25\n"
        "host_mapper.op_mode = distinct\n"
        "host_mapper.reduce_fn = sum\n"
        "dpu_mapper.type = flush\n"
        "dpu_mapper.op_mode = reduce\n"
        "dpu_mapper.reduce_fn = max\n"
        "dpu_mapper.hm_num_buckets = 509\n"
        "dpu_mapper.hm_max_entries = 255\n"
        "reducer_aggr_config.type = global_cms\n"
        "reducer_aggr_config.op_mode = reduce\n"
        "reducer_aggr_config.reduce_fn = max\n";
    const char *legacy_mapper_alias_config =
        "mode = reduce\n"
        "block_size = 1048576B\n"
        "num_worker_lcore = 4\n"
        "topology_path = \"/tmp/topology.txt\"\n"
        "mapper.type = unlimited\n"
        "mapper.op_mode = reduce\n"
        "mapper.reduce_fn = sum\n";
    const char *deprecated_overlap_config =
        "mode = reduce\n"
        "block_size = 1048576B\n"
        "num_worker_lcore = 4\n"
        "topology_path = \"/tmp/topology.txt\"\n"
        "comch.dev_pci_addr = \"03:00.0\"\n";

    memset(&cfg, 0, sizeof(cfg));
    CHECK(write_temp_file(path, sizeof(path), smoke_config) == 0);
    CHECK(top_config_load_file(path, &cfg) == 0);

    CHECK(cfg.mode == TOP_MODE_REDUCE);
    CHECK(cfg.transport == TOP_TRANSPORT_DPU);
    CHECK(cfg.partitioner == TOP_PARTITIONER_HASH);
    CHECK(cfg.block_size == SIZE_MB);
    CHECK(cfg.num_worker_lcore == 4);
    CHECK(cfg.computation_ratio == 0.5);
    CHECK(cfg.enable_host_mapper_compute == 1);
    CHECK(cfg.enable_spill_back == 1);
    CHECK(strcmp(cfg.topology_path, "/tmp/topology.txt") == 0);
    CHECK(cfg.worker_mapper_call_ratio == 5);
    CHECK(cfg.worker_read_aggr_call_ratio == 2);
    CHECK(cfg.input.total_entries == 4096);
    CHECK(cfg.input.num_mapper == 4);
    CHECK(cfg.input.num_reducer == 4);
    CHECK(cfg.input.distinct_keys == 1024);
    CHECK(cfg.input.distribution == TOP_INPUT_UNIFORM);
    CHECK(cfg.input.uniform_mode == 1);
    CHECK(cfg.input.seed == 7);
    CHECK(strcmp(cfg.output.dir, "out") == 0);
    CHECK(strcmp(cfg.output.prefix, "rid") == 0);
    CHECK(strcmp(cfg.comch.server_name, "cc_default") == 0);
    CHECK(cfg.comch.dev_pci_addr == NULL);
    CHECK(cfg.comch.dev_rep_pci_addr == NULL);
    CHECK(cfg.dma.dev_pci_addr == NULL);
    CHECK(cfg.rnet.local_ip == NULL);
    CHECK(strcmp(cfg.rnet.dev_name, "mlx5_0") == 0);
    CHECK(cfg.rnet.port_num == 1);
    CHECK(cfg.rnet.send_pool_blocks == 128);
    CHECK(cfg.rnet.recv_slots_per_peer == 64);
    CHECK(cfg.rnet.initial_credits == 16);
    CHECK(cfg.rnet.send_queue_depth == 128);
    CHECK(cfg.rnet.recv_queue_depth == 128);
    CHECK(cfg.rnet.max_pending_per_peer == 128);
    CHECK(cfg.has_host_mapper_aggr_config == 1);
    CHECK(cfg.has_dpu_mapper_aggr_config == 1);
    CHECK(cfg.host_mapper_aggr_config.type == AGGR_HASHMAP_STABLE);
    CHECK(cfg.host_mapper_aggr_config.nrows == 1);
    CHECK(cfg.host_mapper_aggr_config.ncols == 4);
    CHECK(cfg.host_mapper_aggr_config.hm_num_buckets == 257);
    CHECK(cfg.host_mapper_aggr_config.hm_max_entries == 128);
    CHECK(cfg.host_mapper_aggr_config.hm_bucket_ratio == 1.5);
    CHECK(cfg.host_mapper_aggr_config.gcms_split_by_rid == 1);
    CHECK(cfg.host_mapper_aggr_config.use_auto_size == 1);
    CHECK(cfg.host_mapper_aggr_config.max_aggregator_size == 8 * SIZE_MB);
    CHECK(cfg.host_mapper_aggr_config.op_mode == AGGR_OP_DISTINCT);
    CHECK(cfg.host_mapper_aggr_config.reduce_fn != NULL);
    CHECK(cfg.host_mapper_aggr_config.reduce_fn(2, 3) == 5);
    CHECK(cfg.dpu_mapper_aggr_config.type == AGGR_HASHMAP_FLUSH);
    CHECK(cfg.dpu_mapper_aggr_config.op_mode == AGGR_OP_REDUCE);
    CHECK(cfg.dpu_mapper_aggr_config.reduce_fn != NULL);
    CHECK(cfg.dpu_mapper_aggr_config.reduce_fn(2, 3) == 3);
    CHECK(cfg.dpu_mapper_aggr_config.hm_num_buckets == 509);
    CHECK(cfg.dpu_mapper_aggr_config.hm_max_entries == 255);
    CHECK(cfg.reducer_aggr_config.type == AGGR_ARRAY_GLOBAL_CMS);
    CHECK(cfg.reducer_aggr_config.op_mode == AGGR_OP_REDUCE);
    CHECK(cfg.reducer_aggr_config.reduce_fn != NULL);
    CHECK(cfg.reducer_aggr_config.reduce_fn(2, 3) == 3);

    top_config_parser_free(&cfg);
    unlink(path);

    memset(&cfg, 0, sizeof(cfg));
    CHECK(write_temp_file(path, sizeof(path), legacy_mapper_alias_config) == 0);
    CHECK(top_config_load_file(path, &cfg) == 0);
    CHECK(cfg.has_legacy_mapper_aggr_config == 1);
    CHECK(cfg.host_mapper_aggr_config.type == AGGR_HASHMAP_UNLIMITED);
    CHECK(cfg.dpu_mapper_aggr_config.type == AGGR_HASHMAP_UNLIMITED);
    top_config_parser_free(&cfg);
    unlink(path);

    memset(&cfg, 0, sizeof(cfg));
    CHECK(write_temp_file(path, sizeof(path), deprecated_overlap_config) == 0);
    CHECK(top_config_load_file(path, &cfg) < 0);
    unlink(path);

    printf("test_top_config_parser: PASS\n");
    return 0;
}
