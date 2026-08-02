#include "topology.h"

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

int
rnet_register_peer(const char *peer_ip, uint16_t peer_oob_port)
{
    (void)peer_ip;
    (void)peer_oob_port;
    return 0;
}

static int
write_temp_topology(char *path, size_t path_size, const char *contents)
{
    FILE *fp;
    int fd;

    snprintf(path, path_size, "/tmp/topology_test_XXXXXX");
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
    topology_t *topology = NULL;
    struct rnet_config cfg;
    char path[128];
    const char *contents =
        "# topology parser smoke test\n"
        "node 0 eid 10 host 192.168.1.10 host_port 6001 dpu 10.0.0.1 dpu_port 7001 comch 03:00.0 rep 03:00.1 dma 03:00.0 local\n"
        "node 1 eid 11 host 192.168.1.11 host_port 6002 dpu 10.0.0.2 dpu_port 7002 comch 05:00.0 rep 05:00.1 dma 05:00.0\n"
        "mappers 0, 2,4-5, 7 node 0\n"
        "mappers 1,3,6 node 1\n"
        "reducers 0-1 node 0\n"
        "reducers 2, 3 node 1\n";

    memset(&cfg, 0, sizeof(cfg));

    CHECK(write_temp_topology(path, sizeof(path), contents) == 0);
    CHECK(topology_load(&topology, path) == 0);

    CHECK(topology != NULL);
    CHECK(topology->num_nodes == 2);
    CHECK(topology->num_mappers == 8);
    CHECK(topology->num_reducers == 4);
    CHECK(topology_get_local_node(topology)->node_id == 0);
    CHECK(topology_mapper_node(topology, 0)->node_id == 0);
    CHECK(topology_mapper_node(topology, 1)->node_id == 1);
    CHECK(topology_mapper_node(topology, 2)->node_id == 0);
    CHECK(topology_mapper_node(topology, 3)->node_id == 1);
    CHECK(topology_mapper_node(topology, 4)->node_id == 0);
    CHECK(topology_mapper_node(topology, 5)->node_id == 0);
    CHECK(topology_mapper_node(topology, 6)->node_id == 1);
    CHECK(topology_mapper_node(topology, 7)->node_id == 0);
    CHECK(topology_route_reducer(topology, 0)->node_id == 0);
    CHECK(topology_route_reducer(topology, 1)->node_id == 0);
    CHECK(topology_route_reducer(topology, 2)->node_id == 1);
    CHECK(topology_route_reducer(topology, 3)->node_id == 1);
    CHECK(topology_is_local_reducer(topology, 0));
    CHECK(!topology_is_local_reducer(topology, 2));
    CHECK(strcmp(topology_host_ip_for_node(topology, 1), "192.168.1.11") == 0);
    CHECK(topology_host_port_for_node(topology, 1) == 6002);
    CHECK(strcmp(topology_peer_ip_for_reducer(topology, 2), "10.0.0.2") == 0);
    CHECK(topology_peer_port_for_node(topology, 1) == 7002);

    CHECK(topology_apply_rnet_config(topology, &cfg) == 0);
    CHECK(cfg.local_ip != NULL);
    CHECK(strcmp(cfg.local_ip, "10.0.0.1") == 0);
    CHECK(cfg.local_oob_port == 7001);
    CHECK(cfg.oob_port == 7001);

    free((void *)cfg.local_ip);
    topology_destroy(&topology);
    unlink(path);
    printf("test_topology: PASS\n");
    return 0;
}
