#ifndef TOPOLOGY_H
#define TOPOLOGY_H

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

#include "../rnet/rnet.h"

#ifdef __cplusplus
extern "C" {
#endif

struct topology_node {
    int node_id;
    int eid;
    char host_ip[16];
    uint16_t host_port;
    char dpu_ip[16];
    uint16_t dpu_port;
    char comch_dev_pci[32];
    char comch_rep_pci[32];
    char dma_dev_pci[32];
    char rnet_dev_name[64];
    uint8_t rnet_port_num;
    int rnet_gid_index;
    bool is_local;
};

typedef struct topology_node topology_node_t;

struct topology {
    topology_node_t *nodes;
    size_t num_nodes;
    int *mapper_node_ids;
    size_t num_mappers;
    int *reducer_node_ids;
    size_t num_reducers;
    int local_node_id;
    size_t local_index;
};

typedef struct topology topology_t;

int topology_load(topology_t **topology_out, const char *path);
void topology_destroy(topology_t **topology_ptr);

const topology_node_t *topology_get_node(const topology_t *topology, int node_id);
const topology_node_t *topology_get_local_node(const topology_t *topology);
const topology_node_t *topology_mapper_node(const topology_t *topology, int mid);
const topology_node_t *topology_route_reducer(const topology_t *topology, int rid);

bool topology_is_local_reducer(const topology_t *topology, int rid);
const char *topology_host_ip_for_node(const topology_t *topology, int node_id);
uint16_t topology_host_port_for_node(const topology_t *topology, int node_id);
const char *topology_peer_ip_for_reducer(const topology_t *topology, int rid);
uint16_t topology_peer_port_for_node(const topology_t *topology, int node_id);

int topology_apply_rnet_config(const topology_t *topology, struct rnet_config *cfg);
int topology_register_rnet_peers(const topology_t *topology);

int topology_collect_local_mappers(const topology_t *topology, int **ids_out,
    size_t *count_out);
int topology_collect_local_reducers(const topology_t *topology, int **ids_out,
    size_t *count_out);

#ifdef __cplusplus
}
#endif

#endif  // TOPOLOGY_H
