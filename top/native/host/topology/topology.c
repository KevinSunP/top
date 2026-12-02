#include <topology/topology.h>

#include <arpa/inet.h>

#include <ctype.h>
#include <errno.h>
#include <limits.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#define TOPOLOGY_INITIAL_CAPACITY 8
#define TOPOLOGY_MAX_TOKENS 32
#define TOPOLOGY_UNASSIGNED_NODE (-1)

static char *
topology_trim(char *s)
{
    char *end;

    while(*s != '\0' && isspace((unsigned char)*s)) {
        ++s;
    }
    if(*s == '\0') {
        return s;
    }

    end = s + strlen(s) - 1;
    while(end >= s && isspace((unsigned char)*end)) {
        *end = '\0';
        --end;
    }

    return s;
}

static void
topology_strip_comment(char *line)
{
    char *comment;

    comment = strchr(line, '#');
    if(comment != NULL) {
        *comment = '\0';
    }
}

static int
topology_tokenize(char *line, char **tokens, int max_tokens)
{
    int count = 0;
    char *tok;

    tok = strtok(line, " \t\r\n");
    while(tok != NULL) {
        if(count >= max_tokens) {
            return -1;
        }
        tokens[count++] = tok;
        tok = strtok(NULL, " \t\r\n");
    }

    return count;
}

static int
topology_parse_int(const char *text, int *value_out)
{
    char *end = NULL;
    long value;

    if(text == NULL || value_out == NULL) {
        return -1;
    }

    errno = 0;
    value = strtol(text, &end, 10);
    if(errno != 0 || end == text || *end != '\0' ||
        value < INT_MIN || value > INT_MAX) {
        return -1;
    }

    *value_out = (int)value;
    return 0;
}

static int
topology_parse_port(const char *text, uint16_t *port_out)
{
    int value;

    if(topology_parse_int(text, &value) < 0 ||
        value <= 0 || value > UINT16_MAX) {
        return -1;
    }

    *port_out = (uint16_t)value;
    return 0;
}

static int
topology_parse_range(const char *text, int *start_out, int *end_out)
{
    const char *dash;
    char start_buf[32];
    size_t left_len;
    int start;
    int end;

    if(text == NULL || start_out == NULL || end_out == NULL) {
        return -1;
    }

    dash = strchr(text, '-');
    if(dash == NULL) {
        if(topology_parse_int(text, &start) < 0 || start < 0) {
            return -1;
        }
        *start_out = start;
        *end_out = start;
        return 0;
    }

    left_len = (size_t)(dash - text);
    if(left_len == 0 || left_len >= sizeof(start_buf)) {
        return -1;
    }

    memcpy(start_buf, text, left_len);
    start_buf[left_len] = '\0';
    if(topology_parse_int(start_buf, &start) < 0 ||
        topology_parse_int(dash + 1, &end) < 0 ||
        start < 0 || end < start) {
        return -1;
    }

    *start_out = start;
    *end_out = end;
    return 0;
}

static int
topology_copy_string(char *dst, size_t dst_size, const char *src)
{
    size_t len;

    if(dst == NULL || dst_size == 0 || src == NULL) {
        return -1;
    }

    len = strlen(src);
    if(len + 1 > dst_size) {
        return -1;
    }

    memcpy(dst, src, len + 1);
    return 0;
}

static int
topology_replace_owned_string(const char *src, const char **dst)
{
    char *dup;
    size_t len;

    if(dst == NULL || src == NULL) {
        return -1;
    }

    len = strlen(src) + 1;
    dup = (char *)malloc(len);
    if(dup == NULL) {
        return -1;
    }
    memcpy(dup, src, len);

    free((void *)*dst);
    *dst = dup;
    return 0;
}

static int
topology_has_node_id(const topology_t *topology, int node_id)
{
    return topology_get_node(topology, node_id) != NULL;
}

static int
topology_push_node(topology_t *topology, topology_node_t node, size_t *capacity)
{
    topology_node_t *nodes;
    size_t new_capacity;

    if(topology == NULL || capacity == NULL) {
        return -1;
    }

    if(topology_has_node_id(topology, node.node_id)) {
        return -1;
    }

    if(topology->num_nodes == *capacity) {
        new_capacity = (*capacity == 0) ?
            TOPOLOGY_INITIAL_CAPACITY : *capacity * 2;
        nodes = (topology_node_t *)realloc(topology->nodes,
            new_capacity * sizeof(*nodes));
        if(nodes == NULL) {
            return -1;
        }
        topology->nodes = nodes;
        *capacity = new_capacity;
    }

    topology->nodes[topology->num_nodes++] = node;
    return 0;
}

static int
topology_resize_assignment_array(int **arr, size_t *capacity, size_t need)
{
    int *new_arr;
    size_t old_capacity;
    size_t new_capacity;

    if(arr == NULL || capacity == NULL) {
        return -1;
    }

    if(need <= *capacity) {
        return 0;
    }

    old_capacity = *capacity;
    new_capacity = (*capacity == 0) ?
        TOPOLOGY_INITIAL_CAPACITY : *capacity;
    while(new_capacity < need) {
        new_capacity *= 2;
    }

    new_arr = (int *)realloc(*arr, new_capacity * sizeof(*new_arr));
    if(new_arr == NULL) {
        return -1;
    }

    for(size_t i = old_capacity; i < new_capacity; ++i) {
        new_arr[i] = TOPOLOGY_UNASSIGNED_NODE;
    }

    *arr = new_arr;
    *capacity = new_capacity;
    return 0;
}

static int
topology_assign_range(int **arr, size_t *num_entries, size_t *capacity,
    int start, int end, int node_id)
{
    size_t need;

    if(arr == NULL || num_entries == NULL || capacity == NULL ||
        start < 0 || end < start || node_id < 0) {
        return -1;
    }

    need = (size_t)end + 1;
    if(topology_resize_assignment_array(arr, capacity, need) < 0) {
        return -1;
    }

    for(int i = start; i <= end; ++i) {
        if((*arr)[i] != TOPOLOGY_UNASSIGNED_NODE) {
            return -1;
        }
    }
    for(int i = start; i <= end; ++i) {
        (*arr)[i] = node_id;
    }

    if(*num_entries < need) {
        *num_entries = need;
    }

    return 0;
}

static int
topology_concat_tokens(char **tokens, int start_idx, int end_idx, char **expr_out)
{
    char *expr;
    size_t total_len;
    size_t offset;
    size_t token_len;

    if(tokens == NULL || expr_out == NULL ||
        start_idx < 0 || end_idx < start_idx) {
        return -1;
    }

    total_len = 1;
    for(int i = start_idx; i <= end_idx; ++i) {
        total_len += strlen(tokens[i]);
    }

    expr = (char *)malloc(total_len);
    if(expr == NULL) {
        return -1;
    }

    offset = 0;
    for(int i = start_idx; i <= end_idx; ++i) {
        token_len = strlen(tokens[i]);
        memcpy(expr + offset, tokens[i], token_len);
        offset += token_len;
    }
    expr[offset] = '\0';

    *expr_out = expr;
    return 0;
}

static int
topology_assign_expression(int **arr, size_t *num_entries, size_t *capacity,
    const char *expr, int node_id)
{
    char *dup;
    char *cursor;
    char *segment;
    size_t len;
    int start;
    int end;
    int ret;

    if(arr == NULL || num_entries == NULL || capacity == NULL ||
        expr == NULL || node_id < 0) {
        return -1;
    }

    len = strlen(expr) + 1;
    dup = (char *)malloc(len);
    if(dup == NULL) {
        return -1;
    }
    memcpy(dup, expr, len);

    cursor = dup;
    while((segment = strsep(&cursor, ",")) != NULL) {
        segment = topology_trim(segment);
        if(*segment == '\0' ||
            topology_parse_range(segment, &start, &end) < 0) {
            free(dup);
            return -1;
        }

        ret = topology_assign_range(arr, num_entries, capacity,
            start, end, node_id);
        if(ret < 0) {
            free(dup);
            return -1;
        }
    }

    free(dup);
    return 0;
}

static int
topology_parse_node_line(char **tokens, int num_tokens, topology_node_t *node)
{
    struct in_addr addr;
    int value;
    int i;

    if(tokens == NULL || node == NULL || num_tokens < 3) {
        return -1;
    }

    memset(node, 0, sizeof(*node));
    node->node_id = -1;
    node->eid = -1;
    node->rnet_gid_index = RNET_GID_INDEX_AUTO;

    if(strcmp(tokens[0], "node") != 0 ||
        topology_parse_int(tokens[1], &node->node_id) < 0 ||
        node->node_id < 0) {
        return -1;
    }

    for(i = 2; i < num_tokens; ++i) {
        if(strcmp(tokens[i], "local") == 0) {
            node->is_local = true;
            continue;
        }

        if(i + 1 >= num_tokens) {
            return -1;
        }

        if(strcmp(tokens[i], "eid") == 0) {
            if(topology_parse_int(tokens[i + 1], &value) < 0 || value < 0) {
                return -1;
            }
            node->eid = value;
        } else if(strcmp(tokens[i], "host") == 0 ||
            strcmp(tokens[i], "host_ip") == 0) {
            if(inet_pton(AF_INET, tokens[i + 1], &addr) != 1 ||
                topology_copy_string(node->host_ip, sizeof(node->host_ip),
                    tokens[i + 1]) < 0) {
                return -1;
            }
        } else if(strcmp(tokens[i], "host_port") == 0 ||
            strcmp(tokens[i], "tcp_port") == 0) {
            if(topology_parse_port(tokens[i + 1], &node->host_port) < 0) {
                return -1;
            }
        } else if(strcmp(tokens[i], "dpu") == 0 ||
            strcmp(tokens[i], "dpu_ip") == 0 ||
            strcmp(tokens[i], "ip") == 0) {
            if(inet_pton(AF_INET, tokens[i + 1], &addr) != 1 ||
                topology_copy_string(node->dpu_ip, sizeof(node->dpu_ip),
                    tokens[i + 1]) < 0) {
                return -1;
            }
        } else if(strcmp(tokens[i], "dpu_port") == 0 ||
            strcmp(tokens[i], "port") == 0) {
            if(topology_parse_port(tokens[i + 1], &node->dpu_port) < 0) {
                return -1;
            }
        } else if(strcmp(tokens[i], "comch") == 0) {
            if(topology_copy_string(node->comch_dev_pci,
                sizeof(node->comch_dev_pci), tokens[i + 1]) < 0) {
                return -1;
            }
        } else if(strcmp(tokens[i], "rep") == 0) {
            if(topology_copy_string(node->comch_rep_pci,
                sizeof(node->comch_rep_pci), tokens[i + 1]) < 0) {
                return -1;
            }
        } else if(strcmp(tokens[i], "dma") == 0) {
            if(topology_copy_string(node->dma_dev_pci,
                sizeof(node->dma_dev_pci), tokens[i + 1]) < 0) {
                return -1;
            }
        } else if(strcmp(tokens[i], "rnet_dev") == 0 ||
                   strcmp(tokens[i], "rdma_dev") == 0) {
            if(topology_copy_string(node->rnet_dev_name,
                sizeof(node->rnet_dev_name), tokens[i + 1]) < 0) {
                return -1;
            }
        } else if(strcmp(tokens[i], "rnet_port") == 0 ||
                   strcmp(tokens[i], "rdma_port") == 0) {
            int port_val;
            if(topology_parse_int(tokens[i + 1], &port_val) < 0 ||
                port_val <= 0 || port_val > UINT8_MAX) {
                return -1;
            }
            node->rnet_port_num = (uint8_t)port_val;
        } else if(strcmp(tokens[i], "gid_index") == 0 ||
                   strcmp(tokens[i], "rnet_gid") == 0) {
            if(strcmp(tokens[i + 1], "auto") == 0 ||
                strcmp(tokens[i + 1], "roce_auto") == 0) {
                node->rnet_gid_index = RNET_GID_INDEX_AUTO;
            } else if(strcmp(tokens[i + 1], "ib") == 0 ||
                       strcmp(tokens[i + 1], "lid") == 0) {
                node->rnet_gid_index = RNET_GID_INDEX_IB;
            } else {
                int gid_val;
                if(topology_parse_int(tokens[i + 1], &gid_val) < 0) {
                    return -1;
                }
                node->rnet_gid_index = gid_val;
            }
        } else {
            return -1;
        }

        ++i;
    }

    if(node->eid < 0 || node->host_ip[0] == '\0' || node->host_port == 0 ||
        node->dpu_ip[0] == '\0' || node->dpu_port == 0 ||
        node->comch_dev_pci[0] == '\0' ||
        node->comch_rep_pci[0] == '\0' ||
        node->dma_dev_pci[0] == '\0') {
        return -1;
    }

    return 0;
}

static int
topology_parse_assignment_line(topology_t *topology, char **tokens, int num_tokens,
    size_t *capacity, bool mapper)
{
    char *expr;
    int node_token_idx;
    int node_id;
    int ret;

    if(topology == NULL || tokens == NULL || capacity == NULL ||
        num_tokens < 4) {
        return -1;
    }

    node_token_idx = num_tokens - 2;
    if(strcmp(tokens[node_token_idx], "node") != 0 ||
        topology_parse_int(tokens[node_token_idx + 1], &node_id) < 0 ||
        node_id < 0) {
        return -1;
    }

    if(topology_concat_tokens(tokens, 1, node_token_idx - 1, &expr) < 0) {
        return -1;
    }

    if(mapper) {
        ret = topology_assign_expression(&(topology->mapper_node_ids),
            &(topology->num_mappers), capacity, expr, node_id);
    } else {
        ret = topology_assign_expression(&(topology->reducer_node_ids),
            &(topology->num_reducers), capacity, expr, node_id);
    }

    free(expr);
    return ret;
}

static int
topology_validate_assignments(const topology_t *topology, const int *arr,
    size_t count, const char *kind, const char *path)
{
    if(arr == NULL || count == 0) {
        fprintf(stderr, "topology: %s mappings missing in %s\n", kind, path);
        return -1;
    }

    for(size_t i = 0; i < count; ++i) {
        if(arr[i] == TOPOLOGY_UNASSIGNED_NODE) {
            fprintf(stderr, "topology: %s %zu is not mapped in %s\n",
                kind, i, path);
            return -1;
        }
        if(!topology_has_node_id(topology, arr[i])) {
            fprintf(stderr, "topology: %s %zu references unknown node %d in %s\n",
                kind, i, arr[i], path);
            return -1;
        }
    }

    return 0;
}

static int
topology_validate_nodes(const topology_t *topology, const char *path)
{
    size_t i;
    size_t j;

    if(topology == NULL || path == NULL) {
        return -1;
    }

    for(i = 0; i < topology->num_nodes; ++i) {
        for(j = i + 1; j < topology->num_nodes; ++j) {
            if(topology->nodes[i].eid == topology->nodes[j].eid) {
                fprintf(stderr,
                    "topology: duplicate eid %d for node %d and node %d in %s\n",
                    topology->nodes[i].eid, topology->nodes[i].node_id,
                    topology->nodes[j].node_id, path);
                return -1;
            }

            if(strcmp(topology->nodes[i].host_ip, topology->nodes[j].host_ip) == 0) {
                fprintf(stderr,
                    "topology: duplicate host IP %s for node %d and node %d in %s\n",
                    topology->nodes[i].host_ip, topology->nodes[i].node_id,
                    topology->nodes[j].node_id, path);
                return -1;
            }

            /* RNET peers are keyed by DPU IP, so duplicates are ambiguous. */
            if(strcmp(topology->nodes[i].dpu_ip, topology->nodes[j].dpu_ip) == 0) {
                fprintf(stderr,
                    "topology: duplicate DPU IP %s for node %d and node %d in %s\n",
                    topology->nodes[i].dpu_ip, topology->nodes[i].node_id,
                    topology->nodes[j].node_id, path);
                return -1;
            }
        }
    }

    return 0;
}

int
topology_load(topology_t **topology_out, const char *path)
{
    FILE *fp;
    topology_t *topology;
    topology_node_t node;
    char line[512];
    char *trimmed;
    char *tokens[TOPOLOGY_MAX_TOKENS];
    size_t node_capacity = 0;
    size_t mapper_capacity = 0;
    size_t reducer_capacity = 0;
    size_t line_no = 0;
    int token_count;
    int local_found = 0;

    if(topology_out == NULL || path == NULL || path[0] == '\0') {
        return -1;
    }

    fp = fopen(path, "r");
    if(fp == NULL) {
        fprintf(stderr, "topology: failed to open %s: %s\n",
            path, strerror(errno));
        return -1;
    }

    topology = (topology_t *)calloc(1, sizeof(*topology));
    if(topology == NULL) {
        fclose(fp);
        return -1;
    }
    topology->local_node_id = -1;
    topology->local_index = (size_t)-1;

    while(fgets(line, sizeof(line), fp) != NULL) {
        ++line_no;
        if(strchr(line, '\n') == NULL && !feof(fp)) {
            fprintf(stderr, "topology: line too long at %s:%zu\n",
                path, line_no);
            topology_destroy(&topology);
            fclose(fp);
            return -1;
        }

        topology_strip_comment(line);
        trimmed = topology_trim(line);
        if(*trimmed == '\0') {
            continue;
        }

        token_count = topology_tokenize(trimmed, tokens, TOPOLOGY_MAX_TOKENS);
        if(token_count <= 0) {
            fprintf(stderr, "topology: invalid line at %s:%zu\n",
                path, line_no);
            topology_destroy(&topology);
            fclose(fp);
            return -1;
        }

        if(strcmp(tokens[0], "node") == 0) {
            if(topology_parse_node_line(tokens, token_count, &node) < 0 ||
                topology_push_node(topology, node, &node_capacity) < 0) {
                fprintf(stderr, "topology: invalid node entry at %s:%zu\n",
                    path, line_no);
                topology_destroy(&topology);
                fclose(fp);
                return -1;
            }

            if(node.is_local) {
                if(local_found != 0) {
                    fprintf(stderr,
                        "topology: multiple local nodes declared in %s\n",
                        path);
                    topology_destroy(&topology);
                    fclose(fp);
                    return -1;
                }
                topology->local_node_id = node.node_id;
                topology->local_index = topology->num_nodes - 1;
                local_found = 1;
            }
            continue;
        }

        if(strcmp(tokens[0], "mapper") == 0 ||
            strcmp(tokens[0], "mappers") == 0) {
            if(topology_parse_assignment_line(topology, tokens, token_count,
                &mapper_capacity, true) < 0) {
                fprintf(stderr, "topology: invalid mapper entry at %s:%zu\n",
                    path, line_no);
                topology_destroy(&topology);
                fclose(fp);
                return -1;
            }
            continue;
        }

        if(strcmp(tokens[0], "reducer") == 0 ||
            strcmp(tokens[0], "reducers") == 0) {
            if(topology_parse_assignment_line(topology, tokens, token_count,
                &reducer_capacity, false) < 0) {
                fprintf(stderr, "topology: invalid reducer entry at %s:%zu\n",
                    path, line_no);
                topology_destroy(&topology);
                fclose(fp);
                return -1;
            }
            continue;
        }

        fprintf(stderr, "topology: unknown directive '%s' at %s:%zu\n",
            tokens[0], path, line_no);
        topology_destroy(&topology);
        fclose(fp);
        return -1;
    }

    fclose(fp);

    if(topology->num_nodes == 0) {
        fprintf(stderr, "topology: no nodes found in %s\n", path);
        topology_destroy(&topology);
        return -1;
    }
    if(topology->local_index == (size_t)-1) {
        fprintf(stderr, "topology: missing local node declaration in %s\n",
            path);
        topology_destroy(&topology);
        return -1;
    }
    if(topology_validate_assignments(topology, topology->mapper_node_ids,
        topology->num_mappers, "mapper", path) < 0 ||
        topology_validate_assignments(topology, topology->reducer_node_ids,
        topology->num_reducers, "reducer", path) < 0 ||
        topology_validate_nodes(topology, path) < 0) {
        topology_destroy(&topology);
        return -1;
    }

    topology_destroy(topology_out);
    *topology_out = topology;
    return 0;
}

void
topology_destroy(topology_t **topology_ptr)
{
    topology_t *topology;

    if(topology_ptr == NULL || *topology_ptr == NULL) {
        return;
    }

    topology = *topology_ptr;
    free(topology->nodes);
    free(topology->mapper_node_ids);
    free(topology->reducer_node_ids);
    free(topology);
    *topology_ptr = NULL;
}

const topology_node_t *
topology_get_node(const topology_t *topology, int node_id)
{
    if(topology == NULL || node_id < 0) {
        return NULL;
    }

    for(size_t i = 0; i < topology->num_nodes; ++i) {
        if(topology->nodes[i].node_id == node_id) {
            return &(topology->nodes[i]);
        }
    }

    return NULL;
}

const topology_node_t *
topology_get_local_node(const topology_t *topology)
{
    if(topology == NULL || topology->local_index >= topology->num_nodes) {
        return NULL;
    }

    return &(topology->nodes[topology->local_index]);
}

const topology_node_t *
topology_mapper_node(const topology_t *topology, int mid)
{
    if(topology == NULL || mid < 0 ||
        (size_t)mid >= topology->num_mappers) {
        return NULL;
    }

    return topology_get_node(topology, topology->mapper_node_ids[mid]);
}

const topology_node_t *
topology_route_reducer(const topology_t *topology, int rid)
{
    if(topology == NULL || rid < 0 ||
        (size_t)rid >= topology->num_reducers) {
        return NULL;
    }

    return topology_get_node(topology, topology->reducer_node_ids[rid]);
}

bool
topology_is_local_reducer(const topology_t *topology, int rid)
{
    const topology_node_t *node;

    node = topology_route_reducer(topology, rid);
    return node != NULL && node->node_id == topology->local_node_id;
}

const char *
topology_host_ip_for_node(const topology_t *topology, int node_id)
{
    const topology_node_t *node;

    node = topology_get_node(topology, node_id);
    return (node != NULL) ? node->host_ip : NULL;
}

uint16_t
topology_host_port_for_node(const topology_t *topology, int node_id)
{
    const topology_node_t *node;

    node = topology_get_node(topology, node_id);
    return (node != NULL) ? node->host_port : 0;
}

const char *
topology_peer_ip_for_reducer(const topology_t *topology, int rid)
{
    const topology_node_t *node;

    node = topology_route_reducer(topology, rid);
    if(node == NULL || node->node_id == topology->local_node_id) {
        return NULL;
    }

    return node->dpu_ip;
}

uint16_t
topology_peer_port_for_node(const topology_t *topology, int node_id)
{
    const topology_node_t *node;

    node = topology_get_node(topology, node_id);
    return (node != NULL) ? node->dpu_port : 0;
}

int
topology_apply_rnet_config(const topology_t *topology, struct rnet_config *cfg)
{
    const topology_node_t *local_node;

    if(topology == NULL || cfg == NULL) {
        return -1;
    }

    local_node = topology_get_local_node(topology);
    if(local_node == NULL) {
        return -1;
    }

    /* Hardware identity from topology */
    cfg->node_id          = local_node->node_id;
    cfg->oob_listen_port  = local_node->dpu_port;

    if(topology_replace_owned_string(local_node->dpu_ip, &(cfg->local_ip)) < 0) {
        return -1;
    }

    /* RDMA device info from topology (optional — RNET auto-selects if empty/zero) */
    if(local_node->rnet_dev_name[0] != '\0') {
        if(topology_replace_owned_string(local_node->rnet_dev_name,
            &(cfg->dev_name)) < 0) {
            return -1;
        }
    }
    cfg->port_num  = local_node->rnet_port_num;
    cfg->gid_index = local_node->rnet_gid_index;

    /* Do not pin all RNET pthreads onto the scheduler lcore.
     * top_dpu already runs a busy-poll scheduler on the main lcore and
     * busy-poll workers on DPDK worker lcores. For distributed runs, forcing
     * the OOB, TX, and CQ threads onto CPU 0 starves network progress. */
    cfg->rnet_thread_cpu = -1;

    return 0;
}

int
topology_register_rnet_peers(const topology_t *topology)
{
    int ret;

    if(topology == NULL) {
        return -1;
    }

    for(size_t i = 0; i < topology->num_nodes; ++i) {
        if(topology->nodes[i].node_id == topology->local_node_id) {
            continue;
        }

        ret = rnet_register_peer(topology->nodes[i].dpu_ip,
            topology->nodes[i].dpu_port);
        if(ret != 0) {
            return -1;
        }
    }

    return 0;
}

static int
topology_collect_local_ids(const topology_t *topology, const int *node_ids,
    size_t num_ids, int **ids_out, size_t *count_out)
{
    int *ids;
    size_t count;

    if(ids_out == NULL || count_out == NULL) {
        return -1;
    }

    *ids_out = NULL;
    *count_out = 0;

    if(topology == NULL || node_ids == NULL) {
        return -1;
    }

    ids = (int *)calloc(num_ids, sizeof(*ids));
    if(ids == NULL && num_ids != 0) {
        return -1;
    }

    count = 0;
    for(size_t i = 0; i < num_ids; ++i) {
        if(node_ids[i] == topology->local_node_id) {
            ids[count++] = (int)i;
        }
    }

    if(count == 0) {
        free(ids);
        ids = NULL;
    }

    *ids_out = ids;
    *count_out = count;
    return 0;
}

int
topology_collect_local_mappers(const topology_t *topology, int **ids_out,
    size_t *count_out)
{
    if(topology == NULL) {
        return -1;
    }

    return topology_collect_local_ids(topology, topology->mapper_node_ids,
        topology->num_mappers, ids_out, count_out);
}

int
topology_collect_local_reducers(const topology_t *topology, int **ids_out,
    size_t *count_out)
{
    if(topology == NULL) {
        return -1;
    }

    return topology_collect_local_ids(topology, topology->reducer_node_ids,
        topology->num_reducers, ids_out, count_out);
}
