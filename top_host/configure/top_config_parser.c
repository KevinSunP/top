#include "top_config_parser.h"

#include <ctype.h>
#include <errno.h>
#include <limits.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

typedef int (*reduce_fn_t)(int, int);

static int
reduce_sum(int old_val, int new_val)
{
    return old_val + new_val;
}

static int
reduce_max(int old_val, int new_val)
{
    return (old_val > new_val) ? old_val : new_val;
}

static int
reduce_min(int old_val, int new_val)
{
    return (old_val < new_val) ? old_val : new_val;
}

static int
reduce_replace(int old_val, int new_val)
{
    (void)old_val;
    return new_val;
}

static int
reduce_keep(int old_val, int new_val)
{
    (void)new_val;
    return old_val;
}

static int
ascii_equal_ci(const char *a, const char *b)
{
    unsigned char ca;
    unsigned char cb;

    while(*a != '\0' && *b != '\0') {
        ca = (unsigned char)*a;
        cb = (unsigned char)*b;
        if(tolower(ca) != tolower(cb)) {
            return 0;
        }
        ++a;
        ++b;
    }
    return *a == '\0' && *b == '\0';
}

int (*top_config_reduce_fn_from_name(const char *name))(int, int)
{
    if(name == NULL || ascii_equal_ci(name, "none") ||
        ascii_equal_ci(name, "null")) {
        return NULL;
    }
    if(ascii_equal_ci(name, "sum") || ascii_equal_ci(name, "add")) {
        return reduce_sum;
    }
    if(ascii_equal_ci(name, "max")) {
        return reduce_max;
    }
    if(ascii_equal_ci(name, "min")) {
        return reduce_min;
    }
    if(ascii_equal_ci(name, "replace") || ascii_equal_ci(name, "last")) {
        return reduce_replace;
    }
    if(ascii_equal_ci(name, "keep") || ascii_equal_ci(name, "first")) {
        return reduce_keep;
    }
    return NULL;
}

static char *
trim(char *s)
{
    char *end;

    while(isspace((unsigned char)*s)) {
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
strip_comment(char *line)
{
    int in_quote = 0;
    char quote = '\0';

    for(; *line != '\0'; ++line) {
        if(in_quote) {
            if(*line == '\\' && line[1] != '\0') {
                ++line;
            } else if(*line == quote) {
                in_quote = 0;
            }
            continue;
        }

        if(*line == '"' || *line == '\'') {
            in_quote = 1;
            quote = *line;
            continue;
        }
        if(*line == '#') {
            *line = '\0';
            return;
        }
    }
}

static int
unquote_in_place(char *s)
{
    char quote;
    char *src;
    char *dst;
    size_t len;

    len = strlen(s);
    if(len < 2 || !((*s == '"' && s[len - 1] == '"') ||
        (*s == '\'' && s[len - 1] == '\''))) {
        return 0;
    }

    quote = *s;
    src = s + 1;
    dst = s;
    s[len - 1] = '\0';
    while(*src != '\0') {
        if(*src == '\\' && src[1] != '\0') {
            ++src;
            switch(*src) {
            case 'n':
                *dst++ = '\n';
                break;
            case 't':
                *dst++ = '\t';
                break;
            case 'r':
                *dst++ = '\r';
                break;
            case '\\':
                *dst++ = '\\';
                break;
            case '"':
                *dst++ = '"';
                break;
            case '\'':
                *dst++ = '\'';
                break;
            default:
                *dst++ = *src;
                break;
            }
        } else {
            if(*src == quote) {
                return -1;
            }
            *dst++ = *src;
        }
        ++src;
    }
    *dst = '\0';
    return 0;
}

static char *
dup_string_value(const char *value)
{
    char *dup;
    size_t len;

    if(ascii_equal_ci(value, "null") || ascii_equal_ci(value, "none")) {
        return NULL;
    }

    len = strlen(value) + 1;
    dup = (char *)malloc(len);
    if(dup == NULL) {
        return NULL;
    }
    memcpy(dup, value, len);
    return dup;
}

static int
parse_bool(const char *value, int *out)
{
    if(ascii_equal_ci(value, "1") || ascii_equal_ci(value, "true") ||
        ascii_equal_ci(value, "yes") || ascii_equal_ci(value, "on")) {
        *out = 1;
        return 0;
    }
    if(ascii_equal_ci(value, "0") || ascii_equal_ci(value, "false") ||
        ascii_equal_ci(value, "no") || ascii_equal_ci(value, "off")) {
        *out = 0;
        return 0;
    }
    return -1;
}

static int
parse_i64(const char *value, int64_t *out)
{
    char *end = NULL;
    long long tmp;

    errno = 0;
    tmp = strtoll(value, &end, 0);
    if(errno != 0 || end == value || *trim(end) != '\0') {
        return -1;
    }
    *out = (int64_t)tmp;
    return 0;
}

static int
parse_u64(const char *value, uint64_t *out)
{
    char *end = NULL;
    unsigned long long tmp;

    if(value[0] == '-') {
        return -1;
    }

    errno = 0;
    tmp = strtoull(value, &end, 0);
    if(errno != 0 || end == value) {
        return -1;
    }

    end = trim(end);
    if(*end != '\0') {
        if(ascii_equal_ci(end, "b")) {
            /* explicit bytes suffix */
        } else if(ascii_equal_ci(end, "k") || ascii_equal_ci(end, "kb") ||
            ascii_equal_ci(end, "kib")) {
            if(tmp > ULLONG_MAX / SIZE_KB) {
                return -1;
            }
            tmp *= SIZE_KB;
        } else if(ascii_equal_ci(end, "m") || ascii_equal_ci(end, "mb") ||
            ascii_equal_ci(end, "mib")) {
            if(tmp > ULLONG_MAX / SIZE_MB) {
                return -1;
            }
            tmp *= SIZE_MB;
        } else if(ascii_equal_ci(end, "g") || ascii_equal_ci(end, "gb") ||
            ascii_equal_ci(end, "gib")) {
            if(tmp > ULLONG_MAX / SIZE_GB) {
                return -1;
            }
            tmp *= SIZE_GB;
        } else {
            return -1;
        }
    }

    *out = (uint64_t)tmp;
    return 0;
}

static int
parse_double_value(const char *value, double *out)
{
    char *end = NULL;

    errno = 0;
    *out = strtod(value, &end);
    if(errno != 0 || end == value || *trim(end) != '\0') {
        return -1;
    }
    return 0;
}

static int
parse_int_field(const char *value, int *out)
{
    int64_t tmp;

    if(parse_i64(value, &tmp) < 0 || tmp < INT_MIN || tmp > INT_MAX) {
        return -1;
    }
    *out = (int)tmp;
    return 0;
}

static int
parse_uint8_field(const char *value, uint8_t *out)
{
    uint64_t tmp;

    if(parse_u64(value, &tmp) < 0 || tmp > UINT8_MAX) {
        return -1;
    }
    *out = (uint8_t)tmp;
    return 0;
}

static int
parse_uint32_field(const char *value, uint32_t *out)
{
    uint64_t tmp;

    if(parse_u64(value, &tmp) < 0 || tmp > UINT32_MAX) {
        return -1;
    }
    *out = (uint32_t)tmp;
    return 0;
}

static int
parse_size_field(const char *value, size_t *out)
{
    uint64_t tmp;

    if(parse_u64(value, &tmp) < 0 || tmp > SIZE_MAX) {
        return -1;
    }
    *out = (size_t)tmp;
    return 0;
}

static int
parse_top_mode(const char *value, enum top_mode_t *out)
{
    int tmp;

    if(ascii_equal_ci(value, "none") || ascii_equal_ci(value, "exchange")) {
        *out = TOP_MODE_NONE;
        return 0;
    }
    if(ascii_equal_ci(value, "bypass")) {
        *out = TOP_MODE_BYPASS;
        return 0;
    }
    if(ascii_equal_ci(value, "reduce")) {
        *out = TOP_MODE_REDUCE;
        return 0;
    }
    if(ascii_equal_ci(value, "distinct")) {
        *out = TOP_MODE_DISTINCT;
        return 0;
    }
    if(ascii_equal_ci(value, "sort")) {
        *out = TOP_MODE_SORT;
        return 0;
    }
    if(parse_int_field(value, &tmp) == 0 &&
        tmp >= TOP_MODE_BYPASS && tmp <= TOP_MODE_SORT) {
        *out = (enum top_mode_t)tmp;
        return 0;
    }
    return -1;
}

static int
parse_transport_mode(const char *value, enum top_transport_t *out)
{
    int tmp;

    if(ascii_equal_ci(value, "tcp")) {
        *out = TOP_TRANSPORT_TCP;
        return 0;
    }
    if(ascii_equal_ci(value, "dpu") || ascii_equal_ci(value, "comch")) {
        *out = TOP_TRANSPORT_DPU;
        return 0;
    }
    if(parse_int_field(value, &tmp) == 0 &&
        tmp >= TOP_TRANSPORT_TCP && tmp <= TOP_TRANSPORT_DPU) {
        *out = (enum top_transport_t)tmp;
        return 0;
    }
    return -1;
}

static int
parse_partitioner_type(const char *value, enum top_partitioner_t *out)
{
    int tmp;

    if(ascii_equal_ci(value, "hash") || ascii_equal_ci(value, "hash_partition")) {
        *out = TOP_PARTITIONER_HASH;
        return 0;
    }
    if(ascii_equal_ci(value, "range") || ascii_equal_ci(value, "range_partition")) {
        *out = TOP_PARTITIONER_RANGE;
        return 0;
    }
    if(parse_int_field(value, &tmp) == 0 &&
        tmp >= TOP_PARTITIONER_HASH && tmp <= TOP_PARTITIONER_RANGE) {
        *out = (enum top_partitioner_t)tmp;
        return 0;
    }
    return -1;
}

static int
parse_input_distribution(const char *value, enum top_input_distribution_t *out)
{
    int tmp;

    if(ascii_equal_ci(value, "uniform")) {
        *out = TOP_INPUT_UNIFORM;
        return 0;
    }
    if(ascii_equal_ci(value, "zipf") || ascii_equal_ci(value, "zipfian")) {
        *out = TOP_INPUT_ZIPF;
        return 0;
    }
    if(parse_int_field(value, &tmp) == 0 &&
        tmp >= TOP_INPUT_UNIFORM && tmp <= TOP_INPUT_ZIPF) {
        *out = (enum top_input_distribution_t)tmp;
        return 0;
    }
    return -1;
}

static int
parse_analysis_log_level(const char *value, enum top_analysis_log_level_t *out)
{
    int tmp;

    if(ascii_equal_ci(value, "off") || ascii_equal_ci(value, "none") ||
        ascii_equal_ci(value, "0")) {
        *out = TOP_ANALYSIS_LOG_OFF;
        return 0;
    }
    if(ascii_equal_ci(value, "block") || ascii_equal_ci(value, "blocks") ||
        ascii_equal_ci(value, "event") || ascii_equal_ci(value, "events") ||
        ascii_equal_ci(value, "debug") || ascii_equal_ci(value, "1")) {
        *out = TOP_ANALYSIS_LOG_BLOCK;
        return 0;
    }
    if(parse_int_field(value, &tmp) == 0 &&
        tmp >= TOP_ANALYSIS_LOG_OFF && tmp <= TOP_ANALYSIS_LOG_BLOCK) {
        *out = (enum top_analysis_log_level_t)tmp;
        return 0;
    }
    return -1;
}

static int
parse_aggr_type(const char *value, aggregator_type_t *out)
{
    int tmp;

    if(ascii_equal_ci(value, "hashmap_unlimited") ||
        ascii_equal_ci(value, "unlimited") ||
        ascii_equal_ci(value, "a")) {
        *out = AGGR_HASHMAP_UNLIMITED;
        return 0;
    }
    if(ascii_equal_ci(value, "hashmap_stable") ||
        ascii_equal_ci(value, "stable") ||
        ascii_equal_ci(value, "b")) {
        *out = AGGR_HASHMAP_STABLE;
        return 0;
    }
    if(ascii_equal_ci(value, "hashmap_flush") ||
        ascii_equal_ci(value, "flush") ||
        ascii_equal_ci(value, "c")) {
        *out = AGGR_HASHMAP_FLUSH;
        return 0;
    }
    if(ascii_equal_ci(value, "array_fifo") ||
        ascii_equal_ci(value, "fifo") ||
        ascii_equal_ci(value, "d")) {
        *out = AGGR_ARRAY_FIFO;
        return 0;
    }
    if(ascii_equal_ci(value, "array_cms") ||
        ascii_equal_ci(value, "cms") ||
        ascii_equal_ci(value, "e")) {
        *out = AGGR_ARRAY_CMS;
        return 0;
    }
    if(ascii_equal_ci(value, "array_global_cms") ||
        ascii_equal_ci(value, "global_cms") ||
        ascii_equal_ci(value, "f")) {
        *out = AGGR_ARRAY_GLOBAL_CMS;
        return 0;
    }
    if(parse_int_field(value, &tmp) == 0 &&
        tmp >= AGGR_HASHMAP_UNLIMITED && tmp <= AGGR_ARRAY_GLOBAL_CMS) {
        *out = (aggregator_type_t)tmp;
        return 0;
    }
    return -1;
}

static int
parse_aggr_op_mode(const char *value, aggregator_op_t *out)
{
    int tmp;

    if(ascii_equal_ci(value, "reduce")) {
        *out = AGGR_OP_REDUCE;
        return 0;
    }
    if(ascii_equal_ci(value, "distinct") ||
        ascii_equal_ci(value, "pair_distinct") ||
        ascii_equal_ci(value, "key_value_distinct")) {
        *out = AGGR_OP_DISTINCT;
        return 0;
    }
    if(parse_int_field(value, &tmp) == 0 &&
        tmp >= AGGR_OP_REDUCE && tmp <= AGGR_OP_DISTINCT) {
        *out = (aggregator_op_t)tmp;
        return 0;
    }
    return -1;
}

static int
parse_gid_index(const char *value, int *out)
{
    if(ascii_equal_ci(value, "auto") || ascii_equal_ci(value, "roce_auto")) {
        *out = RNET_GID_INDEX_AUTO;
        return 0;
    }
    if(ascii_equal_ci(value, "ib") || ascii_equal_ci(value, "lid")) {
        *out = RNET_GID_INDEX_IB;
        return 0;
    }
    return parse_int_field(value, out);
}

static int
set_owned_string(const char *value, const char **out)
{
    char *dup;

    dup = dup_string_value(value);
    if(dup == NULL && !ascii_equal_ci(value, "null") &&
        !ascii_equal_ci(value, "none")) {
        return -1;
    }
    free((void *)*out);
    *out = dup;
    return 0;
}

static int
set_aggr_field(aggregator_array_config_t *cfg, const char *field,
    const char *value)
{
    if(strcmp(field, "type") == 0) {
        return parse_aggr_type(value, &(cfg->type));
    }
    if(strcmp(field, "op_mode") == 0 || strcmp(field, "operator") == 0) {
        return parse_aggr_op_mode(value, &(cfg->op_mode));
    }
    if(strcmp(field, "nrows") == 0) {
        return parse_int_field(value, &(cfg->nrows));
    }
    if(strcmp(field, "ncols") == 0) {
        return parse_int_field(value, &(cfg->ncols));
    }
    if(strcmp(field, "hm_num_buckets") == 0) {
        return parse_int_field(value, &(cfg->hm_num_buckets));
    }
    if(strcmp(field, "hm_max_entries") == 0) {
        return parse_int_field(value, &(cfg->hm_max_entries));
    }
    if(strcmp(field, "hm_bucket_ratio") == 0) {
        return parse_double_value(value, &(cfg->hm_bucket_ratio));
    }
    if(strcmp(field, "arr_table_size") == 0) {
        return parse_int_field(value, &(cfg->arr_table_size));
    }
    if(strcmp(field, "cms_depth") == 0) {
        return parse_int_field(value, &(cfg->cms_depth));
    }
    if(strcmp(field, "cms_width") == 0) {
        return parse_int_field(value, &(cfg->cms_width));
    }
    if(strcmp(field, "cms_aging_interval") == 0) {
        return parse_int_field(value, &(cfg->cms_aging_interval));
    }
    if(strcmp(field, "cms_estimate_interval") == 0) {
        return parse_int_field(value, &(cfg->cms_estimate_interval));
    }
    if(strcmp(field, "gcms_depth") == 0) {
        return parse_int_field(value, &(cfg->gcms_depth));
    }
    if(strcmp(field, "gcms_width") == 0) {
        return parse_int_field(value, &(cfg->gcms_width));
    }
    if(strcmp(field, "gcms_aging_interval") == 0) {
        return parse_int_field(value, &(cfg->gcms_aging_interval));
    }
    if(strcmp(field, "gcms_estimate_interval") == 0) {
        return parse_int_field(value, &(cfg->gcms_estimate_interval));
    }
    if(strcmp(field, "gcms_split_by_rid") == 0) {
        return parse_bool(value, &(cfg->gcms_split_by_rid));
    }
    if(strcmp(field, "use_auto_size") == 0) {
        return parse_bool(value, &(cfg->use_auto_size));
    }
    if(strcmp(field, "max_aggregator_size") == 0) {
        return parse_size_field(value, &(cfg->max_aggregator_size));
    }
    if(strcmp(field, "auto_cms_ratio") == 0) {
        return parse_double_value(value, &(cfg->auto_cms_ratio));
    }
    if(strcmp(field, "reduce_fn") == 0) {
        reduce_fn_t fn = top_config_reduce_fn_from_name(value);

        if(fn == NULL && !ascii_equal_ci(value, "none") &&
            !ascii_equal_ci(value, "null")) {
            return -1;
        }
        cfg->reduce_fn = fn;
        return 0;
    }
    return -2;
}

static int
set_legacy_mapper_aggr_field(top_config_t *cfg, const char *field,
    const char *value)
{
    cfg->has_legacy_mapper_aggr_config = 1;
    return set_aggr_field(&(cfg->mapper_aggr_config), field, value);
}

static int
set_host_mapper_aggr_field(top_config_t *cfg, const char *field,
    const char *value)
{
    cfg->has_host_mapper_aggr_config = 1;
    return set_aggr_field(&(cfg->host_mapper_aggr_config), field, value);
}

static int
set_dpu_mapper_aggr_field(top_config_t *cfg, const char *field,
    const char *value)
{
    cfg->has_dpu_mapper_aggr_config = 1;
    return set_aggr_field(&(cfg->dpu_mapper_aggr_config), field, value);
}

static void
top_config_normalize_mapper_aliases(top_config_t *cfg)
{
    if(cfg == NULL || !cfg->has_legacy_mapper_aggr_config) {
        return;
    }

    if(!cfg->has_host_mapper_aggr_config) {
        cfg->host_mapper_aggr_config = cfg->mapper_aggr_config;
    }
    if(!cfg->has_dpu_mapper_aggr_config) {
        cfg->dpu_mapper_aggr_config = cfg->mapper_aggr_config;
    }
}

static int
is_topology_owned_key(const char *key)
{
    if(key == NULL) {
        return 0;
    }

    return strcmp(key, "comch.dev_pci_addr") == 0 ||
        strcmp(key, "comch.dev_rep_pci_addr") == 0 ||
        strcmp(key, "dma.dev_pci_addr") == 0 ||
        strcmp(key, "rnet.local_ip") == 0 ||
        strcmp(key, "rnet.oob_listen_port") == 0 ||
        strcmp(key, "rnet.node_id") == 0 ||
        strcmp(key, "rnet.dev_name") == 0 ||
        strcmp(key, "rnet.port_num") == 0 ||
        strcmp(key, "rnet.gid_index") == 0 ||
        strcmp(key, "rnet.oob_port") == 0 ||
        strcmp(key, "rnet.local_oob_port") == 0 ||
        strcmp(key, "rnet.peer_oob_port") == 0;
}

static int
set_field(top_config_t *cfg, const char *key, const char *value)
{
    const char *suffix;

    if(strcmp(key, "mode") == 0) {
        return parse_top_mode(value, &(cfg->mode));
    }
    if(strcmp(key, "transport") == 0) {
        return parse_transport_mode(value, &(cfg->transport));
    }
    if(strcmp(key, "partitioner") == 0 ||
        strcmp(key, "partitioner_type") == 0) {
        return parse_partitioner_type(value, &(cfg->partitioner));
    }
    if(strcmp(key, "block_size") == 0) {
        return parse_u64(value, &(cfg->block_size));
    }
    if(strcmp(key, "num_worker_lcore") == 0 ||
        strcmp(key, "num_worker_thread") == 0) {
        return parse_int_field(value, &(cfg->num_worker_lcore));
    }
    if(strcmp(key, "computation_ratio") == 0) {
        return parse_double_value(value, &(cfg->computation_ratio));
    }
    if(strcmp(key, "mapper.computation_ratio") == 0) {
        return parse_double_value(value, &(cfg->computation_ratio));
    }
    if(strcmp(key, "enable_host_mapper_compute") == 0 ||
        strcmp(key, "host.enable_mapper_compute") == 0 ||
        strcmp(key, "mapper.compute_on_host") == 0 ||
        strcmp(key, "mapper.enable_host_compute") == 0) {
        return parse_bool(value, &(cfg->enable_host_mapper_compute));
    }
    if(strcmp(key, "enable_spill_back") == 0) {
        return parse_bool(value, &(cfg->enable_spill_back));
    }
    if(strcmp(key, "topology_path") == 0) {
        return set_owned_string(value, &(cfg->topology_path));
    }
    if(strcmp(key, "worker_mapper_call_ratio") == 0) {
        return parse_int_field(value, &(cfg->worker_mapper_call_ratio));
    }
    if(strcmp(key, "worker_read_aggr_call_ratio") == 0) {
        return parse_int_field(value, &(cfg->worker_read_aggr_call_ratio));
    }
    if(strcmp(key, "entries") == 0 ||
        strcmp(key, "total_entries") == 0 ||
        strcmp(key, "input.entries") == 0 ||
        strcmp(key, "input.total_entries") == 0) {
        return parse_int_field(value, &(cfg->input.total_entries));
    }
    if(strcmp(key, "pairs_per_mapper") == 0 ||
        strcmp(key, "input.pairs_per_mapper") == 0) {
        return parse_int_field(value, &(cfg->input.pairs_per_mapper));
    }
    if(strcmp(key, "num_mapper") == 0 ||
        strcmp(key, "input.num_mapper") == 0) {
        return parse_int_field(value, &(cfg->input.num_mapper));
    }
    if(strcmp(key, "num_reducer") == 0 ||
        strcmp(key, "input.num_reducer") == 0) {
        return parse_int_field(value, &(cfg->input.num_reducer));
    }
    if(strcmp(key, "distinct_keys") == 0 ||
        strcmp(key, "input.distinct_keys") == 0) {
        return parse_int_field(value, &(cfg->input.distinct_keys));
    }
    if(strcmp(key, "input.distribution") == 0) {
        return parse_input_distribution(value, &(cfg->input.distribution));
    }
    if(strcmp(key, "input.zipf_skew") == 0) {
        return parse_double_value(value, &(cfg->input.zipf_skew));
    }
    if(strcmp(key, "input.uniform_mode") == 0) {
        return parse_int_field(value, &(cfg->input.uniform_mode));
    }
    if(strcmp(key, "input.order_mode") == 0) {
        return parse_int_field(value, &(cfg->input.order_mode));
    }
    if(strcmp(key, "input.seed") == 0) {
        return parse_uint32_field(value, &(cfg->input.seed));
    }
    if(strcmp(key, "output.dir") == 0) {
        return set_owned_string(value, &(cfg->output.dir));
    }
    if(strcmp(key, "output.prefix") == 0) {
        return set_owned_string(value, &(cfg->output.prefix));
    }
    if(strcmp(key, "analysis.log_level") == 0 ||
        strcmp(key, "log.analysis") == 0 ||
        strcmp(key, "debug.block_log") == 0) {
        return parse_analysis_log_level(value, &(cfg->analysis.log_level));
    }
    if(is_topology_owned_key(key)) {
        return -3;
    }

    suffix = "mapper_aggr_config.";
    if(strncmp(key, suffix, strlen(suffix)) == 0) {
        return set_legacy_mapper_aggr_field(cfg, key + strlen(suffix), value);
    }
    suffix = "mapper.";
    if(strncmp(key, suffix, strlen(suffix)) == 0) {
        return set_legacy_mapper_aggr_field(cfg, key + strlen(suffix), value);
    }
    suffix = "host_mapper_aggr_config.";
    if(strncmp(key, suffix, strlen(suffix)) == 0) {
        return set_host_mapper_aggr_field(cfg, key + strlen(suffix), value);
    }
    suffix = "host_mapper.";
    if(strncmp(key, suffix, strlen(suffix)) == 0) {
        return set_host_mapper_aggr_field(cfg, key + strlen(suffix), value);
    }
    suffix = "dpu_mapper_aggr_config.";
    if(strncmp(key, suffix, strlen(suffix)) == 0) {
        return set_dpu_mapper_aggr_field(cfg, key + strlen(suffix), value);
    }
    suffix = "dpu_mapper.";
    if(strncmp(key, suffix, strlen(suffix)) == 0) {
        return set_dpu_mapper_aggr_field(cfg, key + strlen(suffix), value);
    }
    suffix = "reducer_aggr_config.";
    if(strncmp(key, suffix, strlen(suffix)) == 0) {
        return set_aggr_field(&(cfg->reducer_aggr_config),
            key + strlen(suffix), value);
    }
    suffix = "reducer.";
    if(strncmp(key, suffix, strlen(suffix)) == 0) {
        return set_aggr_field(&(cfg->reducer_aggr_config),
            key + strlen(suffix), value);
    }

    if(strcmp(key, "comch.server_name") == 0) {
        return set_owned_string(value, &(cfg->comch.server_name));
    }

    /* -- RNET experiment-level transport knobs -- */
    if(strcmp(key, "rnet.send_pool_blocks") == 0) {
        return parse_uint32_field(value, &(cfg->rnet.send_pool_blocks));
    }
    if(strcmp(key, "rnet.recv_slots_per_peer") == 0) {
        return parse_uint32_field(value, &(cfg->rnet.recv_slots_per_peer));
    }
    if(strcmp(key, "rnet.initial_credits") == 0) {
        return parse_uint32_field(value, &(cfg->rnet.initial_credits));
    }
    if(strcmp(key, "rnet.send_queue_depth") == 0) {
        return parse_uint32_field(value, &(cfg->rnet.send_queue_depth));
    }
    if(strcmp(key, "rnet.recv_queue_depth") == 0) {
        return parse_uint32_field(value, &(cfg->rnet.recv_queue_depth));
    }
    if(strcmp(key, "rnet.max_pending_per_peer") == 0) {
        return parse_uint32_field(value, &(cfg->rnet.max_pending_per_peer));
    }

    /* Backward compat aliases (deprecated) */
    if(strcmp(key, "rnet.chunk_size") == 0) {
        fprintf(stderr, "config: rnet.chunk_size is deprecated; block_size is auto-derived from top-level block_size\n");
        return parse_uint32_field(value, &(cfg->rnet.block_size));
    }
    if(strcmp(key, "rnet.max_queue_depth") == 0) {
        fprintf(stderr, "config: rnet.max_queue_depth is deprecated; use rnet.send_queue_depth and rnet.recv_queue_depth\n");
        uint32_t qd;
        if(parse_uint32_field(value, &qd) < 0) return -1;
        cfg->rnet.send_queue_depth = qd;
        cfg->rnet.recv_queue_depth = qd;
        return 0;
    }

    return -2;
}

static int
parse_line(top_config_t *cfg, char *line, const char *path, unsigned int lineno)
{
    char *eq;
    char *key;
    char *value;
    int ret;

    strip_comment(line);
    key = trim(line);
    if(*key == '\0') {
        return 0;
    }

    eq = strchr(key, '=');
    if(eq == NULL) {
        fprintf(stderr, "%s:%u: expected key = value\n", path, lineno);
        return -1;
    }
    *eq = '\0';
    value = trim(eq + 1);
    key = trim(key);
    if(*key == '\0' || *value == '\0') {
        fprintf(stderr, "%s:%u: empty key or value\n", path, lineno);
        return -1;
    }

    if(unquote_in_place(value) < 0) {
        fprintf(stderr, "%s:%u: invalid quoted string\n", path, lineno);
        return -1;
    }

    ret = set_field(cfg, key, value);
    if(ret == -3) {
        fprintf(stderr,
            "%s:%u: config key '%s' is topology-owned and no longer accepted; move it to the topology file\n",
            path, lineno, key);
        return -1;
    }
    if(ret == -2) {
        fprintf(stderr, "%s:%u: unknown config key '%s'\n", path, lineno, key);
        return -1;
    }
    if(ret < 0) {
        fprintf(stderr, "%s:%u: invalid value '%s' for key '%s'\n",
            path, lineno, value, key);
        return -1;
    }

    return 0;
}

int
top_config_load_file(const char *path, top_config_t *cfg)
{
    FILE *fp;
    top_config_t tmp;
    char line[4096];
    unsigned int lineno = 0;

    if(path == NULL || cfg == NULL) {
        return -1;
    }

    fp = fopen(path, "r");
    if(fp == NULL) {
        return -1;
    }

    memset(&tmp, 0, sizeof(tmp));
    while(fgets(line, sizeof(line), fp) != NULL) {
        ++lineno;
        if(strchr(line, '\n') == NULL && !feof(fp)) {
            fprintf(stderr, "%s:%u: line is too long\n", path, lineno);
            top_config_parser_free(&tmp);
            fclose(fp);
            return -1;
        }
        if(parse_line(&tmp, line, path, lineno) < 0) {
            top_config_parser_free(&tmp);
            fclose(fp);
            return -1;
        }
    }

    if(ferror(fp)) {
        top_config_parser_free(&tmp);
        fclose(fp);
        return -1;
    }

    fclose(fp);
    top_config_normalize_mapper_aliases(&tmp);
    *cfg = tmp;
    return 0;
}

void
top_config_parser_free(top_config_t *cfg)
{
    if(cfg == NULL) {
        return;
    }

    free((void *)cfg->topology_path);
    free((void *)cfg->comch.server_name);
    free((void *)cfg->comch.dev_pci_addr);
    free((void *)cfg->comch.dev_rep_pci_addr);
    free((void *)cfg->dma.dev_pci_addr);
    free((void *)cfg->rnet.local_ip);
    free((void *)cfg->rnet.dev_name);
    free((void *)cfg->output.dir);
    free((void *)cfg->output.prefix);
    memset(cfg, 0, sizeof(*cfg));
}
