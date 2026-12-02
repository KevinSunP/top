#include <configure/top_config_parser.h>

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

bool
top_config_reduce_fn_is_associative(int (*fn)(int, int))
{
    /* NULL means no combining at all, which is trivially order-independent. */
    return fn == NULL || fn == reduce_sum || fn == reduce_max ||
        fn == reduce_min;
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
    if(ascii_equal_ci(value, "topk")) { *out = TOP_MODE_TOPK; return 0; }
    if(ascii_equal_ci(value, "skyline")) { *out = TOP_MODE_SKYLINE; return 0; }
    if(ascii_equal_ci(value, "semijoin")) { *out = TOP_MODE_SEMIJOIN; return 0; }
    if(ascii_equal_ci(value, "filter")) {
        *out = TOP_MODE_FILTER;
        return 0;
    }
    if(parse_int_field(value, &tmp) == 0 &&
        tmp >= TOP_MODE_BYPASS && tmp <= TOP_MODE_SEMIJOIN) {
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
    if(ascii_equal_ci(value, "constant")) { *out = TOP_PARTITIONER_CONSTANT; return 0; }
    if(ascii_equal_ci(value, "range") || ascii_equal_ci(value, "range_partition")) {
        *out = TOP_PARTITIONER_RANGE;
        return 0;
    }
    if(parse_int_field(value, &tmp) == 0 &&
        tmp >= TOP_PARTITIONER_HASH && tmp <= TOP_PARTITIONER_CONSTANT) {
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
parse_alpha_mode(const char *value, enum top_alpha_mode_t *out)
{
    if(ascii_equal_ci(value, "static")) {
        *out = TOP_ALPHA_STATIC;
        return 0;
    }
    if(ascii_equal_ci(value, "passive")) {
        *out = TOP_ALPHA_PASSIVE;
        return 0;
    }
    if(ascii_equal_ci(value, "active")) {
        *out = TOP_ALPHA_ACTIVE;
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

static int
set_legacy_reducer_aggr_field(top_config_t *cfg, const char *field,
    const char *value)
{
    cfg->has_legacy_reducer_aggr_config = 1;
    return set_aggr_field(&(cfg->reducer_aggr_config), field, value);
}

static int
set_host_reducer_aggr_field(top_config_t *cfg, const char *field,
    const char *value)
{
    cfg->has_host_reducer_aggr_config = 1;
    return set_aggr_field(&(cfg->host_reducer_aggr_config), field, value);
}

static int
set_dpu_reducer_aggr_field(top_config_t *cfg, const char *field,
    const char *value)
{
    cfg->has_dpu_reducer_aggr_config = 1;
    return set_aggr_field(&(cfg->dpu_reducer_aggr_config), field, value);
}

static void
top_config_normalize_aggregator_aliases(top_config_t *cfg)
{
    if(cfg == NULL) {
        return;
    }

    if(cfg->has_legacy_mapper_aggr_config) {
        if(!cfg->has_host_mapper_aggr_config) {
            cfg->host_mapper_aggr_config = cfg->mapper_aggr_config;
        }
        if(!cfg->has_dpu_mapper_aggr_config) {
            cfg->dpu_mapper_aggr_config = cfg->mapper_aggr_config;
        }
    }
    if(cfg->has_legacy_reducer_aggr_config) {
        if(!cfg->has_host_reducer_aggr_config) {
            cfg->host_reducer_aggr_config = cfg->reducer_aggr_config;
        }
        if(!cfg->has_dpu_reducer_aggr_config) {
            cfg->dpu_reducer_aggr_config = cfg->reducer_aggr_config;
        }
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

/* The DPU mapper computation ratio and the fixed alpha are one quantity under
 * two historical names.  Keep both storage fields in step: worker_sort reads
 * dpu_mapper_computation_ratio, the alpha controller reads alpha.fixed_value,
 * and no config should be able to make them disagree. */
static int
set_dpu_mapper_ratio(top_config_t *cfg, const char *value)
{
    double ratio;
    int ret;

    ret = parse_double_value(value, &ratio);
    if(ret < 0) {
        return ret;
    }

    cfg->dpu_mapper_computation_ratio = ratio;
    cfg->alpha.fixed_value = ratio;
    return 0;
}

static int
set_legacy_computation_ratio(top_config_t *cfg, const char *value)
{
    double ratio;
    int ret;

    ret = parse_double_value(value, &ratio);
    if(ret < 0) {
        return ret;
    }

    cfg->host_mapper_computation_ratio = ratio;
    cfg->dpu_mapper_computation_ratio = ratio;
    cfg->alpha.fixed_value = ratio;
    return 0;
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
    if(strcmp(key, "topk.k") == 0) return parse_u64(value, &cfg->query.k);
    if(strcmp(key, "query.partial_pairs") == 0) return parse_u64(value, &cfg->query.partial_pairs);
    if(strcmp(key, "query.run_pairs") == 0) return parse_u64(value, &cfg->query.run_pairs);
    if(strcmp(key, "query.receiver_compute") == 0) return parse_bool(value, &cfg->query.receiver_compute);
    if(strcmp(key, "semijoin.build_path") == 0) return set_owned_string(value, &cfg->query.build_path);
    if(strcmp(key, "semijoin.build_digest") == 0) return set_owned_string(value, &cfg->query.build_digest);
    if(strcmp(key, "semijoin.build_budget_bytes") == 0) return parse_u64(value, &cfg->query.build_budget_bytes);
    if(strcmp(key, "semijoin.bloom_bytes") == 0) return parse_u64(value, &cfg->query.bloom_bytes);
    if(strcmp(key, "semijoin.bloom_hashes") == 0) return parse_uint32_field(value, &cfg->query.bloom_hashes);
    if(strcmp(key, "filter.field") == 0) {
        if(ascii_equal_ci(value, "key")) cfg->filter.field = TOP_FILTER_KEY;
        else if(ascii_equal_ci(value, "value")) cfg->filter.field = TOP_FILTER_VALUE;
        else return -1;
        return 0;
    }
    if(strcmp(key, "filter.min") == 0) return parse_int_field(value, &cfg->filter.min);
    if(strcmp(key, "filter.max") == 0) return parse_int_field(value, &cfg->filter.max);
    if(strcmp(key, "filter.receiver_compute") == 0)
        return parse_bool(value, &cfg->filter_receiver_compute);
    if(strcmp(key, "block_size") == 0) {
        return parse_u64(value, &(cfg->block_size));
    }
    if(strcmp(key, "num_worker_lcore") == 0) {
        return parse_int_field(value, &(cfg->num_worker_lcore));
    }
    if(strcmp(key, "host_mapper_computation_ratio") == 0) {
        return parse_double_value(value,
            &(cfg->host_mapper_computation_ratio));
    }
    if(strcmp(key, "dpu_mapper_computation_ratio") == 0) {
        return set_dpu_mapper_ratio(cfg, value);
    }
    /* Deprecated shared aliases: apply the value to both mapper stages. */
    if(strcmp(key, "computation_ratio") == 0 ||
        strcmp(key, "mapper.computation_ratio") == 0) {
        return set_legacy_computation_ratio(cfg, value);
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
    if(strcmp(key, "alpha.mode") == 0) {
        return parse_alpha_mode(value, &(cfg->alpha.mode));
    }
    if(strcmp(key, "alpha.controller") == 0) {
        /* Compatibility key: queue_linear is the sole implementation. */
        return ascii_equal_ci(value, "queue_linear") ? 0 : -1;
    }
    /* alpha.initial was the active-mode seed while dpu_mapper_computation_ratio
     * was the fixed value.  They are one quantity; both names still work. */
    if(strcmp(key, "alpha.fixed_value") == 0 ||
        strcmp(key, "alpha.initial") == 0) {
        return set_dpu_mapper_ratio(cfg, value);
    }
    if(strcmp(key, "alpha.control_interval_ms") == 0) {
        return parse_uint32_field(value, &(cfg->alpha.control_interval_ms));
    }
    if(strcmp(key, "alpha.ewma_weight") == 0) {
        return parse_double_value(value, &(cfg->alpha.ewma_weight));
    }
    if(strcmp(key, "alpha.queue_low_bytes") == 0) {
        return parse_u64(value, &(cfg->alpha.queue_low_bytes));
    }
    if(strcmp(key, "alpha.queue_high_bytes") == 0) {
        return parse_u64(value, &(cfg->alpha.queue_high_bytes));
    }
    if(strcmp(key, "alpha.network_rate_bytes_per_sec") == 0) {
        return parse_double_value(value,
            &(cfg->alpha.network_rate_bytes_per_sec));
    }
    if(strcmp(key, "alpha.input_rate_bytes_per_sec") == 0) {
        return parse_double_value(value, &(cfg->alpha.input_rate_bytes_per_sec));
    }
    if(strcmp(key, "alpha.compute_rate_bytes_per_sec") == 0) {
        return parse_double_value(value, &(cfg->alpha.compute_rate_bytes_per_sec));
    }
    if(strcmp(key, "alpha.output_ratio") == 0) {
        return parse_double_value(value, &(cfg->alpha.output_ratio));
    }
    if(strcmp(key, "alpha.completion_slack") == 0) {
        return parse_double_value(value, &(cfg->alpha.completion_slack));
    }
    if(strcmp(key, "alpha.estimator_busy_threshold") == 0) {
        return parse_double_value(value,
            &(cfg->alpha.estimator_busy_threshold));
    }
    if(strcmp(key, "alpha.estimator_min_samples") == 0) {
        return parse_uint32_field(value,
            &(cfg->alpha.estimator_min_samples));
    }
    if(strcmp(key, "alpha.estimator_output_tolerance") == 0) {
        return parse_double_value(value,
            &(cfg->alpha.estimator_output_tolerance));
    }
    if(strcmp(key, "alpha.estimator_output_stable_windows") == 0) {
        return parse_uint32_field(value,
            &(cfg->alpha.estimator_output_stable_windows));
    }
    if(strcmp(key, "watchdog.stall_timeout_ms") == 0) {
        return parse_uint32_field(value, &(cfg->watchdog.stall_timeout_ms));
    }
    if(strcmp(key, "trace.enable") == 0) {
        return parse_bool(value, &(cfg->trace.enable));
    }
    if(strcmp(key, "trace.write_enable") == 0) {
        return parse_bool(value, &(cfg->trace.write_enable));
    }
    if(strcmp(key, "trace.alpha_ewma_weight") == 0) {
        return parse_double_value(value, &(cfg->trace.alpha_ewma_weight));
    }
    if(strcmp(key, "trace.interval_ms") == 0) {
        return parse_uint32_field(value, &(cfg->trace.interval_ms));
    }
    if(strcmp(key, "trace.path") == 0) {
        return set_owned_string(value, &(cfg->trace.path));
    }
    if(strcmp(key, "host_input.rate_limit_bytes_per_sec") == 0) {
        return parse_u64(value, &(cfg->host_input.rate_limit_bytes_per_sec));
    }
    if(strcmp(key, "host_input.rate_limit_burst_bytes") == 0) {
        return parse_u64(value, &(cfg->host_input.rate_limit_burst_bytes));
    }
    if(strcmp(key, "host_reducer.rate_limit_pairs_per_sec") == 0) {
        return parse_u64(value, &(cfg->host_reducer.rate_limit_pairs_per_sec));
    }
    if(strcmp(key, "host_reducer.rate_limit_burst_pairs") == 0) {
        return parse_u64(value, &(cfg->host_reducer.rate_limit_burst_pairs));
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
    if(strcmp(key, "output.write_results") == 0) {
        return parse_bool(value, &(cfg->output.write_results));
    }
    if(strcmp(key, "run.control_dir") == 0) {
        return set_owned_string(value, &(cfg->run.control_dir));
    }
    if(strcmp(key, "validation.mode") == 0) {
        if(strcmp(value, "none") == 0) cfg->validation_mode = TOP_VALIDATION_NONE;
        else if(strcmp(value, "host") == 0) cfg->validation_mode = TOP_VALIDATION_HOST;
        else if(strcmp(value, "master") == 0) cfg->validation_mode = TOP_VALIDATION_MASTER;
        else return -1;
        return 0;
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
    suffix = "host_reducer_aggr_config.";
    if(strncmp(key, suffix, strlen(suffix)) == 0) {
        return set_host_reducer_aggr_field(cfg, key + strlen(suffix), value);
    }
    suffix = "host_reducer.";
    if(strncmp(key, suffix, strlen(suffix)) == 0) {
        return set_host_reducer_aggr_field(cfg, key + strlen(suffix), value);
    }
    suffix = "dpu_reducer_aggr_config.";
    if(strncmp(key, suffix, strlen(suffix)) == 0) {
        return set_dpu_reducer_aggr_field(cfg, key + strlen(suffix), value);
    }
    suffix = "dpu_reducer.";
    if(strncmp(key, suffix, strlen(suffix)) == 0) {
        return set_dpu_reducer_aggr_field(cfg, key + strlen(suffix), value);
    }
    suffix = "reducer_aggr_config.";
    if(strncmp(key, suffix, strlen(suffix)) == 0) {
        return set_legacy_reducer_aggr_field(cfg, key + strlen(suffix), value);
    }
    suffix = "reducer.";
    if(strncmp(key, suffix, strlen(suffix)) == 0) {
        return set_legacy_reducer_aggr_field(cfg, key + strlen(suffix), value);
    }

    if(strcmp(key, "comch.server_name") == 0) {
        return set_owned_string(value, &(cfg->comch.server_name));
    }

    /* -- RNET experiment-level transport knobs -- */
    if(strcmp(key, "rnet.send_high_watermark") == 0) {
        return parse_double_value(value, &(cfg->rnet.send_high_watermark));
    }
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
    if(strcmp(key, "rnet.link_rate_bytes_per_sec") == 0) {
        return parse_u64(value, &(cfg->rnet.link_rate_bytes_per_sec));
    }
    if(strcmp(key, "rnet.rate_limit_bytes_per_sec") == 0) {
        return parse_u64(value, &(cfg->rnet.rate_limit_bytes_per_sec));
    }
    if(strcmp(key, "rnet.rate_limit_burst_bytes") == 0) {
        return parse_u64(value, &(cfg->rnet.rate_limit_burst_bytes));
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
top_config_apply_override(top_config_t *cfg, const char *assignment,
    unsigned int index)
{
    char line[4096];
    size_t len;

    if(cfg == NULL || assignment == NULL) {
        return -1;
    }
    len = strlen(assignment);
    if(len >= sizeof(line)) {
        fprintf(stderr, "--set:%u: override is too long\n", index);
        return -1;
    }
    /* parse_line rewrites its buffer in place, so hand it a copy. */
    memcpy(line, assignment, len + 1);
    if(parse_line(cfg, line, "--set", index) < 0) {
        return -1;
    }
    /* An override runs after the file has already been normalized, so fan the
     * legacy aggregator aliases out again.  The has_* flags make this
     * idempotent and it never overwrites an explicit role-specific config. */
    top_config_normalize_aggregator_aliases(cfg);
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
    tmp.validation_mode = TOP_VALIDATION_HOST;
    tmp.query.k = 10;
    tmp.query.partial_pairs = 64;
    tmp.query.run_pairs = 65536;
    tmp.query.build_budget_bytes = 64 * 1024 * 1024;
    tmp.query.bloom_hashes = 4;
    tmp.filter.min = INT_MIN;
    tmp.filter.max = INT_MAX;
    tmp.rnet.send_high_watermark = 0.9;
    tmp.trace.alpha_ewma_weight = 0.2;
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
    top_config_normalize_aggregator_aliases(&tmp);
    *cfg = tmp;
    return 0;
}

int
top_config_validate(const top_config_t *cfg)
{
    if(cfg == NULL) return -1;
    if((cfg->trace.write_enable && !cfg->trace.enable) ||
       (cfg->alpha.mode == TOP_ALPHA_ACTIVE && !cfg->trace.enable) ||
       (cfg->trace.enable && !cfg->trace.write_enable &&
        cfg->alpha.mode != TOP_ALPHA_ACTIVE)) {
        fprintf(stderr, "Invalid trace/alpha combination: active requires monitoring; "
            "static/passive monitoring requires writing; writing requires monitoring\n");
        return -1;
    }
    if((cfg->mode == TOP_MODE_FILTER || top_query_mode(cfg->mode)) &&
       (!(cfg->host_mapper_computation_ratio >= 0.0 && cfg->host_mapper_computation_ratio <= 1.0) ||
        !(cfg->dpu_mapper_computation_ratio >= 0.0 && cfg->dpu_mapper_computation_ratio <= 1.0))) {
        fprintf(stderr, "filter mapper fractions must be finite and in [0,1]\n");
        return -1;
    }
    if(top_query_mode(cfg->mode)) {
        if(cfg->input.distribution != TOP_INPUT_UNIFORM || cfg->input.uniform_mode || cfg->input.order_mode) return -1;
        if(cfg->query.k > INT_MAX || !cfg->query.partial_pairs || !cfg->query.run_pairs ||
           cfg->query.partial_pairs > SIZE_MAX / sizeof(kv_pair_t) || cfg->query.run_pairs > SIZE_MAX / sizeof(kv_pair_t) ||
           cfg->query.build_budget_bytes > SIZE_MAX || cfg->query.bloom_bytes > SIZE_MAX / 8 ||
           cfg->query.bloom_bytes > cfg->query.build_budget_bytes || !cfg->query.bloom_hashes || cfg->query.bloom_hashes > 32) return -1;
        if(cfg->mode == TOP_MODE_SKYLINE && cfg->enable_host_mapper_compute) {
            fprintf(stderr, "skyline CPU sources transmit raw points\n"); return -1;
        }
        if(cfg->mode == TOP_MODE_SEMIJOIN) {
            if(!cfg->query.build_path || !cfg->query.build_digest || strlen(cfg->query.build_digest) != 64) return -1;
            for(size_t i = 0; i < 64; ++i)
                if(!strchr("0123456789abcdef", cfg->query.build_digest[i])) return -1;
        }
    }
    if(cfg->mode == TOP_MODE_FILTER && !top_filter_valid(&cfg->filter)) {
        fprintf(stderr, "filter requires a valid field and min <= max\n");
        return -1;
    }
    if(cfg->alpha.mode != TOP_ALPHA_STATIC &&
       cfg->mode != TOP_MODE_REDUCE && cfg->mode != TOP_MODE_DISTINCT &&
       !((cfg->mode == TOP_MODE_SORT || cfg->mode == TOP_MODE_FILTER ||
          top_query_mode(cfg->mode)) && cfg->alpha.mode == TOP_ALPHA_PASSIVE)) {
        fprintf(stderr, "passive alpha supports reduce/distinct/sort/query operators; active supports reduce/distinct\n");
        return -1;
    }
    if(!(cfg->rnet.send_high_watermark > 0.0 &&
         cfg->rnet.send_high_watermark <= 1.0) ||
       !(cfg->trace.alpha_ewma_weight > 0.0 &&
         cfg->trace.alpha_ewma_weight <= 1.0)) {
        fprintf(stderr, "send_high_watermark and alpha_ewma_weight must be in (0,1]\n");
        return -1;
    }
    return 0;
}

void
top_config_parser_free(top_config_t *cfg)
{
    if(cfg == NULL) {
        return;
    }

    free((void *)cfg->query.build_path);
    free((void *)cfg->query.build_digest);
    free((void *)cfg->topology_path);
    free((void *)cfg->comch.server_name);
    free((void *)cfg->comch.dev_pci_addr);
    free((void *)cfg->comch.dev_rep_pci_addr);
    free((void *)cfg->dma.dev_pci_addr);
    free((void *)cfg->rnet.local_ip);
    free((void *)cfg->rnet.dev_name);
    free((void *)cfg->output.dir);
    free((void *)cfg->output.prefix);
    free((void *)cfg->trace.path);
    free((void *)cfg->run.control_dir);
    memset(cfg, 0, sizeof(*cfg));
}
