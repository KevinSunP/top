#include "transport.h"
#include <ctype.h>
#include <errno.h>
#include <limits.h>
#include <math.h>
#include <stdlib.h>
#include <string.h>

static char *trim(char *p) {
    while (isspace((unsigned char)*p))
        ++p;
    size_t n = strlen(p);
    while (n && isspace((unsigned char)p[n - 1]))
        p[--n] = 0;
    return p;
}
static uint64_t integer(const char *p) {
    char *end;
    errno = 0;
    unsigned long long v = strtoull(p, &end, 0);
    if (errno || *end || *p == '-' || end == p)
        ta_die("Invalid integer: %s", p);
    return v;
}
static double number(const char *p) {
    char *end;
    double v = strtod(p, &end);
    if (end == p || *end || !isfinite(v))
        ta_die("Invalid number: %s", p);
    return v;
}
static void top_set(ta_config *c, const char *key, const char *value, unsigned line) {
    char assignment[4096];
    if (snprintf(assignment, sizeof(assignment), "%s=%s", key, value) >= (int)sizeof(assignment) ||
        top_config_apply_override(&c->top, assignment, line))
        ta_die("Invalid TOP setting: %s", key);
}
static void top_file(ta_config *c, const char *path) {
    FILE *fp = fopen(path, "r");
    if (!fp)
        ta_die("Cannot open TOP config %s", path);
    char line[4096];
    unsigned n = 0;
    while (fgets(line, sizeof(line), fp)) {
        ++n;
        if (!strchr(line, '\n') && !feof(fp))
            ta_die("TOP config line too long");
        if (top_config_apply_override(&c->top, line, n))
            ta_die("Invalid TOP config %s:%u", path, n);
    }
    if (ferror(fp))
        ta_die("TOP config read failed");
    fclose(fp);
}
static int checked_sum(int a, int b) {
    if ((b > 0 && a > INT_MAX - b) || (b < 0 && a < INT_MIN - b))
        ta_die("RBK SUM exceeded int32 range; use MAX/MIN for a longer retained-state stream");
    return a + b;
}
static void defaults(ta_config *c) {
    *c = (ta_config){.slots = 16,
                     .cycles = 1,
                     .port = 27474,
                     .input_port = 27475,
                     .drain_seconds = 60,
                     .cpu_base = UINT_MAX,
                     .rnet_cpu = -1,
                     .gid = -2,
                     .freshness_seconds = 2};
    c->top = (top_config_t){
        .mode = TOP_MODE_REDUCE,
        .transport = TOP_TRANSPORT_DPU,
        .num_worker_lcore = 2,
        .block_size = 65536,
        .dpu_mapper_computation_ratio = .5,
        .dpu_mapper_aggr_config = {.type = AGGR_ARRAY_FIFO,
                                   .op_mode = AGGR_OP_REDUCE,
                                   .hm_num_buckets = 32771,
                                   .hm_max_entries = 32771,
                                   .arr_table_size = 32771,
                                   .cms_depth = 2,
                                   .cms_width = 32771,
                                   .cms_aging_interval = 1000000,
                                   .cms_estimate_interval = 1,
                                   .gcms_depth = 2,
                                   .gcms_width = 32771,
                                   .gcms_aging_interval = 1000000,
                                   .gcms_estimate_interval = 1},
        .alpha = {.mode = TOP_ALPHA_PASSIVE,
                  .fixed_value = .5,
                  .control_interval_ms = 100,
                  .ewma_weight = .2,
                  .queue_low_bytes = 131072,
                  .queue_high_bytes = 262144,
                  .completion_slack = .1,
                  .estimator_busy_threshold = .5,
                  .estimator_min_samples = 3,
                  .estimator_output_tolerance = .02,
                  .estimator_output_stable_windows = 3},
        .trace = {.enable = 1, .write_enable = 1, .interval_ms = 100, .alpha_ewma_weight = .2},
        .input = {.distinct_keys = 262144, .zipf_skew = 1.1, .seed = 42},
        .host_input = {.rate_limit_bytes_per_sec = 67108864},
        .rnet = {.send_pool_blocks = 32,
                 .recv_slots_per_peer = 128,
                 .initial_credits = 16,
                 .send_queue_depth = 128,
                 .recv_queue_depth = 128,
                 .max_pending_per_peer = 32,
                 .send_high_watermark = .75,
                 .rnet_thread_cpu = -1,
                 .rate_limit_bytes_per_sec = 33554432}};
    c->top.dpu_mapper_aggr_config.reduce_fn = top_config_reduce_fn_from_name("sum");
    strcpy(c->bind, "127.0.0.1");
    strcpy(c->peer, "127.0.0.1");
    strcpy(c->input_address, "127.0.0.1");
    strcpy(c->out, "results");
    strcpy(c->server, "top_alpha");
}
int ta_config_read(const char *path, ta_config *c) {
    defaults(c);
    FILE *f = fopen(path, "r");
    if (!f) {
        perror(path);
        return -1;
    }
    char line[4096];
    unsigned lineno = 0;
    while (fgets(line, sizeof(line), f)) {
        ++lineno;
        if (!strchr(line, '\n') && !feof(f))
            ta_die("Config line too long");
        char original[4096];
        strcpy(original, line);
        char *comment = strchr(line, '#');
        if (comment)
            *comment = 0;
        char *key = trim(line);
        if (!*key)
            continue;
        char *v = strchr(key, '=');
        if (!v)
            ta_die("%s:%u: expected key=value", path, lineno);
        *v++ = 0;
        key = trim(key);
        v = trim(v);
#define U(k, field)                                                                                \
    if (!strcmp(key, k)) {                                                                         \
        uint64_t x = integer(v);                                                                   \
        if (x > UINT_MAX)                                                                          \
            ta_die("%s too large", k);                                                             \
        c->field = (unsigned)x;                                                                    \
        continue;                                                                                  \
    }
#define L(k, field)                                                                                \
    if (!strcmp(key, k)) {                                                                         \
        c->field = integer(v);                                                                     \
        continue;                                                                                  \
    }
#define D(k, field)                                                                                \
    if (!strcmp(key, k)) {                                                                         \
        c->field = number(v);                                                                      \
        continue;                                                                                  \
    }
#define S(k, field)                                                                                \
    if (!strcmp(key, k)) {                                                                         \
        if (strlen(v) >= sizeof(c->field))                                                         \
            ta_die("%s too long", k);                                                              \
        strcpy(c->field, v);                                                                       \
        continue;                                                                                  \
    }
        U("slots", slots)
        U("cycles", cycles)
        U("port", port) U("input_port", input_port) U("drain_seconds", drain_seconds)
            U("cpu_base", cpu_base) L("run_id", run_id) L("start_realtime_ns", start_realtime_ns)
                D("estimate_tau", estimate_tau) D("freshness_seconds", freshness_seconds)
                    S("out", out) S("bind", bind) S("peer", peer) S("input_address", input_address)
                        S("device", device) S("cc_dev", cc_dev) S("cc_rep", cc_rep)
                            S("dma_dev", dma_dev) S("server", server)
#undef U
#undef L
#undef D
#undef S
                                if (!strcmp(key, "top_config")) {
            char resolved[2048];
            const char *slash = strrchr(path, '/');
            if (*v == '/' || !slash)
                snprintf(resolved, sizeof(resolved), "%s", v);
            else
                snprintf(resolved, sizeof(resolved), "%.*s/%s", (int)(slash - path), path, v);
            top_file(c, resolved);
            continue;
        }
        if (!strcmp(key, "rnet_cpu") || !strcmp(key, "gid")) {
            double x = number(v);
            if (x < INT_MIN || x > INT_MAX || floor(x) != x)
                ta_die("Invalid integer %s", key);
            if (!strcmp(key, "gid"))
                c->gid = (int)x;
            else
                c->rnet_cpu = (int)x;
            continue;
        }
        if (!strcmp(key, "capture") || !strcmp(key, "fixed_trace")) {
            if (strcmp(v, "true") && strcmp(v, "false"))
                ta_die("Invalid boolean %s", key);
            if (!strcmp(key, "capture")) c->capture = !strcmp(v, "true");
            else c->fixed_trace = !strcmp(v, "true");
            continue;
        }
        if (!strcmp(key, "phase")) {
            if (c->nphases == TA_PHASES)
                ta_die("Too many phases");
            char *tokens[6], *save;
            unsigned n = 0;
            for (char *s = strtok_r(v, ",", &save); s; s = strtok_r(NULL, ",", &save)) {
                if (n == 6)
                    ta_die("Too many phase fields");
                tokens[n++] = trim(s);
            }
            if (n != 1 && n != 6)
                ta_die("phase requires seconds or seconds,input_bps,network_bps,keys,zipf,seed");
            double seconds = number(tokens[0]);
            if (seconds < 1e-9 || seconds > 86400)
                ta_die("Invalid phase duration");
            ta_phase *p = &c->phases[c->nphases++];
            *p = (ta_phase){.duration_ns = (uint64_t)(seconds * TA_NS),
                            .input_bps = UINT64_MAX,
                            .network_bps = UINT64_MAX,
                            .seed = UINT64_MAX,
                            .zipf = NAN};
            if (n == 6) {
                if (strcmp(tokens[1], "inherit"))
                    p->input_bps = integer(tokens[1]);
                if (strcmp(tokens[2], "inherit"))
                    p->network_bps = integer(tokens[2]);
                if (strcmp(tokens[3], "inherit")) {
                    uint64_t keys = integer(tokens[3]);
                    if (!keys || keys > INT_MAX)
                        ta_die("Invalid key count");
                    p->keys = (unsigned)keys;
                }
                if (strcmp(tokens[4], "inherit"))
                    p->zipf = number(tokens[4]);
                if (strcmp(tokens[5], "inherit"))
                    p->seed = integer(tokens[5]);
            }
            c->duration_ns += p->duration_ns;
            continue;
        }
        if (!strcmp(key, "alpha.mode") && !strcmp(v, "fixed"))
            top_set(c, key, "static", lineno);
        else if (top_config_apply_override(&c->top, original, lineno))
            ta_die("Invalid TOP config at %s:%u", path, lineno);
    }
    if (ferror(f))
        ta_die("Configuration read failed");
    fclose(f);
    if (!strcmp(c->out, "results") && c->top.output.dir) {
        if (strlen(c->top.output.dir) >= sizeof(c->out))
            ta_die("Output directory too long");
        strcpy(c->out, c->top.output.dir);
    }
    if (top_config_validate(&c->top))
        ta_die("Invalid TOP configuration");
    c->workers = (unsigned)c->top.num_worker_lcore;
    if (c->top.block_size > UINT_MAX)
        ta_die("Block too large");
    c->block_bytes = (unsigned)c->top.block_size;
    c->mode = (enum ta_mode)c->top.alpha.mode;
    c->alpha = c->top.alpha.fixed_value;
    c->control_ms = c->top.alpha.control_interval_ms;
    c->interval_ms = c->top.trace.interval_ms;
    c->watermark = c->top.rnet.send_high_watermark;
    c->completion_slack = c->top.alpha.completion_slack;
    c->send_blocks = c->top.rnet.send_pool_blocks;
    c->credits = c->top.rnet.initial_credits;
    c->operator_distinct = c->top.mode == TOP_MODE_DISTINCT;
    if (c->top.mode != TOP_MODE_REDUCE && c->top.mode != TOP_MODE_DISTINCT)
        ta_die("top_alpha supports RBK (mode=reduce) and Distinct");
    if (c->top.dpu_mapper_aggr_config.op_mode !=
        (c->operator_distinct ? AGGR_OP_DISTINCT : AGGR_OP_REDUCE))
        ta_die("mode and dpu_mapper.op_mode disagree");
    if (c->top.comch.server_name)
        snprintf(c->server, sizeof(c->server), "%s", c->top.comch.server_name);
    if (c->rnet_cpu == -1)
        c->rnet_cpu = c->top.rnet.rnet_thread_cpu;
    int (*fn)(int, int) = c->top.dpu_mapper_aggr_config.reduce_fn;
    if (!c->operator_distinct && !top_config_reduce_fn_is_associative(fn))
        ta_die("RBK requires sum, max, min or none, matching TOP's combining contract");
    const char *functions[] = {"sum", "max", "min", "none"};
    for (unsigned i = 0; i < 4; i++)
        if (fn == top_config_reduce_fn_from_name(functions[i]))
            strcpy(c->reduce_name, functions[i]);
    c->fixed_values =
        c->operator_distinct || fn == NULL || fn == top_config_reduce_fn_from_name("sum");
    if (fn == top_config_reduce_fn_from_name("sum"))
        c->top.dpu_mapper_aggr_config.reduce_fn = checked_sum;
    if (c->top.input.uniform_mode < 0 || c->top.input.uniform_mode > 1 ||
        c->top.input.order_mode < 0 || c->top.input.order_mode > 2 || !c->workers ||
        c->workers > TA_WORKERS || c->slots < c->workers || c->slots > TA_SLOTS ||
        c->block_bytes < sizeof(kv_pair_t) || c->block_bytes > (1u << 20) ||
        c->block_bytes % sizeof(kv_pair_t) || !c->nphases || !c->cycles || c->cycles > 100000 ||
        !c->interval_ms || c->interval_ms > 10000 || !c->control_ms || c->control_ms > 10000 ||
        !isfinite(c->alpha) || c->alpha < 0 || c->alpha > 1 || c->watermark <= 0 ||
        c->watermark > 1 || c->estimate_tau < 0 || c->freshness_seconds <= 0 ||
        c->completion_slack < 0 || !c->port || c->port > 65533 || !c->input_port ||
        c->input_port > 65535 || !c->send_blocks || c->send_blocks > 65536 ||
        (c->top.host_input.rate_limit_burst_bytes &&
         c->top.host_input.rate_limit_burst_bytes < c->block_bytes) ||
        (c->top.rnet.rate_limit_burst_bytes &&
         c->top.rnet.rate_limit_burst_bytes < c->block_bytes + sizeof(ta_message) + 40) ||
        !c->credits || c->credits > c->top.rnet.recv_slots_per_peer || !c->drain_seconds ||
        c->top.alpha.ewma_weight <= 0 || c->top.alpha.ewma_weight > 1 ||
        c->top.alpha.estimator_busy_threshold < 0 || c->top.alpha.estimator_busy_threshold > 1 ||
        !c->top.alpha.estimator_min_samples ||
        c->top.alpha.queue_high_bytes <= c->top.alpha.queue_low_bytes)
        ta_die("Invalid benchmark configuration");
    double pins[] = {c->top.alpha.input_rate_bytes_per_sec, c->top.alpha.network_rate_bytes_per_sec,
                     c->top.alpha.compute_rate_bytes_per_sec, c->top.alpha.output_ratio};
    for (unsigned i = 0; i < 4; i++)
        if (!isfinite(pins[i]) || pins[i] < 0)
            ta_die("Invalid alpha environment pin");
    if (c->top.alpha.output_ratio > 1)
        ta_die("Output ratio must be in [0,1]");
    if (c->duration_ns > UINT64_MAX / c->cycles)
        ta_die("Schedule duration overflow");
    c->duration_ns *= c->cycles;
    long double volume = 0;
    for (unsigned i = 0; i < c->nphases; i++) {
        ta_phase *p = &c->phases[i];
        if (p->input_bps == UINT64_MAX)
            p->input_bps = c->top.host_input.rate_limit_bytes_per_sec
                               ? c->top.host_input.rate_limit_bytes_per_sec
                               : UINT64_MAX;
        if (p->network_bps == UINT64_MAX)
            p->network_bps = c->top.rnet.rate_limit_bytes_per_sec;
        if (!p->keys)
            p->keys = (unsigned)c->top.input.distinct_keys;
        if (isnan(p->zipf))
            p->zipf = c->top.input.distribution == TOP_INPUT_ZIPF ? c->top.input.zipf_skew : 0;
        if (p->seed == UINT64_MAX)
            p->seed = c->top.input.seed;
        if (!p->keys || p->keys > INT_MAX || p->zipf < 0 || p->zipf > 5)
            ta_die("Invalid phase distribution");
        if (p->input_bps != UINT64_MAX)
            volume += (long double)p->input_bps * p->duration_ns / TA_NS * c->cycles;
    }
    if (volume > UINT64_MAX - c->block_bytes)
        ta_die("Schedule byte counter overflow");
    ta_schedule_init(c);
    return 0;
}
void ta_config_record(const ta_config *c) {
    FILE *f = ta_file(c, "config.json");
    const aggregator_array_config_t *a = &c->top.dpu_mapper_aggr_config;
    fprintf(f,
            "{\"operator\":\"%s\",\"reduce_fn\":\"%s\",\"alpha_mode\":%d,\"alpha\":%.9g,"
            "\"workers\":%u,\"block_bytes\":%u,\"capture\":%s,\"trace_enable\":%s,\"trace_write_"
            "enable\":%s,\"trace_interval_ms\":%u,\"plot_ewma_weight\":%.9g,\"cycles\":%u,"
            "\"completion_slack\":%.9g,\"uniform_mode\":%d,\"order_mode\":%d,",
            c->operator_distinct ? "distinct" : "reduce", c->reduce_name, c->mode, c->alpha,
            c->workers, c->block_bytes, c->capture ? "true" : "false",
            c->top.trace.enable ? "true" : "false", c->top.trace.write_enable ? "true" : "false",
            c->interval_ms, c->top.trace.alpha_ewma_weight, c->cycles, c->completion_slack,
            c->top.input.uniform_mode, c->top.input.order_mode);
    fprintf(f,
            "\"aggregator\":{\"type\":%d,\"use_auto_size\":%d,\"max_aggregator_size\":%zu,\"hm_num_"
            "buckets\":%d,\"hm_max_entries\":%d,\"arr_table_size\":%d,\"cms_depth\":%d,\"cms_"
            "width\":%d,\"gcms_depth\":%d,\"gcms_width\":%d},",
            a->type, a->use_auto_size, a->max_aggregator_size, a->hm_num_buckets, a->hm_max_entries,
            a->arr_table_size, a->cms_depth, a->cms_width, a->gcms_depth, a->gcms_width);
    fprintf(f, "\"phases\":[");
    for (unsigned i = 0; i < c->nphases; i++) {
        const ta_phase *p = &c->phases[i];
        fprintf(f,
                "%s{\"seconds\":%.9g,\"input_bps\":%llu,\"network_bps\":%llu,\"keys\":%u,\"zipf\":%"
                ".9g,\"seed\":%llu}",
                i ? "," : "", (double)p->duration_ns / TA_NS, (unsigned long long)p->input_bps,
                (unsigned long long)p->network_bps, p->keys, p->zipf, (unsigned long long)p->seed);
    }
    fprintf(f, "],\"fixed_trace\":%s,\"trace_total_bytes\":%llu}\n",
            c->fixed_trace ? "true" : "false", (unsigned long long)c->trace_total_bytes);
    fclose(f);
}
void ta_config_free(ta_config *c) { top_config_parser_free(&c->top); }
unsigned ta_phase_at(const ta_config *c, uint64_t elapsed, unsigned *cycle) {
    uint64_t period = c->duration_ns / c->cycles;
    if (elapsed >= c->duration_ns) {
        if (cycle)
            *cycle = c->cycles - 1;
        return c->nphases - 1;
    }
    if (cycle)
        *cycle = (unsigned)(elapsed / period);
    elapsed %= period;
    for (unsigned i = 0; i < c->nphases; i++) {
        if (elapsed < c->phases[i].duration_ns)
            return i;
        elapsed -= c->phases[i].duration_ns;
    }
    return c->nphases - 1;
}
