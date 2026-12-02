#ifndef TA_RUNTIME_H
#define TA_RUNTIME_H
#include "common/transport.h"
#include "aggregator/aggregator_array.h"

typedef struct ta_mapper ta_mapper;
typedef struct {
    ta_mapper *mapper;
    unsigned id;
    pthread_t thread;
    pthread_mutex_t lock;
    pthread_cond_t cond;
    ta_message queue[TA_SLOTS];
    unsigned head, count;
    bool end;
    ta_observation obs;
    kv_pair_t *output, *dump;
    unsigned output_count;
    uint64_t sequence, resident, last_probe;
} ta_worker;
struct ta_mapper {
    ta_config cfg;
    ta_input *input;
    ta_network *network;
    aggregator_array_t *aggregators;
    ta_worker workers[TA_WORKERS];
    atomic_uint alpha_scaled;
    atomic_bool released[TA_SLOTS];
    atomic_uint finished;
    uint64_t start, deadline;
};
int ta_mapper_run(ta_config *cfg);
int ta_sink_run(ta_config *cfg);
void *ta_worker_run(void *arg);
void ta_send_wait(ta_mapper *m, const ta_message *message, const kv_pair_t *data);
void ta_mapper_trace(FILE *fp, bool header, const ta_mapper *m, const ta_counts *v,
                     uint64_t admitted, const ta_network_sample *net, const ta_estimator *e,
                     uint64_t now, unsigned phase);
#endif
