#ifndef TOP_COLLECTIVE_H
#define TOP_COLLECTIVE_H
#include "wire.h"
typedef struct top_collective_metrics {
    double reduction_seconds, dissemination_seconds, complete_seconds, cpu_seconds;
    uint64_t source_wire_bytes, receive_wire_bytes, distribution_wire_bytes;
    uint64_t selected_chunks, bypass_chunks, output_chunks;
} top_collective_metrics_t;
/* Input contains contributors consecutive tensors in native numeric layout.
 * Output contains the full tensor for AllReduce, or owned chunks in chunk order
 * for Reduce. Network values are encoded little endian independently of ABI. */
int top_collective_run(const top_collective_config_t *,unsigned rank,uint64_t epoch,
    const char *input,const char *output,top_collective_metrics_t *);
/* One source service owns the declared contributors at one DPU. */
int top_collective_serve(const top_collective_config_t *,unsigned rank,uint64_t first_epoch,unsigned rounds);
#endif
