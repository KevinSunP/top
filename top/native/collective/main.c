#include "collective.h"
#include <inttypes.h>
#include <stdio.h>
#include <stdlib.h>
#include <signal.h>
int main(int argc,char **argv) {
    signal(SIGPIPE,SIG_IGN);
#ifdef TOP_COLLECTIVE_SERVICE
    if(argc!=5){fprintf(stderr,"usage: top_collective_worker config rank first_epoch rounds\n");return 2;}
#else
    if(argc!=7){fprintf(stderr,"usage: top_collective config rank first_epoch rounds input output_prefix\n");return 2;}
#endif
    top_collective_config_t cfg;if(top_collective_config_load(argv[1],&cfg)){fprintf(stderr,"invalid collective configuration\n");return 2;}
    char *end;unsigned long rank=strtoul(argv[2],&end,10);if(*end||rank>=cfg.tensor.ranks)return 2;
    uint64_t first=strtoull(argv[3],&end,10);if(*end)return 2;
    unsigned long rounds=strtoul(argv[4],&end,10);if(*end||!rounds||rounds>100000||UINT64_MAX-first<rounds)return 2;
#ifdef TOP_COLLECTIVE_SERVICE
    return top_collective_serve(&cfg,(unsigned)rank,first,(unsigned)rounds)?1:0;
#else
    for(unsigned long i=0;i<rounds;++i) {
        char output[4096];if(snprintf(output,sizeof(output),"%s.%" PRIu64 ".bin",argv[6],first+i)>=(int)sizeof(output))return 2;
        top_collective_metrics_t m;
        if(top_collective_run(&cfg,(unsigned)rank,first+i,argv[5],output,&m)){fprintf(stderr,"collective failed at epoch %" PRIu64 "\n",first+i);return 1;}
        printf("{\"rank\":%lu,\"epoch\":%" PRIu64 ",\"backend\":\"%s\",\"allreduce\":%s,\"reduction_seconds\":%.9f,\"dissemination_seconds\":%.9f,\"complete_seconds\":%.9f,\"cpu_seconds\":%.9f,\"source_wire_bytes\":%" PRIu64 ",\"receive_wire_bytes\":%" PRIu64 ",\"distribution_wire_bytes\":%" PRIu64 ",\"selected_chunks\":%" PRIu64 ",\"bypass_chunks\":%" PRIu64 ",\"output_chunks\":%" PRIu64 "}\n",
            rank,first+i,cfg.offload?"dpu-tcp":"cpu-tcp",cfg.tensor.allreduce?"true":"false",m.reduction_seconds,m.dissemination_seconds,m.complete_seconds,m.cpu_seconds,m.source_wire_bytes,m.receive_wire_bytes,m.distribution_wire_bytes,m.selected_chunks,m.bypass_chunks,m.output_chunks);fflush(stdout);
    }
    return 0;
#endif
}
