#define _POSIX_C_SOURCE 200809L
#include "collective.h"
#include <fcntl.h>
#include <pthread.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <time.h>
#include <unistd.h>

typedef struct streams {
    const top_tensor_desc_t *d;
    unsigned source,phase;
    int fd[TOP_COLLECTIVE_MAX_RANKS];
    uint64_t next[TOP_COLLECTIVE_MAX_RANKS],bytes;
} streams_t;
static void streams_close(streams_t *s) {for(unsigned i=0;i<s->d->ranks;++i)if(s->fd[i]>=0){close(s->fd[i]);s->fd[i]=-1;}}
static int streams_open(streams_t *s,const top_collective_config_t *c,unsigned source,unsigned phase) {
    memset(s,0,sizeof(*s));s->d=&c->tensor;s->source=source;s->phase=phase;
    for(unsigned i=0;i<TOP_COLLECTIVE_MAX_RANKS;++i)s->fd[i]=-1;
    for(unsigned i=0;i<c->tensor.ranks;++i) {
        s->fd[i]=top_wire_connect(&c->hosts[i]);
        if(s->fd[i]<0||top_wire_hello_send(s->fd[i],s->d,source,i,phase)){streams_close(s);return -1;}
        s->bytes+=128;
    }
    return 0;
}
static int send_chunk(streams_t *s,unsigned target,uint64_t chunk,uint32_t weight,const void *values,size_t n) {
    top_tensor_frame_t f={s->d->operation,s->d->epoch,s->next[target],chunk,weight,n,TOP_TENSOR_DATA};
    if(top_wire_send(s->fd[target],s->d,&f,values))return -1;
    ++s->next[target];s->bytes+=56+n*top_tensor_width(s->d->dtype);return 0;
}
static int emit_delta(void *context,uint64_t chunk,uint32_t weight,const void *values,size_t n) {
    streams_t *s=context;return send_chunk(s,(unsigned)(chunk%s->d->ranks),chunk,weight,values,n);
}
static int streams_finish(streams_t *s) {
    for(unsigned i=0;i<s->d->ranks;++i) {
        top_tensor_frame_t f={s->d->operation,s->d->epoch,s->next[i],0,0,0,TOP_TENSOR_FIN};
        if(top_wire_send(s->fd[i],s->d,&f,NULL))return -1;
        s->bytes+=56;
    }
    return 0;
}

typedef struct receiver receiver_t;
typedef struct connection {receiver_t *r;int fd;pthread_t thread;int started;} connection_t;
struct receiver {
    top_tensor_desc_t d;
    unsigned rank,reduce_done,distribute_done;
    int listener,failed,accept_started;
    pthread_t accept_thread;
    pthread_mutex_t mutex;
    pthread_cond_t changed;
    unsigned char seen[2][TOP_COLLECTIVE_MAX_RANKS];
    unsigned char *received;
    void *output;
    uint64_t bytes;
    connection_t peers[2*TOP_COLLECTIVE_MAX_RANKS];
};
static void receiver_fail(receiver_t *r) {
    pthread_mutex_lock(&r->mutex);r->failed=1;pthread_cond_broadcast(&r->changed);
    if(r->listener>=0)shutdown(r->listener,SHUT_RDWR);
    for(unsigned i=0;i<2*r->d.ranks;++i)if(r->peers[i].fd>=0)shutdown(r->peers[i].fd,SHUT_RDWR);
    pthread_mutex_unlock(&r->mutex);
}
static void *receive_stream(void *arg) {
    connection_t *connection=arg;receiver_t *r=connection->r;const top_tensor_desc_t *d=&r->d;
    unsigned source,target,phase;int failed=0;uint64_t sequence=0,wire_bytes=128;
    size_t capacity=d->chunk_elements*top_tensor_width(d->dtype);
    void *buffer=malloc(capacity);uint32_t *weights=NULL;
    if(!buffer || top_wire_hello_read(connection->fd,d,&source,&target,&phase) || target!=r->rank || phase<1 || (!d->allreduce&&phase==2)) {failed=1;goto done;}
    pthread_mutex_lock(&r->mutex);
    if(r->seen[phase-1][source])failed=1;else r->seen[phase-1][source]=1;
    pthread_mutex_unlock(&r->mutex);if(failed)goto done;
    uint64_t chunks=top_tensor_chunks(d);
    weights=calloc((size_t)(chunks/d->ranks+1),sizeof(*weights));if(!weights){failed=1;goto done;}
    for(;;) {
        top_tensor_frame_t f;
        if(top_wire_read(connection->fd,d,&f,buffer,capacity)||f.sequence!=sequence){failed=1;break;}
        wire_bytes+=56+f.count*top_tensor_width(d->dtype);
        if(f.kind==TOP_TENSOR_FIN) {
            if(f.count||f.weight||f.chunk){failed=1;break;}
            if(phase==TOP_TENSOR_REDUCE) {
                for(uint64_t chunk=r->rank;chunk<chunks;chunk+=d->ranks)
                    if(weights[chunk/d->ranks]!=d->contributors){failed=1;break;}
            }
            if(!failed){pthread_mutex_lock(&r->mutex);if(phase==1)++r->reduce_done;else ++r->distribute_done;pthread_cond_broadcast(&r->changed);pthread_mutex_unlock(&r->mutex);}
            break;
        }
        if(f.kind!=TOP_TENSOR_DATA || f.chunk>=chunks || !f.count || f.count!=top_tensor_length(d,f.chunk)) {failed=1;break;}
        size_t offset=(size_t)(f.chunk*d->chunk_elements)*top_tensor_width(d->dtype);
        pthread_mutex_lock(&r->mutex);
        if(phase==TOP_TENSOR_REDUCE) {
            if(f.chunk%d->ranks!=r->rank || !f.weight || f.weight>d->contributors ||
               weights[f.chunk/d->ranks]>d->contributors-f.weight || top_tensor_add(d,(char *)r->output+offset,buffer,(size_t)f.count))failed=1;
            else weights[f.chunk/d->ranks]+=(uint32_t)f.weight;
        } else {
            if(f.chunk%d->ranks!=source || f.weight!=1 || r->received[f.chunk])failed=1;
            else {
                if(source==r->rank) {if(memcmp((char *)r->output+offset,buffer,(size_t)f.count*top_tensor_width(d->dtype)))failed=1;}
                else memcpy((char *)r->output+offset,buffer,(size_t)f.count*top_tensor_width(d->dtype));
                r->received[f.chunk]=1;
            }
        }
        pthread_mutex_unlock(&r->mutex);if(failed)break;++sequence;
    }
done:
    free(buffer);free(weights);
    pthread_mutex_lock(&r->mutex);r->bytes+=wire_bytes;int fd=connection->fd;connection->fd=-1;pthread_mutex_unlock(&r->mutex);close(fd);
    if(failed)receiver_fail(r);
    return NULL;
}
static void *accept_streams(void *arg) {
    receiver_t *r=arg;unsigned count=r->d.ranks*(r->d.allreduce?2:1);
    for(unsigned i=0;i<count;++i) {
        int fd=top_wire_accept(r->listener);if(fd<0){receiver_fail(r);break;}
        connection_t *c=&r->peers[i];c->r=r;
        pthread_mutex_lock(&r->mutex);c->fd=fd;pthread_mutex_unlock(&r->mutex);
        if(pthread_create(&c->thread,NULL,receive_stream,c)){receiver_fail(r);break;}c->started=1;
    }
    pthread_mutex_lock(&r->mutex);int listener=r->listener;r->listener=-1;pthread_mutex_unlock(&r->mutex);close(listener);
    return NULL;
}
static int receiver_start(receiver_t *r,const top_collective_config_t *cfg,unsigned rank) {
    memset(r,0,sizeof(*r));r->d=cfg->tensor;r->rank=rank;r->listener=-1;
    for(unsigned i=0;i<2*TOP_COLLECTIVE_MAX_RANKS;++i)r->peers[i].fd=-1;
    pthread_mutex_init(&r->mutex,NULL);pthread_cond_init(&r->changed,NULL);
    r->output=calloc((size_t)r->d.elements,top_tensor_width(r->d.dtype));
    r->received=calloc((size_t)top_tensor_chunks(&r->d),1);
    if(!r->output||!r->received)return -1;
    r->listener=top_wire_listen(&cfg->hosts[rank]);if(r->listener<0)return -1;
    if(pthread_create(&r->accept_thread,NULL,accept_streams,r))return -1;
    r->accept_started=1;return 0;
}
static int receiver_wait(receiver_t *r,int distribute) {
    pthread_mutex_lock(&r->mutex);
    while(!r->failed && (distribute?r->distribute_done:r->reduce_done)<r->d.ranks)pthread_cond_wait(&r->changed,&r->mutex);
    int failed=r->failed;
    if(distribute&&!failed)for(uint64_t i=0;i<top_tensor_chunks(&r->d);++i)if(!r->received[i]){failed=1;break;}
    pthread_mutex_unlock(&r->mutex);return failed?-1:0;
}
static void receiver_destroy(receiver_t *r) {
    receiver_fail(r);
    if(r->accept_started)pthread_join(r->accept_thread,NULL);
    for(unsigned i=0;i<2*r->d.ranks;++i){if(r->peers[i].started)pthread_join(r->peers[i].thread,NULL);else if(r->peers[i].fd>=0)close(r->peers[i].fd);}
    if(r->listener>=0)close(r->listener);
    free(r->output);free(r->received);pthread_mutex_destroy(&r->mutex);pthread_cond_destroy(&r->changed);
}

static int source_input(const top_collective_config_t *cfg,unsigned rank,const char *input,top_collective_metrics_t *metrics) {
    const top_tensor_desc_t *d=&cfg->tensor;streams_t streams;int fd=-1,rc=-1,input_fd=-1;
    void *mapping=MAP_FAILED;
    int opened=0;uint64_t sequence=0;size_t width=top_tensor_width(d->dtype);
    uint64_t expected_bytes=d->elements*d->contributors*width;
    struct stat status;
    input_fd=open(input,O_RDONLY);
    if(input_fd<0 || expected_bytes>SIZE_MAX || fstat(input_fd,&status) || status.st_size!=(off_t)expected_bytes)goto done;
    mapping=mmap(NULL,(size_t)expected_bytes,PROT_READ,MAP_PRIVATE,input_fd,0);
    if(mapping==MAP_FAILED)goto done;
    if(cfg->offload) {
        fd=top_wire_connect(&cfg->dpus[rank]);if(fd<0||top_wire_hello_send(fd,d,rank,rank,TOP_TENSOR_INPUT))goto done;
        metrics->source_wire_bytes=128;
    } else {if(streams_open(&streams,cfg,rank,TOP_TENSOR_REDUCE))goto done;opened=1;}
    /* Interleaved contributors share source slots; the input mapping avoids a copy. */
    for(uint64_t chunk=0;chunk<top_tensor_chunks(d);++chunk) {
        for(uint32_t mapper=0;mapper<d->contributors;++mapper) {
            uint64_t offset=((uint64_t)mapper*d->elements+chunk*d->chunk_elements)*width;
            size_t n=top_tensor_length(d,chunk);
            const void *buffer=(const char *)mapping+offset;
            if(top_tensor_values(d,buffer,n))goto done;
            if(cfg->offload) {
                top_tensor_frame_t f={d->operation,d->epoch,sequence++,chunk,mapper,n,TOP_TENSOR_DATA};
                if(top_wire_send(fd,d,&f,buffer))goto done;
                metrics->source_wire_bytes+=56+n*width;
            } else {if(emit_delta(&streams,chunk,1,buffer,n))goto done;++metrics->bypass_chunks;++metrics->output_chunks;}
            if(cfg->offload && chunk+1==top_tensor_chunks(d)) {
                top_tensor_frame_t f={d->operation,d->epoch,sequence++,0,mapper,0,TOP_TENSOR_MAPPER_FIN};
                if(top_wire_send(fd,d,&f,NULL))goto done;
                metrics->source_wire_bytes+=56;
            }
        }
    }
    if(cfg->offload) {
        top_tensor_frame_t ack;
        if(top_wire_read(fd,d,&ack,NULL,0)||ack.kind!=TOP_TENSOR_ACK)goto done;
        metrics->selected_chunks=ack.weight;metrics->bypass_chunks=ack.chunk;metrics->output_chunks=ack.sequence;
    } else {if(streams_finish(&streams))goto done;metrics->source_wire_bytes=streams.bytes;}
    rc=0;
done:
    if(fd>=0)close(fd);
    if(opened)streams_close(&streams);
    if(mapping!=MAP_FAILED)munmap(mapping,(size_t)expected_bytes);
    if(input_fd>=0)close(input_fd);
    return rc;
}
int top_collective_run(const top_collective_config_t *configuration,unsigned rank,uint64_t epoch,
    const char *input,const char *output,top_collective_metrics_t *metrics) {
    if(!configuration||rank>=configuration->tensor.ranks||top_tensor_validate(&configuration->tensor))return -1;
    top_collective_config_t cfg=*configuration;cfg.tensor.epoch=epoch;memset(metrics,0,sizeof(*metrics));
    uint64_t start=top_collective_now_ns();clock_t cpu=clock();receiver_t receiver;int rc=-1;
    if(receiver_start(&receiver,&cfg,rank))goto done;
    if(source_input(&cfg,rank,input,metrics)||receiver_wait(&receiver,0))goto done;
    uint64_t reduced=top_collective_now_ns();metrics->reduction_seconds=(reduced-start)/1e9;
    if(cfg.tensor.allreduce) {
        streams_t streams;if(streams_open(&streams,&cfg,rank,TOP_TENSOR_DISTRIBUTE))goto done;
        int failed=0;size_t width=top_tensor_width(cfg.tensor.dtype);
        for(uint64_t chunk=rank;chunk<top_tensor_chunks(&cfg.tensor)&&!failed;chunk+=cfg.tensor.ranks)
            for(unsigned target=0;target<cfg.tensor.ranks;++target)
                if(send_chunk(&streams,target,chunk,1,(char *)receiver.output+chunk*cfg.tensor.chunk_elements*width,top_tensor_length(&cfg.tensor,chunk))){failed=1;break;}
        if(!failed)failed=streams_finish(&streams);
        metrics->distribution_wire_bytes=streams.bytes;streams_close(&streams);
        if(failed||receiver_wait(&receiver,1))goto done;
    }
    metrics->dissemination_seconds=(top_collective_now_ns()-reduced)/1e9;
    FILE *file=fopen(output,"wb");if(!file)goto done;
    size_t width=top_tensor_width(cfg.tensor.dtype);int failed=0;
    for(uint64_t chunk=0;chunk<top_tensor_chunks(&cfg.tensor);++chunk)if(cfg.tensor.allreduce||chunk%cfg.tensor.ranks==rank) {
        size_t n=top_tensor_length(&cfg.tensor,chunk);
        if(fwrite((char *)receiver.output+chunk*cfg.tensor.chunk_elements*width,width,n,file)!=n){failed=1;break;}
    }
    if(fclose(file))failed=1;
    if(failed)goto done;
    rc=0;
done:
    receiver_destroy(&receiver);metrics->receive_wire_bytes=receiver.bytes;
    metrics->complete_seconds=(top_collective_now_ns()-start)/1e9;metrics->cpu_seconds=(double)(clock()-cpu)/CLOCKS_PER_SEC;
    if(rc)unlink(output);
    return rc;
}
int top_collective_serve(const top_collective_config_t *configuration,unsigned rank,uint64_t first_epoch,unsigned rounds) {
    if(!configuration||!configuration->offload||rank>=configuration->tensor.ranks||!rounds)return -1;
    int listener=top_wire_listen(&configuration->dpus[rank]);if(listener<0)return -1;int rc=-1;
    for(unsigned round=0;round<rounds;++round) {
        top_collective_config_t cfg=*configuration;cfg.tensor.epoch=first_epoch+round;
        int fd=top_wire_accept(listener);if(fd<0)goto done;
        unsigned source,target,phase;streams_t streams;top_tensor_source_t shared={0};void *buffer=NULL;int opened=0,failed=1;
        uint64_t started=top_collective_now_ns();clock_t cpu_started=clock();
        if(top_wire_hello_read(fd,&cfg.tensor,&source,&target,&phase)||source!=rank||target!=rank||phase!=TOP_TENSOR_INPUT)goto round_done;
        if(streams_open(&streams,&cfg,rank,TOP_TENSOR_REDUCE))goto round_done;
        opened=1;
        if(top_tensor_source_init(&shared,&cfg.tensor,emit_delta,&streams))goto round_done;
        size_t capacity=cfg.tensor.chunk_elements*top_tensor_width(cfg.tensor.dtype);buffer=malloc(capacity);if(!buffer)goto round_done;
        uint64_t sequence=0;
        while(!shared.closed) {
            top_tensor_frame_t f;if(top_wire_read(fd,&cfg.tensor,&f,buffer,capacity)||f.sequence!=sequence++||f.weight>=cfg.tensor.contributors)goto round_done;
            if(f.kind==TOP_TENSOR_DATA) {if(top_tensor_source_push(&shared,(uint32_t)f.weight,f.chunk,buffer,(size_t)f.count))goto round_done;}
            else if(f.kind==TOP_TENSOR_MAPPER_FIN && !f.count && !f.chunk) {if(top_tensor_source_finish(&shared,(uint32_t)f.weight))goto round_done;}
            else goto round_done;
        }
        if(streams_finish(&streams))goto round_done;
        top_tensor_frame_t ack={cfg.tensor.operation,cfg.tensor.epoch,shared.emitted,shared.bypassed,shared.selected,0,TOP_TENSOR_ACK};
        if(top_wire_send(fd,&cfg.tensor,&ack,NULL))goto round_done;
        printf("{\"source_rank\":%u,\"epoch\":%llu,\"source_seconds\":%.9f,\"dpu_cpu_seconds\":%.9f,\"outgoing_wire_bytes\":%llu,\"selected_chunks\":%llu,\"bypass_chunks\":%llu,\"output_chunks\":%llu}\n",
            rank,(unsigned long long)cfg.tensor.epoch,(top_collective_now_ns()-started)/1e9,(double)(clock()-cpu_started)/CLOCKS_PER_SEC,
            (unsigned long long)streams.bytes,(unsigned long long)shared.selected,(unsigned long long)shared.bypassed,(unsigned long long)shared.emitted);
        fflush(stdout);failed=0;
round_done:
        free(buffer);top_tensor_source_destroy(&shared);if(opened)streams_close(&streams);close(fd);
        if(failed)goto done;
    }
    rc=0;
done:close(listener);return rc;
}
