#ifndef TOP_COLLECTIVE_WIRE_H
#define TOP_COLLECTIVE_WIRE_H
#include "tensor.h"
#define TOP_TENSOR_DATA 1
#define TOP_TENSOR_FIN 2
#define TOP_TENSOR_MAPPER_FIN 3
#define TOP_TENSOR_ACK 4
#define TOP_TENSOR_INPUT 0
#define TOP_TENSOR_REDUCE 1
#define TOP_TENSOR_DISTRIBUTE 2
typedef struct top_endpoint {char address[64];unsigned port;} top_endpoint_t;
typedef struct top_collective_config {
    top_tensor_desc_t tensor;
    top_endpoint_t hosts[TOP_COLLECTIVE_MAX_RANKS], dpus[TOP_COLLECTIVE_MAX_RANKS];
    int offload;
} top_collective_config_t;
typedef struct top_tensor_frame {uint64_t operation,epoch,sequence,chunk,weight,count,kind;} top_tensor_frame_t;
int top_collective_config_load(const char *,top_collective_config_t *);
int top_wire_listen(const top_endpoint_t *);
int top_wire_connect(const top_endpoint_t *);
int top_wire_accept(int listener);
int top_wire_hello_send(int,const top_tensor_desc_t *,unsigned source,unsigned target,unsigned phase);
int top_wire_hello_read(int,const top_tensor_desc_t *,unsigned *source,unsigned *target,unsigned *phase);
int top_wire_send(int,const top_tensor_desc_t *,const top_tensor_frame_t *,const void *);
int top_wire_read(int,const top_tensor_desc_t *,top_tensor_frame_t *,void *,size_t capacity);
uint64_t top_collective_now_ns(void);
#endif
