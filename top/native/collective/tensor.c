#include "tensor.h"
#include <limits.h>
#include <math.h>
#include <stdlib.h>
#include <string.h>
size_t top_tensor_width(uint32_t dtype) { return dtype==TOP_TENSOR_I64?8:dtype==TOP_TENSOR_F32?4:0; }
uint64_t top_tensor_chunks(const top_tensor_desc_t *d) { return d->elements/d->chunk_elements+(d->elements%d->chunk_elements!=0); }
size_t top_tensor_length(const top_tensor_desc_t *d,uint64_t chunk) {
    if(chunk>=top_tensor_chunks(d))return 0;
    uint64_t left=d->elements-chunk*d->chunk_elements;return left<d->chunk_elements?(size_t)left:d->chunk_elements;
}
int top_tensor_validate(const top_tensor_desc_t *d) {
    size_t width=top_tensor_width(d->dtype);
    if(!d->operation || !d->elements || !d->ranks || d->ranks>TOP_COLLECTIVE_MAX_RANKS ||
       !d->contributors || d->contributors>65536 || !d->chunk_elements || d->chunk_elements>1048576 ||
       !width || !d->slots || d->slots>65536 || d->alpha_units>10000 || d->allreduce>1 || d->passive>1 ||
       d->elements>SIZE_MAX/width || d->elements>(uint64_t)INT64_MAX/width/d->contributors || d->slots>SIZE_MAX/(width*d->chunk_elements))return -1;
    uint64_t contributors=(uint64_t)d->ranks*d->contributors;
    if(d->dtype==TOP_TENSOR_I64 && (!d->integer_bound || d->integer_bound>(uint64_t)INT64_MAX/contributors))return -1;
    return 0;
}
int top_tensor_values(const top_tensor_desc_t *d,const void *data,size_t n) {
    if(n && !data)return -1;
    for(size_t i=0;i<n;++i) {
        if(d->dtype==TOP_TENSOR_I64) {int64_t x=((const int64_t *)data)[i];if(x<-(int64_t)d->integer_bound || x>(int64_t)d->integer_bound)return -1;}
        else if(!isfinite(((const float *)data)[i]))return -1;
    }
    return 0;
}
int top_tensor_add(const top_tensor_desc_t *d,void *sum,const void *data,size_t n) {
    /* Validate the entire addition before changing any element. */
    for(size_t i=0;i<n;++i) {
        if(d->dtype==TOP_TENSOR_I64) {
            int64_t a=((int64_t *)sum)[i],b=((const int64_t *)data)[i];
            if((b>0 && a>INT64_MAX-b)||(b<0 && a<INT64_MIN-b))return -1;
        } else if(!isfinite(((float *)sum)[i]+((const float *)data)[i]))return -1;
    }
    for(size_t i=0;i<n;++i) {
        if(d->dtype==TOP_TENSOR_I64)((int64_t *)sum)[i]+=((const int64_t *)data)[i];
        else ((float *)sum)[i]+=((const float *)data)[i];
    }
    return 0;
}
static int flush(top_tensor_source_t *s,top_tensor_slot_t *slot) {
    if(!slot->weight)return 0;
    if(s->emit(s->context,slot->chunk,slot->weight,slot->values,top_tensor_length(&s->desc,slot->chunk))) {s->failed=1;return -1;}
    slot->weight=0;++s->emitted;++s->flushes;return 0;
}
int top_tensor_source_init(top_tensor_source_t *s,const top_tensor_desc_t *d,top_tensor_emit_fn emit,void *context) {
    memset(s,0,sizeof(*s));if(top_tensor_validate(d)||!emit)return -1;
    s->desc=*d;s->emit=emit;s->context=context;
    s->next_chunk=calloc(d->contributors,sizeof(*s->next_chunk));s->finished=calloc(d->contributors,1);
    s->slots=calloc(d->slots,sizeof(*s->slots));if(!s->next_chunk||!s->finished||!s->slots)goto error;
    for(uint32_t i=0;i<d->slots;++i)if(!(s->slots[i].values=malloc(d->chunk_elements*top_tensor_width(d->dtype))))goto error;
    return 0;
error:top_tensor_source_destroy(s);return -1;
}
int top_tensor_source_push(top_tensor_source_t *s,uint32_t mapper,uint64_t chunk,const void *data,size_t n) {
    if(s->failed || s->closed || mapper>=s->desc.contributors || s->finished[mapper] ||
       chunk!=s->next_chunk[mapper] || !n || n!=top_tensor_length(&s->desc,chunk) || top_tensor_values(&s->desc,data,n))return -1;
    /* Coordinated selection gives overlapping local contributors the same chunk decision. */
    uint64_t chunks=top_tensor_chunks(&s->desc);
    int selected=(long double)chunk*10000 < (long double)chunks*s->desc.alpha_units;
    if(!selected && s->desc.passive) {
        for(uint32_t i=0;i<s->desc.slots;++i)
            if(!s->slots[i].weight || s->slots[i].chunk==chunk) {selected=1;++s->supplemental;break;}
    }
    if(!selected) {
        if(s->emit(s->context,chunk,1,data,n)) {s->failed=1;return -1;}
        ++s->bypassed;++s->emitted;
    } else {
        top_tensor_slot_t *slot=NULL;
        for(uint32_t i=0;i<s->desc.slots;++i)if(s->slots[i].weight && s->slots[i].chunk==chunk){slot=&s->slots[i];break;}
        if(!slot)for(uint32_t i=0;i<s->desc.slots;++i)if(!s->slots[i].weight){slot=&s->slots[i];break;}
        if(!slot) {slot=&s->slots[s->cursor++%s->desc.slots];if(flush(s,slot))return -1;}
        if(!slot->weight) {slot->chunk=chunk;memcpy(slot->values,data,n*top_tensor_width(s->desc.dtype));}
        else if(top_tensor_add(&s->desc,slot->values,data,n)) {s->failed=1;return -1;}
        ++slot->weight;++s->selected;
        /* A complete chunk has no future contributors; release its slot now. */
        if(slot->weight == s->desc.contributors && flush(s,slot))return -1;
    }
    ++s->next_chunk[mapper];return 0;
}
int top_tensor_source_finish(top_tensor_source_t *s,uint32_t mapper) {
    if(s->failed || s->closed || mapper>=s->desc.contributors || s->finished[mapper] ||
       s->next_chunk[mapper]!=top_tensor_chunks(&s->desc))return -1;
    s->finished[mapper]=1;++s->completed;
    if(s->completed==s->desc.contributors) {
        for(uint32_t i=0;i<s->desc.slots;++i)if(flush(s,&s->slots[i]))return -1;
        s->closed=1;
    }
    return 0;
}
void top_tensor_source_destroy(top_tensor_source_t *s) {
    if(s->slots)for(uint32_t i=0;i<s->desc.slots;++i)free(s->slots[i].values);
    free(s->slots);free(s->next_chunk);free(s->finished);memset(s,0,sizeof(*s));
}
