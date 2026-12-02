#define _POSIX_C_SOURCE 200809L
#include "wire.h"
#include <arpa/inet.h>
#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <sys/uio.h>
#include <time.h>
#include <unistd.h>
uint64_t top_collective_now_ns(void) {struct timespec t;clock_gettime(CLOCK_MONOTONIC,&t);return (uint64_t)t.tv_sec*1000000000+t.tv_nsec;}
static int bytes(int fd,void *data,size_t n,int writing) {
    unsigned char *p=data;
    while(n) {
        int flags=0;
#ifdef MSG_NOSIGNAL
        flags=MSG_NOSIGNAL;
#endif
        ssize_t got=writing?send(fd,p,n,flags):recv(fd,p,n,0);
        if(got<0 && errno==EINTR)continue;
        if(got<=0)return -1;
        p+=got;n-=(size_t)got;
    }
    return 0;
}
static int words(int fd,uint64_t *v,size_t n,int writing) {
    unsigned char buffer[128];if(n>16)return -1;
    if(writing)for(size_t i=0;i<n;++i)for(unsigned j=0;j<8;++j)buffer[i*8+j]=(unsigned char)(v[i]>>(8*j));
    if(bytes(fd,buffer,n*8,writing))return -1;
    if(!writing)for(size_t i=0;i<n;++i){v[i]=0;for(unsigned j=0;j<8;++j)v[i]|=(uint64_t)buffer[i*8+j]<<(8*j);}
    return 0;
}
static void describe(const top_tensor_desc_t *d,uint64_t v[13]) {
    uint64_t fields[]={UINT64_C(0x544f50434f4c0001),d->operation,d->epoch,d->elements,d->integer_bound,
        d->ranks,d->contributors,d->chunk_elements,d->dtype,d->slots,d->alpha_units,d->allreduce,d->passive};memcpy(v,fields,sizeof(fields));
}
int top_wire_hello_send(int fd,const top_tensor_desc_t *d,unsigned source,unsigned target,unsigned phase) {
    uint64_t v[16];describe(d,v);v[13]=source;v[14]=target;v[15]=phase;return words(fd,v,16,1);
}
int top_wire_hello_read(int fd,const top_tensor_desc_t *d,unsigned *source,unsigned *target,unsigned *phase) {
    uint64_t v[16],expected[13];describe(d,expected);
    if(words(fd,v,16,0)||memcmp(v,expected,sizeof(expected))||v[13]>=d->ranks||v[14]>=d->ranks||v[15]>2)return -1;
    *source=(unsigned)v[13];*target=(unsigned)v[14];*phase=(unsigned)v[15];return 0;
}
int top_wire_send(int fd,const top_tensor_desc_t *d,const top_tensor_frame_t *f,const void *data) {
    uint64_t v[]={f->operation,f->epoch,f->sequence,f->chunk,f->weight,f->count,f->kind};
    if(f->operation!=d->operation||f->epoch!=d->epoch||f->count>d->chunk_elements||(f->count&&!data))return -1;
    unsigned char header[56];
    for(size_t i=0;i<7;++i)for(unsigned j=0;j<8;++j)header[i*8+j]=(unsigned char)(v[i]>>(8*j));
    size_t width=top_tensor_width(d->dtype),length=f->count*width;
    const uint16_t endian=1;
    unsigned char *encoded=NULL;
    if(length && !*(const unsigned char *)&endian) {
        encoded=malloc(length);if(!encoded)return -1;
        for(size_t i=0;i<f->count;++i) {
            uint64_t x=0;
            if(width==8)memcpy(&x,(const char *)data+i*width,8);
            else {uint32_t y;memcpy(&y,(const char *)data+i*width,4);x=y;}
            for(size_t j=0;j<width;++j)encoded[i*width+j]=(unsigned char)(x>>(8*j));
        }
    }
    struct iovec vectors[2]={{header,sizeof(header)},{encoded?encoded:(void *)data,length}};
    size_t current=0,count=length?2:1;
    int rc=0;
    while(current<count) {
        struct msghdr message={0};message.msg_iov=vectors+current;message.msg_iovlen=count-current;
        int flags=0;
#ifdef MSG_NOSIGNAL
        flags=MSG_NOSIGNAL;
#endif
        ssize_t sent=sendmsg(fd,&message,flags);
        if(sent<0 && errno==EINTR)continue;
        if(sent<=0){rc=-1;break;}
        size_t remaining=(size_t)sent;
        while(current<count && remaining>=vectors[current].iov_len) {
            remaining-=vectors[current].iov_len;++current;
        }
        if(current<count) {
            vectors[current].iov_base=(char *)vectors[current].iov_base+remaining;
            vectors[current].iov_len-=remaining;
        }
    }
    free(encoded);return rc;
}
int top_wire_read(int fd,const top_tensor_desc_t *d,top_tensor_frame_t *f,void *data,size_t capacity) {
    uint64_t v[7];if(words(fd,v,7,0))return -1;
    *f=(top_tensor_frame_t){v[0],v[1],v[2],v[3],v[4],v[5],v[6]};
    size_t width=top_tensor_width(d->dtype);
    if(f->operation!=d->operation||f->epoch!=d->epoch||f->count>d->chunk_elements||f->count>capacity/width)return -1;
    if(!f->count)return 0;
    unsigned char *p=data;if(bytes(fd,p,f->count*width,0))return -1;
    const uint16_t endian=1;
    if(*(const unsigned char *)&endian)return 0;
    for(size_t i=0;i<f->count;++i){uint64_t x=0;for(size_t j=0;j<width;++j)x|=(uint64_t)p[i*width+j]<<(8*j);if(width==8)memcpy(p+i*width,&x,8);else{uint32_t y=(uint32_t)x;memcpy(p+i*width,&y,4);}}
    return 0;
}
static int endpoint(const top_endpoint_t *e,struct sockaddr_in *a) {
    memset(a,0,sizeof(*a));a->sin_family=AF_INET;a->sin_port=htons((uint16_t)e->port);
    return e->port && e->port<=65535 && inet_pton(AF_INET,e->address,&a->sin_addr)==1?0:-1;
}
static void options(int fd) {
    struct timeval timeout={30,0};setsockopt(fd,SOL_SOCKET,SO_RCVTIMEO,&timeout,sizeof(timeout));setsockopt(fd,SOL_SOCKET,SO_SNDTIMEO,&timeout,sizeof(timeout));
    int no_delay=1;setsockopt(fd,IPPROTO_TCP,TCP_NODELAY,&no_delay,sizeof(no_delay));
#ifdef SO_NOSIGPIPE
    int one=1;setsockopt(fd,SOL_SOCKET,SO_NOSIGPIPE,&one,sizeof(one));
#endif
}
int top_wire_listen(const top_endpoint_t *e) {
    struct sockaddr_in a;if(endpoint(e,&a))return -1;
    int fd=socket(AF_INET,SOCK_STREAM,0);if(fd<0)return -1;
    int one=1;setsockopt(fd,SOL_SOCKET,SO_REUSEADDR,&one,sizeof(one));options(fd);
    if(bind(fd,(struct sockaddr *)&a,sizeof(a))||listen(fd,128)){close(fd);return -1;}return fd;
}
int top_wire_accept(int listener) {
    struct pollfd p={listener,POLLIN,0};int rc;
    do{rc=poll(&p,1,30000);}while(rc<0 && errno==EINTR);
    if(rc<=0)return -1;
    int fd=accept(listener,NULL,NULL);if(fd>=0)options(fd);return fd;
}
int top_wire_connect(const top_endpoint_t *e) {
    struct sockaddr_in a;if(endpoint(e,&a))return -1;
    uint64_t deadline=top_collective_now_ns()+UINT64_C(30000000000);
    do {
        int fd=socket(AF_INET,SOCK_STREAM,0);if(fd<0)return -1;options(fd);
        fcntl(fd,F_SETFL,O_NONBLOCK);int rc=connect(fd,(struct sockaddr *)&a,sizeof(a));
        if(rc<0 && errno==EINPROGRESS){struct pollfd p={fd,POLLOUT,0};if(poll(&p,1,100)>0){int error=0;socklen_t n=sizeof(error);if(!getsockopt(fd,SOL_SOCKET,SO_ERROR,&error,&n)&&!error)rc=0;}}
        if(!rc){fcntl(fd,F_SETFL,0);return fd;}
        close(fd);struct timespec delay={0,10000000};nanosleep(&delay,NULL);
    }while(top_collective_now_ns()<deadline);
    return -1;
}
int top_collective_config_load(const char *path,top_collective_config_t *cfg) {
    memset(cfg,0,sizeof(*cfg));cfg->tensor=(top_tensor_desc_t){.operation=1,.integer_bound=7,.ranks=2,.contributors=2,.elements=1024,.chunk_elements=256,.dtype=1,.slots=4,.alpha_units=10000,.allreduce=1};
    FILE *f=fopen(path,"r");if(!f)return -1;char line[512];int failed=0;
    while(fgets(line,sizeof(line),f)) {
        char key[80],value[256],extra;if(line[0]=='#'||line[0]=='\n')continue;
        if(sscanf(line," %79s = %255s %c",key,value,&extra)!=2){failed=1;break;}
        unsigned rank;char tail;
        if(sscanf(key,"host.%u%c",&rank,&tail)==1||sscanf(key,"dpu.%u%c",&rank,&tail)==1) {
            top_endpoint_t *e=key[0]=='h'?cfg->hosts:cfg->dpus;
            if(rank>=TOP_COLLECTIVE_MAX_RANKS || sscanf(value,"%63[^:]:%u%c",e[rank].address,&e[rank].port,&tail)!=2){failed=1;break;}
            continue;
        }
        if(!strcmp(key,"backend")){if(!strcmp(value,"dpu"))cfg->offload=1;else if(strcmp(value,"cpu"))failed=1;continue;}
        if(!strcmp(key,"dtype")){cfg->tensor.dtype=!strcmp(value,"i64")?1:!strcmp(value,"f32")?2:0;continue;}
        char *end;errno=0;unsigned long long n=strtoull(value,&end,10);
        if(errno||*end||value[0]=='-'){failed=1;break;}
#define FIELD64(name) if(!strcmp(key,#name)){cfg->tensor.name=n;continue;}
#define FIELD32(name) if(!strcmp(key,#name)){if(n>UINT32_MAX){failed=1;break;}cfg->tensor.name=(uint32_t)n;continue;}
        FIELD64(operation) FIELD64(elements) FIELD64(integer_bound)
        FIELD32(ranks) FIELD32(contributors) FIELD32(chunk_elements) FIELD32(slots) FIELD32(alpha_units) FIELD32(allreduce) FIELD32(passive)
#undef FIELD64
#undef FIELD32
        failed=1;break;
    }
    if(ferror(f))failed=1;
    fclose(f);
    if(failed||top_tensor_validate(&cfg->tensor))return -1;
    for(unsigned r=0;r<cfg->tensor.ranks;++r){struct sockaddr_in a;if(endpoint(&cfg->hosts[r],&a)||(cfg->offload && endpoint(&cfg->dpus[r],&a)))return -1;}
    return 0;
}
