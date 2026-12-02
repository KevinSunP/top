#include <operators/membership.h>
#include <operators/digest.h>
#include <ctype.h>
#include <errno.h>
#include <limits.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
static uint64_t hash(uint64_t x)
{
    x ^= x >> 30; x *= UINT64_C(0xbf58476d1ce4e5b9); x ^= x >> 27;
    x *= UINT64_C(0x94d049bb133111eb); return x ^ (x >> 31);
}
static size_t bit(const top_membership_t *s, int key, unsigned i)
{
    uint64_t x = (uint32_t)key;
    return (size_t)((hash(x) + i * (hash(x + UINT64_C(0x9e3779b97f4a7c15)) | 1)) % (s->bloom_bytes * 8));
}
void top_membership_destroy(top_membership_t *s) { free(s->keys); free(s->bloom); memset(s,0,sizeof(*s)); }
int top_membership_load(top_membership_t *s,const char *path,const char *expected,
    size_t budget,size_t bloom_bytes,unsigned hashes)
{
    memset(s,0,sizeof(*s));
    if(!path || !expected || strlen(expected)!=64 || !budget || bloom_bytes>budget ||
        bloom_bytes>SIZE_MAX/8 || (bloom_bytes && (!hashes || hashes>32))) return -1;
    FILE *file=fopen(path,"r");if(!file)return -1;
    s->bloom_bytes=bloom_bytes;s->hashes=hashes;
    if(bloom_bytes && !(s->bloom=calloc(bloom_bytes,1))) {fclose(file);return -1;}
    top_sha256_t sha;top_sha256_init(&sha);
    int previous=0,have_previous=0,rc=-1;size_t capacity=0;char line[128];
    while(fgets(line,sizeof(line),file)) {
        if(!strchr(line,'\n') && !feof(file))goto out;
        char *digits = line;
        if(*digits == '-') ++digits;
        if(!isdigit((unsigned char)*digits)) goto out;
        while(isdigit((unsigned char)*digits)) ++digits;
        if(*digits == '\r') ++digits;
        if(*digits == '\n') ++digits;
        if(*digits) goto out;
        char *end;errno=0;long long value=strtoll(line,&end,10);
        if(errno || end==line || value<INT_MIN || value>INT_MAX)goto out;
        while(isspace((unsigned char)*end))++end;
        if(*end || (have_previous && value<previous))goto out;
        int key=(int)value;
        if(have_previous && key==previous)continue;
        previous=key;have_previous=1;
        unsigned char bytes[4];for(int i=0;i<4;++i)bytes[i]=(unsigned char)((uint32_t)key>>(8*i));
        top_sha256_update(&sha,bytes,4);
        if(bloom_bytes) {
            for(unsigned i=0;i<hashes;++i){size_t b=bit(s,key,i);s->bloom[b/8]|=(unsigned char)(1u<<(b%8));}
        } else {
            if(s->count==budget/sizeof(int))goto out;
            if(s->count==capacity) {
                size_t next=capacity?capacity*2:64;
                if(next<capacity || next>budget/sizeof(int))next=budget/sizeof(int);
                int *p=realloc(s->keys,next*sizeof(int));if(!p)goto out;s->keys=p;capacity=next;
            }
            s->keys[s->count]=key;
        }
        ++s->count;
    }
    if(ferror(file))goto out;
    top_sha256_finish(&sha,s->digest);char hex[65];top_digest_hex(s->digest,hex);
    if(strcmp(hex,expected))goto out;
    s->ready=1;rc=0;
out:
    fclose(file);if(rc)top_membership_destroy(s);return rc;
}
int top_membership_contains(const top_membership_t *s,int key)
{
    if(!s || !s->ready)return 0;
    if(s->bloom_bytes) {
        for(unsigned i=0;i<s->hashes;++i){size_t b=bit(s,key,i);if(!(s->bloom[b/8]&(1u<<(b%8))))return 0;}
        return 1;
    }
    size_t lo=0,hi=s->count;
    while(lo<hi){size_t m=lo+(hi-lo)/2;if(s->keys[m]<key)lo=m+1;else hi=m;}
    return lo<s->count && s->keys[lo]==key;
}
