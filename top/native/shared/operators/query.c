#include <operators/query.h>
#include <string.h>
int top_query_prefix_tracked(int mode,const top_query_config_t *cfg,const top_membership_t *build,
    top_topk_t *witnesses,kv_pair_t *pairs,size_t count,size_t selected,size_t *remaining)
{
    if(selected>count || (count && !pairs))return -1;
    size_t survivors=selected;
    if(mode==TOP_QUERY_TOPK && selected>cfg->k) {
        /* Build the partial heap directly in the input prefix. */
        top_topk_t state={.heap=pairs,.k=(size_t)cfg->k};
        for(size_t i=0;i<selected;++i)top_topk_insert(&state,pairs[i]);
        survivors=state.count;
    } else if(mode==TOP_QUERY_SKYLINE) {
        if(top_skyline_prune(pairs,selected,(size_t)cfg->partial_pairs,&survivors))return -1;
    } else if(mode==TOP_QUERY_SEMIJOIN) {
        if(!build || !build->ready)return -1;
        survivors=0;for(size_t i=0;i<selected;++i)
            if(top_membership_contains(build,pairs[i].key))pairs[survivors++]=pairs[i];
    } else if(!top_query_mode(mode))return -1;
    if(mode==TOP_QUERY_TOPK && witnesses && survivors && cfg->k<=cfg->partial_pairs) {
        if(!witnesses->heap && top_topk_init(witnesses,(size_t)cfg->k))return -1;
        size_t emitted=0;
        for(size_t i=0;i<survivors;++i)
            if(top_topk_offer(witnesses,pairs[i]))pairs[emitted++]=pairs[i];
        survivors=emitted;
    }
    if(count>selected && survivors<selected)
        memmove(pairs+survivors,pairs+selected,(count-selected)*sizeof(*pairs));
    *remaining=survivors+count-selected;return 0;
}
int top_query_prefix(int mode,const top_query_config_t *cfg,const top_membership_t *build,
    kv_pair_t *pairs,size_t count,size_t selected,size_t *remaining)
{
    return top_query_prefix_tracked(mode,cfg,build,NULL,pairs,count,selected,remaining);
}
