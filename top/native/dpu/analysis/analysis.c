#include <analysis/analysis.h>
#include <analysis/trace.h>

#include <doca_log.h>
#include <stdio.h>

DOCA_LOG_REGISTER(TOP_ANALYSIS)

static const char *
top_analysis_block_state_name(enum block_state_t state)
{
    switch(state) {
    case BLOCK_PARTITIONED:
        return "PARTITIONED";
    case BLOCK_LOCAL_AGGREGATE_DUMP:
        return "LOCAL_AGGREGATE_DUMP";
    case BLOCK_TRANSFERRED:
        return "TRANSFERRED";
    case BLOCK_REMOTE_AGGREGATE_DUMP:
        return "REMOTE_AGGREGATE_DUMP";
    case BLOCK_SPILLED_BACK:
        return "SPILLED_BACK";
    case BLOCK_SPILLED_RETRIEVE:
        return "SPILLED_RETRIEVE";
    default:
        return "UNKNOWN";
    }
}

static void
top_analysis_block_flags_string(uint32_t flags, char *buf, size_t buf_size)
{
    int written;

    if(buf == NULL || buf_size == 0) {
        return;
    }

    if(flags == 0) {
        snprintf(buf, buf_size, "NONE");
        return;
    }

    written = snprintf(buf, buf_size, "%s%s",
        (flags & BLOCK_META_FLAG_FIN) ? "FIN" : "",
        (flags & BLOCK_META_FLAG_BYPASS) ?
            ((flags & BLOCK_META_FLAG_FIN) ? "|BYPASS" : "BYPASS") : "");
    if(written < 0 || (size_t)written >= buf_size) {
        buf[buf_size - 1] = '\0';
    }
}

bool
top_analysis_block_logs_enabled(const top_ctx_t *ctx)
{
    return ctx != NULL &&
        ctx->config.analysis.log_level >= TOP_ANALYSIS_LOG_BLOCK;
}

size_t
top_analysis_block_total_size(const struct block_metadata_t *block_meta)
{
    if(block_meta == NULL) {
        return 0;
    }

    return sizeof(*block_meta) + block_meta->size;
}

void
top_analysis_log_block_event(const top_ctx_t *ctx, const char *event,
    const struct block_metadata_t *block_meta)
{
    char flag_buf[32];

    if(event == NULL || block_meta == NULL) {
        return;
    }

    /* Two independent consumers of the same event.  Each pays only when it is
     * switched on; with both off this function is two loads and a return. */
    if(ctx != NULL && top_trace_enabled(&ctx->trace)) {
        top_trace_record_event((top_ctx_t *)ctx, event, block_meta);
    }
    if(!top_analysis_block_logs_enabled(ctx)) {
        return;
    }

    top_analysis_block_flags_string(block_meta->flag, flag_buf,
        sizeof(flag_buf));
    DOCA_LOG_INFO(
        "ANL evt=%s sid=%d mid=%d rid=%d bid=%d kv=%d total=%zu state=%s flag=0x%x flags=%s",
        event, block_meta->sid, block_meta->mid, block_meta->rid,
        block_meta->bid, block_meta->num_kv,
        top_analysis_block_total_size(block_meta),
        top_analysis_block_state_name(block_meta->state),
        block_meta->flag, flag_buf);
}

void
top_analysis_log_spill_event(const top_ctx_t *ctx, const char *event,
    const struct block_metadata_t *block_meta, int current_blocks)
{
    char flag_buf[32];

    if(event == NULL) {
        return;
    }

    if(block_meta != NULL && ctx != NULL && top_trace_enabled(&ctx->trace)) {
        top_trace_record_event((top_ctx_t *)ctx, event, block_meta);
    }
    if(!top_analysis_block_logs_enabled(ctx)) {
        return;
    }

    if(block_meta != NULL) {
        top_analysis_block_flags_string(block_meta->flag, flag_buf,
            sizeof(flag_buf));
        DOCA_LOG_INFO(
            "ANL evt=%s current=%d sid=%d mid=%d rid=%d bid=%d kv=%d total=%zu state=%s flag=0x%x flags=%s",
            event, current_blocks, block_meta->sid, block_meta->mid,
            block_meta->rid, block_meta->bid, block_meta->num_kv,
            top_analysis_block_total_size(block_meta),
            top_analysis_block_state_name(block_meta->state),
            block_meta->flag, flag_buf);
    } else {
        DOCA_LOG_INFO("ANL evt=%s current=%d", event, current_blocks);
    }
}
