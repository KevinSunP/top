#include <stdlib.h>

#include <doca_log.h>
#include <doca_buf.h>
#include <doca_buf_inventory.h>

#include "dma_common.h"
#include "doca_common.h"

DOCA_LOG_REGISTER(DMA_COMMON);

static doca_error_t check_dev_dma_capable(struct doca_devinfo *devinfo)
{
	return doca_dma_job_get_supported(devinfo, DOCA_DMA_JOB_MEMCPY);
}

doca_error_t
dma_init(struct dma_state *state)
{
    doca_error_t result;

    /* Create core objects */

    result = open_doca_device_with_capabilities(check_dev_dma_capable, &(state->dev));
	if (result != DOCA_SUCCESS) {
        DOCA_LOG_ERR("Failed to open DOCA DMA capable device");
        dma_destroy_core_objects(state);
    	return result;
    }

    result = doca_buf_inventory_create(NULL, DMA_MAX_BUF_INV_ELEMENT, DOCA_BUF_EXTENSION_NONE, &(state->buf_inv));
	if (result != DOCA_SUCCESS) {
		DOCA_LOG_ERR("Unable to create buffer inventory: %s", doca_get_error_string(result));
		dma_destroy_core_objects(state);
   		return result;
	}

	result = doca_dma_create(&(state->dma_ctx));
	if (result != DOCA_SUCCESS) {
		DOCA_LOG_ERR("Unable to create DMA engine: %s", doca_get_error_string(result));
		dma_destroy_core_objects(state);
    	return result;
	}

	state->ctx = doca_dma_as_ctx(state->dma_ctx);

	result = doca_workq_create(DMA_WORKQ_DEPTH, &(state->workq));
	if (result != DOCA_SUCCESS) {
		DOCA_LOG_ERR("Unable to create work queue: %s", doca_get_error_string(result));
		dma_destroy_core_objects(state);
    	return result;
	}

    /* Init core objects */

    result = doca_buf_inventory_start(state->buf_inv);
	if (result != DOCA_SUCCESS) {
		DOCA_LOG_ERR("Unable to start buffer inventory: %s", doca_get_error_string(result));
		dma_destroy_core_objects(state);
    	return result;
	}

	result = doca_ctx_dev_add(state->ctx, state->dev);
	if (result != DOCA_SUCCESS) {
		DOCA_LOG_ERR("Unable to register device with DMA context: %s", doca_get_error_string(result));
		dma_destroy_core_objects(state);
    	return result;
	}

	result = doca_ctx_start(state->ctx);
	if (result != DOCA_SUCCESS) {
		DOCA_LOG_ERR("Unable to start DMA context: %s", doca_get_error_string(result));
		dma_destroy_core_objects(state);
    	return result;
	}

	result = doca_ctx_workq_add(state->ctx, state->workq);
	if (result != DOCA_SUCCESS) {
		DOCA_LOG_ERR("Unable to register work queue with context: %s", doca_get_error_string(result));
		dma_destroy_core_objects(state);
    	return result;
	}

	return DOCA_SUCCESS;
}

doca_error_t
dma_open_device(struct doca_dev **dev)
{
	doca_error_t result;

	result = open_doca_device_with_capabilities(check_dev_dma_capable, dev);
	if (result != DOCA_SUCCESS)
		DOCA_LOG_ERR("Failed to open DOCA DMA capable device");

	return result;
}

/* Only called when submit failed */
static void
dma_cleanup_task(struct dma_task_t *task)
{
	if(task->src_buf) {
		doca_buf_refcount_rm(task->src_buf, NULL);
	}
	if(task->dst_buf) {
		doca_buf_refcount_rm(task->dst_buf, NULL);
	}

	free(task->dma_job);
	task->dma_job = NULL;
}

doca_error_t
dma_submit_task(struct dma_state *state, struct dma_task_t *task)
{
	doca_error_t result;
	void *data;

    task->dma_job = (struct doca_dma_job_memcpy *)(malloc(sizeof(struct doca_dma_job_memcpy)));
	if(task->dma_job == NULL) {
		DOCA_LOG_ERR("Failed to alloc memory for dma job structure");
		return DOCA_ERROR_NO_MEMORY;
	}
    memset(task->dma_job, 0, sizeof(struct doca_dma_job_memcpy));

	/* Construct DMA job */
	task->dma_job->base.type = DOCA_DMA_JOB_MEMCPY;
	task->dma_job->base.flags = DOCA_JOB_FLAGS_NONE;
	task->dma_job->base.ctx = state->ctx;
    task->dma_job->base.user_data.ptr = (void *)task;

	/* Create buffer */
    result = doca_buf_inventory_buf_by_addr(state->buf_inv, task->src_mmap, task->src_addr,
                        task->size, &(task->src_buf));
    if(result != DOCA_SUCCESS) {
        DOCA_LOG_ERR("Unable to acquire src buffer: %s", doca_get_error_string(result));
		dma_cleanup_task(task);
		return result;
    }

    result = doca_buf_inventory_buf_by_addr(state->buf_inv, task->dst_mmap, task->dst_addr,
                        task->size, &(task->dst_buf));
    if(result != DOCA_SUCCESS) {
        DOCA_LOG_ERR("Unable to acquire dst buffer: %s", doca_get_error_string(result));
		dma_cleanup_task(task);
		return result;
    }
    
    /* Set data position in src_buf */
	result = doca_buf_get_data(task->src_buf, &data);
	if (result != DOCA_SUCCESS) {
		DOCA_LOG_ERR("Failed to get data address from DOCA buffer: %s", doca_get_error_string(result));
		dma_cleanup_task(task);
		return result;
	}
	result = doca_buf_set_data(task->src_buf, data, task->size);
	if (result != DOCA_SUCCESS) {
		DOCA_LOG_ERR("Failed to set data for DOCA buffer: %s", doca_get_error_string(result));
		dma_cleanup_task(task);
		return result;
	}

	task->dma_job->src_buff = task->src_buf;
	task->dma_job->dst_buff = task->dst_buf;

	/* Enqueue DMA job */
	result = doca_workq_submit(state->workq, &((task->dma_job)->base));
	if (result != DOCA_SUCCESS) {
		DOCA_LOG_ERR("Failed to submit DMA job: %s", doca_get_error_string(result));
		dma_cleanup_task(task);
		return result;
	}

    return DOCA_SUCCESS;
}

inline void
dma_free_task(struct dma_task_t *task)
{	
	/* Free buffer for the job */
	doca_buf_refcount_rm(task->src_buf, NULL);
	doca_buf_refcount_rm(task->dst_buf, NULL);

	/* Free dma job structure */
	free(task->dma_job);

	/* Free task structure */
	free(task);
}

inline void
dma_free_job(struct dma_task_t *task)
{
	/* Free buffers */
	doca_buf_refcount_rm(task->src_buf, NULL);
	doca_buf_refcount_rm(task->dst_buf, NULL);

	/* Free dma job structure */
	free(task->dma_job);
}

doca_error_t
dma_destroy_core_objects(struct dma_state *state)
{
	doca_error_t tmp_result, result = DOCA_SUCCESS;

	if (state->workq != NULL) {
		tmp_result = doca_ctx_workq_rm(state->ctx, state->workq);
		if (tmp_result != DOCA_SUCCESS) {
			DOCA_ERROR_PROPAGATE(result, tmp_result);
			DOCA_LOG_ERR("Failed to remove work queue from ctx: %s", doca_get_error_string(tmp_result));
		}

		tmp_result = doca_workq_destroy(state->workq);
		if (tmp_result != DOCA_SUCCESS) {
			DOCA_ERROR_PROPAGATE(result, tmp_result);
			DOCA_LOG_ERR("Failed to destroy work queue: %s", doca_get_error_string(tmp_result));
		}
		state->workq = NULL;
	}

	if (state->buf_inv != NULL) {
		tmp_result = doca_buf_inventory_destroy(state->buf_inv);
		if (tmp_result != DOCA_SUCCESS) {
			DOCA_ERROR_PROPAGATE(result, tmp_result);
			DOCA_LOG_ERR("Failed to destroy buf inventory: %s", doca_get_error_string(tmp_result));
		}
		state->buf_inv = NULL;
	}

	if (state->ctx != NULL) {
		tmp_result = doca_dma_destroy(state->dma_ctx);
		if (tmp_result != DOCA_SUCCESS){
            DOCA_ERROR_PROPAGATE(result, tmp_result); 
            DOCA_LOG_ERR("Failed to destroy dma ctx: %s", doca_get_error_string(result));
        }
		state->dma_ctx = NULL;
		state->ctx = NULL;
	}

	if (state->dev != NULL) {
		tmp_result = doca_dev_close(state->dev);
		if (tmp_result != DOCA_SUCCESS) {
			DOCA_ERROR_PROPAGATE(result, tmp_result);
			DOCA_LOG_ERR("Failed to close device: %s", doca_get_error_string(tmp_result));
		}
		state->dev = NULL;
	}

	return result;
}