#include <stdlib.h>
#include <string.h>

#include <doca_buf.h>
#include <doca_buf_inventory.h>
#include <doca_ctx.h>
#include <doca_dev.h>
#include <doca_dma.h>
#include <doca_error.h>
#include <doca_log.h>
#include <doca_mmap.h>
#include <doca_pe.h>

#include <lib_wrappers/dma_common.h>
#include <lib_wrappers/doca_common.h>

DOCA_LOG_REGISTER(DMA_COMMON);

static doca_error_t
check_dev_dma_capable(struct doca_devinfo *devinfo)
{
	return doca_dma_cap_task_memcpy_is_supported(devinfo);
}

/* Per-submission metadata needed to complete one caller-owned DMA request. */
struct dma_task_info {
	union doca_data user_data;		/* Caller's user_data */
	dma_state_t *state;			/* Back-reference to state */
};

/* Temporary state used while dma_grab_completion() actively polls for one completion. */
struct dma_grab_state {
	bool done;
	doca_error_t result;
	union doca_data user_data;
};

/*
 * Internal: allocate buffers, create task, and submit once.
 */
static doca_error_t
dma_alloc_and_submit(dma_state_t *state, struct dma_task_info *info,
		     const void *src_addr, void *dst_addr, size_t length,
		     struct doca_mmap *src_mmap, struct doca_mmap *dst_mmap)
{
	doca_error_t result;
	struct doca_buf *src_buf = NULL;
	struct doca_buf *dst_buf = NULL;
	struct doca_dma_task_memcpy *task = NULL;

	/* Acquire source buffer */
	result = doca_buf_inventory_buf_get_by_addr(state->buf_inv, src_mmap,
						    (void *)src_addr, length, &src_buf);
	if (result != DOCA_SUCCESS)
		return result;

	/* Acquire destination buffer */
	result = doca_buf_inventory_buf_get_by_addr(state->buf_inv, dst_mmap,
						    dst_addr, length, &dst_buf);
	if (result != DOCA_SUCCESS) {
		doca_buf_dec_refcount(src_buf, NULL);
		return result;
	}

	/* Set data positions */
	result = doca_buf_set_data(src_buf, (void *)src_addr, length);
	if (result != DOCA_SUCCESS) {
		doca_buf_dec_refcount(src_buf, NULL);
		doca_buf_dec_refcount(dst_buf, NULL);
		return result;
	}

	/* Allocate and initialize DMA task */
	result = doca_dma_task_memcpy_alloc_init(state->dma_ctx, src_buf, dst_buf,
						 (union doca_data){.ptr = info}, &task);
	if (result != DOCA_SUCCESS) {
		doca_buf_dec_refcount(src_buf, NULL);
		doca_buf_dec_refcount(dst_buf, NULL);
		return result;
	}

	/* Submit task */
	result = doca_task_submit(doca_dma_task_memcpy_as_task(task));
	if (result != DOCA_SUCCESS) {
		doca_task_free(doca_dma_task_memcpy_as_task(task));
		doca_buf_dec_refcount(src_buf, NULL);
		doca_buf_dec_refcount(dst_buf, NULL);
		return result;
	}

	return DOCA_SUCCESS;
}

/*
 * DMA memcpy task completion callback
 */
static void
dma_task_completion_callback(struct doca_dma_task_memcpy *task,
			     union doca_data task_user_data,
			     union doca_data ctx_user_data)
{
	struct dma_task_info *info = (struct dma_task_info *)task_user_data.ptr;
	dma_state_t *state = info->state;
	struct dma_grab_state *grab_state = (struct dma_grab_state *)state->active_grab;
	const struct doca_buf *src_buf = doca_dma_task_memcpy_get_src(task);
	struct doca_buf *dst_buf = doca_dma_task_memcpy_get_dst(task);
	(void)ctx_user_data;

	if (grab_state != NULL && !grab_state->done) {
		grab_state->result = DOCA_SUCCESS;
		grab_state->user_data = info->user_data;
		grab_state->done = true;
	}
	if (src_buf != NULL)
		(void)doca_buf_dec_refcount((struct doca_buf *)src_buf, NULL);
	if (dst_buf != NULL)
		(void)doca_buf_dec_refcount(dst_buf, NULL);
	free(info);
	doca_task_free(doca_dma_task_memcpy_as_task(task));
}

/*
 * DMA memcpy task error callback.
 */
static void
dma_task_error_callback(struct doca_dma_task_memcpy *task,
			union doca_data task_user_data,
			union doca_data ctx_user_data)
{
	struct dma_task_info *info = (struct dma_task_info *)task_user_data.ptr;
	dma_state_t *state = info->state;
	struct dma_grab_state *grab_state = (struct dma_grab_state *)state->active_grab;
	doca_error_t result = doca_task_get_status(doca_dma_task_memcpy_as_task(task));
	const struct doca_buf *src_buf = doca_dma_task_memcpy_get_src(task);
	struct doca_buf *dst_buf = doca_dma_task_memcpy_get_dst(task);
	(void)ctx_user_data;

	DOCA_LOG_ERR("DMA task failed: %s", doca_error_get_descr(result));
	if (grab_state != NULL && !grab_state->done) {
		grab_state->result = result;
		grab_state->user_data = info->user_data;
		grab_state->done = true;
	}
	if (src_buf != NULL)
		(void)doca_buf_dec_refcount((struct doca_buf *)src_buf, NULL);
	if (dst_buf != NULL)
		(void)doca_buf_dec_refcount(dst_buf, NULL);
	doca_task_free(doca_dma_task_memcpy_as_task(task));
	free(info);
}

doca_error_t
dma_init(dma_state_t *state)
{
	doca_error_t result;

	memset(state, 0, sizeof(*state));

	/* Create progress engine. The DMA context itself must be created only
	 * after dma_open_device() has opened a concrete DOCA device. */
	result = doca_pe_create(&state->pe);
	if (result != DOCA_SUCCESS) {
		DOCA_LOG_ERR("Unable to create progress engine: %s", doca_error_get_descr(result));
		dma_destroy(state);
		return result;
	}

	return DOCA_SUCCESS;
}

doca_error_t
dma_open_device(dma_state_t *state, const char *dev_pci_addr)
{
	doca_error_t result;

	/* Open device */
	result = open_doca_device_with_pci(dev_pci_addr, check_dev_dma_capable, &state->dev);
	if (result != DOCA_SUCCESS) {
		DOCA_LOG_ERR("Failed to open DOCA DMA capable device");
		return result;
	}

	/* Query maximum DMA transfer size per task */
	{
		uint64_t max_buf_size = 0;

		result = doca_dma_cap_task_memcpy_get_max_buf_size(doca_dev_as_devinfo(state->dev),
								    &max_buf_size);
		state->max_buf_size = (result == DOCA_SUCCESS && max_buf_size > 0)
				      ? (size_t)max_buf_size : (size_t)-1;
		if (result != DOCA_SUCCESS)
			DOCA_LOG_WARN("Could not query max DMA buf size, using unlimited: %s",
				      doca_error_get_descr(result));
		else
			DOCA_LOG_INFO("DMA max buf size per task: %zu bytes", state->max_buf_size);
	}

	/* Create buffer inventory */
	result = doca_buf_inventory_create(DMA_MAX_BUF_INV_ELEMENT, &state->buf_inv);
	if (result != DOCA_SUCCESS) {
		DOCA_LOG_ERR("Unable to create buffer inventory: %s", doca_error_get_descr(result));
		dma_destroy(state);
		return result;
	}

	/* Start buffer inventory */
	result = doca_buf_inventory_start(state->buf_inv);
	if (result != DOCA_SUCCESS) {
		DOCA_LOG_ERR("Unable to start buffer inventory: %s", doca_error_get_descr(result));
		dma_destroy(state);
		return result;
	}

	/* Re-create DMA context with device (destroy the one created in dma_init) */
	if (state->dma_ctx != NULL) {
		result = doca_dma_destroy(state->dma_ctx);
		if (result != DOCA_SUCCESS) {
			DOCA_LOG_ERR("Failed to destroy DMA context: %s", doca_error_get_descr(result));
		}
		state->dma_ctx = NULL;
		state->ctx = NULL;
	}

	result = doca_dma_create(state->dev, &state->dma_ctx);
	if (result != DOCA_SUCCESS) {
		DOCA_LOG_ERR("Unable to create DMA context with device: %s", doca_error_get_descr(result));
		dma_destroy(state);
		return result;
	}

	state->ctx = doca_dma_as_ctx(state->dma_ctx);

	/* Configure DMA task callbacks */
	result = doca_dma_task_memcpy_set_conf(state->dma_ctx,
					       dma_task_completion_callback,
					       dma_task_error_callback,
					       DMA_NUM_TASKS);
	if (result != DOCA_SUCCESS) {
		DOCA_LOG_ERR("Failed to set DMA task configuration: %s", doca_error_get_descr(result));
		dma_destroy(state);
		return result;
	}

	/* Connect PE to DMA context before starting */
	result = doca_pe_connect_ctx(state->pe, state->ctx);
	if (result != DOCA_SUCCESS) {
		DOCA_LOG_ERR("Failed to connect PE to DMA context: %s", doca_error_get_descr(result));
		dma_destroy(state);
		return result;
	}

	/* Start DMA context */
	result = doca_ctx_start(state->ctx);
	if (result != DOCA_SUCCESS) {
		DOCA_LOG_ERR("Unable to start DMA context: %s", doca_error_get_descr(result));
		dma_destroy(state);
		return result;
	}

	return DOCA_SUCCESS;
}

doca_error_t
dma_submit_task(dma_state_t *state, const void *src_addr, void *dst_addr,
		size_t length, struct doca_mmap *src_mmap, struct doca_mmap *dst_mmap,
		union doca_data user_data)
{
	doca_error_t result;
	struct dma_task_info *info;

	/* Allocate task info (freed in completion callback, or on failure below) */
	info = malloc(sizeof(*info));
	if (info == NULL) {
		DOCA_LOG_ERR("Failed to allocate task info");
		return DOCA_ERROR_NO_MEMORY;
	}
	info->user_data = user_data;
	info->state = state;

	result = dma_alloc_and_submit(state, info, src_addr, dst_addr, length, src_mmap, dst_mmap);
	if (result != DOCA_SUCCESS)
		free(info);
	return result;
}

doca_error_t
dma_grab_completion(dma_state_t *state, doca_error_t *out_result, union doca_data *out_user_data)
{
	struct dma_grab_state grab_state = {0};
	int progress_ret;

	state->active_grab = &grab_state;
	do {
		progress_ret = doca_pe_progress(state->pe);
	} while (!grab_state.done && progress_ret > 0);
	state->active_grab = NULL;

	if (!grab_state.done)
		return DOCA_ERROR_AGAIN;

	if (out_result != NULL)
		*out_result = grab_state.result;
	if (out_user_data != NULL)
		*out_user_data = grab_state.user_data;
	return DOCA_SUCCESS;
}

doca_error_t
dma_destroy(dma_state_t *state)
{
	doca_error_t tmp_result, result = DOCA_SUCCESS;
	enum doca_ctx_states ctx_state;

	if (state->ctx != NULL) {
		tmp_result = doca_ctx_stop(state->ctx);
		if (tmp_result != DOCA_SUCCESS && tmp_result != DOCA_ERROR_IN_PROGRESS) {
			DOCA_LOG_DBG("Failed to stop DMA context: %s", doca_error_get_descr(tmp_result));
		} else if (state->pe != NULL) {
			do {
				(void)doca_pe_progress(state->pe);
				tmp_result = doca_ctx_get_state(state->ctx, &ctx_state);
			} while (tmp_result == DOCA_SUCCESS && ctx_state != DOCA_CTX_STATE_IDLE);
		}
	}

	if (state->dma_ctx != NULL) {
		tmp_result = doca_dma_destroy(state->dma_ctx);
		if (tmp_result != DOCA_SUCCESS) {
			DOCA_ERROR_PROPAGATE(result, tmp_result);
			DOCA_LOG_ERR("Failed to destroy DMA context: %s", doca_error_get_descr(tmp_result));
		}
		state->dma_ctx = NULL;
		state->ctx = NULL;
	}

	if (state->buf_inv != NULL) {
		tmp_result = doca_buf_inventory_destroy(state->buf_inv);
		if (tmp_result != DOCA_SUCCESS) {
			DOCA_ERROR_PROPAGATE(result, tmp_result);
			DOCA_LOG_ERR("Failed to destroy buf inventory: %s", doca_error_get_descr(tmp_result));
		}
		state->buf_inv = NULL;
	}

	if (state->pe != NULL) {
		tmp_result = doca_pe_destroy(state->pe);
		if (tmp_result != DOCA_SUCCESS) {
			DOCA_ERROR_PROPAGATE(result, tmp_result);
			DOCA_LOG_ERR("Failed to destroy PE: %s", doca_error_get_descr(tmp_result));
		}
		state->pe = NULL;
	}

	if (state->dev != NULL) {
		tmp_result = doca_dev_close(state->dev);
		if (tmp_result != DOCA_SUCCESS) {
			DOCA_ERROR_PROPAGATE(result, tmp_result);
			DOCA_LOG_ERR("Failed to close device: %s", doca_error_get_descr(tmp_result));
		}
		state->dev = NULL;
	}

	return result;
}
