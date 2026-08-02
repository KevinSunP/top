#include <stdlib.h>

#include <doca_log.h>

#include "doca_core_common.h"

DOCA_LOG_REGISTER(DOCA_CORE_COMMON);

doca_error_t
core_mmap_create_by_addr(void *addr, size_t size, struct doca_dev *dev, uint32_t access_flags, struct doca_mmap **mmap)
{
    doca_error_t result;

    result = doca_mmap_create(NULL, mmap);
    if(result != DOCA_SUCCESS) {
        DOCA_LOG_ERR("Unable to create mmap: %s", doca_get_error_string(result));
        return result;
    }

    result = doca_mmap_dev_add(*mmap, dev);
    if(result != DOCA_SUCCESS) {
        DOCA_LOG_ERR("Unable to add dev to mmap: %s", doca_get_error_string(result));
        doca_mmap_destroy(*mmap);
        return result;
    }

    result = doca_mmap_set_permissions(*mmap, access_flags);
	if (result != DOCA_SUCCESS) {
		DOCA_LOG_ERR("Unable to set access permissions of memory map: %s", doca_get_error_string(result));
        doca_mmap_destroy(*mmap);
		return result;
	}

	result = doca_mmap_set_memrange(*mmap, addr, size);
	if (result != DOCA_SUCCESS) {
		DOCA_LOG_ERR("Unable to set memrange of memory map: %s", doca_get_error_string(result));
        doca_mmap_destroy(*mmap);
		return result;
	}

	result = doca_mmap_start(*mmap);
	if (result != DOCA_SUCCESS) {
		DOCA_LOG_ERR("Unable to populate memory map: %s", doca_get_error_string(result));
		doca_mmap_destroy(*mmap);
        return result;
	}

    return DOCA_SUCCESS;
}

doca_error_t
core_mmap_create_by_size(void **buffer, size_t size, struct doca_dev *dev, uint32_t access_flags, struct doca_mmap **mmap)
{
    doca_error_t result;

    result = doca_mmap_create(NULL, mmap);
    if(result != DOCA_SUCCESS) {
        DOCA_LOG_ERR("Unable to create mmap: %s", doca_get_error_string(result));
        return result;
    }

    result = doca_mmap_dev_add(*mmap, dev);
    if(result != DOCA_SUCCESS) {
        DOCA_LOG_ERR("Unable to add dev to mmap: %s", doca_get_error_string(result));
        doca_mmap_destroy(*mmap);
        return result;
    }

    result = doca_mmap_set_permissions(*mmap, access_flags);
	if (result != DOCA_SUCCESS) {
		DOCA_LOG_ERR("Unable to set access permissions of memory map: %s", doca_get_error_string(result));
        doca_mmap_destroy(*mmap);
		return result;
	}

    *buffer = malloc(size);
	if (*buffer == NULL) {
		DOCA_LOG_ERR("Failed to allocate memory for source buffer");
		return DOCA_ERROR_NO_MEMORY;
	}

	result = doca_mmap_set_memrange(*mmap, *buffer, size);
	if (result != DOCA_SUCCESS) {
		DOCA_LOG_ERR("Unable to set memrange of memory map: %s", doca_get_error_string(result));
        doca_mmap_destroy(*mmap);
        free(*buffer);
		return result;
	}

	result = doca_mmap_start(*mmap);
	if (result != DOCA_SUCCESS) {
		DOCA_LOG_ERR("Unable to populate memory map: %s", doca_get_error_string(result));
		doca_mmap_destroy(*mmap);
        free(*buffer);
        return result;
	}

    return DOCA_SUCCESS;
}