#include <sorter/sorter_array.h>

#include <pthread.h>
#include <stdlib.h>

#include <sorter/timsort.h>

struct sorter_array {
    int nsorters;
    tim_sorter_t **sorters;
    pthread_mutex_t *locks;
};

static int sorter_array_index_valid(sorter_array_t *arr, int col)
{
    if(arr == NULL) {
        return 0;
    }

    if(col < 0 || col >= arr->nsorters) {
        return 0;
    }

    return 1;
}

sorter_array_t *
sorter_array_init(int nsorters)
{
    sorter_array_t *arr;
    int i;

    if(nsorters <= 0) {
        return NULL;
    }

    arr = calloc(1, sizeof(*arr));
    if(arr == NULL) {
        return NULL;
    }

    arr->sorters = calloc((size_t)nsorters, sizeof(*(arr->sorters)));
    if(arr->sorters == NULL) {
        free(arr);
        return NULL;
    }

    arr->locks = calloc((size_t)nsorters, sizeof(*(arr->locks)));
    if(arr->locks == NULL) {
        free(arr->sorters);
        free(arr);
        return NULL;
    }

    arr->nsorters = nsorters;

    for(i = 0; i < nsorters; ++i) {
        if(pthread_mutex_init(&(arr->locks[i]), NULL) != 0) {
            while(i > 0) {
                --i;
                pthread_mutex_destroy(&(arr->locks[i]));
            }
            free(arr->locks);
            free(arr->sorters);
            free(arr);
            return NULL;
        }

        arr->sorters[i] = sorter_create();
        if(arr->sorters[i] == NULL) {
            pthread_mutex_destroy(&(arr->locks[i]));
            while(i > 0) {
                --i;
                sorter_destroy(arr->sorters[i]);
                pthread_mutex_destroy(&(arr->locks[i]));
            }
            free(arr->locks);
            free(arr->sorters);
            free(arr);
            return NULL;
        }
    }

    return arr;
}

int
sorter_array_insert(sorter_array_t *arr, int col, const kv_pair_t *base, size_t n)
{
    int ret;

    if(!sorter_array_index_valid(arr, col)) {
        return -1;
    }

    pthread_mutex_lock(&(arr->locks[col]));
    ret = sorter_submit(arr->sorters[col], base, n);
    pthread_mutex_unlock(&(arr->locks[col]));

    return ret;
}

int
sorter_array_insert_sorted(sorter_array_t *arr, int col,
    const kv_pair_t *base, size_t n)
{
    int ret;

    if(!sorter_array_index_valid(arr, col)) {
        return -1;
    }

    pthread_mutex_lock(&(arr->locks[col]));
    ret = sorter_submit_sorted(arr->sorters[col], base, n);
    pthread_mutex_unlock(&(arr->locks[col]));

    return ret;
}

void
sorter_array_merge_intermediate(sorter_array_t *arr, int col)
{
    if(!sorter_array_index_valid(arr, col)) {
        return;
    }

    pthread_mutex_lock(&(arr->locks[col]));
    sorter_merge_intermediate(arr->sorters[col]);
    pthread_mutex_unlock(&(arr->locks[col]));
}

kv_pair_t *
sorter_array_dump(sorter_array_t *arr, int col, size_t *out_count)
{
    kv_pair_t *ret;

    if(out_count != NULL) {
        *out_count = 0;
    }

    if(!sorter_array_index_valid(arr, col)) {
        return NULL;
    }

    pthread_mutex_lock(&(arr->locks[col]));
    ret = sorter_merge_final(arr->sorters[col], out_count);
    pthread_mutex_unlock(&(arr->locks[col]));

    return ret;
}

void
sorter_array_destroy(sorter_array_t **arr_ptr)
{
    sorter_array_t *arr;
    int i;

    if(arr_ptr == NULL || *arr_ptr == NULL) {
        return;
    }

    arr = *arr_ptr;
    for(i = 0; i < arr->nsorters; ++i) {
        sorter_destroy(arr->sorters[i]);
        pthread_mutex_destroy(&(arr->locks[i]));
    }

    free(arr->locks);
    free(arr->sorters);
    free(arr);
    *arr_ptr = NULL;
}
