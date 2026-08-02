#include <stdlib.h>
#include "BSPartitioner.h"

void init_partitioner(struct partitioner_t *p, int *boundaries, int size) {
    p->boundaries = boundaries;
    p->size = size;
}

void free_paritioner(struct partitioner_t *p) {
    free(p->boundaries);
    p->boundaries = NULL;
    p->size = 0;
}

inline int get_partition(const struct partitioner_t *p, int value) {
    if(p->size == 0)
        return -1; 
    
    int left = 0;
    int right = p->size - 1;
    
    if (value < p->boundaries[0]) return 0;
    if (value >= p->boundaries[right]) return p->size;
    
    /* Binary search */
    while (left < right) {
        int mid = left + (right - left) / 2;
        if (p->boundaries[mid] <= value) {
            left = mid + 1;
        } else {
            right = mid;
        }
    }

    return left;
}