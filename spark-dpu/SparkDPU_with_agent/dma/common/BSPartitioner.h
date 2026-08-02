#ifndef __BSPARTITIONER_H__
#define __BSPARTITIONER_H__

struct partitioner_t{
    int* boundaries;
    int size;
};

/* Parition [Left, Right) */
void init_partitioner(struct partitioner_t *p, int *boundaries, int size);

void free_paritioner(struct partitioner_t *p);

int get_partition(const struct partitioner_t *p, int value);

#endif  // __BSPARTITIONER_H__