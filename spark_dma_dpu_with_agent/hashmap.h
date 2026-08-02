#ifndef __HASHMAP_H__
#define __HASHMAP_H__

#include <stdlib.h>
#include <stdint.h>
#include <stdbool.h>

#define HASHMAP_MAX_SIZE_FACTOR 20U
#define HASHMAP_DEFAULT_SIZE_FACTOR 16U

struct slot_node {
    int key;
    int val;
    struct slot_node *next;
};

struct hashmap {
    uint32_t num_slots_factor;
    uint32_t hash_mask;
    uint32_t filled_slots;
    uint32_t inserted_items;
    struct slot_node **slots;
};

uint32_t hashmap_hash(struct hashmap *map, int key);

int hashmap_create(struct hashmap **map);

int hashmap_insert(struct hashmap *map, int key, int val);

int hashmap_insert_and_aggregate(struct hashmap *map, int key, int val);

int hashmap_dump_to_buffer(struct hashmap *map, void *buf, size_t size);

int hashmap_dump_to_buffer_and_delete(struct hashmap *map, void *buf, size_t size);

int hashmap_delete(struct hashmap *map);

#endif  // __HASHMAP_H__