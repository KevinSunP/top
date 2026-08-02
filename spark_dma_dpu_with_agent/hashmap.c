#include <memory.h>
#include <string.h>

#include "hashmap.h"

uint32_t hashmap_hash(struct hashmap *map, int key) {
    return key & map->hash_mask;
}

int hashmap_create(struct hashmap **map) {
    *map = (struct hashmap *)malloc(sizeof(struct hashmap));
    memset(*map, 0, sizeof(struct hashmap));
    (*map)->num_slots_factor = HASHMAP_DEFAULT_SIZE_FACTOR;
    (*map)->hash_mask = (1 << (*map)->num_slots_factor) - 1; 
    (*map)->slots = (struct slot_node **)malloc((1 << (*map)->num_slots_factor) * sizeof(struct slot_node *));
    memset((*map)->slots, 0, (1 << (*map)->num_slots_factor) * sizeof(struct slot_node *));
    return 0;
}

int hashmap_insert(struct hashmap *map, int key, int val) {
    uint32_t hashcode = hashmap_hash(map, key);
    if(map->slots[hashcode] == NULL) {
        map->filled_slots++;
    }
    struct slot_node *node = (struct slot_node *)malloc(sizeof(struct slot_node));
    node->key = key;
    node->val = val;
    node->next = map->slots[hashcode];
    map->slots[hashcode] = node;
    map->inserted_items++;
    return 0;
}

int hashmap_insert_and_aggregate(struct hashmap *map, int key, int val) {
    uint32_t hashcode = hashmap_hash(map, key);
    struct slot_node *node = map->slots[hashcode];
    while(node != NULL) {
        if(node->key == key) {
            node->val += val;
            return 0;
        }
        node = node->next;
    }
    // new key in map, add new node at front
    node = (struct slot_node *)malloc(sizeof(struct slot_node));
    node->key = key;
    node->val = val;
    if(map->slots[hashcode] == NULL) {
        map->filled_slots++;
    }
    node->next = map->slots[hashcode];
    map->slots[hashcode] = node;
    map->inserted_items++;
    return 0;
}

int hashmap_dump_to_buffer(struct hashmap *map, void *buf, size_t size) {
    int i;
    struct slot_node *node;
    int offset = 0;
    int max_offset = size / sizeof(int);
    int *int_buf = (int *)buf;

    for(i = 0; i < (1 << map->num_slots_factor); i++) {
        node = map->slots[i];
        while(node != NULL) {
            if(offset >= max_offset - 1) {
                return -1;  // cannot dump all to buffer
            }
            int_buf[offset] = node->key;
            int_buf[offset + 1] = node->val;
            offset += 2;
            node = node->next;
        }
    }

    return offset / 2;
}

/* Dump and delete the entries */
int hashmap_dump_to_buffer_and_delete(struct hashmap *map, void *buf, size_t size) {
    int i;
    struct slot_node *node, *prev_node;
    int offset = 0;
    int max_offset = size / sizeof(int);
    int *int_buf = (int *)buf;

    if(map->inserted_items == 0) {
        return 0;
    }

    for(i = 0; i < (1 << map->num_slots_factor); i++) {
        node = map->slots[i];
        while(node != NULL) {
            if(offset >= max_offset - 1) {
                map->slots[i] = node;
                map->inserted_items -= offset / 2;
                return offset / 2;
            }
            int_buf[offset] = node->key;
            int_buf[offset + 1] = node->val;
            offset += 2;
            prev_node = node;
            node = node->next;
            free(prev_node);
        }
        map->slots[i] = NULL;
        map->filled_slots--;
    }

    map->inserted_items -= offset / 2;
    return offset / 2; 
}

int hashmap_delete(struct hashmap *map) {
    int i;
    struct slot_node *node, *prev_node;
    for(i = 0; i < (1 << map->num_slots_factor); i++) {
        node = map->slots[i];
        while(node != NULL) {
            prev_node = node;
            node = node->next;
            free(prev_node);
        }
    }

    free(map->slots);
    free(map);

    return 0; 
}
