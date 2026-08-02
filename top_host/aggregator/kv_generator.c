#include <stdlib.h>
#include <math.h>
#include <limits.h>
#include <string.h>

#include "log.h"
#include "kv_pair.h"
#include "kv_generator.h"

/* Generate distinct_keys of key mappings */
int* generate_key_pool(int distinct_keys) {
    if (distinct_keys <= 0) {
        LOG_ERRO("Invalid distinct_keys parameter\n");
        return NULL;
    }

    int* key_pool = (int*)malloc(distinct_keys * sizeof(int));
    if (key_pool == NULL) {
        LOG_ERRO("Key pool memory alloc failed\n");
        return NULL;
    }

    /* Use bitmap to ensure distinct keys */
    size_t bitmap_size = (INT_MAX / 8) + 1;
    unsigned char* bitmap = (unsigned char*)calloc(bitmap_size, sizeof(unsigned char));
    if (bitmap == NULL) {
        free(key_pool);
        LOG_ERRO("Key pool distinct bitmap alloc failed\n");
        return NULL;
    }

    int count = 0;
    while (count < distinct_keys) {
        int key = rand() % INT_MAX;
        int byte_index = key / 8;
        int bit_index = key % 8;
        
        if (!(bitmap[byte_index] & (1 << bit_index))) {
            bitmap[byte_index] |= (1 << bit_index);
            key_pool[count] = key;
            count++;
        }
    }

    free(bitmap);
    return key_pool;
}

/* Generate uniform kv pairs with mode support */
int generate_uniform_kv_pairs(kv_pair_t* pairs, int pair_count, int distinct_keys, int* key_pool, int mode) {
    if (pairs == NULL || key_pool == NULL || distinct_keys <= 0 || pair_count <= 0) {
        LOG_ERRO("Invalid parameters passed to generate_uniform_kv_pairs\n");
        return 0;
    }

    int actual_distinct_keys = 0;
    int* key_used = (int*)calloc(distinct_keys, sizeof(int));
    if (key_used == NULL) {
        LOG_ERRO("Key usage tracking array alloc failed\n");
        return 0;
    }

    if (mode == 0) {
        /* Random sampling mode */
        for (int i = 0; i < pair_count; i++) {
            int key_index = rand() % distinct_keys;
            pairs[i].key = key_pool[key_index];
            pairs[i].val = 1;
            if (!key_used[key_index]) {
                key_used[key_index] = 1;
                actual_distinct_keys++;
            }
        }
    } else if (mode == 1) {
        /* Allocated sampling mode - cyclic generation */
        for (int i = 0; i < pair_count; i++) {
            int key_index = i % distinct_keys;
            pairs[i].key = key_pool[key_index];
            pairs[i].val = 1;
            if (!key_used[key_index]) {
                key_used[key_index] = 1;
                actual_distinct_keys++;
            }
        }
    } else {
        LOG_ERRO("Invalid mode parameter in generate_uniform_kv_pairs\n");
        free(key_used);
        return 0;
    }

    free(key_used);
    return actual_distinct_keys;
}

/* Zipf helper functions */

/* Calculate zipf probabilities with improved numerical stability */
static double* calculate_zipf_probabilities(int distinct_keys, double skew) {
    if (distinct_keys <= 0) {
        LOG_ERRO("Invalid distinct_keys parameter\n");
        return NULL;
    }

    double* probabilities = (double*)malloc(distinct_keys * sizeof(double));
    if(probabilities == NULL) {
        LOG_ERRO("Zipf probabilities array alloc failed\n");
        return NULL;
    }
    double sum = 0.0;
    
    /* Calculate probabilities */
    for (int i = 0; i < distinct_keys; i++) {
        probabilities[i] = 1.0 / pow(i + 1, skew);
        sum += probabilities[i];
    }
    
    /* Normalize probabilities */
    for (int i = 0; i < distinct_keys; i++) {
        probabilities[i] /= sum;
    }
    
    return probabilities;
}

/* Binary search in cumulative probabilities with improved boundary handling */
static inline int binary_search_cumulative_prob(double* cumulative_prob, int n, double r) {
    int low = 0;
    int high = n - 1;
    
    /* Handle edge cases */
    if (r <= cumulative_prob[0]) return 0;
    if (r > cumulative_prob[n-1]) return n-1;
    
    while (low <= high) {
        int mid = low + (high - low) / 2;
        if (cumulative_prob[mid] < r) {
            low = mid + 1;
        } else {
            if (mid == 0 || cumulative_prob[mid-1] < r) {
                return mid;
            } else {
                high = mid - 1;
            }
        }
    }
    return low;
}

/* Generate rank-value pairs with zipf distribution (step 1) - optimized version */
int generate_zipf_rv_pairs(rv_pair_t* rv_pairs, int pair_count, int distinct_keys, double skew) {
    /* Validate input parameters */
    if (rv_pairs == NULL || distinct_keys <= 0 || pair_count <= 0) {
        LOG_ERRO("Invalid parameters passed to generate_zipf_rv_pairs\n");
        return 0;
    }
    
    double* probabilities = calculate_zipf_probabilities(distinct_keys, skew);
    if (probabilities == NULL) {
        return 0;
    }
    
    /* Calculate cumulative probabilities in-place to minimize memory */
    double* cumulative_prob = probabilities; /* Reuse probabilities array for cumulative probabilities */
    cumulative_prob[0] = probabilities[0];
    for (int i = 1; i < distinct_keys; i++) {
        cumulative_prob[i] = cumulative_prob[i-1] + probabilities[i];
    }
    
    /* Ensure the last cumulative probability is exactly 1.0 */
    cumulative_prob[distinct_keys - 1] = 1.0;
    
    int actual_distinct_keys = 0;
    int* rank_used = (int*)calloc(distinct_keys, sizeof(int));
    if (rank_used == NULL) {
        LOG_ERRO("Rank usage tracking array alloc failed\n");
        free(probabilities);
        return 0;
    }
    
    /* Generate rv pairs using inverse sampling */
    for (int i = 0; i < pair_count; i++) {
        /* Generate random number with improved precision */
        double r = ((double)rand() + 1.0) / ((double)RAND_MAX + 2.0);
        
        /* Select the rank of the key generated */
        int rank = binary_search_cumulative_prob(cumulative_prob, distinct_keys, r);
        
        /* Ensure rank is within bounds */
        if (rank < 0) rank = 0;
        if (rank >= distinct_keys) rank = distinct_keys - 1;
        
        /* Store rank and value */
        rv_pairs[i].rank = rank;
        rv_pairs[i].val = 1;
        
        /* Track actual distinct keys */
        if (!rank_used[rank]) {
            rank_used[rank] = 1;
            actual_distinct_keys++;
        }
    }
    
    free(probabilities);
    free(rank_used);
    return actual_distinct_keys;
}

/* Reorder rank-value pairs by actual frequency using optimized counting sort (step 2) */
void reorder_rv_pairs_by_frequency(rv_pair_t* rv_pairs, int pair_count, int distinct_keys, int order_mode) {
    /* Validate input parameters */
    if (rv_pairs == NULL || pair_count <= 0 || distinct_keys <= 0) {
        LOG_ERRO("Invalid parameters passed to reorder_rv_pairs_by_frequency\n");
        return;
    }

    /* If order_mode is 0 (random), no reordering needed */
    if (order_mode == 0) {
        return;
    }

    /* Count the frequency of each rank - single allocation */
    int* rank_counts = (int*)calloc(distinct_keys, sizeof(int));
    if (rank_counts == NULL) {
        LOG_ERRO("Rank counts array alloc failed\n");
        return;
    }

    /* Count occurrences of each rank */
    for (int i = 0; i < pair_count; i++) {
        int rank = rv_pairs[i].rank;
        if (rank >= 0 && rank < distinct_keys) {
            rank_counts[rank]++;
        }
    }

    /* Create frequency-rank pairs for sorting */
    struct freq_rank_t {
        int freq;
        int rank;
    } *freq_ranks = (struct freq_rank_t*)malloc(distinct_keys * sizeof(struct freq_rank_t));
    
    if (freq_ranks == NULL) {
        LOG_ERRO("Frequency-rank pairs array alloc failed\n");
        free(rank_counts);
        return;
    }

    /* Initialize frequency-rank pairs */
    for (int i = 0; i < distinct_keys; i++) {
        freq_ranks[i].freq = rank_counts[i];
        freq_ranks[i].rank = i;
    }

    /* Sort frequency-rank pairs by frequency */
    if (order_mode == 1) {
        /* High to low frequency: sort descending by frequency */
        for (int i = 0; i < distinct_keys - 1; i++) {
            for (int j = i + 1; j < distinct_keys; j++) {
                if (freq_ranks[i].freq < freq_ranks[j].freq) {
                    struct freq_rank_t temp = freq_ranks[i];
                    freq_ranks[i] = freq_ranks[j];
                    freq_ranks[j] = temp;
                }
            }
        }
    } else if (order_mode == 2) {
        /* Low to high frequency: sort ascending by frequency */
        for (int i = 0; i < distinct_keys - 1; i++) {
            for (int j = i + 1; j < distinct_keys; j++) {
                if (freq_ranks[i].freq > freq_ranks[j].freq) {
                    struct freq_rank_t temp = freq_ranks[i];
                    freq_ranks[i] = freq_ranks[j];
                    freq_ranks[j] = temp;
                }
            }
        }
    } else {
        /* Invalid order_mode, treat as random */
        free(rank_counts);
        free(freq_ranks);
        return;
    }

    /* Calculate cumulative counts for sorted ranks */
    int* cumulative_counts = (int*)malloc(distinct_keys * sizeof(int));
    if (cumulative_counts == NULL) {
        LOG_ERRO("Cumulative counts array alloc failed\n");
        free(rank_counts);
        free(freq_ranks);
        return;
    }

    cumulative_counts[0] = freq_ranks[0].freq;
    for (int i = 1; i < distinct_keys; i++) {
        cumulative_counts[i] = cumulative_counts[i-1] + freq_ranks[i].freq;
    }

    /* Create temporary array for reordered pairs */
    rv_pair_t* temp_pairs = (rv_pair_t*)malloc(pair_count * sizeof(rv_pair_t));
    if (temp_pairs == NULL) {
        LOG_ERRO("Temporary pairs array alloc failed\n");
        free(rank_counts);
        free(freq_ranks);
        free(cumulative_counts);
        return;
    }

    /* Create current position array */
    int* current_pos = (int*)malloc(distinct_keys * sizeof(int));
    if (current_pos == NULL) {
        LOG_ERRO("Current position array alloc failed\n");
        free(rank_counts);
        free(freq_ranks);
        free(cumulative_counts);
        free(temp_pairs);
        return;
    }

    /* Initialize current positions */
    current_pos[0] = 0;
    for (int i = 1; i < distinct_keys; i++) {
        current_pos[i] = cumulative_counts[i-1];
    }

    /* Create rank to sorted index mapping for O(1) lookup */
    int* rank_to_index = (int*)malloc(distinct_keys * sizeof(int));
    if (rank_to_index == NULL) {
        LOG_ERRO("Rank to index mapping array alloc failed\n");
        free(rank_counts);
        free(freq_ranks);
        free(cumulative_counts);
        free(current_pos);
        free(temp_pairs);
        return;
    }

    for (int i = 0; i < distinct_keys; i++) {
        rank_to_index[freq_ranks[i].rank] = i;
    }

    /* Place each pair in the correct position in temp_pairs */
    for (int i = 0; i < pair_count; i++) {
        int rank = rv_pairs[i].rank;
        if (rank >= 0 && rank < distinct_keys) {
            int sorted_index = rank_to_index[rank];
            int pos = current_pos[sorted_index];
            temp_pairs[pos] = rv_pairs[i];
            current_pos[sorted_index]++;
        }
    }

    /* Copy reordered pairs back to original array */
    memcpy(rv_pairs, temp_pairs, pair_count * sizeof(rv_pair_t));

    /* Clean up - free all allocated memory */
    free(rank_counts);
    free(freq_ranks);
    free(cumulative_counts);
    free(current_pos);
    free(rank_to_index);
    free(temp_pairs);
}

/* Map rank-value pairs to key-value pairs using key_pool in-place (step 3) */
void map_rv_pairs_to_kv_pairs(rv_pair_t* rv_pairs, int pair_count, int* key_pool) {
    /* Validate input parameters */
    if (rv_pairs == NULL || key_pool == NULL || pair_count <= 0) {
        LOG_ERRO("Invalid parameters passed to map_rv_pairs_to_kv_pairs\n");
        return;
    }

    /* Map each rank to the corresponding key from key_pool in-place */
    for (int i = 0; i < pair_count; i++) {
        int rank = rv_pairs[i].rank;
        /* Use the same memory location - rv_pair_t and kv_pair_t have identical memory layout */
        ((kv_pair_t*)rv_pairs)[i].key = key_pool[rank];
        /* val remains unchanged */
    }
}

/* Generate kv pairs with zipf distribution - optimized version with in-place modification */
int generate_zipf_kv_pairs(kv_pair_t* pairs, int pair_count, int distinct_keys, double skew, int order_mode, int* key_pool) {
    /* Validate input parameters */
    if (pairs == NULL || key_pool == NULL || distinct_keys <= 0 || pair_count <= 0) {
        LOG_ERRO("Invalid parameters passed to generate_zipf_kv_pairs\n");
        return 0;
    }

    /* Use the same memory region for both rv_pairs and kv_pairs - in-place modification */
    rv_pair_t* rv_pairs = (rv_pair_t*)pairs;

    /* Step 1: Generate rank-value pairs with Zipf distribution directly in the output array */
    int actual_distinct_keys = generate_zipf_rv_pairs(rv_pairs, pair_count, distinct_keys, skew);
    if (actual_distinct_keys == 0) {
        LOG_ERRO("Failed to generate zipf rv pairs\n");
        return 0;
    }

    /* Step 2: Reorder based on order_mode */
    reorder_rv_pairs_by_frequency(rv_pairs, pair_count, distinct_keys, order_mode);

    /* Step 3: Map to actual key-value pairs in-place */
    map_rv_pairs_to_kv_pairs(rv_pairs, pair_count, key_pool);
    
    return actual_distinct_keys;
}