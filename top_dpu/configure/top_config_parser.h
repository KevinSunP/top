#ifndef TOP_CONFIG_PARSER_H
#define TOP_CONFIG_PARSER_H

#include "../top_config.h"

#ifdef __cplusplus
extern "C" {
#endif

/*
 * Parse a manual TOP config file into top_config_t.
 *
 * The output structure is overwritten. Strings in the structure are owned by
 * the parser after a successful call and must be released with
 * top_config_parser_free(). Fields not present in the file remain zero/NULL,
 * which preserves the existing top_init normalization defaults.
 */
int top_config_load_file(const char *path, top_config_t *cfg);

/*
 * Release strings allocated by top_config_load_file() and zero the structure.
 */
void top_config_parser_free(top_config_t *cfg);

/*
 * Resolve named reduce functions accepted by the config format.
 * Supported names: none, sum, max, min, replace, keep.
 * Distinct aggregator mode ignores reduce_fn and deduplicates full
 * (key, val) pairs instead.
 */
int (*top_config_reduce_fn_from_name(const char *name))(int, int);

#ifdef __cplusplus
}
#endif

#endif  /* TOP_CONFIG_PARSER_H */
