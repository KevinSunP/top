#ifndef TOP_CONFIG_PARSER_H
#define TOP_CONFIG_PARSER_H

#include <configure/top_config_schema.h>

#include <stdbool.h>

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
/* Validate after all command-line overrides have been applied. */
int top_config_validate(const top_config_t *cfg);

/*
 * Apply one "key = value" assignment to an already-loaded config, using the
 * same key table as the config file.  This backs the --set command line
 * option, so that nothing outside this parser has to know a key name and a
 * sweep can vary any setting without rewriting and re-syncing a config file.
 *
 * index is only used to identify the offending override in error messages.
 * Returns 0 on success and -1 on a bad key or value, after reporting why.
 */
int top_config_apply_override(top_config_t *cfg, const char *assignment,
    unsigned int index);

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

/*
 * True when combining with this function gives the same answer regardless of
 * how the records were grouped or ordered.
 *
 * It matters because alpha splits a block: part is combined on the DPU mapper,
 * part is passed through and combined later, and the two rejoin after a
 * network that does not promise an order.  For sum, max and min that is fine.
 * For "last wins" and "first wins" it is not -- the answer would depend on
 * alpha and would not repeat between runs at the same alpha.
 */
bool top_config_reduce_fn_is_associative(int (*fn)(int, int));

#ifdef __cplusplus
}
#endif

#endif  /* TOP_CONFIG_PARSER_H */
