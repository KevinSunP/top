#include "runtime.h"
#include <string.h>

int main(int argc, char **argv) {
    if (argc != 4 || strcmp(argv[1], "--role") ||
        (strcmp(argv[2], "mapper") && strcmp(argv[2], "sink"))) {
        fprintf(stderr, "usage: top_alpha_dpu --role mapper|sink CONFIG\n");
        return 2;
    }
    ta_config cfg;
    if (ta_config_read(argv[3], &cfg))
        return 2;
    ta_signals();
    ta_config_record(&cfg);
    int result = !strcmp(argv[2], "mapper") ? ta_mapper_run(&cfg) : ta_sink_run(&cfg);
    ta_config_free(&cfg);
    return result;
}
