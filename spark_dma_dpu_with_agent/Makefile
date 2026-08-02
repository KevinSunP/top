# SPDX-License-Identifier: BSD-3-Clause
# Copyright(c) 2010-2014 Intel Corporation

# binary name
APP = spark_dma_dpu

# all source are stored in SRCS-y
SRCS-y := spark_dma_dpu.c utils.c doca_common.c doca_core_common.c cc_common.c dma_common.c dpdk_common.c mempool.c rdma_common.c rnet.c hashmap.c

# Build using pkg-config variables if possible
$(shell pkg-config --exists doca libdpdk librdmacm libibverbs)
ifeq ($(.SHELLSTATUS),0)

all: shared
.PHONY: shared static
shared: build/$(APP)-shared
	ln -sf $(APP)-shared build/$(APP)
static: build/$(APP)-static
	ln -sf $(APP)-static build/$(APP)

LDFLAGS += -pthread -lrt

CFLAGS += -O3 -Wno-deprecated-declarations
CFLAGS += $(shell pkg-config --cflags doca) $(shell pkg-config --cflags libdpdk)
CFLAGS += $(shell pkg-config --cflags librdmacm) $(shell pkg-config --cflags libibverbs)
LDFLAGS_SHARED = $(shell pkg-config --libs doca) $(shell pkg-config --libs libdpdk) $(shell pkg-config --libs librdmacm) $(shell pkg-config --libs libibverbs)
LDFLAGS_STATIC = -Wl,-Bstatic $(shell pkg-config --static --libs doca) $(shell pkg-config --static --libs libdpdk) $(shell pkg-config --static --libs librdmacm) $(shell pkg-config --static --libs libibverbs)

build/$(APP)-shared: $(SRCS-y) Makefile | build
	$(CC) $(CFLAGS) $(SRCS-y) -o $@ $(LDFLAGS) $(LDFLAGS_SHARED)

build/$(APP)-static: $(SRCS-y) Makefile | build
	$(CC) $(CFLAGS) $(SRCS-y) -o $@ $(LDFLAGS) $(LDFLAGS_STATIC)

build:
	@mkdir -p $@

.PHONY: clean
clean:
	rm -f build/$(APP) build/$(APP)-static build/$(APP)-shared
	rmdir --ignore-fail-on-non-empty build

else # Build using legacy build system

endif
