include ../build_common.mk

BASE_SRCS := doca_common.c doca_core_common.c dma_common.c cc_common.c
DPDK_SRCS := dpdk_common.c
WITH_DPDK ?= 1

SRCS := $(BASE_SRCS)
ifeq ($(WITH_DPDK),1)
SRCS += $(DPDK_SRCS)
endif
OBJS := $(call build_srcs_to_objs,$(SRCS))
LIB := $(BUILD_DIR)/libtop_wrappers.a

.PHONY: all test clean

all: $(LIB)

$(LIB): $(OBJS)
	@$(MKDIR_P) $(dir $@)
	$(AR) $(ARFLAGS) $@ $^

$(BUILD_DIR)/%.o: %.c
	@$(MKDIR_P) $(dir $@)
	$(CC) $(TOP_CPPFLAGS) $(TOP_CFLAGS) -c -o $@ $<

test:
	$(MAKE) -C perf_test all
	$(MAKE) -C device_discovery all

clean:
	rm -f $(SRCS:.c=.o) libtop_wrappers.a
	rm -rf $(BUILD_DIR)
	$(MAKE) -C perf_test clean
	$(MAKE) -C device_discovery clean
