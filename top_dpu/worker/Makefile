include ../build_common.mk

SRCS := worker_bypass.c worker_reduce_distinct.c worker_sort.c
OBJS := $(call build_srcs_to_objs,$(SRCS))
LIB := $(BUILD_DIR)/libtop_worker.a

.PHONY: all test clean

all: $(LIB)

$(LIB): $(OBJS)
	@$(MKDIR_P) $(dir $@)
	$(AR) $(ARFLAGS) $@ $^

$(BUILD_DIR)/%.o: %.c
	@$(MKDIR_P) $(dir $@)
	$(CC) $(TOP_CPPFLAGS) $(TOP_CFLAGS) -c -o $@ $<

test: all
	@echo "worker has no standalone test; built $(LIB)"

clean:
	rm -f $(SRCS:.c=.o) libtop_worker.a
	rm -rf $(BUILD_DIR)
