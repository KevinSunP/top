include ../build_common.mk

LIB := $(BUILD_DIR)/libtop_scheduler.a
OBJS := $(BUILD_DIR)/top_scheduler.o

.PHONY: all test clean

all: $(LIB)

$(LIB): $(OBJS)
	@$(MKDIR_P) $(dir $@)
	$(AR) $(ARFLAGS) $@ $^

$(BUILD_DIR)/%.o: %.c
	@$(MKDIR_P) $(dir $@)
	$(CC) $(TOP_CPPFLAGS) $(TOP_CFLAGS) -c -o $@ $<

test: all
	@echo "scheduler has no standalone test; built $(LIB)"

clean:
	rm -f top_scheduler.o libtop_scheduler.a
	rm -rf $(BUILD_DIR)
