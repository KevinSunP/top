include ../build_common.mk

SRCS := analysis.c
OBJS := $(call build_srcs_to_objs,$(SRCS))

.PHONY: all clean test

all: $(OBJS)

test:
	@true

$(BUILD_DIR)/%.o: %.c
	@$(MKDIR_P) $(dir $@)
	$(CC) $(TOP_CPPFLAGS) $(TOP_CFLAGS) -c -o $@ $<

clean:
	rm -rf $(BUILD_DIR)
