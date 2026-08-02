include ../build_common.mk

LIB := $(BUILD_DIR)/libspill_back.a
OBJS := $(BUILD_DIR)/spill_back.o

.PHONY: all test clean

all: $(LIB)

$(LIB): $(OBJS)
	@$(MKDIR_P) $(dir $@)
	$(AR) $(ARFLAGS) $@ $^

$(BUILD_DIR)/%.o: %.c
	@$(MKDIR_P) $(dir $@)
	$(CC) $(TOP_CPPFLAGS) $(TOP_CFLAGS) -c -o $@ $<

test: all
	@echo "spill_back has no standalone test; built $(LIB)"

clean:
	rm -f spill_back.o libspill_back.a
	rm -rf $(BUILD_DIR)
