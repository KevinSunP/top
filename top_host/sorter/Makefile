include ../build_common.mk

CFLAGS = $(TOP_CFLAGS) -Wpedantic
SRCS := timsort.c sorter_array.c
OBJS := $(call build_srcs_to_objs,$(SRCS))
TEST_SORTER := $(BUILD_DIR)/test_sorter
TEST_SORTER_ARRAY := $(BUILD_DIR)/test_sorter_array
ASAN_BIN := $(BUILD_DIR)/test_asan
ASAN_ARRAY_BIN := $(BUILD_DIR)/test_sorter_array_asan

.PHONY: all test clean asan asan_array

all: $(TEST_SORTER) $(TEST_SORTER_ARRAY)

$(BUILD_DIR)/timsort.o: timsort.c timsort.h ../kv_pair/kv_pair.h
	@$(MKDIR_P) $(dir $@)
	$(CC) $(CFLAGS) -c -o $@ $<

$(BUILD_DIR)/sorter_array.o: sorter_array.c sorter_array.h timsort.h ../kv_pair/kv_pair.h
	@$(MKDIR_P) $(dir $@)
	$(CC) $(CFLAGS) -c -o $@ $<

$(BUILD_DIR)/test_sorter: test_sorter.c $(BUILD_DIR)/timsort.o
	@$(MKDIR_P) $(dir $@)
	$(CC) $(CFLAGS) -o $@ test_sorter.c $(BUILD_DIR)/timsort.o

$(BUILD_DIR)/test_sorter_array: test_sorter_array.c $(BUILD_DIR)/sorter_array.o $(BUILD_DIR)/timsort.o
	@$(MKDIR_P) $(dir $@)
	$(CC) $(CFLAGS) -o $@ test_sorter_array.c $(BUILD_DIR)/sorter_array.o $(BUILD_DIR)/timsort.o

$(BUILD_DIR)/test_asan: test_sorter.c timsort.c timsort.h ../kv_pair/kv_pair.h
	@$(MKDIR_P) $(dir $@)
	$(CC) $(CFLAGS) -fsanitize=address,undefined -o $@ test_sorter.c timsort.c

$(BUILD_DIR)/test_sorter_array_asan: test_sorter_array.c sorter_array.c sorter_array.h timsort.c timsort.h ../kv_pair/kv_pair.h
	@$(MKDIR_P) $(dir $@)
	$(CC) $(CFLAGS) -fsanitize=address,undefined -o $@ test_sorter_array.c sorter_array.c timsort.c

asan: $(ASAN_BIN)

asan_array: $(ASAN_ARRAY_BIN)

test: all
	./$(TEST_SORTER)
	./$(TEST_SORTER_ARRAY)

clean:
	rm -f sorter_array.o timsort.o test_sorter test_asan test_sorter_array test_sorter_array_asan
	rm -rf $(BUILD_DIR)
