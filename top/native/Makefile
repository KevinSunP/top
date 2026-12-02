.DEFAULT_GOAL := all
OUT := build
OBJ := $(OUT)/obj/$(ROLE)
objects = $(addprefix $(OBJ)/,$(addsuffix .o,$(1)))
units = $(basename $(notdir $(wildcard $(1)/*.c)))

CFLAGS ?= -O2 -Wall -Wextra
CPPFLAGS += -D_GNU_SOURCE
LDLIBS += -pthread -lm
AGG := $(addprefix aggregator/,aggregator_array array_aggregator array_aggregator_shared atomic_cms hashmap_aggregator)
OPS := $(addprefix operators/,$(call units,native/shared/operators))
WRAPPERS := $(addprefix lib_wrappers/,$(call units,native/shared/lib_wrappers))
RNET := rnet/rnet rnet/rnet_buf rnet/rnet_oob rnet/rnet_rdma
CONTROL := alpha_controller/alpha_controller alpha_controller/rate_estimator
CORE := $(AGG) $(OPS) configure/top_config_parser block_counter/block_counter mempool/mempool \
        log/log sorter/sorter_array sorter/timsort topology/topology
HOST := $(CORE) partitioner/partitioner statistics/statistics rnet/rnet_stub
DOCA := doca-common doca-comch doca-dma

ifeq ($(ROLE),dpu)
DIRS := native/dpu native/shared
PKGS := $(DOCA) libdpdk libibverbs libbsd
SOURCES := $(CORE) $(CONTROL) $(WRAPPERS) $(RNET) main analysis/analysis analysis/trace \
           lib_wrappers/dpdk_common initialize/top_init scheduler/top_scheduler \
           worker/worker_bypass worker/worker_reduce_distinct worker/worker_sort \
           spill_forward/spill_forward spill_back/spill_back
TARGET := $(OUT)/top_dpu
else ifneq ($(filter host cpu,$(ROLE)),)
DIRS := native/host native/shared
SOURCES := $(HOST) main aggregator/kv_generator coordination/run_control validation/reference
ifeq ($(ROLE),host)
PKGS := $(DOCA)
SOURCES += $(WRAPPERS)
TARGET := $(OUT)/top_host
else
CPPFLAGS += -DTOP_HOST_WITH_DOCA=0
TARGET := $(OUT)/top_cpu
endif
else ifeq ($(ROLE),jni)
DIRS := native/jni native/host native/shared
PKGS := $(DOCA)
CPPFLAGS += -I$(JAVA_HOME)/include -I$(JAVA_HOME)/include/linux
CFLAGS += -fPIC -Wno-unused-function
LDFLAGS += -shared -Wl,-z,defs
SOURCES := $(HOST) $(WRAPPERS) top_jni record_spool
TARGET := $(OUT)/libtop_shuffle.so
else ifeq ($(ROLE),bench)
DIRS := native/bench native/dpu native/shared
BENCH := benchmark benchmark_mt benchmark_sweep benchmark_sweep_mr
SOURCES := $(AGG) aggregator/kv_generator log/log block_counter/block_counter mempool/mempool
TARGET := $(addprefix $(OUT)/,$(BENCH))
$(TARGET): $(OUT)/%: $(OBJ)/%.o $(call objects,$(SOURCES))
	$(CC) $(LDFLAGS) -o $@ $^ $(LDLIBS)
else ifeq ($(ROLE),transport)
DIRS := native/bench native/dpu native/shared
PKGS := $(DOCA) libibverbs
TARGET := $(OUT)/transport_benchmark $(OUT)/rnet_benchmark
$(OUT)/transport_benchmark: $(call objects,transport_benchmark $(WRAPPERS))
	$(CC) $(LDFLAGS) -o $@ $^ $(LDLIBS)
$(OUT)/rnet_benchmark: $(call objects,rnet_benchmark $(RNET) mempool/mempool)
	$(CC) $(LDFLAGS) -o $@ $^ $(LDLIBS)
else ifneq ($(filter collective collective-jni mpi,$(ROLE)),)
DIRS := native/collective
COLLECTIVE := tensor wire collective
ifeq ($(ROLE),mpi)
MPICC ?= mpicc
CC := $(MPICC)
TARGET := $(OUT)/mpi_allreduce
SOURCES := mpi_baseline wire tensor
else ifeq ($(ROLE),collective-jni)
CFLAGS += -fPIC
CPPFLAGS += -I$(JAVA_HOME)/include -I$(JAVA_HOME)/include/linux
LDFLAGS += -shared -Wl,-z,defs
TARGET := $(OUT)/libtop_collective.so
SOURCES := $(COLLECTIVE) jni
else
TARGET := $(OUT)/top_collective $(OUT)/top_collective_worker
$(OUT)/top_collective: $(call objects,$(COLLECTIVE) main)
	$(CC) $(LDFLAGS) -o $@ $^ $(LDLIBS)
$(OUT)/top_collective_worker: $(call objects,$(COLLECTIVE)) native/collective/main.c
	$(CC) $(CPPFLAGS) $(CFLAGS) -std=c11 -DTOP_COLLECTIVE_SERVICE $(LDFLAGS) -o $@ $^ $(LDLIBS)
endif
else ifneq ($(filter alpha-native alpha-tcp,$(ROLE)),)
DIRS := alpha native/dpu native/shared
ALPHA := common/common common/config common/socket common/schedule aggregator/kv_stream \
         configure/top_config_parser operators/filter
ifeq ($(ROLE),alpha-native)
PKGS := $(DOCA) libibverbs
ALPHA += common/input_dma $(WRAPPERS)
NETWORK := common/network_rnet $(RNET) mempool/mempool
else
ALPHA += common/input_tcp
NETWORK := common/network_tcp
endif
TARGET := $(OUT)/$(ROLE)-host $(OUT)/$(ROLE)-dpu
$(OUT)/$(ROLE)-host: $(call objects,$(ALPHA) host/main)
	$(CC) $(LDFLAGS) -o $@ $^ $(LDLIBS)
$(OUT)/$(ROLE)-dpu: $(call objects,$(ALPHA) $(NETWORK) $(AGG) $(CONTROL) \
                     dpu/main dpu/mapper dpu/worker dpu/sink dpu/trace estimator/estimator)
	$(CC) $(LDFLAGS) -o $@ $^ $(LDLIBS)
else
$(error Unknown native build role "$(ROLE)")
endif

ifneq ($(strip $(PKGS)),)
ifeq ($(shell pkg-config --exists $(PKGS) && echo yes),)
$(error Missing pkg-config dependencies for $(ROLE): $(PKGS))
endif
CPPFLAGS += $(shell pkg-config --cflags $(PKGS))
LDLIBS += $(shell pkg-config --libs $(PKGS))
endif

CPPFLAGS += $(addprefix -I,$(DIRS))
vpath %.c $(DIRS)
all: $(TARGET)
.PHONY: all

ifneq ($(filter host cpu dpu jni mpi collective-jni,$(ROLE)),)
$(TARGET): $(call objects,$(SOURCES))
	$(CC) $(LDFLAGS) -o $@ $^ $(LDLIBS)
endif

$(OBJ)/%.o: %.c native/Makefile
	@mkdir -p $(@D)
	$(CC) $(CPPFLAGS) $(CFLAGS) -std=c11 -pthread -MMD -MP -c $< -o $@

-include $(wildcard $(OBJ)/*.d $(OBJ)/*/*.d)
