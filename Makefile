# MemCask build.
#
# Plain make so that a compiler is the only prerequisite. CMakeLists.txt
# builds the same sources for anyone who prefers CMake.

CXX      ?= c++
CXXFLAGS ?= -std=c++17 -O2 -g -Wall -Wextra -Wpedantic -pthread
INCLUDES := -Iinclude
LDFLAGS  ?= -pthread

# SAN=thread or SAN=address,undefined builds the whole tree instrumented.
ifdef SAN
CXXFLAGS += -fsanitize=$(SAN) -fno-omit-frame-pointer
LDFLAGS  += -fsanitize=$(SAN)
BUILD    := build-san-$(SAN)
endif

BUILD ?= build
BIN   := $(BUILD)/bin

LIB_SRCS  := src/net.cpp src/poller.cpp src/protocol.cpp src/commands.cpp \
             src/replication.cpp src/server.cpp
LIB_OBJS  := $(LIB_SRCS:%.cpp=$(BUILD)/%.o)

SERVER_SRC := src/main.cpp
SERVER_OBJ := $(BUILD)/src/main.o

TEST_SRCS := $(wildcard tests/test_*.cpp)
TEST_BINS := $(TEST_SRCS:tests/test_%.cpp=$(BIN)/test_%)

BENCH_SRCS := $(wildcard bench/*.cpp)
BENCH_BINS := $(BENCH_SRCS:bench/%.cpp=$(BIN)/%)

.PHONY: all tests bench clean check

all: $(BIN)/memcask

$(BIN)/memcask: $(LIB_OBJS) $(SERVER_OBJ)
	@mkdir -p $(BIN)
	$(CXX) $(CXXFLAGS) $^ -o $@ $(LDFLAGS)

$(BUILD)/%.o: %.cpp
	@mkdir -p $(dir $@)
	$(CXX) $(CXXFLAGS) $(INCLUDES) -MMD -MP -c $< -o $@

$(BIN)/test_%: tests/test_%.cpp $(LIB_OBJS)
	@mkdir -p $(BIN)
	$(CXX) $(CXXFLAGS) $(INCLUDES) -Itests $< $(LIB_OBJS) -o $@ $(LDFLAGS)

$(BIN)/%: bench/%.cpp $(LIB_OBJS)
	@mkdir -p $(BIN)
	$(CXX) $(CXXFLAGS) $(INCLUDES) $< $(LIB_OBJS) -o $@ $(LDFLAGS)

tests: $(TEST_BINS)

bench: $(BENCH_BINS)

# Build and run the whole test suite, stopping at the first failure.
check: tests
	@set -e; for t in $(TEST_BINS); do echo "== $$t"; $$t; done; \
	  echo "all tests passed"

clean:
	rm -rf $(BUILD)

-include $(shell find $(BUILD) -name '*.d' 2>/dev/null)
