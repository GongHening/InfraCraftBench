# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
# tidechunk build. Requires a C++17 compiler (GCC 12 or newer) and GNU make.
CXX ?= g++
CXXFLAGS ?= -std=c++17 -O2 -Wall -Wextra -pthread
LDFLAGS ?= -pthread
OUT ?= ../bin

LIB_SRC := src/crc32c.cc src/gf256.cc src/rs.cc src/container.cc src/json.cc src/http.cc \
           src/inventory.cc src/store.cc src/server.cc src/scrub.cc
HEADERS := $(wildcard src/*.h)

.PHONY: all clean

all: $(OUT)/tidechunk $(OUT)/tidechunk-unit-tests

$(OUT)/tidechunk: $(LIB_SRC) src/main.cc $(HEADERS)
	mkdir -p $(OUT)
	$(CXX) $(CXXFLAGS) -o $@ $(LIB_SRC) src/main.cc $(LDFLAGS)

$(OUT)/tidechunk-unit-tests: $(LIB_SRC) tests/unit_tests.cc $(HEADERS)
	mkdir -p $(OUT)
	$(CXX) $(CXXFLAGS) -Isrc -o $@ $(LIB_SRC) tests/unit_tests.cc $(LDFLAGS)

clean:
	rm -f $(OUT)/tidechunk $(OUT)/tidechunk-unit-tests
