# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
CXX ?= g++
CXXFLAGS ?= -std=c++17 -O2 -g -Wall -Wextra -pthread
OUT ?= build
SOURCES := src/bf16.h src/config.cc src/crc32.cc src/frame.cc src/json_lite.cc src/metrics.cc \
           src/server.cc src/sha256.cc src/store.cc
OBJECTS := $(OUT)/config.o $(OUT)/crc32.o $(OUT)/frame.o $(OUT)/json_lite.o $(OUT)/metrics.o \
           $(OUT)/server.o $(OUT)/sha256.o $(OUT)/store.o

.PHONY: all test clean

all: $(OUT)/ckptd $(OUT)/ckptd_test

$(OUT):
	mkdir -p $(OUT)

$(OUT)/%.o: src/%.cc src/*.h | $(OUT)
	$(CXX) $(CXXFLAGS) -c $< -o $@

$(OUT)/ckptd: src/main.cc $(OBJECTS)
	$(CXX) $(CXXFLAGS) src/main.cc $(OBJECTS) -o $@

$(OUT)/ckptd_test: tests/ckptd_test.cc $(OBJECTS)
	$(CXX) $(CXXFLAGS) tests/ckptd_test.cc $(OBJECTS) -o $@

test: $(OUT)/ckptd_test
	$(OUT)/ckptd_test

clean:
	rm -rf $(OUT)
