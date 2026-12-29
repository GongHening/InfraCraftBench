# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
# Developer convenience; build.sh is the authoritative build entrypoint.
CXX ?= g++
CXXFLAGS ?= -std=c++17 -O2 -Wall -Wextra -pthread
OUT ?= ../../build/bin
SOURCES = src/config.cpp src/beacon.cpp src/monitor.cpp src/reporter.cpp

all: $(OUT)/heron-watchdog $(OUT)/watchdog-test

$(OUT)/heron-watchdog: $(SOURCES) src/main.cpp src/*.h
	mkdir -p $(OUT)
	$(CXX) $(CXXFLAGS) -Isrc -o $@ $(SOURCES) src/main.cpp

$(OUT)/watchdog-test: $(SOURCES) tests/watchdog_test.cpp src/*.h
	mkdir -p $(OUT)
	$(CXX) $(CXXFLAGS) -Isrc -o $@ $(SOURCES) tests/watchdog_test.cpp

.PHONY: all
