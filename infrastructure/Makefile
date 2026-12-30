# Native tools for grading kits. Run make -C infrastructure TARGET.
GO ?= go
OUT ?= $(abspath build/bin)

.PHONY: build-tools build-idnode build-simaccel
build-tools:
	mkdir -p "$(OUT)"
	$(GO) build -o "$(OUT)/" ./fault-injection/idnode ./fault-injection/idfs ./loadgen/idload ./loadgen/idcheck

build-idnode:
	mkdir -p "$(OUT)"
	$(GO) build -o "$(OUT)/idnode" ./fault-injection/idnode

build-simaccel:
	$(MAKE) -C simaccel/daemon GO=$(GO)
	$(MAKE) -C simaccel/client
	$(MAKE) -C simaccel/simtok
	$(MAKE) -C simaccel/oracle
