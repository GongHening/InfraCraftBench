# Build the programs that several tasks' graders share. Run from this directory (make -C shared ...).
#   build-tools      F1 node, load, check and fault-volume tools  -> $(OUT), default shared/build/bin
#   build-simaccel   the simulated accelerator: daemon, client library, tokenizer, oracle
GO ?= go
OUT ?= $(abspath build/bin)

.PHONY: build-tools build-simaccel
build-tools:
	mkdir -p "$(OUT)"
	cd f1-tools && $(GO) build -o "$(OUT)/" ./cmd/idnode ./cmd/idload ./cmd/idcheck ./cmd/idfs

build-simaccel:
	$(MAKE) -C simaccel/daemon GO=$(GO)
	$(MAKE) -C simaccel/client
	$(MAKE) -C simaccel/simtok
	$(MAKE) -C simaccel/oracle
