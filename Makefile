CC ?= cc
CPPFLAGS += -Iinclude -Isrc -D_POSIX_C_SOURCE=200809L -D_DARWIN_C_SOURCE -D_DEFAULT_SOURCE
CFLAGS ?= -O2 -g
CFLAGS += -pthread -std=c17 -Wall -Wextra -Wpedantic -Werror
SRC = src/codec.c src/segment.c src/io.c src/budget.c src/manifest.c src/log.c src/recovery.c \
      src/snapshot.c src/mapping.c src/checkpoint.c src/batch.c src/channel.c src/writer.c \
      src/maintenance.c src/read.c src/store.c
OBJ = $(SRC:src/%.c=build/%.o)
HEADERS = include/ridstore.h $(wildcard src/*.h)
SMALL = -DRS_TESTING -DRIDSTORE_MAX_RECORD_SIZE=256 -DRIDSTORE_SEGMENT_SIZE=352 -DRIDSTORE_MAX_BATCH_MUTATIONS=8 -DRIDSTORE_DELTA_LIMIT=16
.PHONY: all test sanitize tsan
all: build/libridstore.a build/basic
build:
	mkdir -p build
build/%.o: src/%.c $(HEADERS) | build
	$(CC) $(CPPFLAGS) $(CFLAGS) -c $< -o $@
build/libridstore.a: $(OBJ)
	$(AR) rcs $@ $^
build/test: tests/test.c build/libridstore.a
	$(CC) $(CPPFLAGS) $(CFLAGS) $^ -o $@
build/small: tests/test.c $(SRC) $(HEADERS) | build
	$(CC) $(CPPFLAGS) $(CFLAGS) $(SMALL) $(SRC) tests/test.c -o $@
test: build/test build/small
	./build/test
	./build/small
sanitize: | build
	$(CC) $(CPPFLAGS) $(CFLAGS) $(SMALL) -O1 -fsanitize=address,undefined -fno-sanitize-recover=all -fno-omit-frame-pointer $(SRC) tests/test.c -o build/sanitize
	./build/sanitize

tsan: | build
	$(CC) $(CPPFLAGS) $(CFLAGS) $(SMALL) -O1 -fsanitize=thread $(SRC) tests/test.c -o build/tsan
	./build/tsan

build/basic: examples/basic.c build/libridstore.a
	$(CC) $(CPPFLAGS) $(CFLAGS) $^ -o $@

SOAK_SECONDS ?= 60
SOAK_FLAGS = -DRIDSTORE_SEGMENT_SIZE=131072 -DRIDSTORE_MAX_RECORD_SIZE=4096 -DRIDSTORE_MAX_BATCH_MUTATIONS=64 -DRIDSTORE_DELTA_LIMIT=128
.PHONY: soak
build/soak: tests/soak.c $(SRC) $(HEADERS) | build
	$(CC) $(CPPFLAGS) $(CFLAGS) $(SOAK_FLAGS) $(SRC) tests/soak.c -o $@
soak: build/soak
	./build/soak $(SOAK_SECONDS)

.PHONY: soak-tsan
soak-tsan: | build
	$(CC) $(CPPFLAGS) $(CFLAGS) $(SOAK_FLAGS) -O1 -fsanitize=thread $(SRC) tests/soak.c -o build/soak-tsan
	./build/soak-tsan $(SOAK_SECONDS)

.PHONY: check check-modules portable
check: test check-modules relocation portable incremental channel-test space-test consistency crash state concurrent faults steady-test sparse reuse
build/portable: tests/test.c $(SRC) $(HEADERS) | build
	$(CC) $(CPPFLAGS) $(CFLAGS) $(SMALL) -DRS_PORTABLE_CRC $(SRC) $< -o $@
portable: build/portable
	./build/portable
check-modules: $(OBJ)
	python3 tools/check_modules.py $(OBJ)

.PHONY: relocation
build/relocation: tests/relocation.c $(SRC) $(HEADERS) | build
	$(CC) $(CPPFLAGS) $(CFLAGS) $(SOAK_FLAGS) -DRS_TESTING $(SRC) $< -o $@
relocation: build/relocation
	@python3 -c 'import subprocess,tempfile; d=tempfile.TemporaryDirectory(); subprocess.run(["./build/relocation",d.name],check=True)'

.PHONY: readbench
build/readbench: tests/readbench.c build/libridstore.a
	$(CC) $(CPPFLAGS) $(CFLAGS) $^ -o $@
readbench: build/readbench
	@python3 -c 'import subprocess,tempfile; d=tempfile.TemporaryDirectory(); subprocess.run(["./build/readbench",d.name+"/db"],check=True)'

build/scale: tests/scale.c $(SRC) $(HEADERS) | build
	$(CC) $(CPPFLAGS) $(CFLAGS) -DRS_TESTING $(SRC) $< -o $@

SCALE_RECORDS ?= 1000000
SCALE_LOAD ?= load
.PHONY: scale
scale: build/scale
	@python3 -c 'import subprocess,sys,tempfile; d=tempfile.TemporaryDirectory(); [subprocess.run(["./build/scale",d.name,sys.argv[1],mode],check=True) for mode in (sys.argv[2],"measure")]' "$(SCALE_RECORDS)" "$(SCALE_LOAD)"

.PHONY: incremental
build/incremental: tests/incremental.c $(SRC) $(HEADERS) | build
	$(CC) $(CPPFLAGS) $(CFLAGS) -DRS_TESTING -DRIDSTORE_SEGMENT_SIZE=2097152 $(SRC) $< -o $@
incremental: build/incremental
	@python3 -c 'import subprocess,tempfile; d=tempfile.TemporaryDirectory(); subprocess.run(["./build/incremental",d.name],check=True)'

.PHONY: segmentbench
build/segmentbench: tests/readbench.c $(SRC) $(HEADERS) | build
	$(CC) $(CPPFLAGS) $(CFLAGS) -DRIDSTORE_SEGMENT_SIZE=65536 -DRIDSTORE_MAX_RECORD_SIZE=4096 -DRIDSTORE_MAX_BATCH_MUTATIONS=128 $(SRC) $< -o $@
segmentbench: build/segmentbench
	@python3 -c 'import subprocess,tempfile; d=tempfile.TemporaryDirectory(); subprocess.run(["./build/segmentbench",d.name+"/db"],check=True)'

.PHONY: readprofile
build/readprofile: tests/readbench.c $(SRC) $(HEADERS) | build
	$(CC) $(CPPFLAGS) $(CFLAGS) -DRS_PROFILE $(SRC) $< -o $@
readprofile: build/readprofile
	@python3 -c 'import subprocess,tempfile; d=tempfile.TemporaryDirectory(); subprocess.run(["./build/readprofile",d.name+"/db"],check=True)'

.PHONY: channel-test
build/channel-test: tests/channel.c $(SRC) $(HEADERS) | build
	$(CC) $(CPPFLAGS) $(CFLAGS) -DRS_TESTING -DRIDSTORE_MAX_RECORD_SIZE=65536 $(SRC) $< -o $@
channel-test: build/channel-test
	@python3 -c 'import subprocess,tempfile; d=tempfile.TemporaryDirectory(); subprocess.run(["./build/channel-test",d.name+"/db"],check=True)'

.PHONY: writebench
build/writebench: tests/writebench.c build/libridstore.a
	$(CC) $(CPPFLAGS) $(CFLAGS) $^ -o $@
writebench: build/writebench
	@python3 -c 'import subprocess,tempfile; d=tempfile.TemporaryDirectory(); subprocess.run(["./build/writebench",d.name+"/db"],check=True)'

.PHONY: writeprofile
build/writeprofile: tests/writebench.c $(SRC) $(HEADERS) | build
	$(CC) $(CPPFLAGS) $(CFLAGS) -DRS_TESTING $(SRC) $< -o $@
writeprofile: build/writeprofile
	@python3 -c 'import subprocess,tempfile; d=tempfile.TemporaryDirectory(); subprocess.run(["./build/writeprofile",d.name+"/db"],check=True)'

.PHONY: space-test
build/space-test: tests/space.c src/budget.c $(HEADERS) | build
	$(CC) $(CPPFLAGS) $(CFLAGS) -Dfstatvfs=test_statvfs src/budget.c $< -o $@
space-test: build/space-test
	./build/space-test

.PHONY: mixedbench
build/mixedbench: tests/mixedbench.c build/libridstore.a
	$(CC) $(CPPFLAGS) $(CFLAGS) $^ -o $@
mixedbench: build/mixedbench
	@python3 -c 'import subprocess,tempfile; d=tempfile.TemporaryDirectory(); subprocess.run(["./build/mixedbench",d.name+"/db"],check=True)'

.PHONY: mixedbench-slow
build/mixedbench-slow: tests/mixedbench.c $(SRC) $(HEADERS) | build
	$(CC) $(CPPFLAGS) $(CFLAGS) -DRS_TESTING $(SRC) $< -o $@
mixedbench-slow: build/mixedbench-slow
	@python3 -c 'import subprocess,tempfile; d=tempfile.TemporaryDirectory(); subprocess.run(["./build/mixedbench-slow",d.name+"/db"],check=True)'

.PHONY: mixedprofile
build/mixedprofile: tests/mixedbench.c $(SRC) $(HEADERS) | build
	$(CC) $(CPPFLAGS) $(CFLAGS) -DRS_TESTING -DRS_MIXED_PROFILE $(SRC) $< -o $@
mixedprofile: build/mixedprofile
	@python3 -c 'import subprocess,tempfile; d=tempfile.TemporaryDirectory(); subprocess.run(["./build/mixedprofile",d.name+"/db"],check=True)'

.PHONY: mixedbench-paced
build/mixedbench-paced: tests/mixedbench.c build/libridstore.a
	$(CC) $(CPPFLAGS) $(CFLAGS) -DRS_MIXED_PACED $^ -o $@
mixedbench-paced: build/mixedbench-paced
	@python3 -c 'import subprocess,tempfile; d=tempfile.TemporaryDirectory(); subprocess.run(["./build/mixedbench-paced",d.name+"/db"],check=True)'

.PHONY: consistency
build/consistency: tests/consistency.c $(SRC) $(HEADERS) | build
	$(CC) $(CPPFLAGS) $(CFLAGS) $(SMALL) $(SRC) $< -o $@
consistency: build/consistency
	@python3 -c 'import subprocess,tempfile; d=tempfile.TemporaryDirectory(); subprocess.run(["./build/consistency",d.name],check=True)'

CRASH_SRC = tests/crash/driver.c tests/crash/trace.c
build/crash: $(CRASH_SRC) tests/crash/hooks.h $(SRC) $(HEADERS) | build
	$(CC) $(CPPFLAGS) $(CFLAGS) $(SMALL) -include tests/crash/hooks.h $(SRC) $(CRASH_SRC) -o $@

.PHONY: crash
crash: build/crash
	python3 tests/crash/model.py ./build/crash

STATE_SEEDS ?= 1 16 42 20261225
STATE_ROUNDS ?= 6
.PHONY: state
build/state: tests/state.c $(SRC) $(HEADERS) | build
	$(CC) $(CPPFLAGS) $(CFLAGS) $(SMALL) $(SRC) $< -o $@
state: build/state
	@python3 -c 'import subprocess,sys,tempfile; d=tempfile.TemporaryDirectory(); [subprocess.run(["./build/state",d.name+"/"+str(i),s,sys.argv[1]],check=True) for i,s in enumerate(sys.argv[2:])]' "$(STATE_ROUNDS)" $(STATE_SEEDS)

CONCURRENT_ROUNDS ?= 32
.PHONY: concurrent concurrent-tsan
build/concurrent: tests/concurrent.c $(SRC) $(HEADERS) | build
	$(CC) $(CPPFLAGS) $(CFLAGS) $(SMALL) $(SRC) $< -o $@
concurrent: build/concurrent
	@python3 -c 'import subprocess,sys,tempfile; d=tempfile.TemporaryDirectory(); subprocess.run(["./build/concurrent",d.name,sys.argv[1]],check=True)' "$(CONCURRENT_ROUNDS)"
concurrent-tsan: | build
	$(CC) $(CPPFLAGS) $(CFLAGS) $(SMALL) -O1 -fsanitize=thread $(SRC) tests/concurrent.c -o build/concurrent-tsan
	@python3 -c 'import subprocess,sys,tempfile; d=tempfile.TemporaryDirectory(); subprocess.run(["./build/concurrent-tsan",d.name,sys.argv[1]],check=True)' "$(CONCURRENT_ROUNDS)"

FAULT_SRC = tests/faults/inject.c tests/faults/driver.c
.PHONY: faults
build/faults: $(FAULT_SRC) tests/faults/hooks.h tests/faults/inject.h $(SRC) $(HEADERS) | build
	$(CC) $(CPPFLAGS) $(CFLAGS) $(SMALL) -include tests/faults/hooks.h $(SRC) $(FAULT_SRC) -o $@
faults: build/faults
	@python3 -c 'import subprocess,tempfile; d=tempfile.TemporaryDirectory(); subprocess.run(["./build/faults",d.name],check=True)'

STEADY_WINDOWS ?= 32
STEADY_MS ?= 0
.PHONY: steady steady-test
build/steady: tests/steady.c tests/steady.h $(SRC) $(HEADERS) | build
	$(CC) $(CPPFLAGS) $(CFLAGS) $(SOAK_FLAGS) -include tests/steady.h $(SRC) $< -o $@
steady-test: override STEADY_WINDOWS = 4
steady-test: override STEADY_MS = 0
steady steady-test: build/steady
	@python3 -c 'import subprocess,sys,tempfile; d=tempfile.TemporaryDirectory(); subprocess.run(["./build/steady",d.name,*sys.argv[1:]],check=True)' "$(STEADY_WINDOWS)" "$(STEADY_MS)"

.PHONY: sparse
build/sparse: tests/sparse.c $(SRC) $(HEADERS) | build
	$(CC) $(CPPFLAGS) $(CFLAGS) $(filter-out -DRS_TESTING,$(SMALL)) $(SRC) $< -o $@
sparse: build/sparse
	@python3 -c 'import subprocess,tempfile; d=tempfile.TemporaryDirectory(); subprocess.run(["./build/sparse",d.name],check=True)'

REUSE_PAGES ?= 4096
.PHONY: reuse reusebench
build/reuse: tests/reuse.c $(SRC) $(HEADERS) | build
	$(CC) $(CPPFLAGS) $(CFLAGS) -DRS_TESTING -DRIDSTORE_SEGMENT_SIZE=2097152 $(SRC) $< -o $@
reuse: override REUSE_PAGES = 32
reuse reusebench: build/reuse
	@python3 -c 'import subprocess,sys,tempfile; d=tempfile.TemporaryDirectory(); subprocess.run(["./build/reuse",d.name,sys.argv[1]],check=True)' "$(REUSE_PAGES)"
