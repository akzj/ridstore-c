MAPPING ?= snapshot
ifeq ($(MAPPING),snapshot)
OUT = build
else ifeq ($(MAPPING),radix)
OUT = build/radix
override CPPFLAGS += -DRSI_RADIX
BACKEND_COMMON = src/mapping/runs.c
else ifeq ($(MAPPING),lsm)
OUT = build/lsm
override CPPFLAGS += -DRSI_LSM
BACKEND_COMMON = src/mapping/runs.c
else
$(error Unknown MAPPING=$(MAPPING))
endif
CC ?= cc
override CPPFLAGS += -Iinclude -Isrc -D_POSIX_C_SOURCE=200809L -D_DARWIN_C_SOURCE -D_DEFAULT_SOURCE
CFLAGS ?= -O2 -g
CFLAGS += -pthread -std=c17 -Wall -Wextra -Wpedantic -Werror
BASE_SRC = src/base/codec.c src/base/io.c src/base/budget.c
MAP_SRC = $(BASE_SRC) src/mapping/cache.c src/mapping/delta.c src/mapping/mapping.c $(BACKEND_COMMON) src/mapping/$(MAPPING).c
STORAGE_SRC = src/storage/flusher.c src/storage/segment.c src/storage/segment_cache.c src/storage/retirement.c src/storage/log.c \
              src/storage/manifest.c src/storage/admission.c src/storage/index.c
TXN_SRC = src/transaction/allocator.c src/transaction/batch.c src/transaction/commit.c src/transaction/history.c
ENGINE_SRC = src/engine/publication.c src/engine/channel.c src/engine/writer.c src/engine/store.c src/engine/recovery.c \
             src/engine/checkpoint.c src/engine/gc.c src/engine/relocation.c src/engine/maintenance.c
SRC = $(MAP_SRC) $(STORAGE_SRC) $(TXN_SRC) $(ENGINE_SRC) src/api/read.c src/api/write.c src/api/async.c src/api/stats.c
OBJ = $(SRC:src/%.c=$(OUT)/obj/%.o)
ENGINE_HEADERS = include/ridstore.h $(wildcard src/*/*.h) Makefile
HEADERS = $(ENGINE_HEADERS) tests/live_count.h
SMALL = -DRS_TESTING -DRIDSTORE_MAX_RECORD_SIZE=256 -DRIDSTORE_SEGMENT_SIZE=352 -DRIDSTORE_MAX_BATCH_MUTATIONS=8 -DRIDSTORE_DELTA_LIMIT=16
.PHONY: all test sanitize tsan
all: $(OUT)/libridstore.a $(OUT)/basic
$(OUT):
	mkdir -p $(OUT)
$(OUT)/obj/%.o: src/%.c $(ENGINE_HEADERS) | $(OUT)
	@mkdir -p $(@D)
	$(CC) $(CPPFLAGS) $(CFLAGS) -c $< -o $@
$(OUT)/libridstore.a: $(OBJ) Makefile
	@rm -f $@.tmp
	$(AR) rcs $@.tmp $(OBJ)
	@mv $@.tmp $@
$(OUT)/test: tests/test.c $(OUT)/libridstore.a tests/live_count.h
	$(CC) $(CPPFLAGS) $(CFLAGS) $< $(OUT)/libridstore.a -o $@
$(OUT)/small: tests/test.c $(SRC) $(HEADERS) | $(OUT)
	$(CC) $(CPPFLAGS) $(CFLAGS) $(SMALL) $(SRC) tests/test.c -o $@
test: $(OUT)/test $(OUT)/small
	./$(OUT)/test
	./$(OUT)/small
sanitize: | $(OUT)
	$(CC) $(CPPFLAGS) $(CFLAGS) $(SMALL) -O1 -fsanitize=address,undefined -fno-sanitize-recover=all -fno-omit-frame-pointer $(SRC) tests/test.c -o $(OUT)/sanitize
	./$(OUT)/sanitize

tsan: | $(OUT)
	$(CC) $(CPPFLAGS) $(CFLAGS) $(SMALL) -O1 -fsanitize=thread $(SRC) tests/test.c -o $(OUT)/tsan
	./$(OUT)/tsan

$(OUT)/basic: examples/basic.c $(OUT)/libridstore.a
	$(CC) $(CPPFLAGS) $(CFLAGS) $^ -o $@

SOAK_SECONDS ?= 60
SOAK_FLAGS = -DRIDSTORE_SEGMENT_SIZE=131072 -DRIDSTORE_MAX_RECORD_SIZE=4096 -DRIDSTORE_MAX_BATCH_MUTATIONS=64 -DRIDSTORE_DELTA_LIMIT=128
.PHONY: soak
$(OUT)/soak: tests/soak.c $(SRC) $(HEADERS) | $(OUT)
	$(CC) $(CPPFLAGS) $(CFLAGS) $(SOAK_FLAGS) $(SRC) tests/soak.c -o $@
soak: $(OUT)/soak
	./$(OUT)/soak $(SOAK_SECONDS)

.PHONY: soak-tsan
soak-tsan: | $(OUT)
	$(CC) $(CPPFLAGS) $(CFLAGS) $(SOAK_FLAGS) -O1 -fsanitize=thread $(SRC) tests/soak.c -o $(OUT)/soak-tsan
	./$(OUT)/soak-tsan $(SOAK_SECONDS)

.PHONY: check check-modules portable
check: test check-modules relocation portable channel-test crash state concurrent faults steady-test
ifeq ($(MAPPING),snapshot)
check: incremental reuse
endif
$(OUT)/portable: tests/test.c $(SRC) $(HEADERS) | $(OUT)
	$(CC) $(CPPFLAGS) $(CFLAGS) $(SMALL) -DRS_PORTABLE_CRC $(SRC) $< -o $@
portable: $(OUT)/portable
	./$(OUT)/portable
check-modules: $(OBJ)
	@set -e; for header in src/*/*.h; do \
		printf '#include "%s"\n' "$${header#src/}" | $(CC) $(CPPFLAGS) $(CFLAGS) -x c -fsyntax-only -; \
	done
	python3 tools/check_modules.py $(OBJ)

.PHONY: relocation
$(OUT)/relocation: tests/relocation.c $(SRC) $(HEADERS) | $(OUT)
	$(CC) $(CPPFLAGS) $(CFLAGS) $(SOAK_FLAGS) -DRS_TESTING $(SRC) $< -o $@
relocation: $(OUT)/relocation
	@python3 -c 'import subprocess,tempfile; d=tempfile.TemporaryDirectory(); subprocess.run(["./$(OUT)/relocation",d.name],check=True)'

.PHONY: readbench
$(OUT)/readbench: tests/readbench.c $(OUT)/libridstore.a
	$(CC) $(CPPFLAGS) $(CFLAGS) $^ -o $@
readbench: $(OUT)/readbench
	@python3 -c 'import subprocess,tempfile; d=tempfile.TemporaryDirectory(); subprocess.run(["./$(OUT)/readbench",d.name+"/db"],check=True)'

$(OUT)/scale: tests/scale.c $(SRC) $(HEADERS) | $(OUT)
	$(CC) $(CPPFLAGS) $(CFLAGS) -DRS_TESTING $(SRC) $< -o $@

SCALE_RECORDS ?= 1000000
SCALE_LOAD ?= load
.PHONY: scale
scale: $(OUT)/scale
	@python3 -c 'import subprocess,sys,tempfile; d=tempfile.TemporaryDirectory(); [subprocess.run(["./$(OUT)/scale",d.name,sys.argv[1],mode],check=True) for mode in (sys.argv[2],"measure")]' "$(SCALE_RECORDS)" "$(SCALE_LOAD)"

.PHONY: incremental
$(OUT)/incremental: tests/incremental.c $(SRC) $(HEADERS) | $(OUT)
	$(CC) $(CPPFLAGS) $(CFLAGS) -DRS_TESTING -DRIDSTORE_SEGMENT_SIZE=2097152 $(SRC) $< -o $@
incremental: $(OUT)/incremental
	@python3 -c 'import subprocess,tempfile; d=tempfile.TemporaryDirectory(); subprocess.run(["./$(OUT)/incremental",d.name],check=True)'

.PHONY: segmentbench
$(OUT)/segmentbench: tests/readbench.c $(SRC) $(HEADERS) | $(OUT)
	$(CC) $(CPPFLAGS) $(CFLAGS) -DRIDSTORE_SEGMENT_SIZE=65536 -DRIDSTORE_MAX_RECORD_SIZE=4096 -DRIDSTORE_MAX_BATCH_MUTATIONS=128 $(SRC) $< -o $@
segmentbench: $(OUT)/segmentbench
	@python3 -c 'import subprocess,tempfile; d=tempfile.TemporaryDirectory(); subprocess.run(["./$(OUT)/segmentbench",d.name+"/db"],check=True)'

.PHONY: readprofile
$(OUT)/readprofile: tests/readbench.c $(SRC) $(HEADERS) | $(OUT)
	$(CC) $(CPPFLAGS) $(CFLAGS) -DRS_PROFILE $(SRC) $< -o $@
readprofile: $(OUT)/readprofile
	@python3 -c 'import subprocess,tempfile; d=tempfile.TemporaryDirectory(); subprocess.run(["./$(OUT)/readprofile",d.name+"/db"],check=True)'

.PHONY: channel-test
$(OUT)/channel-test: tests/channel.c $(SRC) $(HEADERS) | $(OUT)
	$(CC) $(CPPFLAGS) $(CFLAGS) -DRS_TESTING -DRIDSTORE_MAX_RECORD_SIZE=65536 $(SRC) $< -o $@
channel-test: $(OUT)/channel-test
	@python3 -c 'import subprocess,tempfile; d=tempfile.TemporaryDirectory(); subprocess.run(["./$(OUT)/channel-test",d.name+"/db"],check=True)'

.PHONY: writebench
$(OUT)/writebench: tests/writebench.c $(OUT)/libridstore.a
	$(CC) $(CPPFLAGS) $(CFLAGS) $^ -o $@
writebench: $(OUT)/writebench
	@python3 -c 'import subprocess,tempfile; d=tempfile.TemporaryDirectory(); subprocess.run(["./$(OUT)/writebench",d.name+"/db"],check=True)'

.PHONY: writer-lookup
$(OUT)/writer-lookup: tests/writer_lookup.c $(OUT)/libridstore.a
	$(CC) $(CPPFLAGS) $(CFLAGS) $^ -o $@
$(OUT)/writer-delay: tests/writer_lookup.c $(SRC) $(HEADERS) | $(OUT)
	$(CC) $(CPPFLAGS) $(CFLAGS) -DRS_TESTING $(SRC) $< -o $@
writer-lookup: $(OUT)/writer-lookup $(OUT)/writer-delay
	@python3 -c 'import subprocess,tempfile; d=tempfile.TemporaryDirectory(); [subprocess.run(["./$(OUT)/writer-"+mode,d.name+"/"+mode],check=True) for mode in ("lookup","delay")]'

.PHONY: writeprofile
$(OUT)/writeprofile: tests/writebench.c $(SRC) $(HEADERS) | $(OUT)
	$(CC) $(CPPFLAGS) $(CFLAGS) -DRS_TESTING $(SRC) $< -o $@
writeprofile: $(OUT)/writeprofile
	@python3 -c 'import subprocess,tempfile; d=tempfile.TemporaryDirectory(); subprocess.run(["./$(OUT)/writeprofile",d.name+"/db"],check=True)'

.PHONY: space-test
$(OUT)/space-test: tests/space.c src/storage/admission.c $(HEADERS) | $(OUT)
	$(CC) $(CPPFLAGS) $(CFLAGS) -Dfstatvfs=test_statvfs src/storage/admission.c $< -o $@
space-test: $(OUT)/space-test
	./$(OUT)/space-test

.PHONY: mixedbench
$(OUT)/mixedbench: tests/mixedbench.c $(OUT)/libridstore.a
	$(CC) $(CPPFLAGS) $(CFLAGS) $^ -o $@
mixedbench: $(OUT)/mixedbench
	@python3 -c 'import subprocess,tempfile; d=tempfile.TemporaryDirectory(); subprocess.run(["./$(OUT)/mixedbench",d.name+"/db"],check=True)'

.PHONY: mixedbench-slow
$(OUT)/mixedbench-slow: tests/mixedbench.c $(SRC) $(HEADERS) | $(OUT)
	$(CC) $(CPPFLAGS) $(CFLAGS) -DRS_TESTING $(SRC) $< -o $@
mixedbench-slow: $(OUT)/mixedbench-slow
	@python3 -c 'import subprocess,tempfile; d=tempfile.TemporaryDirectory(); subprocess.run(["./$(OUT)/mixedbench-slow",d.name+"/db"],check=True)'

.PHONY: mixedprofile
$(OUT)/mixedprofile: tests/mixedbench.c $(SRC) $(HEADERS) | $(OUT)
	$(CC) $(CPPFLAGS) $(CFLAGS) -DRS_TESTING -DRS_MIXED_PROFILE $(SRC) $< -o $@
mixedprofile: $(OUT)/mixedprofile
	@python3 -c 'import subprocess,tempfile; d=tempfile.TemporaryDirectory(); subprocess.run(["./$(OUT)/mixedprofile",d.name+"/db"],check=True)'

.PHONY: mixedbench-paced
$(OUT)/mixedbench-paced: tests/mixedbench.c $(OUT)/libridstore.a
	$(CC) $(CPPFLAGS) $(CFLAGS) -DRS_MIXED_PACED $^ -o $@
mixedbench-paced: $(OUT)/mixedbench-paced
	@python3 -c 'import subprocess,tempfile; d=tempfile.TemporaryDirectory(); subprocess.run(["./$(OUT)/mixedbench-paced",d.name+"/db"],check=True)'

.PHONY: consistency
$(OUT)/consistency: tests/consistency.c $(SRC) $(HEADERS) | $(OUT)
	$(CC) $(CPPFLAGS) $(CFLAGS) $(SMALL) $(SRC) $< -o $@
consistency: $(OUT)/consistency
	@python3 -c 'import subprocess,tempfile; d=tempfile.TemporaryDirectory(); subprocess.run(["./$(OUT)/consistency",d.name],check=True)'

CRASH_SRC = tests/crash/driver.c tests/crash/trace.c
$(OUT)/crash: $(CRASH_SRC) tests/crash/hooks.h $(SRC) $(HEADERS) | $(OUT)
	$(CC) $(CPPFLAGS) $(CFLAGS) $(SMALL) -include tests/crash/hooks.h $(SRC) $(CRASH_SRC) -o $@

.PHONY: crash
crash: $(OUT)/crash
	python3 tests/crash/model.py ./$(OUT)/crash $(MAPPING)

STATE_SEEDS ?= 1 16 42 20261225
STATE_ROUNDS ?= 6
.PHONY: state
$(OUT)/state: tests/state.c $(SRC) $(HEADERS) | $(OUT)
	$(CC) $(CPPFLAGS) $(CFLAGS) $(SMALL) $(SRC) $< -o $@
state: $(OUT)/state
	@python3 -c 'import subprocess,sys,tempfile; d=tempfile.TemporaryDirectory(); [subprocess.run(["./$(OUT)/state",d.name+"/"+str(i),s,sys.argv[1]],check=True) for i,s in enumerate(sys.argv[2:])]' "$(STATE_ROUNDS)" $(STATE_SEEDS)

CONCURRENT_ROUNDS ?= 32
.PHONY: concurrent concurrent-tsan
$(OUT)/concurrent: tests/concurrent.c $(SRC) $(HEADERS) | $(OUT)
	$(CC) $(CPPFLAGS) $(CFLAGS) $(SMALL) $(SRC) $< -o $@
concurrent: $(OUT)/concurrent
	@python3 -c 'import subprocess,sys,tempfile; d=tempfile.TemporaryDirectory(); subprocess.run(["./$(OUT)/concurrent",d.name,sys.argv[1]],check=True)' "$(CONCURRENT_ROUNDS)"
concurrent-tsan: | $(OUT)
	$(CC) $(CPPFLAGS) $(CFLAGS) $(SMALL) -O1 -fsanitize=thread $(SRC) tests/concurrent.c -o $(OUT)/concurrent-tsan
	@python3 -c 'import subprocess,sys,tempfile; d=tempfile.TemporaryDirectory(); subprocess.run(["./$(OUT)/concurrent-tsan",d.name,sys.argv[1]],check=True)' "$(CONCURRENT_ROUNDS)"

FAULT_SRC = tests/faults/inject.c tests/faults/driver.c
.PHONY: faults
$(OUT)/faults: $(FAULT_SRC) tests/faults/hooks.h tests/faults/inject.h $(SRC) $(HEADERS) | $(OUT)
	$(CC) $(CPPFLAGS) $(CFLAGS) $(SMALL) -include tests/faults/hooks.h $(SRC) $(FAULT_SRC) -o $@
faults: $(OUT)/faults
	@python3 -c 'import subprocess,tempfile; d=tempfile.TemporaryDirectory(); subprocess.run(["./$(OUT)/faults",d.name],check=True)'

STEADY_WINDOWS ?= 32
STEADY_MS ?= 0
.PHONY: steady steady-test
$(OUT)/steady: tests/steady.c tests/steady.h $(SRC) $(HEADERS) | $(OUT)
	$(CC) $(CPPFLAGS) $(CFLAGS) $(SOAK_FLAGS) -include tests/steady.h $(SRC) $< -o $@
steady-test: override STEADY_WINDOWS = 4
steady-test: override STEADY_MS = 0
steady steady-test: $(OUT)/steady
	@python3 -c 'import subprocess,sys,tempfile; d=tempfile.TemporaryDirectory(); subprocess.run(["./$(OUT)/steady",d.name,*sys.argv[1:]],check=True)' "$(STEADY_WINDOWS)" "$(STEADY_MS)"

.PHONY: sparse
$(OUT)/sparse: tests/sparse.c $(SRC) $(HEADERS) | $(OUT)
	$(CC) $(CPPFLAGS) $(CFLAGS) $(filter-out -DRS_TESTING,$(SMALL)) $(SRC) $< -o $@
sparse: $(OUT)/sparse
	@python3 -c 'import subprocess,tempfile; d=tempfile.TemporaryDirectory(); subprocess.run(["./$(OUT)/sparse",d.name],check=True)'

REUSE_PAGES ?= 4096
.PHONY: reuse reusebench
$(OUT)/reuse: tests/reuse.c $(SRC) $(HEADERS) | $(OUT)
	$(CC) $(CPPFLAGS) $(CFLAGS) -DRS_TESTING -DRIDSTORE_SEGMENT_SIZE=2097152 $(SRC) $< -o $@
reuse: override REUSE_PAGES = 32
reuse reusebench: $(OUT)/reuse
	@python3 -c 'import subprocess,sys,tempfile; d=tempfile.TemporaryDirectory(); subprocess.run(["./$(OUT)/reuse",d.name,sys.argv[1]],check=True)' "$(REUSE_PAGES)"

.PHONY: backend-test
$(OUT)/backend-test: tests/backend.c $(OUT)/libridstore.a tests/live_count.h
	$(CC) $(CPPFLAGS) $(CFLAGS) $< $(OUT)/libridstore.a -o $@
backend-test: $(OUT)/backend-test
	@python3 -c 'import subprocess,tempfile; d=tempfile.TemporaryDirectory(); subprocess.run(["./$(OUT)/backend-test","run",d.name+"/db"],check=True,stdout=subprocess.DEVNULL); print("backend PASS $(MAPPING)")'
check: backend-test space-test consistency sparse

.PHONY: check-backends compare-backends backend-binaries
$(OUT)/mapping-bench: tests/mapping_bench.c $(SRC) $(HEADERS) | $(OUT)
	$(CC) $(CPPFLAGS) $(CFLAGS) -DRS_TESTING -DRSI_MEASURE_HEAP $(SRC) $< -o $@
backend-binaries: $(OUT)/backend-test $(OUT)/mapping-bench
check-backends:
	@for m in snapshot radix lsm; do $(MAKE) MAPPING=$$m all check || exit 1; done
	python3 tools/backends.py
COMPARE_RECORDS ?= 1000000
compare-backends:
	@for m in snapshot radix lsm; do $(MAKE) MAPPING=$$m backend-binaries || exit 1; done
	python3 tools/backends.py $(COMPARE_RECORDS)

ifneq ($(MAPPING),snapshot)
.PHONY: partial
check: partial
$(OUT)/partial: tests/partial.c $(SRC) $(HEADERS) | $(OUT)
	$(CC) $(CPPFLAGS) $(CFLAGS) -DRS_TESTING $(SRC) $< -o $@
partial: $(OUT)/partial
	@python3 -c 'import subprocess,tempfile; d=tempfile.TemporaryDirectory(); subprocess.run(["./$(OUT)/partial",d.name],check=True)'
endif

all: $(OUT)/ridstore-tool
$(OUT)/ridstore-tool: tools/ridstore.c $(OUT)/libridstore.a
	$(CC) $(CPPFLAGS) $(CFLAGS) $^ -o $@
.PHONY: backup-test
check: backup-test
backup-test: $(OUT)/ridstore-tool $(OUT)/backend-test
	python3 tests/backup.py $(OUT)

.PHONY: upgrade-test
upgrade-test:
	python3 tests/upgrade.py

# No engine, transaction, API or segment objects in the isolated Mapping test.
.PHONY: mapping-test mapping-only
MAP_RECORDS ?= 1000000
$(OUT)/mapping-only: tests/mapping_only.c $(MAP_SRC:src/%.c=$(OUT)/obj/%.o)
	$(CC) $(CPPFLAGS) $(CFLAGS) $^ -o $@
mapping-test: MAP_COUNT = 8192
mapping-only: MAP_COUNT = $(MAP_RECORDS)
mapping-test mapping-only: $(OUT)/mapping-only
	@python3 -c 'import subprocess,sys,tempfile; d=tempfile.TemporaryDirectory(); subprocess.run([sys.argv[1],d.name,sys.argv[2]],check=True)' "$(abspath $<)" "$(MAP_COUNT)"
check: mapping-test

.PHONY: writer-matrix writer-profile
$(OUT)/writer-matrix: tests/writer_matrix.c $(OUT)/libridstore.a tests/live_count.h
	$(CC) $(CPPFLAGS) $(CFLAGS) $< $(OUT)/libridstore.a -o $@
$(OUT)/writer-profile: tests/writer_matrix.c tests/writer_probe.h $(SRC) $(HEADERS) | $(OUT)
	$(CC) $(CPPFLAGS) $(CFLAGS) -DRS_TESTING -include tests/writer_probe.h $(SRC) $< -o $@
writer-matrix: $(OUT)/writer-matrix
writer-profile: $(OUT)/writer-profile
writer-matrix writer-profile:
	@python3 tools/writer_matrix.py ./$(OUT)/$@ $(MAPPING) $(WRITER_ARGS)

.PHONY: writer-smoke
writer-smoke: $(OUT)/writer-matrix $(OUT)/writer-profile
	@for mode in matrix profile; do python3 tools/writer_matrix.py ./$(OUT)/writer-$$mode $(MAPPING) --work insert overwrite striped mixed --bytes 64 --threads 4 --batch 10 --vector 3 --commits 32 --queue-bytes 312 0 >/dev/null || exit 1; done
	@for mode in matrix profile; do python3 tools/writer_matrix.py ./$(OUT)/writer-$$mode $(MAPPING) --work overwrite insert --bytes 64 --threads 4 --batch 1 10 --commits 76 --depth 8 --combined --queue-bytes 104 >/dev/null || exit 1; done
	@python3 tools/writer_matrix.py ./$(OUT)/writer-matrix $(MAPPING) --work overwrite insert --bytes 64 --threads 4 --batch 1 --commits 76 --depth 1 8 --queue-bytes 512 >/dev/null
	@for mode in matrix profile; do python3 tools/writer_matrix.py ./$(OUT)/writer-$$mode $(MAPPING) --work insert overwrite striped mixed --bytes 64 --threads 4 --batch 10 --commits 32 --queue-bytes 512 0 >/dev/null || exit 1; done
	@echo "PASS Writer matrix and profile"
check: writer-smoke

.PHONY: mapping-matrix mapping-smoke
$(OUT)/mapping-matrix: tests/mapping_matrix.c $(MAP_SRC) $(HEADERS) | $(OUT)
	$(CC) $(CPPFLAGS) $(CFLAGS) -DRS_TESTING $(MAP_SRC) $< -o $@
mapping-matrix: $(OUT)/mapping-matrix
	@python3 tools/mapping_matrix.py "$(abspath $<)" $(MAP_ARGS)
mapping-smoke: $(OUT)/mapping-matrix
	@python3 tools/mapping_matrix.py "$(abspath $<)" --records 8192 --ops 4096 --threads 1 4 --cache 0 1 --write 0 10 50 100 >/dev/null
check: mapping-smoke

# Run the same boundary cases with the regular build and both sanitizers.
.PHONY: lifecycle lifecycle-asan lifecycle-tsan channel-tsan
check: lifecycle
sanitize: lifecycle-asan
tsan: lifecycle-tsan channel-tsan
LIFECYCLE_FLAGS = -DRS_TESTING -DRIDSTORE_SEGMENT_SIZE=1024 -DRIDSTORE_MAX_RECORD_SIZE=256 -DRIDSTORE_MAX_BATCH_MUTATIONS=8 -DRIDSTORE_DELTA_LIMIT=16
$(OUT)/lifecycle-asan: INSTRUMENT = -O1 -fsanitize=address,undefined -fno-sanitize-recover=all
$(OUT)/lifecycle-tsan: INSTRUMENT = -O1 -fsanitize=thread
$(OUT)/lifecycle $(OUT)/lifecycle-asan $(OUT)/lifecycle-tsan: tests/lifecycle.c $(SRC) $(HEADERS) | $(OUT)
	$(CC) $(CPPFLAGS) $(CFLAGS) $(LIFECYCLE_FLAGS) $(INSTRUMENT) $(SRC) $< -o $@
lifecycle lifecycle-asan lifecycle-tsan: %: $(OUT)/% $(OUT)/ridstore-tool
	@python3 -c 'import subprocess,tempfile; d=tempfile.TemporaryDirectory(); subprocess.run(["./$<",d.name,"$(abspath $(OUT)/ridstore-tool)"],check=True)'
$(OUT)/channel-tsan: tests/channel.c $(SRC) $(HEADERS) | $(OUT)
	$(CC) $(CPPFLAGS) $(CFLAGS) -DRS_TESTING -DRIDSTORE_MAX_RECORD_SIZE=65536 -O1 -fsanitize=thread $(SRC) $< -o $@
channel-tsan: $(OUT)/channel-tsan
	@python3 -c 'import subprocess,tempfile; d=tempfile.TemporaryDirectory(); subprocess.run(["./$<",d.name+"/db"],check=True)'
