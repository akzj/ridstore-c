CC ?= cc
CPPFLAGS += -Iinclude -Isrc -D_POSIX_C_SOURCE=200809L -D_DARWIN_C_SOURCE -D_DEFAULT_SOURCE
CFLAGS ?= -O2 -g
CFLAGS += -pthread -std=c17 -Wall -Wextra -Wpedantic -Werror
SRC = src/codec.c src/log.c src/store.c src/snapshot.c
OBJ = $(SRC:src/%.c=build/%.o)
HEADERS = include/ridstore.h src/internal.h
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
