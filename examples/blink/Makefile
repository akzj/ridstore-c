ROOT := ../..
MAPPING ?= snapshot
DIR := build/blink/$(MAPPING)
OUT := $(ROOT)/$(DIR)
CC ?= cc
FLAGS := -std=c17 -pthread -Wall -Wextra -Wpedantic -Werror -O2 -g
SMALL := -DRIDSTORE_SEGMENT_SIZE=131072 -DRIDSTORE_MAX_RECORD_SIZE=4096
ifeq ($(SAN),asan)
FLAGS += -O1 -fsanitize=address,undefined -fno-sanitize-recover=all
else ifeq ($(SAN),tsan)
FLAGS += -O1 -fsanitize=thread
endif
TEST := test$(if $(SAN),-$(SAN))
TEST_LIB := $(DIR)/$(TEST)-lib-128k
.PHONY: all check test lib test-lib

all: $(OUT)/blink

lib:
	$(MAKE) -C $(ROOT) MAPPING=$(MAPPING) OUT=$(DIR)/lib $(DIR)/lib/libridstore.a

$(OUT)/blink: main.c blink.c blink.h lib
	$(CC) $(FLAGS) -I$(ROOT)/include main.c blink.c $(OUT)/lib/libridstore.a -o $@

# Small segments and instrumented builds never replace the application library.
test-lib:
	$(MAKE) -C $(ROOT) MAPPING=$(MAPPING) OUT=$(TEST_LIB) CPPFLAGS="$(SMALL)" \
	    CFLAGS="$(FLAGS)" $(TEST_LIB)/libridstore.a

$(OUT)/$(TEST): test.c blink.c blink.h test-lib
	$(CC) $(FLAGS) -I$(ROOT)/include $(SMALL) -DBLINK_TEST test.c blink.c \
	    $(ROOT)/$(TEST_LIB)/libridstore.a -o $@

test: $(OUT)/$(TEST)
	@python3 -c 'import subprocess,tempfile; d=tempfile.TemporaryDirectory(); subprocess.run(["$(abspath $<)",d.name,"$(MAPPING)"],check=True,timeout=120)'

check:
	@for m in snapshot radix lsm; do $(MAKE) MAPPING=$$m test || exit 1; done
