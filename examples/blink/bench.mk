include Makefile
.PHONY: bench
$(OUT)/bench: bench.c blink.c blink.h lib
	$(CC) $(FLAGS) -I$(ROOT)/include bench.c blink.c $(OUT)/lib/libridstore.a -o $@
bench: $(OUT)/bench
	@python3 -c 'import subprocess,tempfile; d=tempfile.TemporaryDirectory(); subprocess.run(["$(abspath $<)", d.name+"/db"],check=True)'
