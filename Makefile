CC = gcc
CFLAGS = -Wall -g -pthread
LDFLAGS = -pthread

# Library name
LIB = libksocket.a

# Object files
LIBOBJS = ksocket.o
INITOBJS = initksocket.o
USER1OBJS = user1.o
USER2OBJS = user2.o

# Executables
INIT = initksocket
USER1 = user1
USER2 = user2

# Default target
all: $(LIB) $(INIT) $(USER1) $(USER2)

# Create static library
$(LIB): $(LIBOBJS)
	ar rcs $@ $^

# Build init program
$(INIT): $(INITOBJS) $(LIB)
	$(CC) $(CFLAGS) -o $@ $(INITOBJS) -L. -lksocket $(LDFLAGS)

# Build user programs
$(USER1): $(USER1OBJS) $(LIB)
	$(CC) $(CFLAGS) -o $@ $(USER1OBJS) -L. -lksocket $(LDFLAGS)

$(USER2): $(USER2OBJS) $(LIB)
	$(CC) $(CFLAGS) -o $@ $(USER2OBJS) -L. -lksocket $(LDFLAGS)

# Object file compilation rules
%.o: %.c
	$(CC) $(CFLAGS) -c $<

# Clean target
clean:
	rm -f *.o $(LIB) $(INIT) $(USER1) $(USER2)

# Generate test file
testfile:
	dd if=/dev/urandom of=testfile.txt bs=1K count=100

# Run targets
run-init:
	./$(INIT)

run-test: testfile
	@echo "Cleaning up stale processes and shared memory so this run starts fresh..."
	-pkill -9 -f '\./$(INIT)$$' 2>/dev/null; \
	pkill -9 -f '\./$(USER1)$$' 2>/dev/null; \
	pkill -9 -f '\./$(USER2)$$' 2>/dev/null; \
	sleep 1; \
	SHMID=$$(ipcs -m 2>/dev/null | awk '$$1 == "0x00003039" {print $$2}'); \
	if [ -n "$$SHMID" ]; then ipcrm -m "$$SHMID" 2>/dev/null; fi; \
	rm -f /tmp/ktp_control.sock
	./$(INIT) > initksocket.log 2>&1 & \
	sleep 2; \
	./$(USER2) 127.0.0.1 8002 127.0.0.1 8001 received_file.txt > user2.log 2>&1 & \
	sleep 3; \
	./$(USER1) 127.0.0.1 8001 127.0.0.1 8002 testfile.txt; \
	echo "user1 finished; waiting up to 35s for user2's idle-exit..."; \
	for i in $$(seq 1 35); do \
		pgrep -f '\./$(USER2)$$' > /dev/null 2>&1 || break; \
		sleep 1; \
	done; \
	pkill -9 -f '\./$(INIT)$$' 2>/dev/null; \
	pkill -9 -f '\./$(USER2)$$' 2>/dev/null; \
	echo "== Result =="; \
	cmp testfile.txt received_file.txt && echo "PASS: files are byte-identical" || echo "FAIL: files differ"

.PHONY: all clean testfile run-init run-test