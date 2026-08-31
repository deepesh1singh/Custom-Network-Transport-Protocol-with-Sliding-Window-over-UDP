#!/bin/bash
# Self-contained KTP demo runner. Run this as ONE command in ONE terminal.
# It cleans up stale state, verifies initksocket actually came up (shared
# memory segment exists) before proceeding, and captures every process's
# output to its own log file so nothing gets lost or overwritten.

set -u
cd "$(dirname "$0")"

echo "== Cleaning up any stale processes and shared memory =="
echo "Working directory: $(pwd)"
pkill -9 -f './initksocket' 2>/dev/null
pkill -9 -f './user1' 2>/dev/null
pkill -9 -f './user2' 2>/dev/null
sleep 1

# Force-remove any leftover SysV shared memory segment for key 12345
# (SHM_KEY in ksocket.h), so initksocket starts from a clean slate.
SHMID=$(ipcs -m | awk '$1 == "0x00003039" {print $2}')
if [ -n "${SHMID:-}" ]; then
    echo "Removing stale shm segment shmid=$SHMID"
    ipcrm -m "$SHMID" 2>/dev/null
fi
rm -f /tmp/ktp_control.sock
rm -f initksocket.log user1.log user2.log received_file.txt

echo "== Generating test file =="
dd if=/dev/urandom of=testfile.txt bs=1K count=100 status=none
echo "testfile.txt: $(wc -c < testfile.txt) bytes"

echo "== Starting initksocket =="
./initksocket > initksocket.log 2>&1 &
INIT_PID=$!
sleep 2

# Verify it's actually alive AND that shared memory really exists before
# proceeding.
if ! kill -0 "$INIT_PID" 2>/dev/null; then
    echo "FATAL: initksocket died immediately. Contents of initksocket.log:"
    cat initksocket.log
    exit 1
fi
if ! ipcs -m | grep -q "0x00003039"; then
    echo "FATAL: initksocket is running (pid $INIT_PID) but shared memory"
    echo "segment 0x00003039 does not exist. Contents of initksocket.log:"
    cat initksocket.log
    kill -9 "$INIT_PID" 2>/dev/null
    exit 1
fi
echo "initksocket alive (pid $INIT_PID), shared memory confirmed present."

echo "== Starting user2 (receiver) =="
./user2 127.0.0.1 8002 127.0.0.1 8001 received_file.txt > user2.log 2>&1 &
U2_PID=$!
sleep 2
if ! kill -0 "$U2_PID" 2>/dev/null; then
    echo "FATAL: user2 died immediately. Contents of user2.log:"
    cat user2.log
    kill -9 "$INIT_PID" 2>/dev/null
    exit 1
fi
echo "user2 alive (pid $U2_PID)."

echo "== Starting user1 (sender) -- this will block until it finishes =="
echo "   (at default T=5s, p=0.1 this typically takes 1-3 minutes for a 100KB file;"
echo "    user1 now waits for every message to be acknowledged before closing)"
./user1 127.0.0.1 8001 127.0.0.1 8002 testfile.txt > user1.log 2>&1
echo "user1 exited with code $?"

echo "== Waiting up to 90s for user2 to finish draining/idle-exit =="
for i in $(seq 1 45); do
    if ! kill -0 "$U2_PID" 2>/dev/null; then
        echo "user2 exited on its own after ~$((i*2))s"
        break
    fi
    sleep 2
done
kill -9 "$U2_PID" 2>/dev/null
kill -9 "$INIT_PID" 2>/dev/null
sleep 1

echo ""
echo "======================= RESULT ======================="
if diff -q testfile.txt received_file.txt > /dev/null 2>&1; then
    echo "PASS: received_file.txt is byte-identical to testfile.txt"
else
    echo "FAIL: files differ or received_file.txt is missing"
    ls -la testfile.txt received_file.txt 2>&1
fi
echo "========================================================"
echo ""
echo "Logs written: initksocket.log  user1.log  user2.log"
