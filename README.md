# KTP KSocket

## Project name
**KTP KSocket**

## Overview
This project implements a simple **KTP (Kolkata Transport Protocol)** style reliable messaging layer over **UDP**, exposed via a small socket-like API (`k_socket`, `k_bind`, `k_sendto`, `k_recvfrom`, `k_close`).

The design uses a background service (`initksocket`) that maintains KTP socket state in **System V shared memory** and runs:
- A **receiver thread** to process incoming UDP packets (DATA/ACK)
- A **sender thread** to handle window-based sending and retransmissions
- A **garbage collector** process to clean up sockets from dead processes

A simple demo transfers a file from `user1` (sender) to `user2` (receiver) using the KTP API.

See `documentation.txt` for the data structure/function reference and the required table of average transmissions per message across p = 0.05 to 0.5.

## Key features
- Sliding-window send/receive buffers (`MAX_WINDOW_SIZE`)
- 8-bit sequence numbers (`MAX_SEQ_NUM`)
- ACK-based reliability + timeout retransmissions (`T` seconds)
- Simulated packet loss (`P` probability)
- Real out-of-order buffering and duplicate detection at the receiver
- Drain-before-close: the sender waits for genuine end-to-end acknowledgement of every message (via `k_pending()`) before closing, so a transfer can't be silently truncated by closing too early
- Per-socket transmission statistics via `k_get_stats()` (used to compute "average transmissions per message" for the table in `documentation.txt`)

## Requirements
- Linux environment (or **WSL** on Windows)
- `gcc`, `make`, `pthread`

## Build
```bash
make
```

This produces:
- `libksocket.a` (static library)
- `initksocket` (background KTP service)
- `user1` (file sender)
- `user2` (file receiver)

## Run (local demo)
1) Start the KTP service (keep it running):
```bash
./initksocket
```

2) In another terminal, start the receiver:
```bash
./user2 127.0.0.1 8002 127.0.0.1 8001 received_file.txt
```

3) In another terminal, start the sender:
```bash
./user1 127.0.0.1 8001 127.0.0.1 8002 testfile.txt
```
`user1` prints live progress while sending, then waits for every message to actually be acknowledged (not just queued) before closing its socket -- this is what guarantees the transfer is complete and reliable, so it's expected for this step to keep running for anywhere from several seconds to a couple of minutes depending on `T` and `P`. `user2` finishes on its own about 30 seconds after the last byte arrives.

## Makefile shortcuts
- Build everything:
```bash
make
```

- Clean outputs:
```bash
make clean
```

- Generate a random test file (Linux):
```bash
make testfile
```

- Run the demo (generates testfile, runs receiver+sender):
```bash
make run-test
```

## Important files
- `ksocket.h`
  - Public API + protocol constants (DATA/ACK, window sizes, timeout `T`, drop prob `P`).
- `ksocket.c`
  - KTP socket API implementation (client-side wrapper over shared memory + UDP).
- `initksocket.c`
  - KTP service: shared memory init, sender/receiver threads, garbage collector.
- `user1.c`
  - Sender app: reads a file and sends chunks using `k_sendto`.
- `user2.c`
  - Receiver app: receives chunks using `k_recvfrom` and writes to a file.
- `run_demo.sh`
  - Self-contained script that cleans up stale state, builds nothing itself (run `make` first), and runs a full `initksocket` + `user2` + `user1` demo in one go, verifying success with a byte-for-byte comparison at the end.
- `documentation.txt`
  - Data structure/function reference and the required p-sweep table (see above).

## Notes
- This code uses `shmget/shmat`, `fork()`, and POSIX threads, so it is intended for Linux/WSL.
- If you change constants like `T` or `P`, rebuild with `make clean && make`.

## Troubleshooting
If `user1`/`user2` fail immediately with something like `k_socket: failed to create UDP socket via initksocket control channel`, the most common cause is a leftover shared memory segment or control socket from a previous run that was not shut down cleanly (e.g. killed with `kill -9` instead of `Ctrl-C`, which bypasses `initksocket`'s own cleanup handler). Clear this before starting again:
```bash
# Stop any leftover processes
pkill -9 -f './initksocket'
pkill -9 -f './user1'
pkill -9 -f './user2'

# Remove the leftover shared memory segment (key 0x00003039 / 12345 = SHM_KEY in ksocket.h)
ipcs -m                                   # find the shmid for key 0x00003039, if any
ipcrm -m <shmid>                          # remove it

# Remove the leftover control socket
rm -f /tmp/ktp_control.sock
```
`run_demo.sh` performs all of the above automatically before starting a fresh run, and also checks that `initksocket`'s shared memory segment actually came up before proceeding.

Always shut `initksocket` down with `Ctrl-C` (SIGINT) rather than `kill -9` when you can, so its own cleanup handler runs and this manual cleanup isn't needed for the next run.
