// Assignment 4 Submission
// Name: Deepesh
// Roll number: 22CS30020

#include "ksocket.h"
#include <stdarg.h>
#include <sys/wait.h>

static KTPSocket* shared_memory = NULL;
static volatile int running = 1;
static int shmid;
static int control_fd = -1;
// Bug fix: needs to be visible to cleanup_handler() (see below) so the
// signal path can also terminate the GC child, not just the normal
// end-of-main path. Signal handlers can only safely modify sig_atomic_t
// (or plain int, in practice, for a simple assignment/read like this).
static volatile pid_t gc_child_pid = -1;

void* receiver_thread(void* arg);
void* sender_thread(void* arg);
void* control_thread(void* arg);
void  cleanup_handler(int signo);
void  init_shared_memory(void);
void  garbage_collector(void);
void  log_message(const char* format, ...);

int main() {
    signal(SIGINT, cleanup_handler);
    signal(SIGTERM, cleanup_handler);
    signal(SIGPIPE, SIG_IGN); // a peer closing the control socket early shouldn't kill us

    log_message("KTP Socket Service Initializing...\n");

    init_shared_memory();
    log_message("Shared Memory Initialized\n");

    for (int i = 0; i < MAX_KTP_SOCKETS; i++) {
        shared_memory[i].is_free = 1;
        shared_memory[i].udp_sock = -1;
        pthread_mutexattr_t attr;
        pthread_mutexattr_init(&attr);
        pthread_mutexattr_setpshared(&attr, PTHREAD_PROCESS_SHARED);
        pthread_mutex_init(&shared_memory[i].lock, &attr);
        pthread_mutexattr_destroy(&attr);
    }

    pthread_t ctrl_thread, r_thread, s_thread;
    pthread_create(&ctrl_thread, NULL, control_thread, NULL);
    log_message("Control Channel Thread Started\n");

    pthread_create(&r_thread, NULL, receiver_thread, NULL);
    log_message("Receiver Thread (R) Started\n");

    pthread_create(&s_thread, NULL, sender_thread, NULL);
    log_message("Sender Thread (S) Started\n");

    pid_t gc_pid = fork();
    if (gc_pid == 0) {
        // Bug fix: fork() duplicates the parent's signal handlers too, so
        // without this, SIGINT/SIGTERM delivered to the process group (e.g.
        // Ctrl-C in the terminal, or `timeout` sending SIGTERM) triggers
        // cleanup_handler() in BOTH this child and the parent at once --
        // both then race to shmdt/shmctl(IPC_RMID) the same shared memory
        // segment and pthread_mutex_destroy the same mutexes, which is
        // undefined behaviour and exactly what the doubled "Cleanup signal
        // received" / "KTP Socket Service terminated" log lines in this
        // repo's own committed initksocket.log were showing. The child does
        // not own the shared memory segment or the control socket (the
        // parent created both and is responsible for tearing them down);
        // it should just exit plainly on these signals.
        signal(SIGINT, SIG_DFL);
        signal(SIGTERM, SIG_DFL);
        log_message("Garbage Collector Started\n");
        garbage_collector();
        exit(0);
    } else if (gc_pid < 0) {
        log_message("Failed to start Garbage Collector: %s\n", strerror(errno));
    } else {
        gc_child_pid = gc_pid; // visible to cleanup_handler(), see its use below
    }

    log_message("Waiting for connections...\n");

    pthread_join(ctrl_thread, NULL);
    pthread_join(r_thread, NULL);
    pthread_join(s_thread, NULL);
    return 0;
}

void init_shared_memory(void) {
    shmid = shmget(SHM_KEY, 0, 0);
    if (shmid >= 0) {
        shmctl(shmid, IPC_RMID, NULL);
    }

    shmid = shmget(SHM_KEY, sizeof(KTPSocket) * MAX_KTP_SOCKETS, IPC_CREAT | 0666);
    if (shmid < 0) {
        log_message("shmget failed: %s\n", strerror(errno));
        exit(1);
    }

    shared_memory = (KTPSocket*)shmat(shmid, NULL, 0);
    if (shared_memory == (void*)-1) {
        log_message("shmat failed: %s\n", strerror(errno));
        exit(1);
    }

    memset(shared_memory, 0, sizeof(KTPSocket) * MAX_KTP_SOCKETS);
}

// ============================================================
// Control channel: services CTRL_REQ_CREATE / CTRL_REQ_BIND from
// k_socket()/k_bind() running in user processes. This is where the
// real UDP socket for each KTP slot is created and bound — always
// inside THIS process, so that receiver_thread/sender_thread below
// (which also run in this process) can legally use the resulting fd.
// ============================================================
void* control_thread(void* arg) {
    (void)arg;
    unlink(KTP_CONTROL_SOCK_PATH);

    control_fd = socket(AF_UNIX, SOCK_STREAM, 0);
    if (control_fd < 0) {
        log_message("control_thread: socket() failed: %s\n", strerror(errno));
        return NULL;
    }

    struct sockaddr_un addr;
    memset(&addr, 0, sizeof(addr));
    addr.sun_family = AF_UNIX;
    strncpy(addr.sun_path, KTP_CONTROL_SOCK_PATH, sizeof(addr.sun_path) - 1);

    if (bind(control_fd, (struct sockaddr*)&addr, sizeof(addr)) < 0) {
        log_message("control_thread: bind() failed: %s\n", strerror(errno));
        return NULL;
    }
    if (listen(control_fd, 16) < 0) {
        log_message("control_thread: listen() failed: %s\n", strerror(errno));
        return NULL;
    }

    while (running) {
        fd_set rfds;
        FD_ZERO(&rfds);
        FD_SET(control_fd, &rfds);
        struct timeval tv = {0, 300000}; // 300ms, so `running` is re-checked promptly on shutdown
        int r = select(control_fd + 1, &rfds, NULL, NULL, &tv);
        if (r <= 0) continue;

        int cs = accept(control_fd, NULL, NULL);
        if (cs < 0) continue;

        CtrlRequest req;
        CtrlResponse resp = {0};
        ssize_t n = read(cs, &req, sizeof(req));
        if (n != (ssize_t)sizeof(req) || req.slot < 0 || req.slot >= MAX_KTP_SOCKETS) {
            resp.ok = 0;
            write(cs, &resp, sizeof(resp));
            close(cs);
            continue;
        }

        KTPSocket* sock = &shared_memory[req.slot];
        pthread_mutex_lock(&sock->lock);

        if (req.req_type == CTRL_REQ_CREATE) {
            if (sock->udp_sock >= 0) {
                close(sock->udp_sock); // slot reused after k_close(); drop the stale fd first
            }
            int fd = socket(AF_INET, SOCK_DGRAM, 0);
            if (fd >= 0) {
                int reuse = 1;
                setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &reuse, sizeof(reuse));
                int flags = fcntl(fd, F_GETFL, 0);
                fcntl(fd, F_SETFL, flags | O_NONBLOCK);
                sock->udp_sock = fd;
                resp.ok = 1;
                log_message("Control: created UDP socket for slot %d (fd=%d, owned by initksocket)\n", req.slot, fd);
            } else {
                resp.ok = 0;
                log_message("Control: socket() failed for slot %d: %s\n", req.slot, strerror(errno));
            }
        } else if (req.req_type == CTRL_REQ_BIND) {
            if (sock->udp_sock < 0) {
                resp.ok = 0;
            } else {
                struct sockaddr_in local;
                memset(&local, 0, sizeof(local));
                local.sin_family = AF_INET;
                local.sin_port = htons(req.port);
                if (inet_pton(AF_INET, req.ip, &local.sin_addr) <= 0) {
                    resp.ok = 0;
                } else if (bind(sock->udp_sock, (struct sockaddr*)&local, sizeof(local)) == 0) {
                    resp.ok = 1;
                    log_message("Control: bound slot %d's UDP socket to %s:%d\n", req.slot, req.ip, req.port);
                } else {
                    resp.ok = 0;
                    log_message("Control: bind() failed for slot %d: %s\n", req.slot, strerror(errno));
                }
            }
        } else {
            resp.ok = 0;
        }

        pthread_mutex_unlock(&sock->lock);
        write(cs, &resp, sizeof(resp));
        close(cs);
    }

    close(control_fd);
    unlink(KTP_CONTROL_SOCK_PATH);
    return NULL;
}

// ------------------------------------------------------------
// Helpers for the out-of-order holding area and duplicate check.
// Caller must already hold sock->lock.
// ------------------------------------------------------------

// Moves any now-contiguous messages out of the ooo holding area into
// recv_buffer, advancing last_in_order_seq as far as the buffered run
// permits. Returns the number of messages delivered this call.
static int drain_ooo_into_recv(KTPSocket* sock) {
    int delivered = 0;
    while (sock->recv_buffer_count < MAX_WINDOW_SIZE) {
        uint8_t want = (sock->last_in_order_seq + 1) % MAX_SEQ_NUM;
        int found = -1;
        for (int k = 0; k < MAX_WINDOW_SIZE; k++) {
            if (sock->ooo_valid[k] && sock->ooo_seq[k] == want) { found = k; break; }
        }
        if (found < 0) break;

        memcpy(sock->recv_buffer[sock->recv_write_idx], sock->ooo_buffer[found], MSG_SIZE);
        sock->recv_len[sock->recv_write_idx] = sock->ooo_len[found];
        sock->recv_write_idx = (sock->recv_write_idx + 1) % MAX_WINDOW_SIZE;
        sock->recv_buffer_count++;
        sock->ooo_valid[found] = 0;
        sock->last_in_order_seq = want;
        delivered++;
    }
    return delivered;
}

static void send_ack(KTPSocket* sock, uint8_t seq, struct sockaddr_in* to, socklen_t to_len) {
    uint8_t free_space = (uint8_t)(MAX_WINDOW_SIZE - sock->recv_buffer_count);
    KTPHeader ack = { ACK_MSG, seq, free_space, 0 };
    sendto(sock->udp_sock, &ack, sizeof(ack), 0, (struct sockaddr*)to, to_len);
    sock->last_ack_rwnd = free_space;
    if (free_space == 0) {
        sock->nospace_flag = 1;
    }
}

void* receiver_thread(void* arg) {
    (void)arg;
    while (running) {
        fd_set readfds;
        FD_ZERO(&readfds);
        int max_fd = -1;
        int active_sockets[MAX_KTP_SOCKETS];
        int num_active = 0;

        for (int i = 0; i < MAX_KTP_SOCKETS; i++) {
            pthread_mutex_lock(&shared_memory[i].lock);
            KTPSocket* sock = &shared_memory[i];
            if (!sock->is_free && !sock->closing && sock->is_initialized && sock->udp_sock >= 0) {
                FD_SET(sock->udp_sock, &readfds);
                if (sock->udp_sock > max_fd) max_fd = sock->udp_sock;
                active_sockets[num_active++] = i;
            }
            pthread_mutex_unlock(&shared_memory[i].lock);
        }

        if (max_fd < 0) {
            usleep(50000); // 50ms: also the cadence at which a brand-new KTP socket gets picked up
            continue;
        }

        struct timeval tv = {0, 200000}; // 200ms select timeout, per spec: used to notice new sockets AND nospace recovery
        int ready = select(max_fd + 1, &readfds, NULL, NULL, &tv);

        if (ready < 0) {
            if (errno == EBADF) {
                usleep(50000); // a socket was likely just closed elsewhere; rebuild fd_set next loop
            } else {
                log_message("Select error: %s\n", strerror(errno));
                usleep(50000);
            }
            continue;
        }

        // ---- Spec (page 4): on a select() timeout, check nospace_flag ----
        // "checks whether the flag nospace was set but now there is space
        // available in the receive buffer. In that case, it sends a
        // duplicate ACK with the last acknowledged sequence number but with
        // the updated rwnd size, and resets the flag."
        //
        // The subtlety the assignment hints at ("there might be a problem
        // here") has two parts, both handled below:
        //
        //  (a) If we only check this on ready==0 (pure timeout), we can
        //      starve it forever on a busy link where select() keeps
        //      returning >0 for OTHER sockets before this one gets a
        //      chance. Fixed by checking every active socket on every loop
        //      iteration, not only when ready==0.
        //
        //  (b) The recovery duplicate ACK travels over the same simulated
        //      lossy link as everything else (dropMessage() applies to it
        //      too, since it is itself just a received-then-processed
        //      packet on the wire). If we clear nospace_flag as soon as we
        //      SEND the recovery ACK, and that ACK is dropped in transit,
        //      the sender never finds out its window reopened and the
        //      transfer deadlocks permanently. Fixed by only clearing the
        //      flag once we see a fresh DATA message arrive afterwards
        //      (proof the sender actually resumed) -- until then we keep
        //      re-sending the recovery ACK, throttled to once per timeout
        //      tick (~200ms) so it isn't a busy-loop.
        for (int j = 0; j < num_active; j++) {
            int i = active_sockets[j];
            pthread_mutex_lock(&shared_memory[i].lock);
            KTPSocket* sock = &shared_memory[i];
            time_t now2 = time(NULL);
            if (!sock->is_free && !sock->closing && sock->nospace_flag &&
                (now2 - sock->last_nospace_ack_time) >= 1) { // throttle: at most once/second, regardless of select() wakeup rate
                // NOTE: previously also required recv_buffer_count <
                // MAX_WINDOW_SIZE here, which meant this recovery ACK could
                // only ever fire once a slot was ALREADY free. If nothing is
                // draining recv_buffer (e.g. the peer app isn't calling
                // k_recvfrom fast enough, or at all for a while), that
                // condition can never become true, so the sender is never
                // re-told the current rwnd -- permanent deadlock. Removed:
                // send_ack() below always reports the CURRENT free space
                // (possibly still 0), which is honest either way and lets
                // the sender find out the instant real room opens up,
                // instead of the receiver silently waiting for room first.
                send_ack(sock, sock->last_in_order_seq, &sock->dst_addr, sizeof(sock->dst_addr));
                sock->last_nospace_ack_time = now2;
                // NOTE: nospace_flag is intentionally left set here. It is
                // only cleared once DATA_MSG processing (below) observes
                // last_sent-side progress, i.e. when the next in-order DATA
                // arrives -- see the "sock->nospace_flag = 0" in the
                // DATA_MSG in-order branch. That is the earliest point we
                // have real evidence this recovery ACK got through.
                sock->total_dup_acks_sent++;
                log_message("Socket %d: nospace still set, sent recovery duplicate ACK (rwnd=%d)\n",
                            i, MAX_WINDOW_SIZE - sock->recv_buffer_count);
            }
            pthread_mutex_unlock(&shared_memory[i].lock);
        }

        if (ready == 0) continue; // pure timeout, nothing to read this round

        for (int j = 0; j < num_active; j++) {
            int i = active_sockets[j];
            pthread_mutex_lock(&shared_memory[i].lock);
            KTPSocket* sock = &shared_memory[i];

            if (sock->is_free || sock->closing || !sock->is_initialized || sock->udp_sock < 0) {
                pthread_mutex_unlock(&sock->lock);
                continue;
            }

            if (!FD_ISSET(sock->udp_sock, &readfds)) {
                pthread_mutex_unlock(&sock->lock);
                continue;
            }

            char buffer[MSG_SIZE + sizeof(KTPHeader)];
            struct sockaddr_in sender_addr;
            socklen_t addr_len = sizeof(sender_addr);

            ssize_t recv_len = recvfrom(sock->udp_sock, buffer, sizeof(buffer), 0,
                                         (struct sockaddr*)&sender_addr, &addr_len);

            if (recv_len > 0) {
                // Spec: dropMessage() is called on EVERY received message,
                // data or ack, before any further processing.
                if (dropMessage(P)) {
                    log_message("Socket %d: dropMessage() simulated loss of a received packet\n", i);
                    pthread_mutex_unlock(&sock->lock);
                    continue;
                }

                if ((size_t)recv_len < sizeof(KTPHeader)) {
                    pthread_mutex_unlock(&sock->lock);
                    continue; // malformed / too short to contain a header
                }

                KTPHeader header;
                memcpy(&header, buffer, sizeof(KTPHeader));

                if (header.type == DATA_MSG) {
                    uint8_t expected = (sock->last_in_order_seq + 1) % MAX_SEQ_NUM;

                    // Duplicate: already delivered in-order, or already sitting
                    // in the ooo holding area.
                    int is_dup = 0;
                    // "already delivered" means its seq is not ahead of last_in_order_seq
                    // (accounting for wraparound: only treat it as old if it's within
                    // the trailing half of the sequence space relative to expected).
                    uint8_t diff_from_expected = (uint8_t)(header.seq_num - expected);
                    int already_delivered = (header.seq_num == sock->last_in_order_seq) ||
                                             (diff_from_expected >= MAX_WINDOW_SIZE);
                    if (already_delivered) {
                        is_dup = 1;
                    }
                    int in_ooo = 0;
                    for (int k = 0; !is_dup && k < MAX_WINDOW_SIZE; k++) {
                        if (sock->ooo_valid[k] && sock->ooo_seq[k] == header.seq_num) { is_dup = 1; in_ooo = 1; }
                    }

                    if (is_dup) {
                        sock->total_duplicates_dropped++;
                        // Bug fix: a duplicate of an ALREADY-DELIVERED message
                        // is the receiver's only signal that its cumulative ACK
                        // for that seq never reached the sender (send_ack() is
                        // a bare sendto() with no retry of its own, and unlike
                        // the nospace path, this ACK isn't otherwise resent by
                        // anything). Without this, a single lost ACK after an
                        // in-order delivery makes the sender retransmit forever
                        // while the receiver forever drops the "duplicate" --
                        // a permanent deadlock (reproduced: transfer stalled
                        // indefinitely after ACK for seq=91 was dropped in
                        // transit, sender exhausted retries and gave up).
                        // Duplicates still sitting in the ooo buffer were never
                        // ACKed in the first place (spec: no ACK on arrival),
                        // so only resend for the already-delivered case.
                        if (already_delivered && !in_ooo) {
                            send_ack(sock, sock->last_in_order_seq, &sender_addr, addr_len);
                            sock->total_dup_acks_sent++;
                            log_message("Socket %d: dropped duplicate DATA seq=%d, resent ACK for seq=%d (recovers a lost ACK)\n",
                                        i, header.seq_num, sock->last_in_order_seq);
                        } else {
                            log_message("Socket %d: dropped duplicate DATA seq=%d\n", i, header.seq_num);
                        }
                    } else if (header.seq_num == expected) {
                        // In-order: deliver directly, then see if it unblocks
                        // any buffered out-of-order messages right behind it.
                        if (sock->recv_buffer_count < MAX_WINDOW_SIZE) {
                            size_t payload_len = (size_t)recv_len - sizeof(KTPHeader);
                            if (payload_len > MSG_SIZE) payload_len = MSG_SIZE;
                            memcpy(sock->recv_buffer[sock->recv_write_idx], buffer + sizeof(KTPHeader), payload_len);
                            if (payload_len < MSG_SIZE) {
                                memset(sock->recv_buffer[sock->recv_write_idx] + payload_len, 0, MSG_SIZE - payload_len);
                            }
                            sock->recv_len[sock->recv_write_idx] = (int)payload_len;
                            sock->recv_write_idx = (sock->recv_write_idx + 1) % MAX_WINDOW_SIZE;
                            sock->recv_buffer_count++;
                            sock->last_in_order_seq = header.seq_num;
                            sock->total_data_acked++;

                            // Fresh in-order DATA is proof the sender's swnd
                            // is open again, which can only follow a
                            // recovery dup-ACK actually getting through (or
                            // the window never having closed at all). Either
                            // way, the earlier stall condition no longer
                            // applies, so stop the recovery-resend loop.
                            sock->nospace_flag = 0;

                            int more = drain_ooo_into_recv(sock);
                            sock->total_data_acked += more;

                            send_ack(sock, sock->last_in_order_seq, &sender_addr, addr_len);
                            log_message("Socket %d: delivered DATA seq=%d in-order (+%d from ooo buffer), sent ACK\n",
                                        i, header.seq_num, more);
                        } else {
                            // In-order but no room to deliver right now — do not
                            // ACK; nospace_flag/dup-ACK path will recover once
                            // the app drains recv_buffer via k_recvfrom().
                            sock->nospace_flag = 1;
                            log_message("Socket %d: in-order DATA seq=%d arrived but recv buffer full, no ACK sent\n",
                                        i, header.seq_num);
                        }
                    } else {
                        // Genuinely out-of-order but within the receive window:
                        // spec says buffer it, do NOT ack it.
                        int slot = -1;
                        for (int k = 0; k < MAX_WINDOW_SIZE; k++) {
                            if (!sock->ooo_valid[k]) { slot = k; break; }
                        }
                        if (slot >= 0 && (sock->recv_buffer_count + 1) < MAX_WINDOW_SIZE) {
                            size_t payload_len = (size_t)recv_len - sizeof(KTPHeader);
                            if (payload_len > MSG_SIZE) payload_len = MSG_SIZE;
                            memcpy(sock->ooo_buffer[slot], buffer + sizeof(KTPHeader), payload_len);
                            sock->ooo_seq[slot] = header.seq_num;
                            sock->ooo_valid[slot] = 1;
                            sock->ooo_len[slot] = (int)payload_len;
                            sock->total_ooo_buffered++;
                            log_message("Socket %d: buffered out-of-order DATA seq=%d (expected %d), no ACK sent\n",
                                        i, header.seq_num, expected);
                        } else {
                            log_message("Socket %d: out-of-order DATA seq=%d dropped, no ooo space\n", i, header.seq_num);
                        }
                    }
                } else if (header.type == ACK_MSG) {
                    log_message("Socket %d: received ACK up to seq=%d, rwnd=%d\n", i, header.seq_num, header.rwnd);

                    // Cumulative ACK: remove every in-flight swnd entry whose
                    // seq_num is <= header.seq_num, accounting for wraparound
                    // by comparing distance-from-tail rather than raw <=.
                    Window* w = &sock->swnd;
                    int new_head_offset = 0;
                    for (int k = 0; k < w->num_msgs; k++) {
                        // "acked" if this seq_num is not strictly ahead of header.seq_num
                        uint8_t d = (uint8_t)(w->seq_nums[k] - header.seq_num);
                        int acked = (w->seq_nums[k] == header.seq_num) || (d > (uint8_t)(256 - MAX_WINDOW_SIZE));
                        if (acked) {
                            new_head_offset = k + 1;
                        } else {
                            break; // seq_nums[] is kept in send order, so the first un-acked entry ends the run
                        }
                    }
                    if (new_head_offset > 0) {
                        for (int k = new_head_offset; k < w->num_msgs; k++) {
                            w->seq_nums[k - new_head_offset] = w->seq_nums[k];
                            w->send_times[k - new_head_offset] = w->send_times[k];
                        }
                        w->num_msgs -= new_head_offset;

                        // Advance the FIFO read index of the send buffer by
                        // exactly the number of messages just acknowledged,
                        // freeing that space for k_sendto() to reuse.
                        sock->send_read_idx = (sock->send_read_idx + new_head_offset) % SEND_BUFFER_CAPACITY;
                        sock->send_buffer_count -= new_head_offset;
                        if (sock->send_buffer_count < 0) sock->send_buffer_count = 0;
                    }
                    // Piggybacked rwnd always updates swnd's allowed size,
                    // whether or not this ACK advanced the cumulative pointer
                    // (this is exactly how a duplicate ACK re-opens the window
                    // after a nospace condition clears on the receiver side).
                    w->size = header.rwnd;
                }
            } else if (recv_len < 0 && errno != EAGAIN && errno != EWOULDBLOCK) {
                log_message("Socket %d: recvfrom error: %s\n", i, strerror(errno));
            }

            pthread_mutex_unlock(&sock->lock);
        }
    }
    return NULL;
}

void* sender_thread(void* arg) {
    (void)arg;
    while (running) {
        for (int i = 0; i < MAX_KTP_SOCKETS; i++) {
            pthread_mutex_lock(&shared_memory[i].lock);
            KTPSocket* sock = &shared_memory[i];

            if (sock->is_free || sock->closing || !sock->is_initialized || sock->udp_sock < 0) {
                pthread_mutex_unlock(&sock->lock);
                continue;
            }

            time_t now = time(NULL);
            Window* w = &sock->swnd;

            // ---- Retransmit timed-out messages ----
            // Spec: "if the message timeout period (T) is over... it
            // retransmits ALL the messages within the current swnd."
            // We check the oldest (head) message's timestamp; if T has
            // elapsed for it, the whole in-flight window is retransmitted
            // together, matching the spec's go-back-N behaviour.
            if (w->num_msgs > 0 && (now - w->send_times[0]) >= T) {
                for (int k = 0; k < w->num_msgs; k++) {
                    uint8_t seq = w->seq_nums[k];
                    // The message with sequence `seq` lives at a fixed offset
                    // behind send_write_idx: it was the (send_buffer_count -
                    // (num_msgs - k))'th message written relative to the
                    // current read head. Equivalently: send_read_idx + k.
                    int buf_idx = (sock->send_read_idx + k) % SEND_BUFFER_CAPACITY;

                    // Bug fix: use the real length recorded by k_sendto(),
                    // not a hardcoded MSG_SIZE. Only that many payload bytes
                    // go on the wire, so the receiver's own
                    // recv_len-derived-from-datagram-size logic naturally
                    // recovers the true length -- fixing the trailing-zero
                    // file corruption for any message shorter than MSG_SIZE
                    // (i.e. almost always the file's final chunk).
                    int mlen = sock->send_len[buf_idx];
                    if (mlen < 0 || mlen > MSG_SIZE) mlen = MSG_SIZE; // defensive; should never trigger
                    char pkt[MSG_SIZE + sizeof(KTPHeader)];
                    KTPHeader header = { DATA_MSG, seq, 0, (uint16_t)mlen };
                    memcpy(pkt, &header, sizeof(header));
                    memcpy(pkt + sizeof(header), sock->send_buffer[buf_idx], (size_t)mlen);

                    sendto(sock->udp_sock, pkt, sizeof(header) + (size_t)mlen, 0,
                           (struct sockaddr*)&sock->dst_addr, sizeof(sock->dst_addr));
                    w->send_times[k] = now;
                    sock->total_retransmissions++;
                    sock->total_data_sent++;
                }
                log_message("Socket %d: retransmitted %d message(s) in swnd (timeout)\n", i, w->num_msgs);
            }

            // ---- Send new messages while window and buffer allow ----
            while (w->num_msgs < w->size && w->num_msgs < MAX_WINDOW_SIZE &&
                   sock->send_buffer_count > w->num_msgs) {
                uint8_t next_seq = (sock->last_sent_seq + 1) % MAX_SEQ_NUM;
                if (next_seq == 0) next_seq = 1; // spec: sender always starts at 1; skip seq 0 on wraparound too

                // FIFO: the next unsent message is always at
                // send_read_idx + (messages already in swnd), since
                // everything before send_read_idx has been ACKed and freed,
                // and everything already in swnd occupies the first
                // w->num_msgs slots after that.
                int buf_idx = (sock->send_read_idx + w->num_msgs) % SEND_BUFFER_CAPACITY;

                // Bug fix: same as the retransmit path above -- send the
                // real recorded length, not a hardcoded MSG_SIZE.
                int mlen = sock->send_len[buf_idx];
                if (mlen < 0 || mlen > MSG_SIZE) mlen = MSG_SIZE; // defensive; should never trigger
                char pkt[MSG_SIZE + sizeof(KTPHeader)];
                KTPHeader header = { DATA_MSG, next_seq, 0, (uint16_t)mlen };
                memcpy(pkt, &header, sizeof(header));
                memcpy(pkt + sizeof(header), sock->send_buffer[buf_idx], (size_t)mlen);

                ssize_t sent = sendto(sock->udp_sock, pkt, sizeof(header) + (size_t)mlen, 0,
                                       (struct sockaddr*)&sock->dst_addr, sizeof(sock->dst_addr));
                if (sent < 0) {
                    log_message("Socket %d: sendto failed: %s\n", i, strerror(errno));
                    break;
                }

                w->seq_nums[w->num_msgs] = next_seq;
                w->send_times[w->num_msgs] = now;
                w->num_msgs++;
                sock->last_sent_seq = next_seq;
                sock->total_data_sent++;
                log_message("Socket %d: sent new DATA seq=%d\n", i, next_seq);
            }

            pthread_mutex_unlock(&sock->lock);
        }
        usleep((useconds_t)((T * 1000000L) / 2)); // spec: thread S sleeps T/2 between wake-ups
    }
    return NULL;
}

void garbage_collector(void) {
    while (running) {
        for (int i = 0; i < MAX_KTP_SOCKETS; i++) {
            if (pthread_mutex_trylock(&shared_memory[i].lock) != 0) {
                continue; // don't block the whole sweep on one busy slot
            }

            KTPSocket* sock = &shared_memory[i];

            // Path 1: k_close() marked this slot closing — finish releasing
            // the real UDP socket (owned here) and free the slot.
            if (!sock->is_free && sock->closing) {
                if (sock->udp_sock >= 0) {
                    close(sock->udp_sock);
                    sock->udp_sock = -1;
                }
                // Do NOT memset the whole struct: sock->lock lives inside it,
                // and this thread is holding that exact lock right now via
                // trylock() above. Zeroing it out from under ourselves (and
                // any other thread/process about to lock the same address)
                // is undefined behaviour -- this was the actual cause of the
                // "mutex->__data.__owner == 0" crashes: the GC runs every 2s
                // for every socket, so this fired constantly. Preserve the
                // lock bytes across the reset, same fix as k_socket().
                {
                    pthread_mutex_t saved_lock = sock->lock;
                    memset(sock, 0, sizeof(KTPSocket));
                    sock->lock = saved_lock;
                }
                sock->is_free = 1;
                log_message("Garbage collector: released socket %d (explicit k_close)\n", i);
                pthread_mutex_unlock(&shared_memory[i].lock);
                continue;
            }

            // Path 2: owning process died without calling k_close().
            if (!sock->is_free && sock->pid > 0 && kill(sock->pid, 0) < 0 && errno == ESRCH) {
                if (sock->udp_sock >= 0) {
                    close(sock->udp_sock);
                    sock->udp_sock = -1;
                }
                {
                    pthread_mutex_t saved_lock = sock->lock;
                    memset(sock, 0, sizeof(KTPSocket));
                    sock->lock = saved_lock;
                }
                sock->is_free = 1;
                log_message("Garbage collector: reclaimed socket %d (owning process %d no longer exists)\n", i, sock->pid);
            }

            pthread_mutex_unlock(&shared_memory[i].lock);
        }
        sleep(2);
    }
}

void log_message(const char* format, ...) {
    va_list args;
    va_start(args, format);
    time_t now = time(NULL);
    struct tm *tm_info = localtime(&now);
    char timestamp[26];
    strftime(timestamp, sizeof(timestamp), "%Y-%m-%d %H:%M:%S", tm_info);
    printf("[%s] ", timestamp);
    vprintf(format, args);
    fflush(stdout);
    va_end(args);
}

void cleanup_handler(int signo) {
    (void)signo;
    log_message("Cleanup signal received\n");
    running = 0;

    // Bug fix: explicitly stop the GC child here, now that it no longer
    // shares this handler (see main()'s fork() branch). It has its own
    // copy of `running` post-fork, so simply clearing this process's
    // `running` above has no effect on it; without this, it would keep
    // looping and touching shared_memory/its mutexes after this process
    // shmdt/shmctl(IPC_RMID)'s them a few lines down, and would also be
    // left as an orphaned process.
    if (gc_child_pid > 0) {
        kill(gc_child_pid, SIGTERM);
        int status;
        waitpid(gc_child_pid, &status, 0);
    }

    for (int i = 0; i < MAX_KTP_SOCKETS; i++) {
        if (pthread_mutex_trylock(&shared_memory[i].lock) == 0) {
            if (!shared_memory[i].is_free && shared_memory[i].udp_sock >= 0) {
                close(shared_memory[i].udp_sock);
                shared_memory[i].udp_sock = -1;
            }
            pthread_mutex_unlock(&shared_memory[i].lock);
        }
        pthread_mutex_destroy(&shared_memory[i].lock);
    }

    if (control_fd >= 0) {
        close(control_fd);
        unlink(KTP_CONTROL_SOCK_PATH);
    }

    if (shared_memory) {
        shmdt(shared_memory);
        shmctl(shmid, IPC_RMID, NULL);
    }

    log_message("KTP Socket Service terminated\n");
    exit(0);
}