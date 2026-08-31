// Assignment 4 Submission
// Name: Deepesh
// Roll number: 22CS30020

#include "ksocket.h"

// Global shared memory pointer (attached lazily, once, per process)
static KTPSocket* shared_memory = NULL;

static int init_shared_memory() {
    int shmid = shmget(SHM_KEY, sizeof(KTPSocket) * MAX_KTP_SOCKETS, 0666);
    if (shmid < 0) {
        fprintf(stderr, "Error: KTP Socket service not running. Start initksocket first.\n");
        return -1;
    }

    shared_memory = (KTPSocket*)shmat(shmid, NULL, 0);
    if (shared_memory == (void*)-1) {
        perror("shmat failed");
        shared_memory = NULL;
        return -1;
    }

    return 0;
}

int dropMessage(float p) {
    float r = (float)rand() / RAND_MAX;
    return r < p;
}

// ------------------------------------------------------------
// Control channel: talk to initksocket so that the *real* UDP
// socket is created/bound inside the initksocket process, which
// is the only process whose threads R and S ever touch it.
//
// This is the fix for the original bug where k_socket() opened
// the UDP socket in the caller's (user1/user2) process and then
// stored that integer fd in shared memory; initksocket's threads
// would reinterpret the same integer as one of *their own* file
// descriptors, which is a different (or invalid) socket entirely.
// File descriptors are only meaningful within the process that
// opened them. See documentation.txt for the full writeup.
// ------------------------------------------------------------
static int send_ctrl_request(const CtrlRequest* req, CtrlResponse* resp) {
    int cs = socket(AF_UNIX, SOCK_STREAM, 0);
    if (cs < 0) return -1;

    struct sockaddr_un addr;
    memset(&addr, 0, sizeof(addr));
    addr.sun_family = AF_UNIX;
    strncpy(addr.sun_path, KTP_CONTROL_SOCK_PATH, sizeof(addr.sun_path) - 1);

    if (connect(cs, (struct sockaddr*)&addr, sizeof(addr)) < 0) {
        close(cs);
        return -1;
    }

    if (write(cs, req, sizeof(*req)) != (ssize_t)sizeof(*req)) {
        close(cs);
        return -1;
    }

    ssize_t n = read(cs, resp, sizeof(*resp));
    close(cs);
    return (n == (ssize_t)sizeof(*resp)) ? 0 : -1;
}

int k_socket(int domain, int type, int protocol) {
    (void)protocol; // the real UDP socket is always SOCK_DGRAM; kept for API-compatibility with socket()

    if (type != SOCK_KTP) {
        errno = EINVAL;
        return -1;
    }
    if (domain != AF_INET) {
        errno = EINVAL;
        return -1;
    }

    srand(time(NULL) ^ getpid());

    if (!shared_memory && init_shared_memory() < 0) {
        return -1;
    }

    for (int i = 0; i < MAX_KTP_SOCKETS; i++) {
        pthread_mutex_lock(&shared_memory[i].lock);
        if (shared_memory[i].is_free) {
            // Reserve the slot first so no other k_socket() call races us.
            //
            // IMPORTANT: we are holding shared_memory[i].lock right now.
            // The old code here did memset(&shared_memory[i], 0, sizeof(...))
            // on the WHOLE struct, which zeroes out the lock field itself
            // while this thread still holds it locked, then re-initialized
            // a mutex at that same address. Destroying/recreating a mutex
            // object while it is locked (and while other threads --
            // initksocket's receiver/sender/GC -- may be about to lock the
            // very same address) is undefined behaviour, and is exactly
            // what glibc's `mutex->__data.__owner == 0` assertion catches:
            // some thread's view of the lock's internal state no longer
            // matches reality. Fix: zero every field EXCEPT the mutex, and
            // never touch the mutex's own bytes here at all -- it was
            // already correctly initialized once, either by initksocket at
            // startup or by k_close() below, and stays valid and shared
            // for the lifetime of the shared memory segment.
            pthread_mutex_t saved_lock = shared_memory[i].lock;
            memset(&shared_memory[i], 0, sizeof(KTPSocket));
            shared_memory[i].lock = saved_lock;
            shared_memory[i].is_free = 0;
            shared_memory[i].is_initialized = 0;
            shared_memory[i].pid = getpid();
            shared_memory[i].udp_sock = -1; // not created yet — initksocket owns this field
            shared_memory[i].swnd.size = MAX_WINDOW_SIZE;
            shared_memory[i].rwnd.size = MAX_WINDOW_SIZE;

            // Bug fix (guaranteed self-deadlock, not just a race): this used
            // to hold shared_memory[i].lock across the ENTIRE control-channel
            // round trip below. But initksocket's control_thread() must take
            // this exact same per-slot lock (see initksocket.c, right after
            // it reads the request) before it can service CTRL_REQ_CREATE and
            // send back a response. So: this thread blocks in
            // send_ctrl_request() waiting for a reply, while holding the lock
            // that control_thread() needs in order to produce that reply.
            // Neither side can ever make progress -- this is not
            // probabilistic, it happens on literally the first k_socket()
            // call any process makes. (This is exactly why the committed
            // demo run in this repo shows user1/user2 both failing with
            // "k_socket: failed to create UDP socket via initksocket control
            // channel" / EIO: send_ctrl_request()'s connect()/read() were
            // timing out against a control_thread that could never respond.)
            //
            // Fix: release the lock before the round trip, exactly like
            // k_bind() below already correctly does (see its comment
            // "release before the (possibly slow) control-channel round
            // trip"). is_free is already 0 at this point, so no other
            // k_socket() call can claim this slot in the meantime -- that
            // invariant does not depend on holding the lock continuously,
            // only on is_free being false while any other thread's scan is
            // holding the lock to check it.
            pthread_mutex_unlock(&shared_memory[i].lock);

            // Ask initksocket to actually create the UDP socket for this slot.
            CtrlRequest req = { .req_type = CTRL_REQ_CREATE, .slot = i };
            CtrlResponse resp = {0};
            if (send_ctrl_request(&req, &resp) < 0 || !resp.ok) {
                pthread_mutex_lock(&shared_memory[i].lock);
                shared_memory[i].is_free = 1;
                pthread_mutex_unlock(&shared_memory[i].lock);
                fprintf(stderr, "k_socket: failed to create UDP socket via initksocket control channel\n");
                errno = EIO;
                return -1;
            }

            return i;
        }
        pthread_mutex_unlock(&shared_memory[i].lock);
    }

    errno = ENOSPACE;
    return -1;
}

int k_bind(int sockfd, const char* src_ip, int src_port, const char* dst_ip, int dst_port) {
    if (sockfd < 0 || sockfd >= MAX_KTP_SOCKETS) {
        errno = EBADF;
        return -1;
    }
    if (!shared_memory && init_shared_memory() < 0) {
        return -1;
    }

    pthread_mutex_lock(&shared_memory[sockfd].lock);
    KTPSocket* sock = &shared_memory[sockfd];

    if (sock->is_free) {
        pthread_mutex_unlock(&sock->lock);
        errno = EBADF;
        return -1;
    }

    sock->src_addr.sin_family = AF_INET;
    sock->src_addr.sin_port = htons(src_port);
    if (inet_pton(AF_INET, src_ip, &sock->src_addr.sin_addr) <= 0) {
        pthread_mutex_unlock(&sock->lock);
        errno = EINVAL;
        return -1;
    }

    sock->dst_addr.sin_family = AF_INET;
    sock->dst_addr.sin_port = htons(dst_port);
    if (inet_pton(AF_INET, dst_ip, &sock->dst_addr.sin_addr) <= 0) {
        pthread_mutex_unlock(&sock->lock);
        errno = EINVAL;
        return -1;
    }

    pthread_mutex_unlock(&sock->lock); // release before the (possibly slow) control-channel round trip

    // Ask initksocket to bind the real UDP socket to src_ip:src_port.
    CtrlRequest req = { .req_type = CTRL_REQ_BIND, .slot = sockfd, .port = src_port };
    strncpy(req.ip, src_ip, sizeof(req.ip) - 1);
    CtrlResponse resp = {0};
    if (send_ctrl_request(&req, &resp) < 0 || !resp.ok) {
        errno = EINVAL;
        return -1;
    }

    pthread_mutex_lock(&sock->lock);
    sock->is_initialized = 1;
    pthread_mutex_unlock(&sock->lock);
    return 0;
}

ssize_t k_sendto(int sockfd, const void *buf, size_t len, int flags) {
    (void)flags;
    if (sockfd < 0 || sockfd >= MAX_KTP_SOCKETS) {
        errno = EBADF;
        return -1;
    }
    if (!shared_memory && init_shared_memory() < 0) {
        return -1;
    }

    pthread_mutex_lock(&shared_memory[sockfd].lock);
    KTPSocket* sock = &shared_memory[sockfd];

    if (sock->is_free || sock->closing) {
        pthread_mutex_unlock(&sock->lock);
        errno = EBADF;
        return -1;
    }
    if (!sock->is_initialized) {
        pthread_mutex_unlock(&sock->lock);
        errno = ENOTBOUND;
        return -1;
    }
    if (sock->send_buffer_count >= SEND_BUFFER_CAPACITY) {
        pthread_mutex_unlock(&sock->lock);
        errno = ENOSPACE;
        return -1;
    }

    size_t msg_size = len > MSG_SIZE ? MSG_SIZE : len;
    // FIFO append: write at send_write_idx, never at "count - 1" or "count".
    // This is the fix for the original LIFO bug where sender_thread() read
    // send_buffer[send_buffer_count - 1] (the most-recently-written slot)
    // instead of the oldest unsent message, scrambling file order.
    memcpy(sock->send_buffer[sock->send_write_idx], buf, msg_size);
    if (msg_size < MSG_SIZE) {
        memset(sock->send_buffer[sock->send_write_idx] + msg_size, 0, MSG_SIZE - msg_size);
    }
    // Bug fix: remember the true length so it can go out on the wire as-is
    // (see sender_thread()'s use of send_len[]) instead of always being
    // padded out to a full MSG_SIZE datagram, which silently corrupted the
    // tail of any received file whose size wasn't an exact multiple of 512.
    sock->send_len[sock->send_write_idx] = (int)msg_size;
    sock->send_write_idx = (sock->send_write_idx + 1) % SEND_BUFFER_CAPACITY;
    sock->send_buffer_count++;

    pthread_mutex_unlock(&sock->lock);
    return (ssize_t)msg_size;
}

ssize_t k_recvfrom(int sockfd, void *buf, size_t len, int flags) {
    (void)flags;
    if (sockfd < 0 || sockfd >= MAX_KTP_SOCKETS) {
        errno = EBADF;
        return -1;
    }
    if (!shared_memory && init_shared_memory() < 0) {
        return -1;
    }

    pthread_mutex_lock(&shared_memory[sockfd].lock);
    KTPSocket* sock = &shared_memory[sockfd];

    if (sock->is_free || sock->closing) {
        pthread_mutex_unlock(&sock->lock);
        errno = EBADF;
        return -1;
    }
    if (!sock->is_initialized) {
        pthread_mutex_unlock(&sock->lock);
        errno = ENOTBOUND;
        return -1;
    }
    if (sock->recv_buffer_count == 0) {
        pthread_mutex_unlock(&sock->lock);
        errno = ENOMESSAGE;
        return -1;
    }

    // Bug fix: use the real length this message was sent with
    // (sock->recv_len[]), not a hardcoded MSG_SIZE. Previously every
    // message reported exactly MSG_SIZE bytes regardless of how much of
    // that was genuine file data vs. zero-padding, so a file whose size
    // wasn't an exact multiple of MSG_SIZE came out on the receiving end
    // padded with trailing zero bytes -- silently wrong, since every layer
    // still reported a fully successful transfer.
    int true_len = sock->recv_len[sock->recv_read_idx];
    if (true_len < 0 || true_len > MSG_SIZE) true_len = MSG_SIZE; // defensive; should never trigger
    size_t msg_size = len < (size_t)true_len ? len : (size_t)true_len;
    memcpy(buf, sock->recv_buffer[sock->recv_read_idx], msg_size);
    sock->recv_read_idx = (sock->recv_read_idx + 1) % MAX_WINDOW_SIZE;
    sock->recv_buffer_count--;

    // The app just freed a slot. If the receiver thread had nospace_flag
    // set (buffer was full, so it stopped ACKing), don't make it wait out
    // the recovery-ACK throttle (up to ~1s per initksocket.c) before it
    // notices there's room again -- reset the throttle timestamp so its
    // next select() wakeup (<=200ms) sends the recovery dup-ACK immediately.
    // This runs in the caller's process while initksocket owns the thread
    // that actually sends the ACK, but both sides read/write this field
    // under sock->lock, which we're still holding here.
    if (sock->nospace_flag) {
        sock->last_nospace_ack_time = 0;
    }

    pthread_mutex_unlock(&sock->lock);
    return (ssize_t)msg_size;
}

int k_close(int sockfd) {
    if (sockfd < 0 || sockfd >= MAX_KTP_SOCKETS) {
        errno = EBADF;
        return -1;
    }
    if (!shared_memory && init_shared_memory() < 0) {
        return -1;
    }

    pthread_mutex_lock(&shared_memory[sockfd].lock);
    KTPSocket* sock = &shared_memory[sockfd];

    if (sock->is_free) {
        pthread_mutex_unlock(&sock->lock);
        errno = EBADF;
        return -1;
    }

    // Mark closing; initksocket's threads see this flag and stop touching
    // this slot's real UDP socket. The actual close(fd) happens inside
    // initksocket (it owns the fd), then it marks the slot free.
    sock->closing = 1;

    pthread_mutex_unlock(&sock->lock);

    // Give R/S threads a moment to notice `closing` and finish the actual
    // fd close + slot release inside initksocket before we return.
    for (int i = 0; i < 50; i++) {
        pthread_mutex_lock(&shared_memory[sockfd].lock);
        int freed = shared_memory[sockfd].is_free;
        pthread_mutex_unlock(&shared_memory[sockfd].lock);
        if (freed) break;
        usleep(20000); // 20ms
    }

    return 0;
}

int k_get_stats(int sockfd, KTPStats* out) {
    if (!out || sockfd < 0 || sockfd >= MAX_KTP_SOCKETS) {
        errno = EBADF;
        return -1;
    }
    if (!shared_memory && init_shared_memory() < 0) {
        return -1;
    }

    pthread_mutex_lock(&shared_memory[sockfd].lock);
    KTPSocket* sock = &shared_memory[sockfd];
    if (sock->is_free) {
        pthread_mutex_unlock(&sock->lock);
        errno = EBADF;
        return -1;
    }
    out->total_data_sent          = sock->total_data_sent;
    out->total_data_acked         = sock->total_data_acked;
    out->total_retransmissions    = sock->total_retransmissions;
    out->total_dup_acks_sent      = sock->total_dup_acks_sent;
    out->total_ooo_buffered       = sock->total_ooo_buffered;
    out->total_duplicates_dropped = sock->total_duplicates_dropped;
    pthread_mutex_unlock(&sock->lock);
    return 0;
}

int k_pending(int sockfd) {
    if (sockfd < 0 || sockfd >= MAX_KTP_SOCKETS) {
        errno = EBADF;
        return -1;
    }
    if (!shared_memory && init_shared_memory() < 0) {
        return -1;
    }

    pthread_mutex_lock(&shared_memory[sockfd].lock);
    KTPSocket* sock = &shared_memory[sockfd];
    if (sock->is_free) {
        pthread_mutex_unlock(&sock->lock);
        errno = EBADF;
        return -1;
    }
    // send_buffer_count covers everything from "written by k_sendto() but
    // not yet even in swnd" through "in swnd, sent, awaiting ACK". It only
    // decreases when receiver_thread()'s ACK_MSG handling advances
    // send_read_idx, i.e. on confirmed delivery -- never merely on send.
    int pending = sock->send_buffer_count;
    pthread_mutex_unlock(&sock->lock);
    return pending;
}