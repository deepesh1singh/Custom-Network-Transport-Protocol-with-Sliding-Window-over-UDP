// Assignment 4 Submission
// Name: Deepesh
// Roll number: 22CS30020

#ifndef KSOCKET_H
#define KSOCKET_H

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <sys/types.h>
#include <sys/socket.h>
#include <sys/ipc.h>
#include <sys/shm.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <pthread.h>
#include <errno.h>
#include <signal.h>
#include <time.h>
#include <fcntl.h>
#include <sys/un.h>
#include <stdint.h>

// ============================================================
// KTP protocol constants
// ============================================================
#define SOCK_KTP 5
#define SHM_KEY 12345
#define MAX_KTP_SOCKETS 10
#define MAX_WINDOW_SIZE 10          // rwnd cap == receiver buffer capacity (spec: 10 messages)
#define SEND_BUFFER_CAPACITY 64     // app write-ahead capacity; independent of swnd (Feature: deep send queue)
#define MSG_SIZE 512
#define MAX_SEQ_NUM 256             // 8-bit sequence number space (0-255)

// Timeout value in seconds (must not be hardcoded elsewhere; spec requires it here)
#define T 5

// Packet drop probability, used by dropMessage(). Spec requires this in the .h file.
// Swept externally (see run_experiment.sh) for the p = 0.05..0.5 table; this is the default.
#define P 0.1

// Control-channel path: k_socket()/k_bind() in the caller's process talk to
// initksocket over this UNIX domain socket so that the *actual* UDP socket
// is created and owned by the initksocket process (see documentation.txt,
// "Cross-process file descriptor bug", for why this is required).
#define KTP_CONTROL_SOCK_PATH "/tmp/ktp_control.sock"

// Error codes (spec: define properly in the header)
#define ENOSPACE   1001
#define ENOTBOUND  1002
#define ENOMESSAGE 1003

// Packet types
#define DATA_MSG 1
#define ACK_MSG  2

// Control-channel request types (k_socket/k_bind -> initksocket)
#define CTRL_REQ_CREATE 1   // "create a UDP socket for slot i, no bind yet"
#define CTRL_REQ_BIND   2   // "bind slot i's UDP socket to src_ip:src_port"

// ============================================================
// Wire format
// ============================================================
// KTP Header structure (sent on the wire, prefixed to every UDP datagram)
typedef struct {
    uint8_t  type;      // DATA_MSG or ACK_MSG
    uint8_t  seq_num;    // sequence number this packet concerns
    uint8_t  rwnd;        // piggybacked receiver window size (ACK) / unused (DATA)
    uint16_t msg_len;      // payload length in bytes (<= MSG_SIZE)
} __attribute__((packed)) KTPHeader;

// Control-channel request/response (control socket only, never on the network)
typedef struct {
    int  req_type;
    int  slot;
    char ip[INET_ADDRSTRLEN];
    int  port;
} CtrlRequest;

typedef struct {
    int ok; // 1 success, 0 failure
} CtrlResponse;

// ============================================================
// Shared memory data structures
// ============================================================

// Sliding window structure, used for both swnd (sender) and rwnd (receiver
// out-of-order tracking). seq_nums[]/send_times[] are indexed in FIFO order
// via head/count, NOT by "num_msgs - 1" or "seq % N" (see documentation.txt
// for why the original single-index scheme corrupted data).
typedef struct {
    uint8_t size;                          // window size (msgs)
    uint8_t num_msgs;                      // msgs currently tracked
    uint8_t  seq_nums[MAX_WINDOW_SIZE];    // sequence numbers, FIFO order from head
    time_t   send_times[MAX_WINDOW_SIZE];  // send/retransmit timestamp per tracked msg
} Window;

// One entry per KTP socket, indexed by slot ID in shared memory.
typedef struct {
    int is_free;          // 1 = free slot, 0 = allocated
    int is_initialized;   // 1 = k_bind() completed successfully
    pid_t pid;            // owning process's PID (for garbage collection)
    int udp_sock;         // valid ONLY inside the initksocket process; never
                           // read/used from the caller's process (see below)

    struct sockaddr_in src_addr;  // local (bound) address
    struct sockaddr_in dst_addr;  // remote (peer) address

    // Sender-side message buffer: FIFO ring of un-transmitted-or-in-flight
    // application messages. write_idx is where k_sendto() appends; the
    // oldest MAX_WINDOW_SIZE-worth of it is what swnd actually transmits.
    char send_buffer[SEND_BUFFER_CAPACITY][MSG_SIZE];
    // Bug fix (companion to recv_len[] below): true length the application
    // passed to k_sendto() for this message, before zero-padding. Without
    // this, every message was sent on the wire as a full MSG_SIZE (512
    // byte) datagram regardless of how much real data it held, so the
    // receiver's recv_len-derivation-from-datagram-size trick always saw
    // exactly 512 bytes and could never recover a shorter true length --
    // the file-corruption bug wasn't fixable on the receive side alone.
    int  send_len[SEND_BUFFER_CAPACITY];
    int  send_buffer_count;   // messages currently queued (written, not yet ack-freed)
    int  send_write_idx;      // next free slot for k_sendto() to write into
    int  send_read_idx;       // oldest not-yet-fully-drained slot (advances on ACK)

    // Receiver-side message buffer: ring of in-order messages ready for the
    // app to k_recvfrom(). Separate from the out-of-order holding area below.
    char recv_buffer[MAX_WINDOW_SIZE][MSG_SIZE];
    // Bug fix: true payload length of each buffered message. Every message
    // used to be zero-padded to MSG_SIZE on the wire AND on delivery, and
    // k_recvfrom() always reported exactly MSG_SIZE bytes regardless of how
    // much of that was real file data vs. padding. For any file whose size
    // is not an exact multiple of MSG_SIZE (512), the final message is
    // shorter than 512 real bytes, so the receiving application silently
    // wrote (512 - real_len) extra zero bytes to the output file --
    // corrupting the file length (and hence contents from that point, for
    // formats sensitive to trailing bytes) despite every layer reporting a
    // fully successful transfer. UDP already preserves datagram boundaries,
    // so the true length is known at the instant a packet is received
    // (recv_len - header size); this field just keeps that number instead
    // of discarding it once buffered. See initksocket.c's DATA_MSG handling
    // and drain_ooo_into_recv() for where it's set/propagated.
    int  recv_len[MAX_WINDOW_SIZE];
    int  recv_buffer_count;
    int  recv_read_idx;
    int  recv_write_idx;

    // Out-of-order holding area (Feature: real out-of-order buffering).
    // Spec: "If the receiver receives an out of order message, it keeps the
    // message in the buffer (if within rwnd) but does not send any ACK."
    // Slots here are keyed by seq_num, not FIFO, since they may be delivered
    // to recv_buffer out of arrival order once the gap is filled.
    char    ooo_buffer[MAX_WINDOW_SIZE][MSG_SIZE];
    uint8_t ooo_seq[MAX_WINDOW_SIZE];
    int     ooo_valid[MAX_WINDOW_SIZE];
    int     ooo_len[MAX_WINDOW_SIZE];

    uint8_t last_in_order_seq;  // last seq_num delivered in-order (receiver)
    uint8_t last_sent_seq;      // last seq_num handed to the network (sender)
    uint8_t last_ack_rwnd;      // rwnd value piggybacked on the last ACK sent (for dup-ACK on nospace recovery)

    Window swnd;  // sender window: unacknowledged in-flight messages
    Window rwnd;  // receiver window: bookkeeping for buffer occupancy

    // Spec: "sets a flag nospace if the available space at the receive
    // buffer is zero... on a timeout over select() additionally checks
    // whether nospace was set but now there is space... sends a duplicate
    // ACK with updated rwnd size, and resets the flag."
    int nospace_flag;
    time_t last_nospace_ack_time;  // throttles the recovery-ACK resend to
                                     // roughly once per T/2, independent of
                                     // how often select() happens to wake up
                                     // (its wakeups are data-driven, not a
                                     // clock, so this cannot be loop-rate-limited)

    // ---- Stats (Feature: transmission-efficiency metrics for the p-sweep table) ----
    unsigned long total_data_sent;      // DATA packets actually sent on the wire (incl. retransmits)
    unsigned long total_data_acked;     // distinct messages that reached in-order delivery
    unsigned long total_retransmissions;
    unsigned long total_dup_acks_sent;
    unsigned long total_ooo_buffered;
    unsigned long total_duplicates_dropped;

    int closing;  // 1 while k_close() is tearing the slot down

    pthread_mutex_t lock;  // protects this entire KTPSocket entry
} KTPSocket;

// ============================================================
// KTP Socket API (signatures unchanged from the original assignment)
// ============================================================
int     k_socket(int domain, int type, int protocol);
int     k_bind(int sockfd, const char* src_ip, int src_port, const char* dst_ip, int dst_port);
ssize_t k_sendto(int sockfd, const void *buf, size_t len, int flags);
ssize_t k_recvfrom(int sockfd, void *buf, size_t len, int flags);
int     k_close(int sockfd);

// Utility: simulates an unreliable link. Returns 1 with probability p (drop
// the message), 0 otherwise. Called from thread R on every received packet.
int dropMessage(float p);

// Feature: expose per-socket transmission stats to the calling application,
// so a user program (or the p-value experiment driver) can report the
// "average number of transmissions per message" without scraping logs.
typedef struct {
    unsigned long total_data_sent;
    unsigned long total_data_acked;
    unsigned long total_retransmissions;
    unsigned long total_dup_acks_sent;
    unsigned long total_ooo_buffered;
    unsigned long total_duplicates_dropped;
} KTPStats;
int k_get_stats(int sockfd, KTPStats* out);

// Feature: reports how many application messages handed to k_sendto() are
// still queued and/or in-flight-unacknowledged (i.e. not yet confirmed
// delivered). Returns -1 on error (bad fd), otherwise a count >= 0.
//
// This exists to fix a real data-loss bug: k_close() marks a slot `closing`
// and the garbage collector then tears the whole slot down (including
// initksocket's swnd/retransmit state for it) essentially immediately
// afterwards -- it does NOT wait for outstanding messages to be
// acknowledged first. If the application closes right after its last
// k_sendto() call returns, any of the last swnd's-worth of messages that
// are still in flight (sent but not yet ACKed) can be dropped by the
// simulated lossy link and then never retransmitted, because the very
// state a retransmission needs (swnd, send_buffer) is gone by the time the
// timeout would have fired. A message being "sent" by k_sendto() only
// means it was queued; it is only truly delivered once k_pending() reports
// it has left the buffer, which happens on ACK, not on send.
//
// Correct usage before closing a sender socket:
//     while (k_pending(sockfd) > 0) { usleep(50000); /* with a bound! */ }
//     k_close(sockfd);
int k_pending(int sockfd);

#endif /* KSOCKET_H */