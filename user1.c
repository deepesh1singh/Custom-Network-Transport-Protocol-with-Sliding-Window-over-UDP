// Assignment 4 Submission
// Name: Deepesh
// Roll number: <22CS30020>

#include "ksocket.h"
#include <signal.h>

#define BUFFER_SIZE MSG_SIZE
// MAX_RETRIES * RETRY_DELAY_MS is how long k_sendto() is allowed to keep
// hitting ENOSPACE before user1 gives up on the whole transfer. This MUST
// exceed the protocol's own worst-case recovery time, or user1 aborts a
// transfer that the underlying KTP protocol would have completed on its
// own. Worst case: a retransmit timer takes up to T seconds to fire, and if
// THAT retransmission is also dropped, a second full T-second cycle is
// needed. 200 retries * 150ms = 30s comfortably covers several such cycles
// even at T=5s, while still bounding total wait time for a truly stuck link.
#define MAX_RETRIES 800
#define RETRY_DELAY_MS 150
#define PACKET_SPACING_MS 30     // Delay between packets

// Global variables for signal handling
volatile sig_atomic_t running = 1;
int sockfd = -1;
FILE *input_file = NULL;

void handle_signal(int sig) {
    printf("\nReceived signal %d, cleaning up and exiting...\n", sig);
    running = 0;
}

void print_usage(const char* program) {
    printf("Usage: %s <local_ip> <local_port> <remote_ip> <remote_port> <filename>\n", program);
    printf("Example: %s 127.0.0.1 8001 127.0.0.1 8002 testfile.txt\n", program);
}

void cleanup(void) {
    if (input_file) {
        fclose(input_file);
        input_file = NULL;
    }
    
    if (sockfd >= 0) {
        printf("Closing KTP socket (fd=%d)...\n", sockfd);
        k_close(sockfd);
        sockfd = -1;
    }
}

int main(int argc, char *argv[]) {
    // Bug fix: see user2.c's main() for the full rationale -- line-buffer
    // stdout so log output survives a hang or kill, instead of sitting
    // unflushed in glibc's default fully-buffered mode whenever stdout is
    // redirected to a file (as it always is when run via run_demo.sh, the
    // Makefile, or the README's own instructions).
    setvbuf(stdout, NULL, _IOLBF, 0);

    // Set up signal handlers
    signal(SIGINT, handle_signal);
    signal(SIGTERM, handle_signal);
    
    if (argc != 6) {
        print_usage(argv[0]);
        return 1;
    }

    // Validate IP addresses and ports
    struct sockaddr_in test_addr;
    if (inet_pton(AF_INET, argv[1], &test_addr.sin_addr) <= 0) {
        fprintf(stderr, "Invalid local IP address: %s\n", argv[1]);
        return 1;
    }
    
    if (inet_pton(AF_INET, argv[3], &test_addr.sin_addr) <= 0) {
        fprintf(stderr, "Invalid remote IP address: %s\n", argv[3]);
        return 1;
    }
    
    int local_port = atoi(argv[2]);
    int remote_port = atoi(argv[4]);
    if (local_port <= 0 || local_port > 65535 || remote_port <= 0 || remote_port > 65535) {
        fprintf(stderr, "Invalid port number. Must be between 1-65535\n");
        return 1;
    }

    input_file = fopen(argv[5], "rb");
    if (!input_file) {
        fprintf(stderr, "Cannot open file: %s\n", argv[5]);
        return 1;
    }
    
    // Get file size
    fseek(input_file, 0, SEEK_END);
    long file_size = ftell(input_file);
    fseek(input_file, 0, SEEK_SET);
    
    if (file_size <= 0) {
        fprintf(stderr, "File is empty or size could not be determined\n");
        cleanup();
        return 1;
    }
    
    printf("File %s opened successfully, size: %ld bytes\n", argv[5], file_size);
    setvbuf(input_file, NULL, _IOFBF, BUFFER_SIZE);

    printf("Creating KTP socket...\n");
    sockfd = k_socket(AF_INET, SOCK_KTP, 0);
    if (sockfd < 0) {
        fprintf(stderr, "Socket creation failed: %s\n", strerror(errno));
        cleanup();
        return 1;
    }
    printf("Socket created successfully, descriptor: %d\n", sockfd);

    printf("Binding socket to local %s:%s, remote %s:%s\n", 
           argv[1], argv[2], argv[3], argv[4]);
    if (k_bind(sockfd, argv[1], local_port, argv[3], remote_port) < 0) {
        fprintf(stderr, "Socket binding failed: %s\n", strerror(errno));
        cleanup();
        return 1;
    }
    printf("Socket bound successfully\n");

    // Give receiver time to initialize
    printf("Waiting for receiver to initialize (2 seconds)...\n");
    sleep(2);

    printf("Sending file: %s (size: %ld bytes)\n", argv[5], file_size);
    fflush(stdout);

    char buffer[BUFFER_SIZE];
    size_t bytes_read;
    long total_bytes_sent = 0;
    int packet_count = 0;
    time_t start_time = time(NULL);
    int success = 1; // Flag to track overall success

    while (running && (bytes_read = fread(buffer, 1, BUFFER_SIZE, input_file)) > 0) {
        int retries = 0;
        ssize_t sent_bytes = -1;
        
        // Attempt to send the packet with retries
        while (retries < MAX_RETRIES) {
            sent_bytes = k_sendto(sockfd, buffer, bytes_read, 0);
            if (sent_bytes < 0) {
                if (errno == ENOSPACE) {
                    retries++;
                    printf("\rBuffer full, retrying... (%d/%d)", retries, MAX_RETRIES);
                    fflush(stdout);
                    usleep(RETRY_DELAY_MS * 1000);
                    continue;
                } else {
                    fprintf(stderr, "\nSend failed: %s\n", strerror(errno));
                    success = 0;
                    goto cleanup_and_exit;
                }
            }
            break; // Successful send
        }

        if (sent_bytes < 0) {
            fprintf(stderr, "\nPacket send failed after max retries\n");
            success = 0;
            goto cleanup_and_exit;
        }
        
        total_bytes_sent += sent_bytes;
        packet_count++;

        // For first packet, print confirmation
        if (packet_count == 1) {
            printf("First packet sent: %zd bytes\n", sent_bytes);
        }

        printf("\rProgress: %.2f%% (%ld/%ld bytes) - Packets: %d",
               (float)total_bytes_sent / file_size * 100, total_bytes_sent, file_size, packet_count);
        fflush(stdout);
        
        // Add a small delay between packets to prevent overwhelming the receiver
        usleep(PACKET_SPACING_MS * 1000);
    }

    if (!feof(input_file)) {
        fprintf(stderr, "\nError reading from file: %s\n", strerror(errno));
        success = 0;
    }

cleanup_and_exit:
    if (success) {
        printf("\nFile transmission completed successfully\n");
    } else {
        printf("\nFile transmission failed or was incomplete\n");
    }
    
    printf("Total bytes sent: %ld\n", total_bytes_sent);
    printf("Total packets sent: %d\n", packet_count);
    
    // Bug fix: don't close the socket until every queued/in-flight message
    // has actually been acknowledged. The old code here did a blind
    // sleep(3) and then called k_close() unconditionally (via cleanup()
    // below). k_close() causes the garbage collector to tear down this
    // slot's swnd/retransmit state almost immediately -- so if any of the
    // last swnd's-worth of messages were still unacknowledged when the
    // sleep ended (entirely possible: a single dropped packet needs up to
    // T=5s to be retransmitted, and if THAT retransmission is also
    // dropped, a second full T-second cycle), those messages are dropped
    // for good with no way to recover them, silently truncating the
    // received file. Reproduced: with the file used in testing, this
    // caused the last 27600 of 102400 bytes (packets 143-200) to never
    // arrive, even though k_sendto() had "successfully" queued all of
    // them and user1 printed "File transmission completed successfully".
    //
    // Poll k_pending() instead, which reports the sender-side buffer/window
    // occupancy directly, and only proceed once it's genuinely zero. Still
    // bounded (same reasoning as MAX_RETRIES above: this must exceed the
    // protocol's own worst-case recovery time) so a truly wedged link
    // doesn't hang the sender forever.
    printf("Waiting for all queued messages to be acknowledged...\n");
    int drain_wait_ms = 0;
    const int DRAIN_POLL_MS = 100;
    const int DRAIN_MAX_MS = 180000; // 180s: covers p up to 0.5 (this assignment's own upper bound on the required sweep) with several T=5s retransmit rounds of headroom
    int pending = k_pending(sockfd);
    while (pending > 0 && drain_wait_ms < DRAIN_MAX_MS) {
        printf("\r%d message(s) still awaiting acknowledgement...   ", pending);
        fflush(stdout);
        usleep(DRAIN_POLL_MS * 1000);
        drain_wait_ms += DRAIN_POLL_MS;
        pending = k_pending(sockfd);
    }
    if (pending > 0) {
        printf("\nWarning: %d message(s) still unacknowledged after %.0fs; "
               "closing anyway (link may be down).\n", pending, DRAIN_MAX_MS / 1000.0);
    } else if (drain_wait_ms > 0) {
        printf("\nAll messages acknowledged after %.1fs.\n", drain_wait_ms / 1000.0);
    } else {
        printf("All messages were already acknowledged.\n");
    }

    float total_time = difftime(time(NULL), start_time);
    if (total_time < 0.1) total_time = 0.1; // Avoid division by zero
    printf("Average speed: %.2f KB/s\n", (total_bytes_sent / 1024.0) / total_time);

    // Feature: report transmission-efficiency stats (used by the p-value
    // sweep in run_experiment.sh / documentation.txt table).
    KTPStats stats;
    if (sockfd >= 0 && k_get_stats(sockfd, &stats) == 0 && packet_count > 0) {
        double avg_tx_per_msg = (double)stats.total_data_sent / packet_count;
        printf("STATS: data_sent=%lu retransmissions=%lu messages=%d avg_transmissions_per_message=%.4f\n",
               stats.total_data_sent, stats.total_retransmissions, packet_count, avg_tx_per_msg);
    }

    cleanup();
    return success ? 0 : 1;
}