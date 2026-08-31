// Assignment 4 Submission
// Name: Deepesh
// Roll number: <22CS30020>

#include "ksocket.h"
#include <signal.h>

#define BUFFER_SIZE MSG_SIZE
// Same reasoning as user1.c's MAX_RETRIES: this idle-timeout (how long to
// wait with zero new data before declaring the transfer done) must exceed
// the protocol's own worst-case recovery time (up to ~2*T for a dropped
// retransmit's own retransmit to land), or user2 closes the output file
// while data the sender is still legitimately trying to deliver is in
// flight. 1500 * 20ms = 30s, matching user1.c's patience budget.
#define MAX_CONSECUTIVE_ERRORS 1500
#define POLL_INTERVAL_MS 20
#define SOCKET_SETUP_DELAY 2       // Seconds to wait after binding

// Global variables for signal handling
volatile sig_atomic_t running = 1;
int sockfd = -1;
FILE *output_file = NULL;

void handle_signal(int sig) {
    printf("\nReceived signal %d, cleaning up and exiting...\n", sig);
    running = 0;
}

void print_usage(const char* program) {
    printf("Usage: %s <local_ip> <local_port> <remote_ip> <remote_port> <output_filename>\n", program);
    printf("Example: %s 127.0.0.1 8002 127.0.0.1 8001 received_file.txt\n", program);
}

void cleanup(void) {
    if (output_file) {
        fflush(output_file);
        fsync(fileno(output_file));
        fclose(output_file);
        output_file = NULL;
        printf("Output file closed properly\n");
    }
    
    if (sockfd >= 0) {
        printf("Closing KTP socket (fd=%d)...\n", sockfd);
        k_close(sockfd);
        sockfd = -1;
    }
}

int main(int argc, char *argv[]) {
    // Bug fix: line-buffer stdout instead of relying on glibc's default
    // (fully-buffered when stdout is not a terminal, which is exactly the
    // case whenever this program is run via `> user2.log 2>&1`, as
    // run_demo.sh, the Makefile's run-test target, and this project's own
    // README all do). Without this, printf() output sits in an internal
    // buffer and is never actually written to the log file until the
    // buffer fills, an explicit fflush() happens to be called, or the
    // process exits normally -- so if the program hangs or is killed
    // first, everything printed so far is silently lost. This made
    // earlier bugs in this codebase (a k_socket() deadlock, a tail-loss
    // bug on close) much harder to diagnose, since their log files stayed
    // empty for a long time despite lines having logically already been
    // printed.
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

    // Create output file first to ensure it's writable
    output_file = fopen(argv[5], "wb");
    if (!output_file) {
        fprintf(stderr, "Cannot open output file %s: %s\n", argv[5], strerror(errno));
        return 1;
    }
    printf("Output file %s opened successfully for writing\n", argv[5]);
    
    // Use full buffering with explicit size
    setvbuf(output_file, NULL, _IOFBF, BUFFER_SIZE * 4);

    printf("Creating KTP socket...\n");
    sockfd = k_socket(AF_INET, SOCK_KTP, 0);
    if (sockfd < 0) {
        fprintf(stderr, "k_socket failed: %s\n", strerror(errno));
        cleanup();
        return 1;
    }
    printf("KTP socket created successfully, descriptor: %d\n", sockfd);

    printf("Binding socket to local %s:%s, remote %s:%s\n", 
           argv[1], argv[2], argv[3], argv[4]);
    if (k_bind(sockfd, argv[1], local_port, argv[3], remote_port) < 0) {
        fprintf(stderr, "k_bind failed: %s\n", strerror(errno));
        cleanup();
        return 1;
    }
    printf("Socket bound successfully\n");

    // Wait for socket setup to stabilize
    printf("Waiting for socket setup to stabilize (%d seconds)...\n", SOCKET_SETUP_DELAY);
    sleep(SOCKET_SETUP_DELAY);

    printf("Ready to receive data. Writing to: %s\n", argv[5]);
    fflush(stdout); // Ensure message is displayed immediately

    char buffer[BUFFER_SIZE];
    ssize_t bytes_received;
    long total_bytes_received = 0;
    int packet_count = 0;
    time_t start_time = time(NULL);
    int consecutive_errors = 0;
    int last_report_time = 0;
    int active_reception = 0;  // Flag to track if we've started receiving data

    while (running) {
        bytes_received = k_recvfrom(sockfd, buffer, BUFFER_SIZE, 0);
        
        if (bytes_received > 0) {
            active_reception = 1;  // We've received some data
            consecutive_errors = 0;
            
            // Debug output for first packet
            if (packet_count == 0) {
                printf("First packet received: %zd bytes\n", bytes_received);
            }
            
            // Write to file
            size_t written = fwrite(buffer, 1, (size_t)bytes_received, output_file);
            if (written != (size_t)bytes_received) {
                fprintf(stderr, "\nFile write failed: %s\n", strerror(errno));
                break;
            }
            
            // Flush after each packet for small files
            if (total_bytes_received < 1024 * 10) {  // For files smaller than 10KB
                fflush(output_file);
            } else if (packet_count % 10 == 0) {  // Otherwise, flush periodically
                fflush(output_file);
            }

            total_bytes_received += bytes_received;
            packet_count++;

            // Update progress (limit updates to once per second)
            time_t current_time = time(NULL);
            if (current_time > last_report_time) {
                double elapsed = difftime(current_time, start_time);
                double speed = (elapsed > 0) ? (total_bytes_received / elapsed / 1024.0) : 0;
                printf("\rReceived: %ld bytes in %d packets (%.2f KB/s)", 
                       total_bytes_received, packet_count, speed);
                fflush(stdout);
                last_report_time = current_time;
            }
        } else if (bytes_received < 0) {
            if (errno == ENOMESSAGE) {
                usleep(POLL_INTERVAL_MS * 1000);
                consecutive_errors++;
                
                // End condition: sufficient data received and no new data for a while
                if (active_reception && consecutive_errors >= MAX_CONSECUTIVE_ERRORS) {
                    printf("\nNo data received for %.1f seconds, assuming transfer complete\n", 
                           (float)(MAX_CONSECUTIVE_ERRORS * POLL_INTERVAL_MS) / 1000);
                    break;
                }
                
                // Periodically flush the file to prevent data loss
                if (consecutive_errors % 20 == 0 && total_bytes_received > 0) {
                    fflush(output_file);
                }
                
                continue;
            } else {
                fprintf(stderr, "\nk_recvfrom failed: %s\n", strerror(errno));
                break;
            }
        }
    }

    // Make sure all data is written to disk
    if (output_file) {
        fflush(output_file);
        fsync(fileno(output_file));
    }

    // Print final statistics
    double total_time = difftime(time(NULL), start_time);
    if (total_time < 0.1) total_time = 0.1;  // Avoid division by zero
    
    printf("\nFile reception completed\n");
    printf("Total bytes received: %ld\n", total_bytes_received);
    printf("Total packets received: %d\n", packet_count);
    printf("Transfer time: %.1f seconds\n", total_time);
    printf("Average speed: %.2f KB/s\n", total_bytes_received / total_time / 1024.0);

    // Feature: report receiver-side stats (out-of-order buffering and
    // duplicate drops), complementing user1.c's sender-side stats line.
    KTPStats stats;
    if (sockfd >= 0 && k_get_stats(sockfd, &stats) == 0) {
        printf("STATS: messages_delivered=%lu ooo_buffered=%lu duplicates_dropped=%lu dup_acks_sent=%lu\n",
               stats.total_data_acked, stats.total_ooo_buffered,
               stats.total_duplicates_dropped, stats.total_dup_acks_sent);
    }

    cleanup();
    return 0;
}