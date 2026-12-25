#include "memfd_ipc/memfd_ipc.h"
#include <signal.h>
#include <cstdio>
#include <cstring>
#include <cstdlib>
#include <thread>
#include <chrono>
#include <atomic>
#include <vector>
#include <cassert>

using namespace memfd_ipc;

static constexpr size_t LARGE_DATA_SIZE = 256 * 1024;
static constexpr size_t STREAM_SLOT_CAP = 64 * 1024;
static constexpr size_t STREAM_REGION_SIZE = 1024 * 1024;
static constexpr int STREAM_COUNT = 200000;

void run_server() {
    const std::string sock_path = "/tmp/memfd_ipc_demo_oneshot";
    const std::string signal_name = "sensor_data";
    constexpr size_t REGION_SZ = 128 * 1024;
    constexpr uint32_t SLOT_CAP = 4096;

    MemfdServer server(sock_path);

    if (!server.create_stream(signal_name, STREAM_REGION_SIZE, STREAM_SLOT_CAP)) {
        fprintf(stderr, "Failed to create stream\n");
        return;
    }

    printf("    Stream '%s' created: region=%zuKB, slot=%zuKB\n",
            signal_name.c_str(), STREAM_REGION_SIZE / 1024, STREAM_SLOT_CAP / 1024);

    bool server_ok = server.start(
        [&](const std::string& method, const uint8_t* data, size_t size,
            const std::string& req_id, int client_fd) {
            printf("    [Server] Request: method=%s, size=%zu, req_id=%s\n",
                    method.c_str(), size, req_id.c_str());
            
            std::vector<uint8_t> reply(size);
            for (size_t i = 0; i < size; i++) {
                reply[i] = static_cast<uint8_t>(data[i] * 2);
            }

            server.send_reply(req_id, client_fd, reply.data(), reply.size());
            printf("    [Server] Reply sent: %zu bytes\n", reply.size());
        });

    if (!server_ok) {
        fprintf(stderr, "Server start failed\n");
        return;
    }

    printf("    Server started on %s\n", sock_path.c_str());
    std::this_thread::sleep_for(std::chrono::milliseconds(5000));

    std::thread publisher([&](){
        std::vector<uint8_t> frame(STREAM_SLOT_CAP - 64);
        for (int i = 0; i < STREAM_COUNT; i++) {
            memset(frame.data(), static_cast<int>(i & 0xFF), frame.size());
            memcpy(frame.data(), &i, sizeof(int));

            server.publish(signal_name, frame.data(), frame.size());
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
        }
    });

    if (publisher.joinable()) {
        publisher.join();
    }

    server.stop();
}

void ProcessWait() {
    sigset_t set;
    sigemptyset(&set);
    sigaddset(&set, SIGINT);
    sigaddset(&set, SIGTERM);
    sigprocmask(SIG_BLOCK, &set, nullptr);

    int sigValue = 0;
    sigwait(&set, &sigValue);
}

int main() {
    printf("memfd_ipc middleware server\n");
    run_server();
    ProcessWait();
    printf("\nServer test complete.\n");
    return 0;
}