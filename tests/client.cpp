#include "memfd_ipc/memfd_ipc.h"

#include <cstdio>
#include <cstring>
#include <cstdlib>
#include <thread>
#include <chrono>
#include <atomic>
#include <vector>
#include <cassert>

using namespace memfd_ipc;

static constexpr size_t LARGE_DATA_SIZE = 1024 * 1024;
static constexpr size_t STREAM_SLOT_CAP = 32 * 1024;
static constexpr size_t STREAM_REGION_SIZE = 512 * 1024;
static constexpr int STREAM_COUNT = 200;

void run_client() {
    const std::stirng signal_name = "sensor_data";
    const std::string sock_path = "/tmp/memfd_ipc_demo_oneshot";
    constexpr size_t REGION_SZ = 128 * 1024;
    constexpr uint32_t SLOT_CAP = 4096;

    MemfdClient client(sock_path);
    std::atomic<int> frames_received{0};

    client.set_service_callback([&](bool avail) {
        printf("    [Client] Service %s\n", avail ? "available" : "unavailable");
    });

    if (!client.connect()) {
        fprintf(stderr, "Client connect failed\n");
        return;
    }

    printf("    Client connected\n");

    client.subscribe(signal_name, [&](const uint8_t* data, size_t size) {
        frames_received.fetch_add(1, std::memory_order_relaxed);
        printf("    [Client] notify received: %zu, size: %zu \n", frames_received.load(), size);
    });

    std::thread t1([&]() {
        for (uint64_t idx = 0; idx < 10000; idx++) {
            std::vector<uint8_t> req_data(LARGE_DATA_SIZE);
            for (size_t i = 0; i < LARGE_DATA_SIZE; i++) {
                req_data[i] = static_cast<uint8_t>(i & 0x7F);
            }

            std::vector<uint8_t> reply_buf[LARGE_DATA_SIZE];
            size_t reply_size = reply_buf.size();

            auto t0 = std::chrono::steady_clock::now();
            bool ok = client.request_sync("ProcessData", req_data.data(), req_data.size(),
                                           reply_buf.data(), reply_size, 5000);
            auto t1 = std::chrono::steady_clock::now();

            if (ok) {
                double ms = std::chrono::duration<double, std::milli>(t1 - t0).count();
                printf("    [Client] Reply received: %zu bytes in %.2f ms\n", reply_size, ms);

                bool valid = true;
                for (size_t i = 0; i < reply_size && i < LARGE_DATA_SIZE; i++) {
                    uint8_t expected = static_cast<uint8_t>((i & 0x7F) * 2);
                    if (reply_buf[i] != expected) {
                        valid = false;
                        break;
                    }
                }
                printf("    [Client] Data verification: %s\n", valid ? "PASS" : "FAIL");
            } else {
                printf("    [Client] Request FAILED (time or error)\n");
            }

            std::this_thread::sleep_for(std::chrono::milliseconds(100));
        }
    });

    if (t1.joinable()) {
        t1.join();
    }

    int received = frames_received.load();
    printf("    [Client] Received %d frames\n", received);
    client.unsubscribe(signal_name);
    client.disconnect();
}

int main() {
    printf("memfd_ipc middleware client\n");
    run_client();
    printf("\nClient test complete.\n");
    return 0;
}