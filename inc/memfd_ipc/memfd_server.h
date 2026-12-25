#pragma once

#include <string>
#include <functional>
#include <memory>
#include <mutex>
#include <unordered_map>
#include <set>
#include <atomic>

#include "memfd_ipc/memfd_packet.h"
#include "memfd_ipc/memfd_transport.h"
#include "memfd_ipc/memfd_data_plane.h"

namespace memfd_ipc {
class MemfdServer {
public:
    using RequestHandler = std::function<void(
        const std::string& method,
        const uint8_t* data, size_t size,
        const std::string& request_id,
        int client_fd
    )>;

    explicit MemfdServer(const std::string& service_path);
    ~MemfdServer();
    bool start(RequestHandler handler);
    void stop();
    bool send_reply(const std::string& request_id, int client_fd,
                    const uint8_t* data, size_t size);
    bool publish(const std::string& signal, const uint8_t* data, size_t size);
    bool create_stream(const std::string& signal, size_t region_size, uint32_t slot_capacity);
    bool is_running() const { return running_.load(); }

private:
    void on_packet(const MemfdPacket& pkt, int memfd, int client_fd);
    void on_request(const MemfdPacket& pkt, int memfd, int client_fd);
    void on_subscribe(const MemfdPacket& pkt, int client_fd);
    void on_unsubscribe(const MemfdPacket& pkt, int client_fd);
    size_t get_stream_size(const std::string& signal);

    std::string service_path_;
    MemfdTransport transport_;
    MemfdDataPlane data_plane_;
    RequestHandler handler_;
    std::atomic<bool> running_{false};
    std::atomic<uint32_t> seq_{0};

    struct ClientSub {
        std::set<std::string> signals;
    };
    std::mutex sub_mutex_;
    std::unordered_map<int, ClientSub> client_subs_;
};
}