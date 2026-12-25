#pragma once

#include <string>
#include <functional>
#include <thread>
#include <atomic>
#include <mutex>
#include <unordered_map>
#include <vector>

#include "memfd_ipc/memfd_packet.h"

namespace memfd_ipc {
class MemfdTransport {
public: 
    using PacketCallback = std::function<void(const MemfdPacket& pkt, int memfd, int source_fd)>;
    using DisconnectCallback = std::function<void(int fd)>;

    MemfdTransport();
    ~MemfdTransport();

    bool listen(const std::string& path);
    void stop_listen();
    bool connect(const std::string& path);
    void disconnect();
    bool send(const MemfdPacket& pkt, int memfd = -1);
    bool send_to(int client_fd, const MemfdPacket& pkt, int memfd = -1);

    void set_packet_callback(PacketCallback cb) { pkt_cb_ = std::move(cb); }
    void set_disconnect_callback(DisconnectCallback cb) { disc_cb_ = std::move(cb); }
    bool is_connected() const { return connected_.load(); }
    std::vector<int> client_fds() const;

private:
    void server_loop();
    void client_loop();
    void handle_data(int fd);

    int sock_fd_ = -1;
    std::string path_;
    std::atomic<bool> connected_{false};
    std::atomic<bool> running_{false};
    std::thread io_thread_;

    PacketCallback pkt_cb_;
    DisconnectCallback disc_cb_;

    mutable std::mutex clients_mutex_;
    std::unordered_map<int, bool> clients_;

    int quit_pipe_[2] = {-1, -1};
};

}