#pragma once
#include <string>
#include <functional>
#include <memory>
#include <mutex>
#include <unordered_map>
#include <future>
#include <atomic>

#include "memfd_ipc/memfd_packet.h"
#include "memfd_ipc/memfd_transport.h"
#include "memfd_ipc/memfd_data_plane.h"

namespace memfd_ipc {
class MemfdClient {
    public:
    using ReplyCallback = std::function<void(bool success, const uint8_t* data, size_t size)>;
    using NotifyCallback = std::function<void(const uint8_t* data, size_t size)>;
    using ServiceCallback = std::function<void(bool available)>;

    explicit MemfdClient(const std::string& service_path);
    ~MemfdClient();

    bool connect();
    void disconnect();
    bool is_connected() const;

    bool request_sync(const std::string& method,
                    const uint8_t* data, size_t size,
                    uint8_t* out_buf, size_t& out_size,
                    int timeout_ms = 5000);
    void request_async(const std::string& method,
                    const uint8_t* data, size_t size,
                    ReplyCallback cb, int timeout_ms = 5000);
    bool subscribe(const std::string& signal, NotifyCallback cb);
    bool unsubscribe(const std::string& signal);
    bool poll_stream(const std::string& signal);
    void set_service_callback(ServiceCallback cb) {svc_cb_ = std::move(cb);}
    
    private:
    void on_packet(const MemfdPacket& pkt, int memfd);
    void on_reply(const MemfdPacket& pkt, int memfd);
    void on_notify(const MemfdPacket& pkt, int memfd);
    void on_subscribe_ack(const MemfdPacket& pkt, int memfd);

    std::string service_path_;
    MemfdTransport transport_;
    MemfdDataPlane data_plane_;

    std::atomic<uint32_t> seq_{0};
    std::atomic<bool> connected_{false};

    struct PendingRequest {
        std::promise<std::pair<bool, std::vector<uint8_t>>> promise;
    };
    std::mutex pending_mutex_;
    std::unordered_map<std::string, std::shared_ptr<PendingRequest>> pending_;
    std::unordered_map<std::string, ReplyCallback> async_cbs_;

    struct Subscription {
        NotifyCallback callback;
        std::string signal;
    };
    std::mutex sub_mutex_;
    std::unordered_map<std::string, Subscription> subscriptions_;

    ServiceCallback svc_cb_;
};

}  // namespace memfd_ipc