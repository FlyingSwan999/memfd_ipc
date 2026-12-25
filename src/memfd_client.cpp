#include "memfd_ipc/memfd_client.h"
#include "memfd_ipc/memfd_helper.h"
#include <unistd.h>
#include <cstdio>
#include <cstring>
#include <chrono>
#include <random>
#include <sys/stat.h>

namespace memfd_ipc {
static std::string generate_uuid() {
    static std::mt19937 rng(std::random_device{}());
    std::uniform_int_distribution<uint32_t> dist(0, 0xFFFFFFFF);
    char buf[40];
    snprintf(buf, sizeof(buf), "%08x-%04x-%04x-%04x-%08x%04x",
             dist(rng), dist(rng) & 0xFFFF, dist(rng) & 0xFFFF,
             dist(rng) & 0xFFFF, dist(rng), dist(rng) & 0xFFFF);
    return std::string(buf);
}

MemfdClient::MemfdClient(const std::string& service_path) : service_path_(service_path)
{

}

MemfdClient::~MemfdClient() {

}

bool MemfdClient::connect() {
    if (connected_.load()) return true;

    transport_.set_packet_callback(
        [this](const MemfdPacket& pkt, int memfd, int /*source_fd*/) {
            on_packet(pkt, memfd);
        }
    );

    transport_.set_disconnect_callback([this](int) {
        connected_.store(false);
        if (svc_cb_) svc_cb_(false);
    });

    if (!transport_.connect(service_path_)) return false;

    connected_.store(true);
    if (svc_cb_) svc_cb_(true);
    return true;
}

void MemfdClient::disconnect() {
    transport_.disconnect();
    data_plane_.release_all();
    connected_.store(false);
}

bool MemfdClient::is_connected() const {
    return connected_.load();
}

bool MemfdClient::request_sync(const std::string& method,
                                const uint8_t* data, size_t size,
                                uint8_t* out_buf, size_t& out_size,
                                int timeout_ms) {
    if (!connect()) return false;

    int req_fd = data_plane_.allocate_oneshot(size);
    if (req_fd < 0) return false;

    void *req_buf = data_plane_.get_oneshot_buffer(req_fd);
    memcpy(req_buf, data, size);

    MemfdPacket pkt;
    pkt.set_type(PacketType::REQUEST);
    pkt.set_seq_num(seq_.fetch_add(1));
    pkt.set_payload_size(static_cast<uint32_t>(size));
    pkt.set_service_name(service_path_);
    pkt.set_method_name(method);
    pkt.set_request_id(generate_uuid());
    pkt.finalize_crc();

    auto pending = std::make_shared<PendingRequest>();
    {
        std::lock_guard<std::mutex> lk(pending_mutex_);
        pending_[pkt.request_id()] = pending;
    }

    if (!transport_.send(pkt, req_fd)) {
        std::lock_guard<std::mutex> lk(pending_mutex_);
        pending_.erase(pkt.request_id());
        data_plane_.release_oneshot(req_fd);
        return false;
    }

    data_plane_.release_oneshot(req_fd);

    auto future = pending->promise.get_future();
    auto status = future.wait_for(std::chrono::milliseconds(timeout_ms));

    {
        std::lock_guard<std::mutex> lk(pending_mutex_);
        pending_.erase(pkt.request_id());
    }

    if (status != std::future_status::ready) return false;

    auto [success, reply_data] = future.get();
    if (!success) return false;

    size_t copy_sz = std::min(reply_data.size(), out_size);
    memcpy(out_buf, reply_data.data(), copy_sz);
    out_size = copy_sz;
    return true;
}

void MemfdClient::request_async(const std::string& method, const uint8_t * data, size_t size,
                                ReplyCallback cb, int timeout_ms) {
    if (!connect()) {
        if (cb) cb(false, nullptr, 0);
        return;
    }

    int req_fd = data_plane_.allocate_oneshot(size);
    if (req_fd < 0) {
        if (cb) cb(false, nullptr, 0);
        return;
    }

    void * req_buf = data_plane_.get_oneshot_buffer(req_fd);
    memcpy(req_buf, data, size);

    MemfdPacket pkt;
    pkt.set_type(PacketType::REQUEST);
    pkt.set_seq_num(seq_.fetch_add(1));
    pkt.set_payload_size(static_cast<uint32_t>(size));
    pkt.set_service_name(service_path_);
    pkt.set_method_name(method);
    pkt.set_request_id(generate_uuid());
    pkt.finalize_crc();

    {
        std::lock_guard<std::mutex> lk(pending_mutex_);
        async_cbs_[pkt.request_id()] = std::move(cb);
    }

    if (!transport_.send(pkt, req_fd)) {
        std::lock_guard<std::mutex> lk(pending_mutex_);
        auto it = async_cbs_.find(pkt.request_id());
        if (it != async_cbs_.end()) {
            if (it->second) it->second(false, nullptr, 0);
            async_cbs_.erase(it);
        }
    }

    data_plane_.release_oneshot(req_fd);
}

bool MemfdClient::subscribe(const std::string& signal, NotifyCallback cb) {
    if (!connect()) return false;

    {
        std::lock_guard<std::mutex> lk(sub_mutex_);
        subscriptions_[signal] = { std::move(cb), signal };
    }

    MemfdPacket pkt;
    pkt.set_type(PacketType::SUBSCRIBE);
    pkt.set_seq_num(seq_.fetch_add(1));
    pkt.set_service_name(signal);
    pkt.finalize_crc();

    return transport_.send(pkt);
}

bool MemfdClient::unsubscribe(const std::string& signal) {
    {
        std::lock_guard<std::mutex> lk(sub_mutex_);
        subscriptions_.erase(signal);
    }

    data_plane_.release_stream(signal);

    MemfdPacket pkt;
    pkt.set_type(PacketType::UNSUBSCRIBE);
    pkt.set_seq_num(seq_.fetch_add(1));
    pkt.set_service_name(signal);
    pkt.finalize_crc();

    return transport_.send(pkt);
}

bool MemfdClient::poll_stream(const std::string& signal) {
    auto * ring = data_plane_.get_stream(signal);
    if (!ring) return false;

    constexpr size_t STACK_BUF = 64 * 1024;
    uint8_t stack_buf[STACK_BUF];
    uint8_t* buf = stack_buf;
    uint32_t buf_cap = STACK_BUF;

    uint32_t data_size = buf_cap;
    if (!ring->read(buf, data_size)) return false;

    NotifyCallback cb;
    {
        std::lock_guard<std::mutex> lk(sub_mutex_);
        auto it = subscriptions_.find(signal);
        if (it == subscriptions_.end()) return false;
        cb = it->second.callback;
    }

    if (cb) cb(buf, data_size);
    return true;
}

void MemfdClient::on_packet(const MemfdPacket& pkt, int memfd) {
    switch (pkt.type()) {
        case PacketType::REPLY:
            on_reply(pkt, memfd);
            break;
        case PacketType::NOTIFY:
            on_notify(pkt, memfd);
            break;
        case PacketType::ACK:
            on_subscribe_ack(pkt, memfd);
            break;
        default:
            if (memfd >= 0) ::close(memfd);
            break;
    }
}

void MemfdClient::on_reply(const MemfdPacket& pkt, int memfd) {
    std::string req_id = pkt.request_id();
    uint32_t payload_sz = pkt.payload_size();

    std::vector<uint8_t> reply_data;
    if (memfd >= 0 && payload_sz > 0) {
        struct stat st;
        if (fstat(memfd, &st) == 0 && static_cast<size_t>(st.st_size) >= payload_sz) {
            void *addr = MemfdHelper::map(memfd, payload_sz, true);
            if (addr) {
                reply_data.assign(static_cast<uint8_t*>(addr), static_cast<uint8_t*>(addr) + payload_sz);
                MemfdHelper::unmap(addr, payload_sz);
            }
        }
        MemfdHelper::close(memfd);
    }

    {
        std::lock_guard<std::mutex> lk(pending_mutex_);
        auto it = pending_.find(req_id);
        if (it != pending_.end()) {
            it->second->promise.set_value({true, std::move(reply_data)});
            pending_.erase(it);
            return;
        }

        auto cb_it = async_cbs_.find(req_id);
        if (cb_it != async_cbs_.end()) {
            if (cb_it->second) {
                cb_it->second(true, reply_data.data(), reply_data.size());
            }

            async_cbs_.erase(cb_it);
            return;
        }
    }
}

void MemfdClient::on_notify(const MemfdPacket& pkt, int memfd) {
    std::string signal = pkt.service_name();

    if (memfd >= 0) {
        uint32_t sz = pkt.payload_size();
        void *addr = MemfdHelper::map(memfd, sz, false);
        if (addr) {
            NotifyCallback cb;
            {
                std::lock_guard<std::mutex> lk(sub_mutex_);
                auto it = subscriptions_.find(signal);
                if (it != subscriptions_.end()) cb = it->second.callback;
            }

            if (cb) cb(static_cast<uint8_t*>(addr), sz);
            MemfdHelper::unmap(addr, sz);
        }

        MemfdHelper::close(memfd);
    } else {
        poll_stream(signal);
    }
}

void MemfdClient::on_subscribe_ack(const MemfdPacket& pkt, int memfd) {
    std::string signal = pkt.service_name();
    uint32_t region_size = pkt.payload_size();

    if (memfd >= 0 && region_size > 0) {
        data_plane_.attach_stream(signal, memfd, region_size);
        ::close(memfd);
    }
}
}