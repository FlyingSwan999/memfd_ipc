#include "memfd_ipc/memfd_server.h"
#include "memfd_ipc/memfd_helper.h"
#include <unistd.h>
#include <cstdio>
#include <cstring>
#include <algorithm>
#include <sys/stat.h>

namespace memfd_ipc {
MemfdServer::MemfdServer(const std::string& service_path)
    : service_path_(service_path) {}

MemfdServer::~MemfdServer() {
    stop();
}

bool MemfdServer::start(RequestHandler handler) {
    handler_ = std::move(handler);

    transport_.set_packet_callback(
        [this](const MemfdPacket& pkt, int memfd, int source_fd) {
            on_packet(pkt, memfd, source_fd);
    });

    if (!transport_.listen(service_path_)) return false;

    running_.store(true);
    return true;
}

void MemfdServer::stop() {
    running_.store(false);
    transport_.stop_listen();
    data_plane_.release_all();

    std::lock_guard<std::mutex> lk(sub_mutex_);
    client_subs_.clear();
}

bool MemfdServer::send_reply(const std::string& request_id, int client_fd,
                             const uint8_t* data, size_t size) {
    if (client_fd < 0 || !data || size == 0) return false;

    int reply_fd = data_plane_.allocate_oneshot(size);
    if (reply_fd < 0) return false;

    void *buf = data_plane_.get_oneshot_buffer(reply_fd);
    memcpy(buf, data, size);

    MemfdPacket pkt;
    pkt.set_type(PacketType::REPLY);
    pkt.set_seq_num(seq_.fetch_add(1));
    pkt.set_payload_size(static_cast<uint32_t>(size));
    pkt.set_request_id(request_id);
    pkt.finalize_crc();

    bool ok = transport_.send_to(client_fd, pkt, reply_fd);
    data_plane_.release_oneshot(reply_fd);
    return ok;
}

bool MemfdServer::publish(const std::string& signal, const uint8_t* data, size_t size) {
    auto * ring = data_plane_.get_stream(signal);
    if (!ring) return false;

    if (!ring->write(data, static_cast<uint32_t>(size))) {
        return false;
    }

    MemfdPacket pkt;
    pkt.set_type(PacketType::NOTIFY);
    pkt.set_seq_num(seq_.fetch_add(1));
    pkt.set_service_name(signal);
    pkt.set_payload_size(0);
    pkt.finalize_crc();

    std::lock_guard<std::mutex> lk(sub_mutex_);
    for (auto& [client_fd, sub] : client_subs_) {
        if (sub.signals.count(signal)) {
            transport_.send_to(client_fd, pkt);
        }
    }

    return true;
}

bool MemfdServer::create_stream(const std::string& signal, size_t region_size,
                                uint32_t slot_capacity) {
    return data_plane_.create_stream(signal, region_size, slot_capacity);
}

void MemfdServer::on_packet(const MemfdPacket& pkt, int memfd, int client_fd) {
    switch(pkt.type()) {
        case PacketType::REQUEST:
            on_request(pkt, memfd, client_fd);
            break;
        case PacketType::SUBSCRIBE:
            on_subscribe(pkt, client_fd);
            break;
        case PacketType::UNSUBSCRIBE:
            on_unsubscribe(pkt, client_fd);
            break;
        default:
            if (memfd >= 0) ::close(memfd);
            break;
    }
}

void MemfdServer::on_request(const MemfdPacket& pkt, int memfd, int client_fd) {
    std::string method = pkt.method_name();
    std::string req_id = pkt.request_id();
    uint32_t payload_sz = pkt.payload_size();

    std::vector<uint8_t> req_data;
    if (memfd >= 0 && payload_sz > 0) {
        struct stat st;
        if (fstat(memfd, &st) == 0 && static_cast<size_t>(st.st_size) >= payload_sz) {
            void * addr = MemfdHelper::map(memfd, payload_sz, true);
            if (addr) {
                req_data.assign(static_cast<uint8_t*>(addr),
                                static_cast<uint8_t*>(addr) + payload_sz);
                MemfdHelper::unmap(addr, payload_sz);
            }
        } else {
            fprintf(stderr, "[Server] memfd size mismatch: expected: %u, actual=%ld\n",
                    payload_sz, (long)st.st_size);
        }
        MemfdHelper::close(memfd);
    }

    if (handler_) {
        handler_(method, req_data.data(), req_data.size(), req_id, client_fd);
    }
}

void MemfdServer::on_subscribe(const MemfdPacket& pkt, int client_fd) {
    std::string signal = pkt.service_name();
    if (signal.empty() || client_fd < 0) return;

    {
        std::lock_guard<std::mutex> lk(sub_mutex_);
        client_subs_[client_fd].signals.insert(signal);
    }

    int stream_fd = data_plane_.get_stream_fd(signal);
    if (stream_fd < 0) {
        fprintf(stderr, "[MemfdServer] No stream '%s' created yet\n", signal.c_str());
        return;
    }

    auto* ring = data_plane_.get_stream(signal);
    uint32_t region_size = 0;
    if (ring) {
        region_size = pkt.payload_size();
    }

    int dup_fd = dup(stream_fd);
    if (dup_fd < 0) return;

    MemfdPacket ack;
    ack.set_type(PacketType::ACK);
    ack.set_seq_num(seq_.fetch_add(1));
    ack.set_service_name(signal);
    ack.set_payload_size(static_cast<uint32_t>(get_stream_size(signal)));
    ack.finalize_crc();

    transport_.send_to(client_fd, ack, dup_fd);
    ::close(dup_fd);
}

void MemfdServer::on_unsubscribe(const MemfdPacket& pkt, int client_fd) {
    std::string signal = pkt.service_name();

    std::lock_guard<std::mutex> lk(sub_mutex_);
    auto it = client_subs_.find(client_fd);
    if (it != client_subs_.end()) {
        it->second.signals.erase(signal);
        if (it->second.signals.empty()) {
            client_subs_.erase(it);
        }
    }
}

size_t MemfdServer::get_stream_size(const std::string& signal) {
    return data_plane_.get_stream_size(signal);
}
}