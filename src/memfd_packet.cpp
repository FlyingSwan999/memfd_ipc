#include "memfd_ipc/memfd_packet.h"
#include "memfd_ipc/memfd_helper.h"
#include <algorithm>

namespace memfd_ipc {
MemfdPacket::MemfdPacket() {
    memset(&hdr_, 0, sizeof(hdr_));
    hdr_.magic = htobe32(MAGIC);
    hdr_.version = htobe16(VERSION);
}

bool MemfdPacket::serialize(uint8_t* buf, size_t buf_size, size_t& written) const {
    if (buf_size < sizeof(ControlHeader)) return false;

    memcpy(buf, &hdr_, sizeof(ControlHeader));
    written = sizeof(ControlHeader);
    return true;
}

bool MemfdPacket::deserialize(const uint8_t* buf, size_t len) {
    if (len < sizeof(ControlHeader)) return false;

    memcpy(&hdr_, buf, sizeof(ControlHeader));

    if (be32toh(hdr_.magic) != MAGIC) return false;
    if (be16toh(hdr_.version) != VERSION) return false;

    return true;
}

std::string MemfdPacket::request_id() const {
    size_t len = strnlen(hdr_.request_id, sizeof(hdr_.request_id));
    return std::string(hdr_.request_id, len);
}

void MemfdPacket::set_request_id(const std::string& id) {
    memset(hdr_.request_id, 0, sizeof(hdr_.request_id));
    size_t n = std::min(id.size(), sizeof(hdr_.request_id) - 1);
    memcpy(hdr_.request_id, id.data(), n);
}

std::string MemfdPacket::service_name() const {
    uint16_t len = be16toh(hdr_.service_name_len);
    if (len > sizeof(hdr_.service_name)) len = sizeof(hdr_.service_name);
    return std::string(hdr_.service_name, len);
}

void MemfdPacket::set_service_name(const std::string& name) {
    memset(hdr_.service_name, 0, sizeof(hdr_.service_name));
    size_t n = std::min(name.size(), sizeof(hdr_.service_name) - 1);
    memcpy(hdr_.service_name, name.data(), n);
    hdr_.service_name_len = htobe16(static_cast<uint16_t>(n));
}

std::string MemfdPacket::method_name() const {
    uint16_t len = be16toh(hdr_.method_name_len);
    if (len > sizeof(hdr_.method_name)) len = sizeof(hdr_.method_name);
    return std::string(hdr_.method_name, len);
}

void MemfdPacket::set_method_name(const std::string& name) {
    memset(hdr_.method_name, 0, sizeof(hdr_.method_name));
    size_t n = std::min(name.size(), sizeof(hdr_.method_name) - 1);
    memcpy(hdr_.method_name, name.data(), n);
    hdr_.method_name_len = htobe16(static_cast<uint16_t>(n));
}

uint32_t MemfdPacket::compute_crc() const {
    size_t crc_offset = offsetof(ControlHeader, crc32);
    return MemfdHelper::crc32(reinterpret_cast<const uint8_t*>(&hdr_), crc_offset);
}

bool MemfdPacket::verify_crc() const {
    uint32_t expected = be32toh(hdr_.crc32);
    return compute_crc() == expected;
}
}