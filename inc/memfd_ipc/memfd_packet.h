#pragma once

#include <cstdint>
#include <cstring>
#include <string>
#include <endian.h>

namespace memfd_ipc {
static constexpr uint32_t MAGIC = 0x4D464431;  // "MFD1"
static constexpr uint16_t VERSION = 1;

struct __attribute__((packed)) ControlHeader {
    uint32_t magic;
    uint16_t version;
    uint8_t type;
    uint8_t flags;
    uint32_t seq_num;
    uint32_t payload_size;
    uint32_t crc32;
    char request_id[36];
    uint16_t service_name_len;
    char service_name[64];
    uint16_t method_name_len;
    char method_name[64];
};

static_assert(sizeof(ControlHeader) == 100, "ControlHeader size mismatch");

enum class PacketType : uint8_t {
    REQUEST     = 0,
    REPLY       = 1,
    NOTIFY      = 2,
    SUBSCRIBE   = 3,
    UNSUBSCRIBE = 4,
    ACK         = 5,
};

class MemfdPacket {
public:
    MemfdPacket();

    bool serialize(uint8_t* buf, size_t buf_size, size_t& written) const;
    bool deserialize(const uint8_t* buf, size_t len);
    PachetType type() const { return static_cast<PacketType>(hdr_.type);}
    void set_type(PacketType t) { hdr_.type = static_cast<uint8_t>(t); }
    uint32_t seq_num() const { return be32toh(hdr_.seq_num); }
    void set_seq_num(uint32_t s) {hdr_.seq_num = htobe32(s); }
    uint32_t payload_size() const { return be32toh(hdr_.payload_size); }
    void set_payload_size(uint32_t sz) { hdr_.payload_size = htobe32(sz); }
    std::string request_id() const;
    void set_request_id(const std::string& id);
    std::string service_name() const;
    void set_service_name(const std::string& name);
    std::string method_name() const;
    void set_method_name(const std::string& name);
    uint32_t compute_crc() const;
    void finalize_crc() { hdr_.crc32 = htobe32(compute_crc()); }
    bool verify_crc() const;
    const ControlHeader& header() const { return hdr_; }

private:
    ControlHeader hdr_;
};

}