#pragma once

#include <atomic>
#include <cstdint>
#include <cstring>
#include <cstddef>

namespace memfd_ipc {
struct alignas(64) RingBufferHeader {
    std::atomic<uint64_t> write_seq{0};
    std::atomic<uint32_t> write_slot{0};
    std::atomic<uint64_t> write_timestamp{0};

    char pad0_[64 - 3*sizeof(uint64_t) - sizeof(uint32_t)];

    std::atomic<uint64_t> read_seq{0};
    std::atomic<uint32_t> read_slot{0};
    std::atomic<uint64_t> read_timestamp{0};

    char pad1_[64 - 3*sizeof(uint64_t) - sizeof(uint32_t)];

    uint32_t slot_count;
    uint32_t slot_capacity;
    uint32_t total_size;

    std::atomic<uint64_t> drop_count{0};
    std::atomic<uint64_t> overrun_count{0};

    char pad2_[64 - 4*sizeof(uint32_t) - 2*sizeof(uint64_t)];

    void init(uint32_t slots, uint32_t cap, uint32_t total) {
        write_seq.store(0, std::memory_order_relaxed);
        write_slot.store(0, std::memory_order_relaxed);
        read_seq.store(0, std::memory_order_relaxed);
        read_slot.store(0, std::memory_order_relaxed);
        slot_count = slots;
        slot_capacity = cap;
        total_size = total;
        drop_count.store(0, std::memory_order_relaxed);
        overrun_count.store(0, std::memory_order_relaxed);
    }
};

struct alignas(8) SlotHeader {
    std::atomic<uint64_t> sequence;
    std::atomic<uint32_t> data_size;
    std::atomic<uint64_t> state;
    uint32_t crc32;
};

static_assert(sizeof(SlotHeader) == 32, "SlotHeader size");

class SharedRingBuffer {
public:
    bool attach(void* base, size_t size, bool writable);
    static bool init(void* base, size_t size, uint32_t slot_capacity);
    bool write(const uint8_t* data, uint32_t size);
    bool read(uint8_t* out_buf, uint32_t& out_size);
    bool has_new_data() const;
    uint64_t write_sequence() const;
    uint64_t drops() const;
    uint64_t overruns() const;

private:
    RingBufferHeader* hdr_ = nullptr;
    uint8_t* slots_base_ = nullptr;
    bool writable_ = false;
    SlotHeader* slot_at(uint32_t idx);
    uint8_t* slot_data(uint32_t idx);
};
}