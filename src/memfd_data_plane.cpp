#include "memfd_ipc/shared_ring_buffer.h"
#include "memfd_ipc/memfd_data_plane.h"
#include "memfd_ipc/memfd_helper.h"

#include <algorithm>
#include <chrono>
#include <cstdio>
#include <unistd.h>

namespace memfd_ipc {

bool SharedRingBuffer::attach(void* base, size_t size, bool writable) {
    if (!base || size < sizeof(RingBufferHeader) + sizeof(SlotHeader)) return false;

    hdr_ = reinterpret_cast<RingBufferHeader*>(base);
    writable_ = writable;

    if (hdr_->slot_count == 0 || hdr_->slot_capacity == 0) return false;

    size_t expected = sizeof(RingBufferHeader) + static_cast<size_t>(hdr_->slot_count) * (sizeof(SlotHeader) + hdr_->slot_capacity);
    if (size < expected) return false;

    slots_base_ = reinterpret_cast<uint8_t*>(base) + sizeof(RingBufferHeader);
    return true;
}

bool SharedRingBuffer::init(void * base, size_t size, uint32_t slot_capacity) {
    if (!base || slot_capacity == 0) return false;

    size_t header_sz = sizeof(RingBufferHeader);
    size_t slot_sz = sizeof(SlotHeader) + slot_capacity;

    if (size < header_sz + slot_sz) return false;
    uint32_t slot_count = static_cast<uint32_t>((size - header_sz) / slot_sz);

    if (slot_count < 2) return false;

    auto* hdr = reinterpret_cast<RingBufferHeader*>(base);
    hdr->init(slot_count, slot_capacity, static_cast<uint32_t>(size));

    uint8_t* slots = reinterpret_cast<uint8_t*>(base) + header_sz;
    for (uint32_t i = 0; i < slot_count; i++) {
        auto* sh = reinterpret_cast<SlotHeader*>(slots + i * slot_sz);
        sh->sequence.store(0, std::memory_order_relaxed);
        sh->data_size.store(0, std::memory_order_relaxed);
        sh->state.store(0, std::memory_order_relaxed);
        sh->crc32 = 0;
    }

    return true;
}

bool SharedRingBuffer::write(const uint8_t* data, uint32_t size) {
    if (!hdr_ || !writable_ || !data) return false;
    if (size > hdr_->slot_capacity) return false;

    uint32_t wslot = hdr_->write_slot.load(std::memory_order_relaxed);
    uint32_t next_slot = (wslot + 1) % hdr_->slot_count;

    SlotHeader* sh = slot_at(wslot);
    sh->state.store(1, std::memory_order_release);

    uint8_t* dst = slot_data(wslot);
    memcpy(dst, data, size);

    sh->data_size.store(size, std::memory_order_relaxed);
    sh->crc32 = MemfdHelper::crc32(data, size);
    uint64_t new_seq = hdr_->write_seq.load(std::memory_order_relaxed) + 1;
    sh->sequence.store(new_seq, std::memory_order_relaxed);
    sh->state.store(2, std::memory_order_release);

    hdr_->write_seq.store(new_seq, std::memory_order_release);
    hdr_->write_slot.store(next_slot, std::memory_order_release);

    auto now = std::chrono::steady_clock::now().time_since_epoch();
    hdr_->write_timestamp.store(
        std::chrono::duration_cast<std::chrono::nanoseconds>(now).count(), std::memory_order_relaxed);

    return true;
}

bool SharedRingBuffer::read(uint8_t* out_buf, uint32_t& out_size) {
    if (!hdr_ || writable_) return false;

    uint64_t wseq = hdr_->write_seq.load(std::memory_order_acquire);
    uint64_t rseq = hdr_->read_seq.load(std::memory_order_relaxed);

    if (wseq == rseq) return false;

    uint32_t wslot = hdr_->write_slot.load(std::memory_order_acquire);
    uint32_t target = (wslot == 0) ? (hdr_->slot_count -1) : (wslot -1);

    SlotHeader* sh = slot_at(target);
    int spins = 0;
    while (sh->state.load(std::memory_order_acquire) != 2) {
        if (++spins > 10000) return false;
#if defined(__x86_64__) || defined(__i368__)
        __builtin_ia32_pause();
#elif defined(__aarch64__)
        asm volatile("yield");
#endif
    }

    uint32_t data_sz = sh->data_size.load(std::memory_order_acquire);
    if (data_sz > out_size) {
        out_size = data_sz;
        return false;
    }

    const uint8_t* src = slot_data(target);
    memcpy(out_buf, src, data_sz);

    if (MemfdHelper::crc32(out_buf, data_sz) != sh->crc32) {
        hdr_->overrun_count.fetch_add(1, std::memory_order_relaxed);
        return false;
    }

    out_size = data_sz;
    hdr_->read_seq.store(wseq, std::memory_order_release);
    hdr_->read_slot.store(target, std::memory_order_release);

    auto now = std::chrono::steady_clock::now().time_since_epoch();
    hdr_->read_timestamp.store(
        std::chrono::duration_cast<std::chrono::nanoseconds>(now).count(), 
        std::memory_order_relaxed);

    return true;
}

bool SharedRingBuffer::has_new_data() const {
    if (!hdr_) return false;
    return hdr_->write_seq.load(std::memory_order_acquire) >
           hdr_->read_seq.load(std::memory_order_relaxed);
}

uint64_t SharedRingBuffer::write_sequence() const {
    return hdr_ ? hdr_->write_seq.load(std::memory_order_acquire) : 0;
}

uint64_t SharedRingBuffer::drops() const {
    return hdr_ ? hdr_->drop_count.load(std::memory_order_relaxed) : 0;
}

uint64_t SharedRingBuffer::overruns() const {
    return hdr_ ? hdr_->overrun_count.load(std::memory_order_relaxed) : 0;
}

SlotHeader* SharedRingBuffer::slot_at(uint32_t idx) {
    size_t slot_stride = sizeof(SlotHeader) + hdr_->slot_capacity;
    return reinterpret_cast<SlotHeader*>(slots_base_ + idx * slot_stride);
}

uint8_t* SharedRingBuffer::slot_data(uint32_t idx) {
    size_t slot_stride = sizeof(SlotHeader) + hdr_->slot_capacity;
    return slots_base_ + idx * slot_stride + sizeof(SlotHeader);
}

MemfdDataPlane::MemfdDataPlane() = default;

MemfdDataPlane::~MemfdDataPlane() {
    release_all();
}

int MemfdDataPlane::allocate_oneshot(size_t size) {
    std::string name = "ipc_os_" + std::to_string(getpid()) + "_" +
                        std::to_string(reinterpret_cast<uintptr_t>(this) & 0xFFFF);
    int fd = MemfdHelper::create(name, size);
    if (fd < 0) return -1;

    void *addr = MemfdHelper::map(fd, size, true);
    if (!addr) {
        MemfdHelper::close(fd);
        return -1;
    }

    oneshot_regions_[fd] = {fd, addr, size};
    return fd;
}

void* MemfdDataPlane::get_oneshot_buffer(int fd) {
    auto it = oneshot_regions_.find(fd);
    return (it != oneshot_regions_.end()) ? it->second.addr : nullptr;
}

void MemfdDataPlane::release_oneshot(int fd) {
    auto it = oneshot_regions_.find(fd);
    if (it == oneshot_regions_.end()) return;

    MemfdHelper::unmap(it->second.addr, it->second.size);
    MemfdHelper::close(it->second.fd);
    oneshot_regions_.erase(it);
}

bool MemfdDataPlane::create_stream(const std::string& name, size_t size, uint32_t slot_capacity) {
    int fd = MemfdHelper::create("ipc_stream_" + name, size);
    if (fd < 0) return false;

    void* addr = MemfdHelper::map(fd, size, true);
    if (!addr) {
        MemfdHelper::close(fd);
        return false;
    }

    if (!SharedRingBuffer::init(addr, size, slot_capacity)) {
        MemfdHelper::unmap(addr, size);
        MemfdHelper::close(fd);
        return false;
    }

    StreamRegion region;
    region.fd = fd;
    region.addr = addr;
    region.size = size;
    region.ring.attach(addr, size, true);
    stream_regions_[name] = std::move(region);

    return true;
}

bool MemfdDataPlane::attach_stream(const std::string& name, int fd, size_t size) {
    void* addr = MemfdHelper::map(fd, size, true);
    if (!addr) return false;

    StreamRegion region;
    region.fd = fd;
    region.addr = addr;
    region.size = size;
    region.ring.attach(addr, size, false);
    stream_regions_[name] = std::move(region);

    return true;
}

SharedRingBuffer* MemfdDataPlane::get_stream(const std::string& name) {
    auto it = stream_regions_.find(name);
    return (it != stream_regions_.end()) ? &it->second.ring : nullptr;
}

int MemfdDataPlane::get_stream_fd( const std::string& name) {
    auto it = stream_regions_.find(name);
    return (it != stream_regions_.end()) ? it->second.fd : -1;
}

size_t MemfdDataPlane::get_stream_size(const std::string& name) const {
    auto it = stream_regions_.find(name);
    return (it != stream_regions_.end()) ? it->second.size : 0;
}

void MemfdDataPlane::release_stream(const std::string& name) {
    auto it = stream_regions_.find(name);
    if (it == stream_regions_.end()) return;

    MemfdHelper::unmap(it->second.addr, it->second.size);
    MemfdHelper::close(it->second.fd);
    stream_regions_.erase(it);
}

void MemfdDataPlane::release_all() {
    for (auto& [fd, r] : oneshot_regions_) {
        MemfdHelper::unmap(r.addr, r.size);
        MemfdHelper::close(r.fd);
    }

    oneshot_regions_.clear();

    for (auto& [name, r] : stream_regions_) {
        MemfdHelper::unmap(r.addr, r.size);
        MemfdHelper::close(r.fd);
    }

    stream_regions_.clear();
}
}