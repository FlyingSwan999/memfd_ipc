#pragma once

#include <string>
#include <unordered_map>
#include <cstdint>
#include <cstddef>
#include "memfd_ipc/shared_ring_buffer.h"

namespace memfd_ipc {
class MemfdDataPlane {
public:
    MemfdDataPlane();
    ~MemfdDataPlane();

    int allocate_oneshot(size_t size);
    void* get_oneshot_buffer(int fd);
    void release_oneshot(int fd);
    bool create_stream(const std::string& name, size_t size, uint32_t slot_capacity);
    bool attach_stream(const std::string& name, int fd, size_t size);
    SharedRingBuffer* get_stream(const std::string& name);
    size_t get_stream_size(const std::string& name) const;
    int get_stream_fd(const std::string& name);
    void release_stream(const std::string& name);
    void release_all();

private:
    struct OneShotRegion {
        int fd = -1;
        void* addr = nullptr;
        size_t size = 0;
    };

    struct StreamRegion {
        int fd = -1;
        void* addr = nullptr;
        size_t size = 0;
        SharedRingBuffer ring;
    };

    std::unordered_map<int, OneShotRegion> oneshot_regions_;
    std::unordered_map<std::string, StreamRegion> stream_regions_;
};

}