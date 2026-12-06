#pragma once

#include <string>
#include <cstdint>
#include <cstddef>

namespace memfd_ipc {

class MemfdHelper {
public:
    static int create(const std::string& name, size_t size);
    static void* map(int fd, size_t size, bool writable);
    static void unmap(void* addr, size_t size);
    static void close(int fd);
    static void close_and release(int fd);
    static bool send_fd(int sock, int fd_to_send);
    static int recv_fd(int sock);
    static uint32_t crc32(const uint8_t* data, size_t len);
};

}