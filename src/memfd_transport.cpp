#include "memfd_ipc/memfd_transport.h"
#include "memfd_ipc/memfd_helper.h"
#include <unistd.h>
#include <sys/socket.h>
#include <sys/un.h>
#include <sys/epoll.h>
#include <fcntl.h>
#include <unistd.h>
#include <cstring>
#include <cerrno>
#include <cstdio>
#include <algorithm>
#include <sys/stat.h>
namespace memfd_ipc {
static constexpr int MAX_EVENTS = 64;
static constexpr size_t RECV_BUF_SIZE = sizeof(ControlHeader) + 64;

MemfdTransport::MemfdTransport() = default;

MemfdTransport::~MemfdTransport() {
    stop_listen();
    disconnect();
}

bool MemfdTransport::listen(const std::string& path) {
    path_ = path;
    unlink(path.c_str());

    sock_fd_ = socket(AF_UNIX, SOCK_SEQPACKET, 0);
    if (sock_fd_ < 0) return false;

    int val = 1;
    setsockopt(sock_fd_, SOL_SOCKET, SO_REUSEADDR, &val, sizeof(val));

    struct sockaddr_un addr{};
    addr.sun_family = AF_UNIX;
    strncpy(addr.sun_path, path.c_str(), sizeof(addr.sun_path) - 1);

    if (bind(sock_fd_, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) < 0) {
        ::close(sock_fd_);
        sock_fd_ = -1;
        return false;
    }

    chmod(path.c_str(), 0666);
    ::listen(sock_fd_, 128);

    int flags = fcntl(sock_fd_, F_GETFL);
    fcntl(sock_fd_, F_SETFL, flags | O_NONBLOCK);

    running_.store(true);
    connected_.store(true);
    io_thread_ = std::thread(&MemfdTransport::server_loop, this);

    return true;
}

void MemfdTransport::stop_listen() {
    running_.store(false);
    if (quit_pipe_[1] >= 0) {
        char c = 'Q';
        ::write(quit_pipe_[1], &c, 1);
    }

    if (io_thread_.joinable()) io_thread_.join();

    {
        std::lock_guard<std::mutex> lk(clients_mutex_);
        for (auto& [fd, _] : clients_) ::close(fd);
        clients_.clear();
    }

    if (sock_fd_ >= 0) {
        ::close(sock_fd_);
        sock_fd_ = -1;
    }

    if (!path_.empty()) {
        unlink(path_.c_str());
        path_.clear();
    }

    connected_.store(false);
}

bool MemfdTransport::connect(const std::string& path) {
    path_ = path;
    sock_fd_ = socket(AF_UNIX, SOCK_SEQPACKET, 0);
    if (sock_fd_ < 0) return false;

    struct sockaddr_un addr {};
    addr.sun_family = AF_UNIX;
    strncpy(addr.sun_path, path.c_str(), sizeof(addr.sun_path) - 1);

    if (::connect(sock_fd_, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) < 0) {
        ::close(sock_fd_);
        sock_fd_ = -1;
        return false;
    }

    connected_.store(true);
    running_.store(true);
    io_thread_ = std::thread(&MemfdTransport::client_loop, this);
    return true;
}

void MemfdTransport::disconnect() {
    running_.store(false);
    if (quit_pipe_[1] >= 0) {
        char c = 'Q';
        ::write(quit_pipe_[1], &c, 1);
    }

    if (io_thread_.joinable()) io_thread_.join();

    if (sock_fd_ >= 0) {
        ::close(sock_fd_);
        sock_fd_ = -1;
    }

    connected_.store(false);
}

bool MemfdTransport::send(const MemfdPacket& pkt, int memfd) {
    return send_to(sock_fd_, pkt, memfd);
}

bool MemfdTransport::send_to(int client_fd, const MemfdPacket& pkt, int memfd) {
    if (client_fd < 0) return false;

    uint8_t buf[sizeof(ControlHeader)];
    size_t written = 0;
    if (!pkt.serialize(buf, sizeof(buf), written)) return false;

    if(memfd >= 0) {
        struct iovec iov = {buf, written};
        char cmsg_buf[CMSG_SPACE(sizeof(int))];
        memset(cmsg_buf, 0, sizeof(cmsg_buf));

        struct msghdr msg{};
        msg.msg_iov = &iov;
        msg.msg_iovlen = 1;
        msg.msg_control = cmsg_buf;
        msg.msg_controllen = sizeof(cmsg_buf);

        struct cmsghdr* cmsg = CMSG_FIRSTHDR(&msg);
        cmsg->cmsg_level = SOL_SOCKET;
        cmsg->cmsg_type = SCM_RIGHTS;
        cmsg->cmsg_len = CMSG_LEN(sizeof(int));
        memcpy(CMSG_DATA(cmsg), &memfd, sizeof(int));

        return sendmsg(client_fd, &msg, 0) == static_cast<ssize_t>(written);
    } else {
        return ::send(client_fd, buf, written, 0) == static_cast<ssize_t>(written);
    }
}

std::vector<int> MemfdTransport::client_fds() const {
    std::lock_guard<std::mutex> lk(clients_mutex_);
    std::vector<int> fds;
    fds.reserve(clients_.size());
    for (auto& [fd, _] : clients_) fds.push_back(fd);
    return fds;
}

void MemfdTransport::server_loop() {
    if (pipe(quit_pipe_) < 0) return;

    int epfd = epoll_create1(EPOLL_CLOEXEC);
    if (epfd < 0) return;

    auto add_epoll = [&](int fd, uint32_t events) {
        struct epoll_event ev{};
        ev.events = events;
        ev.data.fd = fd;
        epoll_ctl(epfd, EPOLL_CTL_ADD, fd, &ev);
    };

    add_epoll(sock_fd_, EPOLLIN);
    add_epoll(quit_pipe_[0], EPOLLIN);

    struct epoll_event events[MAX_EVENTS];

    while (running_.load()) {
        int n = epoll_wait(epfd, events, MAX_EVENTS, 200);
        if (n < 0) {
            if (errno == EINTR) continue;
            break;
        }

        for (int i = 0; i < n; i++) {
            int fd = events[i].data.fd;

            if (fd == quit_pipe_[0]) goto done;

            if (fd == sock_fd_) {
                struct sockaddr_un caddr{};
                socklen_t clen = sizeof(caddr);
                int cfd = accept(sock_fd_, reinterpret_cast<sockaddr*>(&caddr), &clen);
                if (cfd >= 0) {
                    int flags = fcntl(cfd, F_GETFL);
                    fcntl(cfd, F_SETFL, flags | O_NONBLOCK);
                    add_epoll(cfd, EPOLLIN | EPOLLET);
                    std::lock_guard<std::mutex> lk(clients_mutex_);
                    clients_[cfd] = true;
                }
            } else {
                handle_data(fd);
            }
        }
    }

done:
    ::close(quit_pipe_[0]);
    ::close(quit_pipe_[1]);
    quit_pipe_[0] = quit_pipe_[1] = -1;
    ::close(epfd);
}

void MemfdTransport::client_loop() {
    if (pipe(quit_pipe_) < 0) return;

    int epfd = epoll_create1(EPOLL_CLOEXEC);
    if (epfd < 0) return;

    struct epoll_event ev{};
    ev.events = EPOLLIN;
    ev.data.fd = sock_fd_;
    epoll_ctl(epfd, EPOLL_CTL_ADD, sock_fd_, &ev);

    ev.data.fd = quit_pipe_[0];
    epoll_ctl(epfd, EPOLL_CTL_ADD, quit_pipe_[0], &ev);

    struct epoll_event events[MAX_EVENTS];

    while (running_.load()) {
        int n = epoll_wait(epfd, events, MAX_EVENTS, 200);
        if (n < 0) {
            if (errno == EINTR) continue;
            break;
        }

        for (int i = 0; i < n; i++) {
            if (events[i].data.fd == quit_pipe_[0]) goto done;
            if (events[i].data.fd == sock_fd_) {
                handle_data(sock_fd_);
            }
        }
    }

done:
    ::close(quit_pipe_[0]);
    ::close(quit_pipe_[1]);
    quit_pipe_[0] = quit_pipe_[1] = -1;
    ::close(epfd);

    if (disc_cb_) disc_cb_(sock_fd_);
}

void MemfdTransport::handle_data(int fd) {
    uint8_t buf[sizeof(ControlHeader) + 64];

    struct iovec iov = {buf, sizeof(buf)};
    char cmsg_buf[CMSG_SPACE(sizeof(int))];
    memset(cmsg_buf, 0, sizeof(cmsg_buf));

    struct msghdr msg{};
    msg.msg_iov = &iov;
    msg.msg_iovlen = 1;
    msg.msg_control = cmsg_buf;
    msg.msg_controllen = sizeof(cmsg_buf);

    size_t nread = recvmsg(fd, &msg, MSG_DONTWAIT);
    if (nread <= 0) {
        if (nread == 0 || (errno != EAGAIN && errno != EWOULDBLOCK)) {
            {
                std::lock_guard<std::mutex> lk(clients_mutex_);
                clients_.erase(fd);
            }
            if (fd != sock_fd_) ::close(fd);
            if (disc_cb_) disc_cb_(fd);
        }

        return;
    }

    int received_fd = -1;
    struct cmsghdr* cmsg = CMSG_FIRSTHDR(&msg);
    if (cmsg && cmsg->cmsg_level == SOL_SOCKET &&
        cmsg->cmsg_type == SCM_RIGHTS &&
        cmsg->cmsg_len == CMSG_LEN(sizeof(int))) {
        memcpy(&received_fd, CMSG_DATA(cmsg), sizeof(int));
    }

    MemfdPacket pkt;
    if (pkt.deserialize(buf, static_cast<size_t>(nread))) {
        if (pkt_cb_) pkt_cb_(pkt, received_fd, fd);
    } else if (received_fd >= 0) {
        ::close(received_fd);
    }
}
}