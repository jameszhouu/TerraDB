#pragma once
#include <algorithm>
#include <cerrno>
#include <chrono>
#include <cstdint>
#include <cstddef>
#include <new>
#include <poll.h>
#include <string>
#include <system_error>
#include <thread>
#include <utility>
#include <sys/time.h>
#include <unistd.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <fcntl.h>
#include "raft_types.hpp"

// Largest key and value accepted from the network. Lengths arrive before the
// data, so without a limit one bad header could ask for gigabytes.
constexpr uint64_t MAX_KEY_SIZE   = 1u << 20;   // 1 MiB
constexpr uint64_t MAX_VALUE_SIZE = 16u << 20;  // 16 MiB

inline bool net_write(int fd, const void* buf, size_t len) {
    const auto* p = static_cast<const uint8_t*>(buf);
    while (len > 0) {
        ssize_t n = ::write(fd, p, len);
        if (n < 0 && errno == EINTR) continue;
        if (n <= 0) return false;
        p += n; len -= static_cast<size_t>(n);
    }
    return true;
}

inline bool net_read(int fd, void* buf, size_t len) {
    auto* p = static_cast<uint8_t*>(buf);
    while (len > 0) {
        ssize_t n = ::read(fd, p, len);
        if (n < 0 && errno == EINTR) continue;
        if (n <= 0) return false;
        p += n; len -= static_cast<size_t>(n);
    }
    return true;
}

// Read `len` bytes into `out`. Memory grows as data arrives, so a peer that only
// claims to send a lot costs nothing. on_progress runs after each chunk.
template <typename F>
bool net_read_string(int fd, std::string& out, uint64_t len, F on_progress) {
    try {
        out.clear();
        while (out.size() < len) {
            size_t have = out.size();
            size_t step = static_cast<size_t>(std::min<uint64_t>(len - have, 1u << 20));
            out.resize(have + step);
            if (!net_read(fd, out.data() + have, step)) return false;
            on_progress();
        }
        return true;
    } catch (const std::bad_alloc&) {
        return false;
    }
}

inline bool net_read_string(int fd, std::string& out, uint64_t len) {
    return net_read_string(fd, out, len, [] {});
}

// Read and throw away `len` bytes.
inline bool net_discard(int fd, uint64_t len) {
    char buf[4096];
    while (len > 0) {
        size_t step = static_cast<size_t>(std::min<uint64_t>(len, sizeof(buf)));
        if (!net_read(fd, buf, step)) return false;
        len -= step;
    }
    return true;
}

// Bind and listen on `port`. Throws if the port is unavailable.
inline int listen_on(uint16_t port) {
    auto fail = [&](int fd) {
        int saved = errno;
        if (fd >= 0) ::close(fd);
        throw std::system_error(saved, std::generic_category(),
                                "cannot listen on port " + std::to_string(port));
    };
    int fd = ::socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) fail(fd);
    int opt = 1;
    setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));

    sockaddr_in addr{};
    addr.sin_family      = AF_INET;
    addr.sin_addr.s_addr = INADDR_ANY;
    addr.sin_port        = htons(port);
    if (::bind(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) < 0) fail(fd);
    if (::listen(fd, 128) < 0) fail(fd);
    return fd;
}

// Accept one connection and run handler(fd) on its own thread. Running out of
// descriptors or threads drops the connection and backs off briefly.
template <typename F>
void accept_and_serve(int listen_fd, F handler) {
    int fd = ::accept(listen_fd, nullptr, nullptr);
    if (fd >= 0) {
        try {
            std::thread([fd, handler = std::move(handler)] { handler(fd); ::close(fd); }).detach();
            return;
        } catch (const std::system_error&) {
            ::close(fd);
        }
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(10));
}

// Connect to host:port, returning -1 on failure. With timeout_ms > 0, the
// connect and every later read or write fails after that long without progress.
inline int connect_to_peer(const std::string& host, uint16_t port, int timeout_ms = 0) {
    int fd = ::socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) return -1;

    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port   = htons(port);
    inet_pton(AF_INET, host.c_str(), &addr.sin_addr);

    int flags = ::fcntl(fd, F_GETFL);
    if (timeout_ms > 0) {
        timeval tv{timeout_ms / 1000, (timeout_ms % 1000) * 1000};
        setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
        setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof(tv));
        ::fcntl(fd, F_SETFL, flags | O_NONBLOCK);
    }

    bool ok = ::connect(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) == 0;
    if (!ok && timeout_ms > 0 && errno == EINPROGRESS) {
        pollfd p{fd, POLLOUT, 0};
        int err = 0;
        socklen_t len = sizeof(err);
        ok = ::poll(&p, 1, timeout_ms) == 1 &&
             getsockopt(fd, SOL_SOCKET, SO_ERROR, &err, &len) == 0 && err == 0;
    }
    if (!ok) {
        ::close(fd);
        return -1;
    }
    if (timeout_ms > 0) ::fcntl(fd, F_SETFL, flags);
    return fd;
}

inline bool write_log_entry(int fd, const LogEntry& e) {
    struct { uint64_t index, term, op, key_len, val_len; } hdr{
        e.index, e.term, static_cast<uint64_t>(e.op),
        e.key.size(), e.value.size()
    };
    if (!net_write(fd, &hdr, sizeof(hdr))) return false;
    if (!e.key.empty()   && !net_write(fd, e.key.data(),   e.key.size()))   return false;
    if (!e.value.empty() && !net_write(fd, e.value.data(), e.value.size())) return false;
    return true;
}

template <typename F>
bool read_log_entry(int fd, LogEntry& e, F on_progress) {
    struct { uint64_t index, term, op, key_len, val_len; } hdr{};
    if (!net_read(fd, &hdr, sizeof(hdr))) return false;
    if (hdr.key_len > MAX_KEY_SIZE || hdr.val_len > MAX_VALUE_SIZE) return false;
    e.index = hdr.index;
    e.term  = hdr.term;
    // Operations we do not know have no effect, but still take up a log slot.
    e.op    = hdr.op <= static_cast<uint64_t>(Operation::DELETE)
                  ? static_cast<Operation>(hdr.op) : Operation::NOOP;
    return net_read_string(fd, e.key, hdr.key_len, on_progress) &&
           net_read_string(fd, e.value, hdr.val_len, on_progress);
}
