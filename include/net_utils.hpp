#pragma once
#include <cstdint>
#include <cstddef>
#include <string>
#include <unistd.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <fcntl.h>
#include "raft_types.hpp"

inline bool net_write(int fd, const void* buf, size_t len) {
    const auto* p = static_cast<const uint8_t*>(buf);
    while (len > 0) {
        ssize_t n = ::write(fd, p, len);
        if (n <= 0) return false;
        p += n; len -= static_cast<size_t>(n);
    }
    return true;
}

inline bool net_read(int fd, void* buf, size_t len) {
    auto* p = static_cast<uint8_t*>(buf);
    while (len > 0) {
        ssize_t n = ::read(fd, p, len);
        if (n <= 0) return false;
        p += n; len -= static_cast<size_t>(n);
    }
    return true;
}

inline int connect_to_peer(const std::string& host, uint16_t port) {
    int fd = ::socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) return -1;

    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port   = htons(port);
    inet_pton(AF_INET, host.c_str(), &addr.sin_addr);

    if (::connect(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) < 0) {
        ::close(fd);
        return -1;
    }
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

inline bool read_log_entry(int fd, LogEntry& e) {
    struct { uint64_t index, term, op, key_len, val_len; } hdr{};
    if (!net_read(fd, &hdr, sizeof(hdr))) return false;
    e.index = hdr.index;
    e.term  = hdr.term;
    e.op    = static_cast<Operation>(hdr.op);
    e.key.resize(hdr.key_len);
    e.value.resize(hdr.val_len);
    if (hdr.key_len > 0 && !net_read(fd, e.key.data(),   hdr.key_len)) return false;
    if (hdr.val_len > 0 && !net_read(fd, e.value.data(), hdr.val_len)) return false;
    return true;
}
