#include "wal.hpp"
#include <algorithm>
#include <fcntl.h>
#include <stdexcept>

WAL::WAL(const char *path)
{
    fd = open(path, O_RDWR | O_APPEND | O_CREAT, 0644);
    if (fd == -1)
        throw std::runtime_error("Failed to open WAL file");
}

std::vector<LogEntry> WAL::replay()
{
    std::vector<LogEntry> entries;
    lseek(fd, 0, SEEK_SET);

    WAL_HEADER hdr;
    while (read_bytes(&hdr, sizeof(hdr)))
    {
        LogEntry entry;
        entry.index = hdr.index;
        entry.term  = hdr.term;
        entry.op    = static_cast<Operation>(hdr.op);

        entry.key.resize(hdr.key_size);
        if (hdr.key_size > 0 && !read_bytes(entry.key.data(), hdr.key_size))
            break;

        if (hdr.value_size > 0)
        {
            entry.value.resize(hdr.value_size);
            if (!read_bytes(entry.value.data(), hdr.value_size))
                break;
        }

        entries.push_back(std::move(entry));
    }

    return entries;
}

int WAL::append_entry(const LogEntry &entry)
{
    WAL_HEADER hdr{};
    hdr.index      = entry.index;
    hdr.term       = entry.term;
    hdr.op         = static_cast<uint32_t>(entry.op);
    hdr.key_size   = static_cast<uint32_t>(entry.key.size());
    hdr.value_size = static_cast<uint32_t>(entry.value.size());

    if (!write_bytes(&hdr, sizeof(hdr)))               return -1;
    if (hdr.key_size   && !write_bytes(entry.key.data(),   hdr.key_size))   return -1;
    if (hdr.value_size && !write_bytes(entry.value.data(), hdr.value_size)) return -1;
    return 0;
}

bool WAL::write_bytes(const void *buf, size_t len)
{
    const auto *p = static_cast<const uint8_t *>(buf);
    while (len > 0)
    {
        ssize_t n = ::write(fd, p, len);
        if (n < 0) { if (errno == EINTR) continue; return false; }
        p += n; len -= static_cast<size_t>(n);
    }
    return true;
}

bool WAL::read_bytes(void *buf, size_t len)
{
    auto *p = static_cast<uint8_t *>(buf);
    while (len > 0)
    {
        ssize_t n = ::read(fd, p, len);
        if (n == 0) return false;
        if (n < 0)  { if (errno == EINTR) continue; return false; }
        p += n; len -= static_cast<size_t>(n);
    }
    return true;
}
