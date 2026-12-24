#include "wal.hpp"
#include <algorithm>
#include <fcntl.h>
#include <stdexcept>

WAL::WAL(const char *path)
{
    int fd = open(path, O_RDWR | O_APPEND | O_CREAT, 0644);
    if (fd == -1)
    {
        throw std::runtime_error("Failed to open logs file");
    }
    else
    {
        this->fd = fd;
    }
}

std::vector<WALEntry> WAL::replay()
{
    std::vector<WALEntry> entries;
    lseek(fd, 0, SEEK_SET);

    WAL_HEADER header;
    while (read(&header, sizeof(header)))
    {
        WALEntry entry;
        entry.header = header;

        entry.key.resize(header.key_size);
        if (header.key_size > 0 && !read(entry.key.data(), header.key_size))
            break;

        if (header.value_size > 0)
        {
            entry.value.resize(header.value_size);
            if (!read(entry.value.data(), header.value_size))
                break;
        }

        uid = std::max(uid, static_cast<int>(header.uid) + 1);
        entries.push_back(std::move(entry));
    }

    return entries;
}

int WAL::append(const Request &request, const WAL_HEADER &header)
{
    if (!write(&header, sizeof(header)))
    {
        return -1;
    }
    if (header.key_size != 0 && !write(request.key.data(), header.key_size))
    {
        return -1;
    }
    if (header.value_size != 0 && !write(request.value.value().data(), header.value_size))
    {
        return -1;
    }
    uid++;
    return 1;
}

int WAL::write(const void *buf, size_t len)
{
    const auto *ptr = static_cast<const unsigned char *>(buf);
    size_t remaining = len;
    while (remaining > 0)
    {
        ssize_t n = ::write(fd, ptr, remaining);
        if (n < 0)
        {
            if (errno == EINTR)
                continue;
            return false;
        }
        ptr += static_cast<size_t>(n);
        remaining -= static_cast<size_t>(n);
    }
    return true;
}

int WAL::read(void *buf, size_t len)
{
    auto *ptr = static_cast<unsigned char *>(buf);
    size_t remaining = len;
    while (remaining > 0)
    {
        ssize_t n = ::read(fd, ptr, remaining);
        if (n == 0)
            return false;
        if (n < 0)
        {
            if (errno == EINTR)
                continue;
            return false;
        }
        ptr += static_cast<size_t>(n);
        remaining -= static_cast<size_t>(n);
    }
    return true;
}