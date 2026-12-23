#include "wal.hpp"
#include <fcntl.h>
#include <stdexcept>

WAL::WAL(const char *path)
{
    int fd = open(path, O_WRONLY | O_APPEND | O_WRONLY, 0644);
    if (fd == -1)
    {
        throw std::runtime_error("Failed to open logs file");
    }
    else
    {
        this->fd = fd;
    }
}

int WAL::append(const Request &request, const WAL_HEADER &header)
{
    if (!write(&header, sizeof(header)))
    {
        return -1;
    }
    if (header.key_size != 0 && !write(&request.key, header.key_size))
    {
        return -1;
    }
    if (header.value_size != 0 && !write(&request.value.value(), header.value_size))
    {
        return -1;
    }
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
            {
                continue;
            }
            return false;
        }
        ptr += static_cast<size_t>(n);
        remaining -= static_cast<size_t>(n);
    }
    return true;
}