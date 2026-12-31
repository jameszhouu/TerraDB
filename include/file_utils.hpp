#pragma once
#include <cerrno>
#include <cstddef>
#include <cstdint>
#include <fcntl.h>
#include <string>
#include <system_error>
#include <unistd.h>

// Durable file helpers. All of them throw std::system_error on failure, because
// a caller that ignores a failed write would go on to acknowledge lost data.

[[noreturn]] inline void throw_errno(const std::string &what)
{
    throw std::system_error(errno, std::generic_category(), what);
}

inline void write_all(int fd, const void *buf, size_t len)
{
    const auto *p = static_cast<const uint8_t *>(buf);
    while (len > 0)
    {
        ssize_t n = ::write(fd, p, len);
        if (n < 0)
        {
            if (errno == EINTR) continue;
            throw_errno("write");
        }
        p += n;
        len -= static_cast<size_t>(n);
    }
}

// Flush file contents to stable storage.
inline void durable_sync(int fd)
{
#ifdef __APPLE__
    // fsync() on macOS does not flush the drive's own cache.
    if (::fcntl(fd, F_FULLFSYNC) == 0) return;
#endif
    if (::fsync(fd) != 0) throw_errno("fsync");
}

// Make a create or rename of `path` itself durable.
inline void sync_parent_dir(const std::string &path)
{
    auto slash = path.rfind('/');
    std::string dir = slash == std::string::npos ? "." : path.substr(0, slash + 1);
    int fd = ::open(dir.c_str(), O_RDONLY);
    if (fd < 0) throw_errno("open " + dir);
    int rc = ::fsync(fd);
    int saved = errno;
    ::close(fd);
    errno = saved;
    if (rc != 0) throw_errno("fsync " + dir);
}

// Replace `path` so that a crash leaves either the old or the new contents.
inline void atomic_write_file(const std::string &path, const void *buf, size_t len)
{
    std::string tmp = path + ".tmp";
    int fd = ::open(tmp.c_str(), O_WRONLY | O_CREAT | O_TRUNC, 0644);
    if (fd < 0) throw_errno("open " + tmp);
    try
    {
        write_all(fd, buf, len);
        durable_sync(fd);
    }
    catch (...)
    {
        ::close(fd);
        throw;
    }
    ::close(fd);
    if (::rename(tmp.c_str(), path.c_str()) != 0) throw_errno("rename " + tmp);
    sync_parent_dir(path);
}
