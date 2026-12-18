#include "wal.hpp"
#include <fcntl.h>
#include <stdexcept>

WAL::WAL(char* path) {
    int fd = open(path, O_WRONLY | O_APPEND | O_WRONLY, 0644);
    if (fd == -1) {
        throw std::runtime_error("Failed to open .wal file");
    }
}