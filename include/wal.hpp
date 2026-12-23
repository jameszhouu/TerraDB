#pragma once
#include "request.hpp"
#include <cerrno>
#include <cstddef>
#include <unistd.h>

struct WAL_HEADER
{
    Operation operation;
    uint64_t uid;
    uint32_t key_size;
    uint32_t value_size;
};

class WAL
{
public:
    int uid = 0;
    WAL(const char *path);
    int append(const Request &request, const WAL_HEADER &header);

private:
    int fd = -1;
    int write(const void *buf, size_t len);
};