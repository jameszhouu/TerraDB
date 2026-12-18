#pragma once
#include <string>

enum class StatusCode
{
    Ok,
    Error
};

struct Status
{
    StatusCode status_code;
    std::string message;
};

struct Response
{
    Status status;
    std::optional<std::string> response;
};