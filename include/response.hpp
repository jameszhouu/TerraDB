#pragma once
#include <optional>
#include <string>

enum class StatusCode
{
    Ok,
    Error
};

struct Response
{
    StatusCode status_code;
    std::string status_message;
    std::optional<std::string> response;
};