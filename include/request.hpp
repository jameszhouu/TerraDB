#pragma once
#include <string>
#include <optional>

enum class Operation
{
    GET,
    PUT,
    DELETE
};

struct Request
{
    Operation operation;
    std::string key;
    std::optional<std::string> value;
};