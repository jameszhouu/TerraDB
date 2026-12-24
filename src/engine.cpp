#include "engine.hpp"

Engine::Engine()
{
    auto entries = wal.replay();
    for (const auto &entry : entries)
    {
        switch (entry.header.operation)
        {
        case Operation::PUT:
            store[entry.key] = entry.value;
            break;
        case Operation::DELETE:
            store.erase(entry.key);
            break;
        default:
            break;
        }
    }
}

Response Engine::execute(const Request &request)
{
    Response response;
    switch (request.operation)
    {
    case Operation::GET:
        response = _get(request, response);
        break;
    case Operation::PUT:
        response = _put(request, response);
        break;
    case Operation::DELETE:
        response = _delete(request, response);
        break;
    default:
        response.status_code = StatusCode::Error;
        response.status_message = "Operation not found";
    }
    return response;
}

Response Engine::_get(const Request &request, Response &response)
{
    // does not update logs
    if (!store.count(request.key))
    {
        response.status_code = StatusCode::Error;
        response.status_message = "Key does not exist in database";
    }
    else
    {
        response.status_code = StatusCode::Ok;
        response.status_message = "Key found!";
        response.response = store[request.key];
    }
    return response;
}
Response Engine::_put(const Request &request, Response &response)
{
    if (!request.value.has_value())
    {
        response.status_code = StatusCode::Error;
        response.status_message = "Request is missing value";
        return response;
    }
    WAL_HEADER header;
    header.operation = request.operation;
    header.uid = this->wal.uid;
    header.key_size = request.key.size();
    header.value_size = request.value.value().size();
    int ret = wal.append(request, header);
    if (ret == -1)
    {
        response.status_code = StatusCode::Error;
        response.status_message = "Failed to write to logs";
    }
    else
    {
        response.status_code = StatusCode::Ok;
        store[request.key] = request.value.value();
    }
    return response;
}
Response Engine::_delete(const Request &request, Response &response)
{
    if (!store.count(request.key))
    {
        response.status_code = StatusCode::Error;
        response.status_message = "Key does not exist inside database";
        return response;
    }
    WAL_HEADER header;
    header.operation = request.operation;
    header.uid = this->wal.uid;
    header.key_size = request.key.size();
    header.value_size = 0;
    int ret = wal.append(request, header);
    if (ret == -1)
    {
        response.status_code = StatusCode::Error;
        response.status_message = "Failed to write to logs";
    }
    else
    {
        response.status_code = StatusCode::Ok;
        store.erase(request.key);
    }
    return response;
}