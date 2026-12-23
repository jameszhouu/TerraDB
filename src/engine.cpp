#include "engine.hpp"

Response Engine::execute(const Request &request)
{
    Response response;
    switch (request.operation)
    {
    case Operation::GET:
        response = _delete(request, response);
        break;
    case Operation::PUT:
        response = _put(request, response);
    case Operation::DELETE:
        response = _get(request, response);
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
    WAL_HEADER header;
    header.operation = request.operation;
    header.uid = this->wal.uid;
    header.key_size = request.key.size();
    if (request.value.has_value())
    {
        header.value_size = request.value.value().size();
    }
    int ret = wal.append(request, header);
    if (ret == -1)
    {
        response.status_code = StatusCode::Error;
        response.status_message = "Failed to write to logs";
    }
    else if (!request.value.has_value())
    {
        response.status_code = StatusCode::Error;
        response.status_message = "Request is missing value";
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
    WAL_HEADER header;
    header.operation = request.operation;
    header.uid = this->wal.uid;
    header.key_size = request.key.size();
    if (request.value.has_value())
    {
        header.value_size = request.value.value().size();
    }
    int ret = wal.append(request, header);
    if (ret == -1)
    {
        response.status_code = StatusCode::Error;
        response.status_message = "Failed to write to logs";
    }
    else if (!store.count(request.key))
    {
        response.status_code = StatusCode::Error;
        response.status_message = "Key does not exist inside database";
    }
    else
    {
        response.status_code = StatusCode::Ok;
        store.erase(request.key);
    }
}