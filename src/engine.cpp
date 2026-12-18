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
        response.status = {StatusCode::Error, "Operation not found"};
    }
    return response;
}

Response Engine::_get(const Request &request, Response &response)
{
    // does not update logs
    if (!store.count(request.key))
    {
        response.status.status_code = StatusCode::Error;
        response.status.message = "Key does not exist in database";
    }
    else
    {
        response.status.status_code = StatusCode::Ok;
        response.status.message = "Key found!";
        response.response = store[request.key];
    }
    return response;
}
Response Engine::_put(const Request &request, Response &response)
{
}
Response Engine::_delete(const Request &request, Response &response)
{
}