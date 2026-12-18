#pragma once


struct WAL_HEADER {

};
class WAL {
public:
    WAL(const char* path);
    void append();
private:
    int fd = -1;
    int uid = 0;
};