CXX      = clang++
CXXFLAGS = -std=c++20 -Wall -Wextra -Iinclude -O2 -pthread
LDFLAGS  = -pthread

SRCS = src/engine.cpp src/wal.cpp src/raft.cpp src/server.cpp src/main.cpp
OBJS = $(SRCS:.cpp=.o)
TARGET = terradb

CLI_SRCS = src/cli.cpp
CLI_OBJS = $(CLI_SRCS:.cpp=.o)
CLI = cli

.PHONY: all clean test

all: $(TARGET) $(CLI)

$(TARGET): $(OBJS)
	$(CXX) $(LDFLAGS) -o $@ $^

$(CLI): $(CLI_OBJS)
	$(CXX) $(LDFLAGS) -o $@ $^

src/%.o: src/%.cpp
	$(CXX) $(CXXFLAGS) -c -o $@ $<

test: all
	bash tests/run_tests.sh

clean:
	rm -f $(OBJS) $(CLI_OBJS) $(TARGET) $(CLI)
