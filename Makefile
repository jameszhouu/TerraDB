CXX      = clang++
CXXFLAGS = -std=c++20 -Wall -Wextra -Iinclude -O2 -pthread -MMD -MP
LDFLAGS  = -pthread

SRCS = src/engine.cpp src/wal.cpp src/raft.cpp src/server.cpp src/main.cpp
OBJS = $(SRCS:.cpp=.o)
TARGET = terradb

CLI_SRCS = src/cli.cpp
CLI_OBJS = $(CLI_SRCS:.cpp=.o)
CLI = cli

CLIENT_SRCS = src/client.cpp
CLIENT_OBJS = $(CLIENT_SRCS:.cpp=.o)
CLIENT = client

.PHONY: all clean test

all: $(TARGET) $(CLI) $(CLIENT)

$(TARGET): $(OBJS)
	$(CXX) $(LDFLAGS) -o $@ $^

$(CLI): $(CLI_OBJS)
	$(CXX) $(LDFLAGS) -o $@ $^

$(CLIENT): $(CLIENT_OBJS)
	$(CXX) $(LDFLAGS) -o $@ $^

src/%.o: src/%.cpp
	$(CXX) $(CXXFLAGS) -c -o $@ $<

-include $(OBJS:.o=.d) $(CLI_OBJS:.o=.d) $(CLIENT_OBJS:.o=.d)

test: all
	bash tests/run_tests.sh
	python3 tests/test_durability.py
	python3 tests/test_robustness.py

clean:
	rm -f src/*.d $(OBJS) $(CLI_OBJS) $(CLIENT_OBJS) $(TARGET) $(CLI) $(CLIENT)
