CC      ?= gcc
CFLAGS  ?= -O2 -g
WARN    := -std=gnu11 -Wall -Wextra -Werror -Wshadow -Wformat=2
LDLIBS  := -pthread
SRC     := $(wildcard src/*.c)
BIN     := proxy

all: $(BIN)

$(BIN): $(SRC) $(wildcard src/*.h)
	$(CC) $(CFLAGS) $(WARN) -pthread $(SRC) -o $@ $(LDLIBS)

# Сборка с ThreadSanitizer: make tsan
tsan: $(SRC) $(wildcard src/*.h)
	$(CC) -O1 -g -fsanitize=thread $(WARN) -pthread $(SRC) -o proxy-tsan $(LDLIBS)

clean:
	rm -f $(BIN) proxy-tsan

.PHONY: all tsan clean
