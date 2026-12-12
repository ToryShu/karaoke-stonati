CC      = gcc
CFLAGS  = -Wall -Wextra -std=gnu11 -g -Iinclude -pthread
COMMON  = $(wildcard src/common/*.c)

all: karaoke_server karaoke_client karaoke_worker

karaoke_server: $(wildcard src/server/*.c) $(COMMON)
	$(CC) $(CFLAGS) -o $@ $^

karaoke_client: $(wildcard src/client/*.c) $(COMMON)
	$(CC) $(CFLAGS) -o $@ $^

karaoke_worker: $(wildcard src/worker/*.c) $(COMMON)
	$(CC) $(CFLAGS) -o $@ $^

clean:
	rm -f karaoke_server karaoke_client karaoke_worker

.PHONY: all clean
