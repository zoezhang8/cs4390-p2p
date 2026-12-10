# CS4390 P2P project makefile
#   make -f makefile        builds ./tracker and peer1/peer ... peer13/peer
#   make clean              removes executables
CC      = gcc
CFLAGS  = -Wall -Wextra -Wno-format-truncation -O2 -pthread
LDLIBS  = -lm
PEERS   = $(addprefix peer,1 2 3 4 5 6 7 8 9 10 11 12 13)

all: tracker peers

tracker: tracker.c common.c common.h
	$(CC) $(CFLAGS) -o tracker tracker.c common.c $(LDLIBS)

# Compile peer.c once, then copy the executable into each peer folder
peers: peer.c common.c common.h download.c download.h
	mkdir -p peer1 && $(CC) $(CFLAGS) -o peer1/peer peer.c common.c download.c $(LDLIBS)
	for p in $(filter-out peer1,$(PEERS)); do mkdir -p $$p && cp peer1/peer $$p/peer; done

clean:
	rm -f tracker $(addsuffix /peer,$(PEERS))

.PHONY: all peers clean
