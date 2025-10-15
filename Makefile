CC=clang
CFLAGS=-Wall -Wextra -Werror -std=c11 -pedantic

.PHONY: all
all: word-count

word-count: word-count.c kvlist.o mr.o hash.o
	$(CC) $(CFLAGS) $^ -o $@

%.o: %.c
	$(CC) $(CFLAGS) -c $<

.PHONY: clean
clean:
	-rm -f word-count *.o

.PHONY: format
format:
	clang-format -i *.c *.h

.PHONY: check-format
check-format:
	clang-format --dry-run --Werror *.c *.h