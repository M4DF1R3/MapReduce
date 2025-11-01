# Compiler and flags
CC = gcc
CFLAGS = -Wall -Werror -pthread

# Target executable
EXEC = wordcount

# Object files
OBJS = distwc.o mapreduce.o threadpool.o

# Target to link all object files into the final executable
$(EXEC): $(OBJS)
	$(CC) $(CFLAGS) $(OBJS) -o $(EXEC)

# Target to compile threadpool.c
threadpool.o: threadpool.c threadpool.h
	$(CC) $(CFLAGS) -c threadpool.c -o threadpool.o

# Target to compile mapreduce.c
mapreduce.o: mapreduce.c mapreduce.h
	$(CC) $(CFLAGS) -c mapreduce.c -o mapreduce.o

# Target to compile distwc.c
distwc.o: distwc.c
	$(CC) $(CFLAGS) -c distwc.c -o distwc.o

# Clean target to remove all object files and executable
clean:
	rm -f $(OBJS) $(EXEC) result-*.txt
