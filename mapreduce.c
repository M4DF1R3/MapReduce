#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include "mapreduce.h"
#include "threadpool.h"

typedef struct Node {
  char* key;
  char* value;
  struct Node* next;
} Node;

typedef struct {
    int size;
    struct Node* node;
} Partition;

typedef struct {
    char *filename;
    size_t size;
} FileInfo;

typedef struct {
    int partition_idx;
    Reducer reducer;
} ReducerArgs;

unsigned int num_partitions;
Partition **partitions_array; // Array of pointers to linked lists (heads).
Node **current_partition_array; // Array of pointers to the linked list node where the node is the next key to be reduced
pthread_mutex_t *partitions_mutex;
int *partitions_sjf;

/**
* Returns the size of a given file
* Parameters:
*     filename   - path of the file
*/
size_t get_file_size(char *filename) {
    struct stat fileStat;

    // Get file size using stat
    if (stat(filename, &fileStat) == 0) {
        return fileStat.st_size;
    }  else {
        perror("stat");
        return 0;
    }
}

/**
* Comparator for 2 given files
* Parameters:
*     a   - file a
*     b   - file b
*/
int compare_file_sizes(const void *a, const void *b) {
    FileInfo *fileA = (FileInfo *)a;
    FileInfo *fileB = (FileInfo *)b;

    if (fileA->size < fileB->size) return -1;
    if (fileA->size > fileB->size) return 1;
    return 0;
}

/**
* Comparator for 2 given partitions
* Parameters:
*     a   - partition a
*     b   - partition b
*/
int compare_partition_sizes(const void *a, const void *b) {
    int indexA = *(int *)a;
    int indexB = *(int *)b;
    
    // Compare the sizes of the partitions
    if (partitions_array[indexA]->size < partitions_array[indexB]->size) return -1;
    if (partitions_array[indexA]->size > partitions_array[indexB]->size) return 1;
    return 0;
}

/**
* Run the MapReduce framework
* Parameters:
*     file_count   - Number of files (i.e. input splits)
*     file_names   - Array of filenames
*     mapper       - Function pointer to the map function
*     reducer      - Function pointer to the reduce function
*     num_workers  - Number of threads in the thread pool
*     num_parts    - Number of partitions to be created
*/
void MR_Run(unsigned int file_count, char *file_names[], Mapper mapper, Reducer reducer, unsigned int num_workers, unsigned int num_parts) {
    num_partitions = num_parts;

    // Dynamic Array of Partions where each partion contains a dynamic array of KVP
    partitions_array = (Partition**)malloc(num_partitions * sizeof(Partition*));
    current_partition_array = (Node**)malloc(num_partitions * sizeof(Node*));
    partitions_mutex = malloc(num_partitions * sizeof(pthread_mutex_t));
    partitions_sjf = (int *)malloc(num_partitions * sizeof(int));

    for (int i = 0; i < num_partitions; i++) {
        partitions_array[i] = malloc(sizeof(Partition));
        partitions_array[i]->node = NULL;
        partitions_array[i]->size = 0;
        pthread_mutex_init(&partitions_mutex[i], NULL);
    }

    // Get the smallest file sizes
    FileInfo *file_info = malloc(file_count * sizeof(FileInfo));
    for (int i = 0; i < file_count; i++) {
        file_info[i].filename = file_names[i];
        file_info[i].size = get_file_size(file_names[i]);
    }
    qsort(file_info, file_count, sizeof(FileInfo), compare_file_sizes);

    ThreadPool_t *tp = ThreadPool_create(num_workers);
    tp->num_threads = num_workers;

    for (int i = 0; i < file_count; i++) {
        ThreadPool_add_job(tp, (thread_func_t) mapper, file_info[i].filename);
    }

    // Block until all threads are done running
    ThreadPool_check(tp);

    for (int i = 0; i < num_partitions; i++) {
        current_partition_array[i] = partitions_array[i]->node;
        partitions_sjf[i] = i;
    }

    // Sort jobs for SJF, partitions_sjf is the indices of the sorted partitions_array
    qsort(partitions_sjf, num_partitions, sizeof(int), compare_partition_sizes);
    for (int i = 0; i < num_partitions; i++) {
        ReducerArgs *rArgs = malloc(sizeof(ReducerArgs));
        rArgs->partition_idx = partitions_sjf[i];
        rArgs->reducer = reducer;
        ThreadPool_add_job(tp, (thread_func_t) MR_Reduce, (void *)rArgs);
    }

    ThreadPool_check(tp);
    ThreadPool_destroy(tp);
    for (int i = 0; i < num_partitions; i++) {
        // Free the linked list partition_array
        while (partitions_array[i]->node != NULL) {
            Node *current = partitions_array[i]->node;
            partitions_array[i]->node = current->next;
            free(current->key); // Only need to free key since value is freed by Reduce
            free(current);
        }
        free(partitions_array[i]);
    }
    free(file_info);
    free(partitions_array);
    free(current_partition_array);
    free(partitions_sjf);
    free(partitions_mutex);
}

/**
* Write a specific map output, a <key, value> pair, to a partition
* Traverses through the linked list and inserts in acending lexicographical order
* Parameters:
*     key           - Key of the output
*     value         - Value of the output
*/
void MR_Emit(char *key, char *value) {
    unsigned int partition_idx = MR_Partitioner(key, num_partitions);
    Node* newNode = (Node*)malloc(sizeof(Node));
    newNode->key = strdup(key);
    newNode->value = strdup(value);
    newNode->next = NULL;

    pthread_mutex_lock(&partitions_mutex[partition_idx]); // Lock the partition.

    // Check if the list is empty or if the new node should be the new head.
    if (partitions_array[partition_idx]->node == NULL || strcmp(partitions_array[partition_idx]->node->key, key) > 0) {
        if (partitions_array[partition_idx]->node != NULL) {
            // New head, point next to the rest of the link list
            newNode->next = partitions_array[partition_idx]->node;
        }
        partitions_array[partition_idx]->node = newNode;

    } else {
        // Find the correct position in the list for the new node.
        Node* current = partitions_array[partition_idx]->node;
        // If there is a next node and the next key is less than the current key
        while (current->next != NULL && strcmp(current->next->key, key) < 0) {
            current = current->next;
        }

        newNode->next = current->next;
        current->next = newNode;
    }
    partitions_array[partition_idx]->size += strlen(key);
    partitions_array[partition_idx]->size += strlen(value);
    pthread_mutex_unlock(&partitions_mutex[partition_idx]);  // Unlock after insertion.
}


unsigned int MR_Partitioner(char *key, unsigned int num_partitions) {
    unsigned long hash = 5381;
    int c;
    while ((c = *key++) != '\0') {
        hash = hash * 33 + c;
    }
    return hash % num_partitions;
}

/**
* Run the reducer callback function for each <key, (list of values)> 
* retrieved from a partition
* Parameters:
*     threadarg     - Pointer to a hidden args object
*/
void MR_Reduce(void *threadarg) {
    ReducerArgs *args = (ReducerArgs *)threadarg;
    int partition_idx = args->partition_idx;
    Reducer Reduce = args->reducer;

    while (true) {
        Node *current = current_partition_array[partition_idx];

        if (current == NULL) {
            free(args);
            return;
        }
        // Call the user-defined Reduce function on each key
        Reduce(current->key, partition_idx);
    }

}

/**
* Get the next value of the given key in the partition
* Parameters:
*     key           - Key of the values being reduced
*     partition_idx - Index of the partition containing this key
* Return:
*     char *        - Value of the next <key, value> pair if its key is the current key
*     NULL          - Otherwise
*/
char *MR_GetNext(char *key, unsigned int partition_idx) {
    // Current_partition_array[partition_idx] keeps track of the current node we have reduced up to
    Node *current_node = current_partition_array[partition_idx];
    
    while (current_node != NULL) {
        if (strcmp(current_node->key, key) == 0) {
            // Move to the current node to the next node
            current_partition_array[partition_idx] = current_node->next;
            char *value = current_node->value;
            
            return value;
        } else if (strcmp(current_node->key, key) > 0) {
            return NULL;
        }
    }
    
    return NULL;  // No more values for this key
}