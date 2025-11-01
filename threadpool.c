#include <stdlib.h>
#include "threadpool.h"

/**
* Wrapper function for calling Thread_run
* Parameters:
*     threadarg     - Pointer to args object
*/
void *Thread_Create_Wrapper(void *arg) {
    return Thread_run((ThreadPool_t *) arg);
}

/**
* C style constructor for creating a new ThreadPool object
* Parameters:
*     num - Number of threads to create
* Return:
*     ThreadPool_t* - Pointer to the newly created ThreadPool object
*/
ThreadPool_t *ThreadPool_create(unsigned int num) {
    ThreadPool_t *tp = (ThreadPool_t *)malloc(sizeof(ThreadPool_t));
    tp->destroy = false;
    tp->num_threads = num;
    
    // Initialize job queue
    tp->jobs.active_size = 0;
    tp->jobs.size = 0;
    tp->jobs.head = NULL;
    tp->jobs.tail = NULL;
    tp->threads = (pthread_t *)malloc(num * sizeof(pthread_t));

    pthread_mutex_init(&tp->mutex, NULL);
    pthread_cond_init(&tp->cond, NULL);
    pthread_cond_init(&tp->idle_cond, NULL);

    for (int i = 0; i < num; i++) {
        pthread_create(&tp->threads[i], NULL, Thread_Create_Wrapper, tp);
    }

    return tp;
}

/**
* C style destructor to destroy a ThreadPool object
* Parameters:
*     tp - Pointer to the ThreadPool object to be destroyed
*/
void ThreadPool_destroy(ThreadPool_t *tp) {
    tp->destroy = true;
    pthread_cond_broadcast(&(tp->cond));
    for (int i = 0; i < tp->num_threads; i++) {
        pthread_join(tp->threads[i], NULL);
    }
    pthread_cond_destroy(&(tp->idle_cond));
    pthread_cond_destroy(&(tp->cond));
    pthread_mutex_destroy(&(tp->mutex));
    free(tp->threads);
    free(tp);
}

/**
* Add a job to the ThreadPool's job queue
* Parameters:
*     tp   - Pointer to the ThreadPool object
*     func - Pointer to the function that will be called by the serving thread
*     arg  - Arguments for that function
* Return:
*     true  - On success
*     false - Otherwise
*/
bool ThreadPool_add_job(ThreadPool_t *tp, thread_func_t func, void *arg) {
    ThreadPool_job_t *new_job = (ThreadPool_job_t *)malloc(sizeof(ThreadPool_job_t));

    new_job->func = func;
    new_job->arg = arg;
    new_job->next = NULL;

    pthread_mutex_lock(&tp->mutex);
    if (tp->jobs.size == 0) {
        // If the queue is empty, the new job is both the head and the tail
        tp->jobs.head = new_job;
        tp->jobs.tail = new_job;
    } else {
        // Otherwise, add the new job at the tail of the queue
        tp->jobs.tail->next = new_job;
        tp->jobs.tail = new_job;
    }
    tp->jobs.size++;
    tp->jobs.active_size++;

    pthread_cond_signal(&tp->cond); // Signal any threads waiting for jobs that a new job has been added
    pthread_mutex_unlock(&tp->mutex);
    return true;
}

/**
* Get a job from the job queue of the ThreadPool object
* Parameters:
*     tp - Pointer to the ThreadPool object
* Return:
*     ThreadPool_job_t* - Next job to run
*/
ThreadPool_job_t *ThreadPool_get_job(ThreadPool_t *tp) {
    ThreadPool_job_t *job = NULL;

    if (tp->jobs.size > 0) {
        job = tp->jobs.head; // Get the first job in the queue
        tp->jobs.head = job->next; // Update the head to the next job
        tp->jobs.size--;
    }
    return job;
}

/**
* Start routine of each thread in the ThreadPool Object
* In a loop, check the job queue, get a job (if any) and run it
* Parameters:
*     tp - Pointer to the ThreadPool object containing this thread
*/
void *Thread_run(ThreadPool_t *tp) {
    ThreadPool_job_t *job = NULL;

    while (!tp->destroy) {
        // Lock the mutex to ensure thread safety when accessing the queue
        pthread_mutex_lock(&tp->mutex);

        // Wait until there is a job
        if (tp->jobs.size == 0) {
            if (tp->jobs.active_size == 0) {
                pthread_cond_signal(&tp->idle_cond);
            }
            pthread_cond_wait(&tp->cond, &tp->mutex);
        }

        // Get the next job
        job = ThreadPool_get_job(tp);

        pthread_mutex_unlock(&tp->mutex);

        if (job != NULL) {
            // Execute the job
            job->func(job->arg);
            tp->jobs.active_size--;
            free(job);
        }
    }

    // Exit the thread if the pool is shutting down
    pthread_exit(NULL);
}

/**
* Ensure that all threads are idle and the job queue is empty before returning
* Parameters:
*     tp - Pointer to the ThreadPool object
*/
void ThreadPool_check(ThreadPool_t *tp) {
    pthread_mutex_lock(&tp->mutex);
    while (tp->jobs.active_size > 0) {
        pthread_cond_wait(&tp->idle_cond, &tp->mutex);
    }
    pthread_mutex_unlock(&tp->mutex);
}