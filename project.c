#include <stdio.h>
#include <stdlib.h>
#include <pthread.h>
#include <string.h>
#include <unistd.h>

#define BUFFER_SIZE 3
#define TOTAL_LOGS 6  // Total logs to produce (e.g., 2 producers making 3 logs each)

// 1. Shared Bounded Buffer
char buffer[BUFFER_SIZE][100];
int in = 0, out = 0, count = 0;

// 2. Tracking variables
int produced = 0;
int consumed = 0;

// 3. Synchronization tools
pthread_mutex_t mutex = PTHREAD_MUTEX_INITIALIZER;
pthread_cond_t not_full = PTHREAD_COND_INITIALIZER;
pthread_cond_t not_empty = PTHREAD_COND_INITIALIZER;

// --- PRODUCER THREAD ---
void* producer(void* arg) {
    int id = *(int*)arg;
    char* logs[] = {"[Login Success]", "[Error 404]", "[Disk Space Low]"};

    while (1) {
        pthread_mutex_lock(&mutex);

        // Wait if buffer is full
        while (count == BUFFER_SIZE) {
            printf("Producer %d: Buffer Full! Waiting for Consumer....\n", id);
            pthread_cond_wait(&not_full, &mutex);
        }

        // Stop if we have produced enough logs
        if (produced >= TOTAL_LOGS) {
            pthread_mutex_unlock(&mutex);
            break;
        }

        // Create and add log to buffer
        char msg[100];
        sprintf(msg, "Created Log %s", logs[produced % 3]);
        strcpy(buffer[in], msg);
        in = (in + 1) % BUFFER_SIZE;
        count++;
        produced++;

        printf("Producer %d: %s.\n", id, msg);
        printf("Producer %d: Mutex Locked. Added to buffer.\n", id);

        pthread_cond_signal(&not_empty); // Wake up a consumer
        pthread_mutex_unlock(&mutex);

        sleep(1); // Pause to make output easy to read
    }
    return NULL;
}

// --- CONSUMER THREAD ---
void* consumer(void* arg) {
    int id = *(int*)arg;

    while (1) {
        pthread_mutex_lock(&mutex);

        // Wait if buffer is empty
        while (count == 0) {
            if (consumed >= TOTAL_LOGS) { // Stop if all logs are consumed
                pthread_mutex_unlock(&mutex);
                return NULL;
            }
            pthread_cond_wait(&not_empty, &mutex);
        }

        // Safety check to stop
        if (consumed >= TOTAL_LOGS) {
            pthread_mutex_unlock(&mutex);
            break;
        }

        // Remove log from buffer
        char msg[100];
        strcpy(msg, buffer[out]);
        out = (out + 1) % BUFFER_SIZE;
        count--;
        consumed++;

        printf("Consumer %d: Mutex Locked. Removed Log from buffer.\n", id);

        pthread_cond_signal(&not_full); // Wake up a producer
        pthread_mutex_unlock(&mutex);

        // Write to file (done outside the lock for simplicity)
        printf("Consumer %d: Saving Log to 'system_log.txt'.\n", id);
        FILE *file = fopen("system_log.txt", "a");
        fprintf(file, "%s\n", msg);
        fclose(file);

        sleep(1); // Pause to make output easy to read
    }
    return NULL;
}

// --- MAIN FUNCTION ---
int main() {
    printf("[Main] Buffer initialized. Starting threads.\n\n");

    // Clear any old log file
    FILE *f = fopen("system_log.txt", "w");
    if(f) fclose(f);

    pthread_t prod1, prod2, cons1, cons2;
    int id1 = 1, id2 = 2;

    // Create 2 Consumers and 2 Producers
    pthread_create(&cons1, NULL, consumer, &id1);
    pthread_create(&cons2, NULL, consumer, &id2);
    pthread_create(&prod1, NULL, producer, &id1);
    pthread_create(&prod2, NULL, producer, &id2);

    // Wait for all threads to finish
    pthread_join(prod1, NULL);
    pthread_join(prod2, NULL);
    pthread_join(cons1, NULL);
    pthread_join(cons2, NULL);

    printf("\n[Main] All threads finished. Check 'system_log.txt'.\n");
    return 0;
}
