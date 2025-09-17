#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <pthread.h>

// =======================
// Data Structures
// =======================

typedef struct version {
    char value[32];
    int commit_ts;              // commit timestamp of this version
    struct version *next;       // older version
} version_t;

typedef struct {
    char key[16];
    version_t *versions;        // head points to newest committed version
} kv_entry_t;

#define NKEYS 3
kv_entry_t store[NKEYS] = {
    {"A", NULL},
    {"B", NULL},
    {"C", NULL}
};

// Per-transaction write buffer
typedef struct {
    char key[16];
    char value[32];
} write_entry_t;

// Transaction structure
typedef struct {
    int tid;
    int start_ts;               // snapshot time
    int aborted;
    write_entry_t writes[8];    // simple fixed-size write set
    int write_count;
} txn_t;

pthread_mutex_t global_mutex = PTHREAD_MUTEX_INITIALIZER;
int global_ts = 1; // timestamp counter

// =======================
// Store / Transaction Helpers
// =======================

// Find store entry by key
kv_entry_t *find_entry(const char *key) {
    for (int i = 0; i < NKEYS; i++)
        if (strcmp(store[i].key, key) == 0) return &store[i];
    return NULL;
}

// Begin a new transaction
txn_t txn_begin(int tid) {
    pthread_mutex_lock(&global_mutex);
    int ts = global_ts++;
    pthread_mutex_unlock(&global_mutex);

    txn_t t;
    t.tid = tid;
    t.start_ts = ts;
    t.aborted = 0;
    t.write_count = 0;

    printf("T%d begin (start_ts=%d)\n", tid, ts);
    return t;
}

// Get value (snapshot read)
// First check write buffer (read-your-own-write), else use MVCC chain
const char *txn_get(txn_t *t, const char *key) {
    // Check local write buffer first
    for (int i = 0; i < t->write_count; i++) {
        if (strcmp(t->writes[i].key, key) == 0) {
            return t->writes[i].value;
        }
    }
    // Else, search committed versions
    kv_entry_t *e = find_entry(key);
    if (!e) return NULL;
    for (version_t *v = e->versions; v; v = v->next) {
        if (v->commit_ts <= t->start_ts) {
            return v->value;
        }
    }
    return NULL; // nothing visible
}

// Buffer a write
void txn_put(txn_t *t, const char *key, const char *val) {
    if (t->write_count >= 8) {
        printf("T%d write buffer full!\n", t->tid);
        t->aborted = 1;
        return;
    }
    strcpy(t->writes[t->write_count].key, key);
    strcpy(t->writes[t->write_count].value, val);
    t->write_count++;
    printf("T%d buffered write %s=%s\n", t->tid, key, val);
}

// Abort transaction
void txn_abort(txn_t *t) {
    t->aborted = 1;
    printf("T%d aborted\n", t->tid);
}

// Commit transaction: conflict check + install versions
void txn_commit(txn_t *t) {
    if (t->aborted) {
        printf("T%d cannot commit (already aborted)\n", t->tid);
        return;
    }

    pthread_mutex_lock(&global_mutex);
    int commit_ts = global_ts++;

    // Conflict check: if another committed version exists newer than start_ts
    for (int i = 0; i < t->write_count; i++) {
        kv_entry_t *e = find_entry(t->writes[i].key);
        if (e->versions && e->versions->commit_ts > t->start_ts) {
            printf("T%d abort due to conflict on key %s\n", t->tid, e->key);
            t->aborted = 1;
            pthread_mutex_unlock(&global_mutex);
            return;
        }
    }

    // Install new versions
    for (int i = 0; i < t->write_count; i++) {
        kv_entry_t *e = find_entry(t->writes[i].key);
        version_t *v = malloc(sizeof(version_t));
        strcpy(v->value, t->writes[i].value);
        v->commit_ts = commit_ts;
        v->next = e->versions;
        e->versions = v;
        printf("T%d committed %s=%s at ts=%d\n",
               t->tid, e->key, v->value, commit_ts);
    }

    pthread_mutex_unlock(&global_mutex);
    printf("T%d commit successful\n", t->tid);
}



// T1: writes A and B
void *thread_fn1(void *arg) {
    txn_t t = txn_begin(1);

    txn_put(&t, "A", "A1");
    sleep(1); // let T2 interleave
    txn_put(&t, "B", "B1");

    txn_commit(&t);
    return NULL;
}

// T2: reads A, then writes A
void *thread_fn2(void *arg) {
    txn_t t = txn_begin(2);

    const char *valA = txn_get(&t, "A");
    printf("T2 read A=%s\n", valA ? valA : "NULL");

    txn_put(&t, "A", "A2");

    txn_commit(&t);
    return NULL;
}

// Print all versions for debugging
void print_versions() {
    printf("\n=== Final Version History ===\n");
    for (int i = 0; i < NKEYS; i++) {
        printf("Key %s:\n", store[i].key);
        for (version_t *v = store[i].versions; v; v = v->next) {
            printf("  ts=%d val=%s\n", v->commit_ts, v->value);
        }
    }
    printf("=============================\n");
}



int main() {
    // Initialize store with base versions
    for (int i = 0; i < NKEYS; i++) {
        version_t *v = malloc(sizeof(version_t));
        strcpy(v->value, "init");
        v->commit_ts = 0;
        v->next = NULL;
        store[i].versions = v;
    }

    pthread_t th1, th2;
    pthread_create(&th1, NULL, thread_fn1, NULL);
    pthread_create(&th2, NULL, thread_fn2, NULL);

    pthread_join(th1, NULL);
    pthread_join(th2, NULL);

    print_versions();
    return 0;
}
