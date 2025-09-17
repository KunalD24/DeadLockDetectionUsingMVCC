#define _GNU_SOURCE
#include <stdio.h>
#include <stdlib.h>
#include <pthread.h>
#include <stdint.h>
#include <unistd.h>
#include <string.h>
#include <inttypes.h>
#include <limits.h>

#define MAX_KEYS 4       
#define MAX_TXNS 4       
#define MAX_LOCKS_HELD 16

typedef struct{
    pthread_mutex_t mutex_value;
    pthread_cond_t conditional_variable;
    pthread_t owner;
}TrackLock;

typedef struct{
    int locked_ids[MAX_LOCKS_HELD];
    int locked_count;
}Tx;

static TrackLock key_lock[MAX_KEYS];
static int kv_store[MAX_KEYS];

static pthread_t txn_threads[MAX_TXNS];
static int abort_flag[MAX_TXNS];

static int wait_for[MAX_TXNS][MAX_TXNS];
static pthread_mutex_t wfg_mutex = PTHREAD_MUTEX_INITIALIZER;

static int equate(pthread_t a, pthread_t b) 
{
    return pthread_equal(a,b);
}

static int index_of(pthread_t thread)
{
    for(int i=0;i<MAX_TXNS;++i)
    {
        if(txn_threads[i]!=0 && equate(txn_threads[i],thread))
        {   
            return i;
        }
    }
    return -1;
}

static void wfg_add_edge(int waiter_idx, int owner_idx)
{
    if(waiter_idx < 0 || owner_idx < 0) return;
    pthread_mutex_lock(&wfg_mutex);
    wait_for[waiter_idx][owner_idx] = 1;
    pthread_mutex_unlock(&wfg_mutex);
}

static void wfg_remove_all_from(int waiter_idx)
{
    if(waiter_idx < 0) return;
    pthread_mutex_lock(&wfg_mutex);
    for(int j=0;j<MAX_TXNS;++j) wait_for[waiter_idx][j]=0;
    pthread_mutex_unlock(&wfg_mutex);
}

static void wfg_remove_all_of(int idx)
{
    if(idx < 0) return;
    pthread_mutex_lock(&wfg_mutex);
    for(int j=0;j<MAX_TXNS;++j)
    {
        wait_for[idx][j] = 0;
        wait_for[j][idx] = 0;
    }
    pthread_mutex_unlock(&wfg_mutex);
}

static int detect_cycle_dfs(int u, int *vis, int *stk)
{
    vis[u] = 1;
    stk[u] = 1;
    for(int v=0; v<MAX_TXNS; ++v)
    {
        if(!wait_for[u][v]) continue;
        if(!vis[v] && detect_cycle_dfs(v, vis, stk)) return 1;
        if(stk[v]) return 1;
    }
    stk[u] = 0;
    return 0;
}

static int has_cycle(void)
{
    int vis[MAX_TXNS] = {0};
    int stk[MAX_TXNS] = {0};
    for(int i=0;i<MAX_TXNS;++i)
        if(!vis[i] && detect_cycle_dfs(i, vis, stk)) return 1;
    return 0;
}

static void dump_wfg(void)
{
    pthread_mutex_lock(&wfg_mutex);
    printf("WFG snapshot:\n");
    for(int i=0;i<MAX_TXNS;++i)
    {
        for(int j=0;j<MAX_TXNS;++j) printf("%d ", wait_for[i][j]);
        printf("\n");
    }
    pthread_mutex_unlock(&wfg_mutex);
}

static int track_acquire_for_key(Tx *tx, int kid)
{
    pthread_t self = pthread_self();
    int self_idx = index_of(self);
    TrackLock *lk = &key_lock[kid];

    pthread_mutex_lock(&lk->mutex_value);
    while(lk->owner && !equate(lk->owner, self))
    {
        int owner_idx = index_of(lk->owner);
        if(self_idx >= 0 && owner_idx >= 0) wfg_add_edge(self_idx, owner_idx);

        pthread_cond_wait(&lk->conditional_variable, &lk->mutex_value);

        if(self_idx >= 0 && abort_flag[self_idx])
        {
            if(self_idx >= 0) wfg_remove_all_from(self_idx);
            pthread_mutex_unlock(&lk->mutex_value);
            return 0;
        }
    }

    lk->owner = self;
    if(self_idx >= 0) wfg_remove_all_from(self_idx);
    pthread_mutex_unlock(&lk->mutex_value);

    if(tx->locked_count < MAX_LOCKS_HELD) tx->locked_ids[tx->locked_count++] = kid;
    return 1;
}

static void track_release_key(int kid)
{
    TrackLock *lk = &key_lock[kid];
    pthread_mutex_lock(&lk->mutex_value);
    if(lk->owner && equate(lk->owner, pthread_self()))
    {
        lk->owner = (pthread_t)0;
        pthread_cond_broadcast(&lk->conditional_variable);
    }
    pthread_mutex_unlock(&lk->mutex_value);
}

static void tx_begin_register_thread(void)
{
    pthread_t self = pthread_self();
    for(int i=0;i<MAX_TXNS;++i)
    {
        if(txn_threads[i] == 0)
        {
            txn_threads[i] = self;
            return;
        }
        if(equate(txn_threads[i], self)) return;
    }
}

static void tx_begin(Tx *tx)
{
    tx->locked_count = 0;
    tx_begin_register_thread();
}

static int tx_get(Tx *tx, int key_id, int *out_value)
{
    if(key_id < 0 || key_id >= MAX_KEYS) return -1;
    if(!track_acquire_for_key(tx, key_id)) return 0;
    *out_value = kv_store[key_id];
    return 1;
}

static int tx_set(Tx *tx, int key_id, int value)
{
    if(key_id < 0 || key_id >= MAX_KEYS) return -1;
    if(!track_acquire_for_key(tx, key_id)) return 0;
    kv_store[key_id] = value;
    return 1;
}

static void tx_commit(Tx *tx)
{
    for(int i = tx->locked_count - 1; i >= 0; --i) track_release_key(tx->locked_ids[i]);
    tx->locked_count = 0;
    int self_idx = index_of(pthread_self());
    if(self_idx >= 0) wfg_remove_all_of(self_idx);
}

static void tx_abort(Tx *tx)
{
    for(int i = tx->locked_count - 1; i >= 0; --i) track_release_key(tx->locked_ids[i]);
    tx->locked_count = 0;
    int self_idx = index_of(pthread_self());
    if(self_idx >= 0)
    {
        abort_flag[self_idx] = 0;
        wfg_remove_all_of(self_idx);
    }
}

static void *monitor_function(void *arg)
{
    (void)arg;
    for(;;)
    {
        usleep(50000); 
        pthread_mutex_lock(&wfg_mutex);
        int cyc = has_cycle();
        pthread_mutex_unlock(&wfg_mutex);

        if(cyc)
        {
            dump_wfg();
            int victim = -1;
            for(int i=MAX_TXNS-1;i>=0;--i)
            {
                if(txn_threads[i] != 0) { victim = i; break; }
            }
            if(victim >= 0)
            {
                abort_flag[victim] = 1;
                printf("[Monitor] Deadlock detected. Aborting T%d\n", victim);
                for(int k=0;k<MAX_KEYS;++k)
                {
                    pthread_mutex_lock(&key_lock[k].mutex_value);
                    pthread_cond_broadcast(&key_lock[k].conditional_variable);
                    pthread_mutex_unlock(&key_lock[k].mutex_value);
                }
                break;
            }
        }
    }
    return NULL;
}

struct worker_arg { int tid; int first_key; int second_key; int write_val_first; int write_val_second; };

static void *worker_fn(void *arg)
{
    struct worker_arg *wa = (struct worker_arg*)arg;
    int tid = wa->tid;

    txn_threads[tid] = pthread_self();
    abort_flag[tid] = 0;

    Tx tx;
    tx_begin(&tx);

    printf("[T%d] Starting transaction, will lock %d then %d\n", tid, wa->first_key, wa->second_key);

    if(!track_acquire_for_key(&tx, wa->first_key))
    {
        printf("[T%d] Aborted while waiting for first key %d\n", tid, wa->first_key);
        tx_abort(&tx);
        return NULL;
    }
    printf("[T%d] Acquired key %d\n", tid, wa->first_key);

    usleep(50000); 

    if(!track_acquire_for_key(&tx, wa->second_key))
    {
        printf("[T%d] Aborted waiting second key %d. Releasing first.\n", tid, wa->second_key);
        tx_abort(&tx);
        return NULL;
    }
    printf("[T%d] Acquired key %d\n", tid, wa->second_key);

    printf("[T%d] Doing work: set key %d=%d and key %d=%d\n",
           tid, wa->first_key, wa->write_val_first, wa->second_key, wa->write_val_second);

    kv_store[wa->first_key] = wa->write_val_first;
    kv_store[wa->second_key] = wa->write_val_second;

    usleep(50000); 

    tx_commit(&tx);
    printf("[T%d] Committed and released locks. Done.\n", tid);
    return NULL;
}

static void init_store(void)
{
    for(int k=0;k<MAX_KEYS;++k)
    {
        pthread_mutex_init(&key_lock[k].mutex_value, NULL);
        pthread_cond_init(&key_lock[k].conditional_variable, NULL);
        key_lock[k].owner = (pthread_t)0;
        kv_store[k] = 100 + k;
    }
    for(int i=0;i<MAX_TXNS;++i)
    {
        txn_threads[i] = 0;
        abort_flag[i] = 0;
        for(int j=0;j<MAX_TXNS;++j) wait_for[i][j] = 0;
    }
}

int main(void)
{
    init_store();

    pthread_t monitor;
    pthread_create(&monitor, NULL, monitor_function, NULL);

    pthread_t t0, t1;
    struct worker_arg a0 = { .tid = 0, .first_key = 0, .second_key = 1, .write_val_first = 1000, .write_val_second = 2000 };
    struct worker_arg a1 = { .tid = 1, .first_key = 1, .second_key = 0, .write_val_first = 3000, .write_val_second = 4000 };

    pthread_create(&t0, NULL, worker_fn, &a0);
    pthread_create(&t1, NULL, worker_fn, &a1);

    pthread_join(t0, NULL);
    pthread_join(t1, NULL);
    pthread_join(monitor, NULL);

    printf("Final KV store:\n");
    for(int k=0;k<MAX_KEYS;++k) printf(" Key %d = %d\n", k, kv_store[k]);

    printf("Demo complete.\n");
    return 0;
}