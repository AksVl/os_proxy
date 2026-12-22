#define _GNU_SOURCE
#include "cache.h"

#include <errno.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <unistd.h>

#include "log.h"
#include "util.h"

#define NBUCKETS 1024
#define CHUNK_MIN 4096u
#define CHUNK_MAX 65536u

struct chunk {
    chunk_t *next;
    size_t len;
    size_t cap;
    size_t idx;
    unsigned char data[];
};

struct entry {
    char *key;
    cache_t *cache;
    int priv;

    int refs;
    int in_map;
    int done;
    int in_lru;
    entry_t *hnext;
    entry_t *lru_prev, *lru_next;
    int64_t done_ms;
    size_t accounted;

    pthread_mutex_t mu;
    pthread_cond_t cond;
    entry_state_t state;
    int err_status;
    char err_msg[ENTRY_ERR_MAX];
    char *head;
    size_t head_len;
    chunk_t *first, *last;
    size_t next_idx;
    size_t total;
    int cacheable;
    reader_t *readers;
    int nreaders;
    notifier_t **waiters;
    size_t nwaiters, wcap;
};

struct cache {
    pthread_mutex_t mu;
    pthread_cond_t gc_cond;
    pthread_t gc_thr;
    int gc_started;
    int gc_pending;
    int stop;
    entry_t *buckets[NBUCKETS];
    entry_t *lru_head, *lru_tail;
    size_t used;
    size_t capacity;
    size_t max;
    int64_t ttl_ms;
};

static size_t hash_key(const char *k)
{
    size_t h = 1469598103934665603ULL;
    for (; *k; k++)
        h = (h ^ (unsigned char)*k) * 1099511628211ULL;
    return h % NBUCKETS;
}

static entry_t *entry_new(cache_t *c, const char *key, int priv)
{
    entry_t *e = calloc(1, sizeof *e);
    if (!e)
        return NULL;
    if (key) {
        e->key = strdup(key);
        if (!e->key) {
            free(e);
            return NULL;
        }
    }
    if (pthread_mutex_init(&e->mu, NULL) != 0) {
        free(e->key);
        free(e);
        return NULL;
    }
    if (pthread_cond_init(&e->cond, NULL) != 0) {
        pthread_mutex_destroy(&e->mu);
        free(e->key);
        free(e);
        return NULL;
    }
    e->cache = c;
    e->priv = priv;
    e->state = ES_PENDING;
    return e;
}

static void entry_destroy(entry_t *e)
{
    chunk_t *c = e->first;
    while (c) {
        chunk_t *n = c->next;
        free(c);
        c = n;
    }
    free(e->head);
    free(e->waiters);
    free(e->key);
    pthread_cond_destroy(&e->cond);
    pthread_mutex_destroy(&e->mu);
    free(e);
}

static void gc_kick_locked(cache_t *c)
{
    c->gc_pending = 1;
    pthread_cond_signal(&c->gc_cond);
}

static void lru_remove(cache_t *c, entry_t *e)
{
    if (!e->in_lru)
        return;
    if (e->lru_prev)
        e->lru_prev->lru_next = e->lru_next;
    else
        c->lru_head = e->lru_next;
    if (e->lru_next)
        e->lru_next->lru_prev = e->lru_prev;
    else
        c->lru_tail = e->lru_prev;
    e->lru_prev = e->lru_next = NULL;
    e->in_lru = 0;
}

static void lru_push_front(cache_t *c, entry_t *e)
{
    e->lru_prev = NULL;
    e->lru_next = c->lru_head;
    if (c->lru_head)
        c->lru_head->lru_prev = e;
    else
        c->lru_tail = e;
    c->lru_head = e;
    e->in_lru = 1;
}

static int unlink_locked(cache_t *c, entry_t *e)
{
    if (!e->in_map)
        return 0;
    entry_t **pp = &c->buckets[hash_key(e->key)];
    while (*pp && *pp != e)
        pp = &(*pp)->hnext;
    if (*pp)
        *pp = e->hnext;
    lru_remove(c, e);
    e->hnext = NULL;
    e->in_map = 0;
    e->done = 0;
    c->used -= e->accounted;
    e->accounted = 0;
    return --e->refs == 0;
}

static void cache_remove(entry_t *e)
{
    cache_t *c = e->cache;
    pthread_mutex_lock(&c->mu);
    int dead = unlink_locked(c, e);
    pthread_mutex_unlock(&c->mu);
    if (dead)
        entry_destroy(e);
}

static void notify_locked(entry_t *e)
{
    for (size_t i = 0; i < e->nwaiters; i++) {
        ssize_t n = write(e->waiters[i]->wake_fd, "w", 1);
        (void)n;
    }
}

static void *gc_main(void *arg)
{
    cache_t *c = arg;
    pthread_mutex_lock(&c->mu);
    while (!c->stop) {
        c->gc_pending = 0;
        entry_t *victims = NULL;
        int64_t now = mono_ms();
        int64_t next = -1;

        for (entry_t *e = c->lru_tail, *prev; e; e = prev) {
            prev = e->lru_prev;
            int64_t exp = e->done_ms + c->ttl_ms;
            if (exp <= now) {
                if (unlink_locked(c, e)) {
                    e->hnext = victims;
                    victims = e;
                }
            } else if (next < 0 || exp < next) {
                next = exp;
            }
        }

        while (c->used > c->capacity && c->capacity < c->max) {
            size_t ncap = c->capacity ? c->capacity * 2 : 1;
            if (ncap > c->max || ncap < c->capacity)
                ncap = c->max;
            c->capacity = ncap;
            LOG_NOTICE("cache capacity grown to %zu bytes", ncap);
        }

        for (entry_t *e = c->lru_tail, *prev; e && c->used > c->capacity; e = prev) {
            prev = e->lru_prev;
            if (e->refs == 1) {
                LOG_DEBUG("evict %s", e->key);
                if (unlink_locked(c, e)) {
                    e->hnext = victims;
                    victims = e;
                }
            }
        }

        pthread_mutex_unlock(&c->mu);
        while (victims) {
            entry_t *n = victims->hnext;
            entry_destroy(victims);
            victims = n;
        }
        pthread_mutex_lock(&c->mu);

        while (!c->stop && !c->gc_pending) {
            if (next >= 0) {
                int64_t delta = next - mono_ms();
                if (delta <= 0)
                    break;
                struct timespec ts;
                clock_gettime(CLOCK_MONOTONIC, &ts);
                ts.tv_sec += delta / 1000;
                ts.tv_nsec += (delta % 1000) * 1000000L;
                if (ts.tv_nsec >= 1000000000L) {
                    ts.tv_sec++;
                    ts.tv_nsec -= 1000000000L;
                }
                if (pthread_cond_timedwait(&c->gc_cond, &c->mu, &ts) == ETIMEDOUT)
                    break;
            } else {
                pthread_cond_wait(&c->gc_cond, &c->mu);
            }
        }
    }
    pthread_mutex_unlock(&c->mu);
    return NULL;
}

cache_t *cache_create(size_t initial, size_t max, int64_t ttl_ms)
{
    cache_t *c = calloc(1, sizeof *c);
    if (!c)
        return NULL;
    c->capacity = initial < max ? initial : max;
    c->max = max;
    c->ttl_ms = ttl_ms;
    pthread_condattr_t ca;
    if (pthread_mutex_init(&c->mu, NULL) != 0)
        goto err_free;
    if (pthread_condattr_init(&ca) != 0)
        goto err_mu;
    if (pthread_condattr_setclock(&ca, CLOCK_MONOTONIC) != 0 ||
        pthread_cond_init(&c->gc_cond, &ca) != 0) {
        pthread_condattr_destroy(&ca);
        goto err_mu;
    }
    pthread_condattr_destroy(&ca);
    if (pthread_create(&c->gc_thr, NULL, gc_main, c) != 0) {
        pthread_cond_destroy(&c->gc_cond);
        goto err_mu;
    }
    c->gc_started = 1;
    return c;
err_mu:
    pthread_mutex_destroy(&c->mu);
err_free:
    free(c);
    return NULL;
}

void cache_destroy(cache_t *c)
{
    if (!c)
        return;
    if (c->gc_started) {
        pthread_mutex_lock(&c->mu);
        c->stop = 1;
        gc_kick_locked(c);
        pthread_mutex_unlock(&c->mu);
        pthread_join(c->gc_thr, NULL);
    }
    for (size_t i = 0; i < NBUCKETS; i++) {
        entry_t *e = c->buckets[i];
        while (e) {
            entry_t *n = e->hnext;
            entry_destroy(e);
            e = n;
        }
    }
    pthread_cond_destroy(&c->gc_cond);
    pthread_mutex_destroy(&c->mu);
    free(c);
}

entry_t *cache_acquire(cache_t *c, const char *key, int *created)
{
    entry_t *victim = NULL;
    entry_t *e;
    size_t b = hash_key(key);

    pthread_mutex_lock(&c->mu);
    for (e = c->buckets[b]; e; e = e->hnext)
        if (strcmp(e->key, key) == 0)
            break;
    if (e) {
        if (e->done && mono_ms() - e->done_ms >= c->ttl_ms) {
            LOG_DEBUG("ttl expired: %s", key);
            if (unlink_locked(c, e))
                victim = e;
            e = NULL;
        } else {
            e->refs++;
            if (e->in_lru) {
                lru_remove(c, e);
                lru_push_front(c, e);
            }
            pthread_mutex_unlock(&c->mu);
            *created = 0;
            return e;
        }
    }
    e = entry_new(c, key, 0);
    if (e) {
        e->refs = 2;
        e->in_map = 1;
        e->hnext = c->buckets[b];
        c->buckets[b] = e;
    }
    pthread_mutex_unlock(&c->mu);
    if (victim)
        entry_destroy(victim);
    *created = e != NULL;
    return e;
}

entry_t *entry_create_private(cache_t *c, const char *key)
{
    entry_t *e = entry_new(c, key, 1);
    if (e)
        e->refs = 1;
    return e;
}

void entry_ref(entry_t *e)
{
    cache_t *c = e->cache;
    pthread_mutex_lock(&c->mu);
    e->refs++;
    pthread_mutex_unlock(&c->mu);
}

void entry_unref(entry_t *e)
{
    cache_t *c = e->cache;
    pthread_mutex_lock(&c->mu);
    int dead = --e->refs == 0;
    if (!dead && c->used > c->capacity)
        gc_kick_locked(c);
    pthread_mutex_unlock(&c->mu);
    if (dead)
        entry_destroy(e);
}

const char *entry_key(const entry_t *e)
{
    return e->key ? e->key : "-";
}

static void account_add(entry_t *e, size_t n)
{
    cache_t *c = e->cache;
    pthread_mutex_lock(&c->mu);
    if (e->in_map && n > 0) {
        if (n > SIZE_MAX - c->used)
            n = SIZE_MAX - c->used;
        c->used += n;
        e->accounted += n;
        if (c->used > c->capacity)
            gc_kick_locked(c);
    }
    pthread_mutex_unlock(&c->mu);
}

static void entry_done_in_cache(entry_t *e)
{
    cache_t *c = e->cache;
    pthread_mutex_lock(&c->mu);
    if (e->in_map) {
        e->done = 1;
        e->done_ms = mono_ms();
        lru_push_front(c, e);
        gc_kick_locked(c);
    }
    pthread_mutex_unlock(&c->mu);
}

int entry_publish_head(entry_t *e, char *head, size_t head_len, int status, int has_cl,
                       size_t cl)
{
    size_t max = e->cache->max;
    int fits = head_len <= max && !(has_cl && cl > max - head_len);
    int cacheable = !e->priv && status == 200 && fits;
    LOG_MSG("response for %s: status %d, %s, content-length %s%zu -> %s", entry_key(e), status,
            e->priv ? "private" : "GET", has_cl ? "" : "(none) ", has_cl ? cl : (size_t)0,
            cacheable ? "cacheable" : "NOT cached");
    if (!cacheable && !e->priv)
        cache_remove(e);

    pthread_mutex_lock(&e->mu);
    e->head = head;
    e->head_len = head_len;
    e->cacheable = cacheable;
    e->state = ES_STREAMING;
    notify_locked(e);
    pthread_mutex_unlock(&e->mu);
    if (cacheable)
        account_add(e, head_len + sizeof *e + strlen(e->key));
    return ENTRY_OK;
}

static size_t min_pos_locked(const entry_t *e)
{
    size_t m = e->total;
    for (const reader_t *r = e->readers; r; r = r->next)
        if (r->pos < m)
            m = r->pos;
    return m;
}

int entry_append(entry_t *e, const void *data, size_t n)
{
    const unsigned char *p = data;
    size_t left = n;
    size_t allocated = 0;

    pthread_mutex_lock(&e->mu);
    while (left > 0) {
        chunk_t *c = e->last;
        if (!c || c->len == c->cap) {
            size_t shift = e->next_idx < 4 ? e->next_idx : 4;
            size_t cap = CHUNK_MIN << shift;
            if (cap > CHUNK_MAX)
                cap = CHUNK_MAX;
            chunk_t *nc = malloc(sizeof *nc + cap);
            if (!nc) {
                pthread_mutex_unlock(&e->mu);
                return ENTRY_NOMEM;
            }
            nc->next = NULL;
            nc->len = 0;
            nc->cap = cap;
            nc->idx = e->next_idx++;
            allocated += sizeof *nc + cap;
            if (e->last)
                e->last->next = nc;
            else
                e->first = nc;
            e->last = nc;
            c = nc;
        }
        size_t k = c->cap - c->len;
        if (k > left)
            k = left;
        memcpy(c->data + c->len, p, k);
        c->len += k;
        p += k;
        left -= k;
    }
    e->total += n;
    int cacheable = e->cacheable;
    int over = cacheable && e->total + e->head_len > e->cache->max;
    notify_locked(e);
    pthread_mutex_unlock(&e->mu);

    if (over) {
        LOG_NOTICE("resource %s exceeds cache max size, passing through", e->key);
        cache_remove(e);
        pthread_mutex_lock(&e->mu);
        e->cacheable = 0;
        pthread_mutex_unlock(&e->mu);
    } else if (cacheable) {
        account_add(e, allocated);
    }

    pthread_mutex_lock(&e->mu);
    while (!e->cacheable && e->nreaders > 0 && e->total - min_pos_locked(e) > STREAM_WINDOW)
        pthread_cond_wait(&e->cond, &e->mu);
    int abort_ = !e->cacheable && e->nreaders == 0;
    pthread_mutex_unlock(&e->mu);
    return abort_ ? ENTRY_ABORT : ENTRY_OK;
}

void entry_finish(entry_t *e)
{
    pthread_mutex_lock(&e->mu);
    e->state = ES_DONE;
    int cacheable = e->cacheable;
    notify_locked(e);
    pthread_mutex_unlock(&e->mu);
    if (cacheable)
        entry_done_in_cache(e);
}

void entry_fail(entry_t *e, int status, const char *msg)
{
    pthread_mutex_lock(&e->mu);
    if (e->state == ES_DONE || e->state == ES_FAILED) {
        pthread_mutex_unlock(&e->mu);
        return;
    }
    e->state = ES_FAILED;
    e->err_status = status;
    snprintf(e->err_msg, sizeof e->err_msg, "%s", msg);
    notify_locked(e);
    pthread_cond_broadcast(&e->cond);
    pthread_mutex_unlock(&e->mu);
    if (!e->priv)
        cache_remove(e);
}

int entry_add_reader(entry_t *e, reader_t *r, notifier_t *n)
{
    memset(r, 0, sizeof *r);
    pthread_mutex_lock(&e->mu);
    int known = 0;
    for (size_t i = 0; i < e->nwaiters; i++)
        if (e->waiters[i] == n)
            known = 1;
    if (!known) {
        if (e->nwaiters == e->wcap) {
            size_t ncap = e->wcap ? e->wcap * 2 : 4;
            notifier_t **w = realloc(e->waiters, ncap * sizeof *w);
            if (!w) {
                pthread_mutex_unlock(&e->mu);
                return -1;
            }
            e->waiters = w;
            e->wcap = ncap;
        }
        e->waiters[e->nwaiters++] = n;
    }
    r->next = e->readers;
    if (e->readers)
        e->readers->prev = r;
    e->readers = r;
    e->nreaders++;
    pthread_mutex_unlock(&e->mu);
    return 0;
}

void entry_remove_reader(entry_t *e, reader_t *r)
{
    pthread_mutex_lock(&e->mu);
    if (r->prev)
        r->prev->next = r->next;
    else
        e->readers = r->next;
    if (r->next)
        r->next->prev = r->prev;
    r->next = r->prev = NULL;
    e->nreaders--;
    pthread_cond_broadcast(&e->cond);
    pthread_mutex_unlock(&e->mu);
}

void entry_peek(entry_t *e, reader_t *r, entry_view_t *v)
{
    pthread_mutex_lock(&e->mu);
    v->state = e->state;
    v->err_status = e->err_status;
    memcpy(v->err_msg, e->err_msg, sizeof v->err_msg);
    v->head = e->head;
    v->head_len = e->head_len;
    v->data = NULL;
    v->data_len = 0;
    if (e->state == ES_STREAMING || e->state == ES_DONE) {
        if (!r->cur) {
            r->cur = e->first;
            r->off = 0;
        }
        if (r->cur) {
            if (r->off == r->cur->len && r->cur->next) {
                r->cur = r->cur->next;
                r->off = 0;
            }
            if (r->off < r->cur->len) {
                v->data = r->cur->data + r->off;
                v->data_len = r->cur->len - r->off;
            }
        }
    }
    pthread_mutex_unlock(&e->mu);
}

void entry_consume(entry_t *e, reader_t *r, size_t n)
{
    pthread_mutex_lock(&e->mu);
    r->pos += n;
    r->off += n;
    if (r->cur && r->off == r->cur->len && r->cur->next) {
        r->cur = r->cur->next;
        r->off = 0;
    }
    if (!e->cacheable) {
        size_t min_idx = (size_t)-1;
        for (const reader_t *x = e->readers; x; x = x->next) {
            size_t i = x->cur ? x->cur->idx : 0;
            if (i < min_idx)
                min_idx = i;
        }
        if (min_idx != (size_t)-1) {
            while (e->first && e->first->idx < min_idx) {
                chunk_t *f = e->first;
                e->first = f->next;
                free(f);
            }
        }
        pthread_cond_broadcast(&e->cond);
    }
    pthread_mutex_unlock(&e->mu);
}
