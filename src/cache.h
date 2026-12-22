#ifndef CACHE_H
#define CACHE_H

#include <stddef.h>
#include <stdint.h>

#define ENTRY_ERR_MAX 160
#define STREAM_WINDOW (1024u * 1024u)

enum { ENTRY_OK = 0, ENTRY_ABORT = 1, ENTRY_NOMEM = -1 };

typedef struct {
    int wake_fd;
} notifier_t;

typedef struct chunk chunk_t;
typedef struct entry entry_t;
typedef struct cache cache_t;

typedef enum {
    ES_PENDING = 0,
    ES_STREAMING,
    ES_DONE,
    ES_FAILED
} entry_state_t;

typedef struct reader {
    struct reader *next, *prev;
    chunk_t *cur;
    size_t off;
    size_t pos;
} reader_t;

typedef struct {
    entry_state_t state;
    int err_status;
    char err_msg[ENTRY_ERR_MAX];
    const char *head;
    size_t head_len;
    const unsigned char *data;
    size_t data_len;
} entry_view_t;

cache_t *cache_create(size_t initial, size_t max, int64_t ttl_ms);
void cache_destroy(cache_t *c);

entry_t *cache_acquire(cache_t *c, const char *key, int *created);
entry_t *entry_create_private(cache_t *c, const char *key);

void entry_ref(entry_t *e);
void entry_unref(entry_t *e);
const char *entry_key(const entry_t *e);

int entry_publish_head(entry_t *e, char *head, size_t head_len, int status, int has_cl,
                       size_t cl);
int entry_append(entry_t *e, const void *data, size_t n);
void entry_finish(entry_t *e);
void entry_fail(entry_t *e, int status, const char *msg);

int entry_add_reader(entry_t *e, reader_t *r, notifier_t *n);
void entry_remove_reader(entry_t *e, reader_t *r);
void entry_peek(entry_t *e, reader_t *r, entry_view_t *v);
void entry_consume(entry_t *e, reader_t *r, size_t n);

#endif
