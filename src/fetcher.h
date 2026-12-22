#ifndef FETCHER_H
#define FETCHER_H

#include <stddef.h>

#include "cache.h"

typedef struct {
    entry_t *entry;
    char host[256];
    int port;
    char *req;
    size_t req_len;
} fetch_job_t;

int fetcher_start(fetch_job_t *job);
void fetch_job_free(fetch_job_t *job);
void fetcher_wait_all(void);

#endif
