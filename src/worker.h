#ifndef WORKER_H
#define WORKER_H

#include "cache.h"

int worker_pool_start(int nthreads, cache_t *cache);
int worker_pool_assign(int fd);
void worker_pool_join(void);
void worker_pool_free(void);

#endif
