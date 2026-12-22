#ifndef PROXY_H
#define PROXY_H

#include <stddef.h>

typedef struct {
    int port;
    int client_threads;
    int max_sessions;
    size_t cache_initial;
    size_t cache_max;
    int cache_ttl_sec;
} config_t;

extern config_t g_cfg;

extern int g_shutdown_fd;

#define IO_TIMEOUT_MS 10000

#endif
