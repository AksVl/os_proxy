#define _GNU_SOURCE
#include "log.h"

#include <errno.h>
#include <pthread.h>
#include <stdarg.h>
#include <stdio.h>
#include <string.h>
#include <strings.h>
#include <time.h>
#include <unistd.h>

#define LOG_QUEUE_CAP 1024
#define LOG_SLOT 1024
#define LOG_STOP_WAIT_SEC 2

static pthread_mutex_t g_log_mu = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t g_log_cond = PTHREAD_COND_INITIALIZER;
static log_level_t g_level = LOGL_NOTICE;

static char g_queue[LOG_QUEUE_CAP][LOG_SLOT];
static size_t g_head;
static size_t g_count;
static size_t g_dropped;
static int g_async;
static int g_stop;
static pthread_t g_thr;

static const char *const g_names[] = {"ERROR", "WARN", "NOTICE", "LOG", "DEBUG"};

void log_set_level(log_level_t lvl)
{
    g_level = lvl;
}

int log_level_from_name(const char *name, log_level_t *out)
{
    for (int i = 0; i < 5; i++) {
        if (strcasecmp(name, g_names[i]) == 0) {
            *out = (log_level_t)i;
            return 0;
        }
    }
    return -1;
}

static void write_all(const char *buf)
{
    size_t len = strlen(buf);
    size_t off = 0;
    while (off < len) {
        ssize_t n = write(STDOUT_FILENO, buf + off, len - off);
        if (n > 0) {
            off += (size_t)n;
            continue;
        }
        if (n < 0 && errno == EINTR)
            continue;
        return;
    }
}

static void timestamp(char *tbuf, size_t cap, long *ms)
{
    struct timespec ts;
    clock_gettime(CLOCK_REALTIME, &ts);
    struct tm tm;
    localtime_r(&ts.tv_sec, &tm);
    strftime(tbuf, cap, "%Y-%m-%d %H:%M:%S", &tm);
    *ms = ts.tv_nsec / 1000000;
}

static void format_line(char *dst, size_t cap, log_level_t lvl, int sock, const char *url,
                        const char *fmt, va_list ap)
{
    char msg[640];
    vsnprintf(msg, sizeof msg, fmt, ap);

    char tbuf[32];
    long ms;
    timestamp(tbuf, sizeof tbuf, &ms);

    char ctx[200] = "";
    if (sock >= 0 || url)
        snprintf(ctx, sizeof ctx, "[sock=%d url=%.128s] ", sock, url ? url : "-");

    snprintf(dst, cap, "%s.%03ld [%-6s] [t%lx] %s%s\n", tbuf, ms,
             g_names[lvl], (unsigned long)pthread_self() & 0xffffUL, ctx, msg);
}

void log_write(log_level_t lvl, int sock, const char *url, const char *fmt, ...)
{
    if (lvl > g_level)
        return;

    char line[LOG_SLOT];
    va_list ap;
    va_start(ap, fmt);
    format_line(line, sizeof line, lvl, sock, url, fmt, ap);
    va_end(ap);

    pthread_mutex_lock(&g_log_mu);
    if (g_async && !g_stop) {
        if (g_count == LOG_QUEUE_CAP) {
            g_dropped++;
        } else {
            memcpy(g_queue[(g_head + g_count) % LOG_QUEUE_CAP], line, sizeof line);
            g_count++;
            pthread_cond_signal(&g_log_cond);
        }
        pthread_mutex_unlock(&g_log_mu);
        return;
    }
    write_all(line);
    pthread_mutex_unlock(&g_log_mu);
}

static void *log_main(void *arg)
{
    (void)arg;
    char line[LOG_SLOT];

    pthread_mutex_lock(&g_log_mu);
    for (;;) {
        while (g_count == 0 && g_dropped == 0 && !g_stop)
            pthread_cond_wait(&g_log_cond, &g_log_mu);
        if (g_count == 0 && g_dropped == 0)
            break;

        if (g_dropped > 0) {
            size_t d = g_dropped;
            g_dropped = 0;
            char tbuf[32];
            long ms;
            timestamp(tbuf, sizeof tbuf, &ms);
            snprintf(line, sizeof line, "%s.%03ld [%-6s] %zu log messages were dropped (log queue full)\n",
                     tbuf, ms, g_names[LOGL_WARN], d);
        } else {
            memcpy(line, g_queue[g_head], sizeof line);
            g_head = (g_head + 1) % LOG_QUEUE_CAP;
            g_count--;
        }
        pthread_mutex_unlock(&g_log_mu);

        write_all(line);

        pthread_mutex_lock(&g_log_mu);
    }
    pthread_mutex_unlock(&g_log_mu);
    return NULL;
}

int log_start(void)
{
    pthread_mutex_lock(&g_log_mu);
    if (g_async) {
        pthread_mutex_unlock(&g_log_mu);
        return 0;
    }
    g_stop = 0;
    int rc = pthread_create(&g_thr, NULL, log_main, NULL);
    if (rc == 0)
        g_async = 1;
    pthread_mutex_unlock(&g_log_mu);
    return rc == 0 ? 0 : -1;
}

void log_stop(void)
{
    pthread_mutex_lock(&g_log_mu);
    if (!g_async) {
        pthread_mutex_unlock(&g_log_mu);
        return;
    }
    g_stop = 1;
    pthread_cond_broadcast(&g_log_cond);
    pthread_mutex_unlock(&g_log_mu);

    struct timespec ts;
    clock_gettime(CLOCK_REALTIME, &ts);
    ts.tv_sec += LOG_STOP_WAIT_SEC;
    pthread_timedjoin_np(g_thr, NULL, &ts);

    pthread_mutex_lock(&g_log_mu);
    g_async = 0;
    pthread_mutex_unlock(&g_log_mu);
}
