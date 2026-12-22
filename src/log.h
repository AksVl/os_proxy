#ifndef LOG_H
#define LOG_H

typedef enum {
    LOGL_ERROR = 0,
    LOGL_WARN,
    LOGL_NOTICE,
    LOGL_LOG,
    LOGL_DEBUG
} log_level_t;

void log_set_level(log_level_t lvl);
int log_level_from_name(const char *name, log_level_t *out);

int log_start(void);
void log_stop(void);

void log_write(log_level_t lvl, int sock, const char *url, const char *fmt, ...)
    __attribute__((format(printf, 4, 5)));

#define LOG_ERROR(sock, url, ...) log_write(LOGL_ERROR, (sock), (url), __VA_ARGS__)
#define LOG_WARN(sock, url, ...)  log_write(LOGL_WARN, (sock), (url), __VA_ARGS__)
#define LOG_NOTICE(...)           log_write(LOGL_NOTICE, -1, NULL, __VA_ARGS__)
#define LOG_MSG(...)              log_write(LOGL_LOG, -1, NULL, __VA_ARGS__)
#define LOG_DEBUG(...)            log_write(LOGL_DEBUG, -1, NULL, __VA_ARGS__)

#endif
