#ifndef UTIL_H
#define UTIL_H

#include <stddef.h>
#include <stdint.h>

int64_t mono_ms(void);

int fd_set_nonblock(int fd);

int parse_size(const char *s, size_t *out);

typedef struct {
    char *data;
    size_t len;
    size_t cap;
} sbuf_t;

void sbuf_init(sbuf_t *b);
int sbuf_append(sbuf_t *b, const void *data, size_t n);
int sbuf_printf(sbuf_t *b, const char *fmt, ...) __attribute__((format(printf, 2, 3)));
void sbuf_free(sbuf_t *b);
char *sbuf_detach(sbuf_t *b, size_t *len);

#endif
