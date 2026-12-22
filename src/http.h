#ifndef HTTP_H
#define HTTP_H

#include <stddef.h>

#define HTTP_MAX_HEAD 16384
#define HTTP_MAX_RESP_HEAD 65536
#define HTTP_MAX_BODY (8u * 1024u * 1024u)

typedef struct {
    const char *name;
    size_t name_len;
    const char *value;
    size_t value_len;
} http_header_t;

typedef struct {
    char method[16];
    char host[256];
    char hostport[300];
    int port;
    char *path;
    int minor;
    http_header_t *h;
    size_t nh;
    size_t hcap;
    int has_cl;
    size_t cl;
    int chunked;
} http_request_t;

typedef struct {
    int status;
    int has_cl;
    size_t cl;
    int chunked;
    char *head_out;
    size_t head_out_len;
} http_response_t;

int http_parse_request(const char *buf, size_t head_len, http_request_t *r, const char **err);
void http_request_free(http_request_t *r);

char *http_request_key(const http_request_t *r);

char *http_build_upstream(const http_request_t *r, const char *body, size_t body_len,
                          size_t *out_len);

int http_parse_response(const char *buf, size_t head_len, http_response_t *r, const char **err);
void http_response_free(http_response_t *r);

const char *http_reason(int status);

char *http_build_error(int status, const char *detail, size_t *len);

void http_reject(int fd, int status, const char *detail);

#endif
