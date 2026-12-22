#define _GNU_SOURCE
#include "http.h"

#include <ctype.h>
#include <errno.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <strings.h>
#include <sys/socket.h>
#include <unistd.h>

#include "util.h"

static int is_tchar(unsigned char c)
{
    return c != 0 && (isalnum(c) || strchr("!#$%&'*+-.^_`|~", c) != NULL);
}

static int ci_eq(const char *s, size_t len, const char *lit)
{
    return strlen(lit) == len && strncasecmp(s, lit, len) == 0;
}

static const char *find_crlf(const char *p, const char *end)
{
    if (end - p < 2)
        return NULL;
    return memmem(p, (size_t)(end - p), "\r\n", 2);
}

static int bad_value_char(unsigned char c)
{
    return (c < 0x20 && c != '\t') || c == 0x7f;
}

static int parse_cl(const char *s, size_t len, size_t *out)
{
    if (len == 0 || len > 18)
        return -1;
    size_t v = 0;
    for (size_t i = 0; i < len; i++) {
        if (!isdigit((unsigned char)s[i]))
            return -1;
        v = v * 10 + (size_t)(s[i] - '0');
    }
    *out = v;
    return 0;
}

static int parse_authority(const char *s, size_t len, http_request_t *r)
{
    const char *at = memrchr(s, '@', len);
    if (at) {
        len -= (size_t)(at + 1 - s);
        s = at + 1;
    }
    if (len == 0)
        return -1;

    const char *host = s;
    size_t hlen;
    const char *rest;
    size_t rlen;
    int bracket = 0;

    if (s[0] == '[') {
        const char *rb = memchr(s, ']', len);
        if (!rb)
            return -1;
        host = s + 1;
        hlen = (size_t)(rb - host);
        rest = rb + 1;
        rlen = len - (size_t)(rest - s);
        bracket = 1;
        for (size_t i = 0; i < hlen; i++)
            if (!isxdigit((unsigned char)host[i]) && host[i] != ':' && host[i] != '.')
                return -1;
    } else {
        const char *colon = memchr(s, ':', len);
        hlen = colon ? (size_t)(colon - s) : len;
        rest = s + hlen;
        rlen = len - hlen;
        for (size_t i = 0; i < hlen; i++)
            if (!isalnum((unsigned char)host[i]) && host[i] != '.' && host[i] != '-' &&
                host[i] != '_')
                return -1;
    }
    if (hlen == 0 || hlen >= sizeof r->host)
        return -1;

    int port = 80;
    if (rlen > 0) {
        if (rest[0] != ':' || rlen < 2 || rlen > 6)
            return -1;
        port = 0;
        for (size_t i = 1; i < rlen; i++) {
            if (!isdigit((unsigned char)rest[i]))
                return -1;
            port = port * 10 + (rest[i] - '0');
        }
        if (port < 1 || port > 65535)
            return -1;
    }

    for (size_t i = 0; i < hlen; i++)
        r->host[i] = (char)tolower((unsigned char)host[i]);
    r->host[hlen] = '\0';
    r->port = port;

    const char *l = bracket ? "[" : "";
    const char *rr = bracket ? "]" : "";
    if (port == 80)
        snprintf(r->hostport, sizeof r->hostport, "%s%s%s", l, r->host, rr);
    else
        snprintf(r->hostport, sizeof r->hostport, "%s%s%s:%d", l, r->host, rr, port);
    return 0;
}

static const char *const g_methods[] = {"GET", "POST", "PUT", "DELETE"};

static int parse_request_inner(const char *buf, size_t len, http_request_t *r, const char **err)
{
    memset(r, 0, sizeof *r);
    r->port = 80;
    const char *p = buf;
    const char *end = buf + len;

    if (memchr(buf, 0, len)) {
        *err = "NUL byte in request";
        return 400;
    }
    const char *eol = find_crlf(p, end);
    if (!eol) {
        *err = "malformed request line";
        return 400;
    }

    const char *sp1 = memchr(p, ' ', (size_t)(eol - p));
    if (!sp1 || sp1 == p || (size_t)(sp1 - p) >= sizeof r->method) {
        *err = "malformed request line";
        return 400;
    }
    for (const char *c = p; c < sp1; c++) {
        if (!is_tchar((unsigned char)*c)) {
            *err = "invalid method";
            return 400;
        }
    }
    memcpy(r->method, p, (size_t)(sp1 - p));

    const char *tgt = sp1 + 1;
    const char *sp2 = memchr(tgt, ' ', (size_t)(eol - tgt));
    if (!sp2 || sp2 == tgt) {
        *err = "malformed request line";
        return 400;
    }
    const char *ver = sp2 + 1;
    size_t vlen = (size_t)(eol - ver);
    if (vlen != 8 || strncmp(ver, "HTTP/1.", 7) != 0 || !isdigit((unsigned char)ver[7])) {
        *err = "unsupported or malformed HTTP version";
        return 400;
    }
    r->minor = ver[7] - '0';
    size_t tlen = (size_t)(sp2 - tgt);
    for (size_t i = 0; i < tlen; i++) {
        if ((unsigned char)tgt[i] <= 0x20 || (unsigned char)tgt[i] == 0x7f) {
            *err = "invalid characters in request target";
            return 400;
        }
    }

    int known = 0;
    for (size_t i = 0; i < sizeof g_methods / sizeof g_methods[0]; i++)
        if (strcmp(r->method, g_methods[i]) == 0)
            known = 1;

    p = eol + 2;
    const char *host_val = NULL;
    size_t host_len = 0;
    for (;;) {
        eol = find_crlf(p, end);
        if (!eol) {
            *err = "unterminated headers";
            return 400;
        }
        if (eol == p) {
            p += 2;
            break;
        }
        if (r->nh == r->hcap) {
            size_t ncap = r->hcap ? r->hcap * 2 : 32;
            http_header_t *nh = realloc(r->h, ncap * sizeof *nh);
            if (!nh) {
                *err = "out of memory";
                return 400;
            }
            r->h = nh;
            r->hcap = ncap;
        }
        if (*p == ' ' || *p == '\t') {
            *err = "folded headers are not supported";
            return 400;
        }
        const char *colon = memchr(p, ':', (size_t)(eol - p));
        if (!colon || colon == p) {
            *err = "malformed header line";
            return 400;
        }
        for (const char *c = p; c < colon; c++) {
            if (!is_tchar((unsigned char)*c)) {
                *err = "invalid header name";
                return 400;
            }
        }
        const char *v = colon + 1;
        const char *ve = eol;
        while (v < ve && (*v == ' ' || *v == '\t'))
            v++;
        while (ve > v && (ve[-1] == ' ' || ve[-1] == '\t'))
            ve--;
        for (const char *c = v; c < ve; c++) {
            if (bad_value_char((unsigned char)*c)) {
                *err = "invalid characters in header value";
                return 400;
            }
        }
        http_header_t *h = &r->h[r->nh++];
        h->name = p;
        h->name_len = (size_t)(colon - p);
        h->value = v;
        h->value_len = (size_t)(ve - v);

        if (ci_eq(h->name, h->name_len, "host")) {
            host_val = v;
            host_len = h->value_len;
        } else if (ci_eq(h->name, h->name_len, "content-length")) {
            size_t cl;
            if (parse_cl(v, h->value_len, &cl) < 0 || (r->has_cl && cl != r->cl)) {
                *err = "invalid Content-Length";
                return 400;
            }
            r->has_cl = 1;
            r->cl = cl;
        } else if (ci_eq(h->name, h->name_len, "transfer-encoding")) {
            r->chunked = 1;
        }
        p = eol + 2;
    }

    if (!known) {
        *err = "method not implemented";
        return 501;
    }

    const char *path = NULL;
    size_t path_len = 0;
    if (tlen >= 7 && strncasecmp(tgt, "http://", 7) == 0) {
        const char *auth = tgt + 7;
        const char *te = tgt + tlen;
        const char *ae = auth;
        while (ae < te && *ae != '/' && *ae != '?')
            ae++;
        if (parse_authority(auth, (size_t)(ae - auth), r) < 0) {
            *err = "invalid host in request URL";
            return 400;
        }
        path = ae;
        path_len = (size_t)(te - ae);
    } else if (tgt[0] == '/') {
        if (!host_val || parse_authority(host_val, host_len, r) < 0) {
            *err = "missing or invalid Host header";
            return 400;
        }
        path = tgt;
        path_len = tlen;
    } else if (memmem(tgt, tlen, "://", 3)) {
        *err = "only http:// URLs are supported";
        return 501;
    } else {
        *err = "invalid request target";
        return 400;
    }

    int need_slash = (path_len == 0 || path[0] == '?');
    r->path = malloc(path_len + 2);
    if (!r->path) {
        *err = "out of memory";
        return 400;
    }
    size_t o = 0;
    if (need_slash)
        r->path[o++] = '/';
    memcpy(r->path + o, path, path_len);
    r->path[o + path_len] = '\0';
    return 0;
}

void http_request_free(http_request_t *r)
{
    free(r->path);
    free(r->h);
    r->path = NULL;
    r->h = NULL;
    r->nh = r->hcap = 0;
}

int http_parse_request(const char *buf, size_t len, http_request_t *r, const char **err)
{
    int st = parse_request_inner(buf, len, r, err);
    if (st != 0)
        http_request_free(r);
    return st;
}

char *http_request_key(const http_request_t *r)
{
    size_t n = strlen(r->host) + strlen(r->path) + 16;
    char *k = malloc(n);
    if (!k)
        return NULL;
    snprintf(k, n, "%s:%d%s", r->host, r->port, r->path);
    return k;
}

static const char *const g_req_drop[] = {
    "host", "connection", "proxy-connection", "keep-alive", "proxy-authorization",
    "transfer-encoding", "te", "upgrade", "range", "if-range", "if-match", "if-none-match",
    "if-modified-since", "if-unmodified-since", "content-length", "expect",
    "accept-encoding", "trailer", NULL};

static const char *const g_resp_drop[] = {
    "connection", "keep-alive", "proxy-connection", "transfer-encoding", "trailer",
    "upgrade", NULL};

static int in_list(const http_header_t *h, const char *const *list)
{
    for (; *list; list++)
        if (ci_eq(h->name, h->name_len, *list))
            return 1;
    return 0;
}

char *http_build_upstream(const http_request_t *r, const char *body, size_t body_len,
                          size_t *out_len)
{
    sbuf_t b;
    sbuf_init(&b);
    int ok = sbuf_printf(&b, "%s %s HTTP/1.0\r\nHost: %s\r\n", r->method, r->path,
                         r->hostport) == 0;
    for (size_t i = 0; ok && i < r->nh; i++) {
        if (in_list(&r->h[i], g_req_drop))
            continue;
        ok = sbuf_append(&b, r->h[i].name, r->h[i].name_len) == 0 &&
             sbuf_append(&b, ": ", 2) == 0 &&
             sbuf_append(&b, r->h[i].value, r->h[i].value_len) == 0 &&
             sbuf_append(&b, "\r\n", 2) == 0;
    }
    if (ok && body_len > 0)
        ok = sbuf_printf(&b, "Content-Length: %zu\r\n", body_len) == 0;
    if (ok)
        ok = sbuf_append(&b, "Connection: close\r\n\r\n", 21) == 0;
    if (ok && body_len > 0)
        ok = sbuf_append(&b, body, body_len) == 0;
    if (!ok) {
        sbuf_free(&b);
        return NULL;
    }
    return sbuf_detach(&b, out_len);
}

int http_parse_response(const char *buf, size_t len, http_response_t *r, const char **err)
{
    memset(r, 0, sizeof *r);
    const char *p = buf;
    const char *end = buf + len;
    if (memchr(buf, 0, len)) {
        *err = "NUL byte in response";
        return -1;
    }
    const char *eol = find_crlf(p, end);
    if (!eol || eol - p < 12 || strncmp(p, "HTTP/1.", 7) != 0 ||
        !isdigit((unsigned char)p[7]) || p[8] != ' ' || !isdigit((unsigned char)p[9]) ||
        !isdigit((unsigned char)p[10]) || !isdigit((unsigned char)p[11]) ||
        (eol - p > 12 && p[12] != ' ')) {
        *err = "invalid status line";
        return -1;
    }
    r->status = (p[9] - '0') * 100 + (p[10] - '0') * 10 + (p[11] - '0');
    if (r->status < 100 || r->status > 599) {
        *err = "invalid status code";
        return -1;
    }
    const char *reason = p + 12;
    if (reason < eol && *reason == ' ')
        reason++;
    size_t reason_len = (size_t)(eol - reason);
    for (size_t i = 0; i < reason_len; i++) {
        if (bad_value_char((unsigned char)reason[i])) {
            *err = "invalid reason phrase";
            return -1;
        }
    }

    sbuf_t out;
    sbuf_init(&out);
    int ok = sbuf_printf(&out, "HTTP/1.0 %d %.*s\r\n", r->status, (int)reason_len, reason) == 0;

    p = eol + 2;
    for (;;) {
        eol = find_crlf(p, end);
        if (!eol) {
            *err = "unterminated response headers";
            goto bad;
        }
        if (eol == p)
            break;
        if (*p == ' ' || *p == '\t') {
            *err = "invalid response headers";
            goto bad;
        }
        const char *colon = memchr(p, ':', (size_t)(eol - p));
        if (!colon || colon == p) {
            *err = "malformed response header";
            goto bad;
        }
        for (const char *c = p; c < colon; c++) {
            if (!is_tchar((unsigned char)*c)) {
                *err = "invalid response header name";
                goto bad;
            }
        }
        const char *v = colon + 1;
        const char *ve = eol;
        while (v < ve && (*v == ' ' || *v == '\t'))
            v++;
        while (ve > v && (ve[-1] == ' ' || ve[-1] == '\t'))
            ve--;
        for (const char *c = v; c < ve; c++) {
            if (bad_value_char((unsigned char)*c)) {
                *err = "invalid response header value";
                goto bad;
            }
        }
        http_header_t h = {p, (size_t)(colon - p), v, (size_t)(ve - v)};
        if (ci_eq(h.name, h.name_len, "content-length")) {
            size_t cl;
            if (parse_cl(v, h.value_len, &cl) < 0 || (r->has_cl && cl != r->cl)) {
                *err = "invalid Content-Length in response";
                goto bad;
            }
            r->has_cl = 1;
            r->cl = cl;
        } else if (ci_eq(h.name, h.name_len, "transfer-encoding")) {
            r->chunked = 1;
        }
        if (ok && !in_list(&h, g_resp_drop)) {
            ok = sbuf_append(&out, h.name, h.name_len) == 0 &&
                 sbuf_append(&out, ": ", 2) == 0 && sbuf_append(&out, v, h.value_len) == 0 &&
                 sbuf_append(&out, "\r\n", 2) == 0;
        }
        p = eol + 2;
    }
    if (ok)
        ok = sbuf_append(&out, "Connection: close\r\n\r\n", 21) == 0;
    if (!ok) {
        *err = "out of memory";
        goto bad;
    }
    r->head_out = sbuf_detach(&out, &r->head_out_len);
    if (!r->head_out) {
        *err = "out of memory";
        return -1;
    }
    return 0;

bad:
    sbuf_free(&out);
    return -1;
}

void http_response_free(http_response_t *r)
{
    free(r->head_out);
    r->head_out = NULL;
}

const char *http_reason(int status)
{
    switch (status) {
    case 400: return "Bad Request";
    case 408: return "Request Timeout";
    case 411: return "Length Required";
    case 413: return "Payload Too Large";
    case 500: return "Internal Server Error";
    case 501: return "Not Implemented";
    case 502: return "Bad Gateway";
    case 503: return "Service Unavailable";
    case 504: return "Gateway Timeout";
    default: return "Error";
    }
}

char *http_build_error(int status, const char *detail, size_t *len)
{
    char body[512];
    int bl = snprintf(body, sizeof body, "%d %s: %s\n", status, http_reason(status), detail);
    if (bl < 0)
        return NULL;
    if ((size_t)bl >= sizeof body)
        bl = (int)sizeof body - 1;
    sbuf_t b;
    sbuf_init(&b);
    if (sbuf_printf(&b,
                    "HTTP/1.0 %d %s\r\nContent-Type: text/plain; charset=utf-8\r\n"
                    "Content-Length: %d\r\nConnection: close\r\n\r\n",
                    status, http_reason(status), bl) < 0 ||
        sbuf_append(&b, body, (size_t)bl) < 0) {
        sbuf_free(&b);
        return NULL;
    }
    return sbuf_detach(&b, len);
}

void http_reject(int fd, int status, const char *detail)
{
    size_t len;
    char *resp = http_build_error(status, detail, &len);
    if (resp) {
        ssize_t n = send(fd, resp, len, MSG_DONTWAIT | MSG_NOSIGNAL);
        (void)n;
        free(resp);
    }
    close(fd);
}
