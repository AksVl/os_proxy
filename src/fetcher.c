#define _GNU_SOURCE
#include "fetcher.h"

#include <errno.h>
#include <stdarg.h>
#include <netdb.h>
#include <poll.h>
#include <stdatomic.h>
#include <sys/eventfd.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <unistd.h>

#include "http.h"
#include "log.h"
#include "proxy.h"
#include "util.h"

#define FETCH_STACK (512u * 1024u)

enum { W_READY = 1, W_TIMEOUT = 0, W_ERROR = -1, W_SHUTDOWN = -2 };

static pthread_mutex_t g_act_mu = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t g_act_cond = PTHREAD_COND_INITIALIZER;
static int g_active;

void fetch_job_free(fetch_job_t *job)
{
    if (!job)
        return;
    free(job->req);
    free(job);
}

static int wait_fd(int fd, short ev, int64_t deadline)
{
    struct pollfd p[2] = {{fd, ev, 0}, {g_shutdown_fd, POLLIN, 0}};
    for (;;) {
        int64_t rem = deadline - mono_ms();
        if (rem < 0)
            rem = 0;
        int rc = poll(p, 2, (int)rem);
        if (rc < 0) {
            if (errno == EINTR)
                continue;
            return W_ERROR;
        }
        if (rc == 0)
            return W_TIMEOUT;
        if (p[1].revents & POLLIN)
            return W_SHUTDOWN;
        return W_READY;
    }
}

typedef struct {
    int status;
    char msg[ENTRY_ERR_MAX];
} fail_t;

static void set_fail(fail_t *f, int status, const char *fmt, ...) __attribute__((format(printf, 3, 4)));
static void set_fail(fail_t *f, int status, const char *fmt, ...)
{
    f->status = status;
    va_list ap;
    va_start(ap, fmt);
    vsnprintf(f->msg, sizeof f->msg, fmt, ap);
    va_end(ap);
}

static int fail_from_wait(fail_t *f, int w, const char *what)
{
    if (w == W_TIMEOUT)
        set_fail(f, 504, "timeout (%d s) while %s the target server", IO_TIMEOUT_MS / 1000, what);
    else if (w == W_SHUTDOWN)
        set_fail(f, 503, "proxy is shutting down");
    else
        set_fail(f, 500, "poll() failed: %s", strerror(errno));
    return -1;
}

typedef struct {
    atomic_int refs;
    atomic_int done;
    int efd;
    char host[256];
    char port[8];
    struct addrinfo *res;
    int rc;
    int sys_errno;
} resolve_t;

static void resolve_unref(resolve_t *r)
{
    if (atomic_fetch_sub(&r->refs, 1) == 1) {
        if (r->res)
            freeaddrinfo(r->res);
        close(r->efd);
        free(r);
    }
}

static void *resolve_main(void *arg)
{
    resolve_t *r = arg;
    struct addrinfo hints;
    memset(&hints, 0, sizeof hints);
    hints.ai_family = AF_UNSPEC;
    hints.ai_socktype = SOCK_STREAM;
    errno = 0;
    r->rc = getaddrinfo(r->host, r->port, &hints, &r->res);
    r->sys_errno = errno;
    atomic_store_explicit(&r->done, 1, memory_order_release);
    uint64_t one = 1;
    ssize_t n = write(r->efd, &one, sizeof one);
    (void)n;
    resolve_unref(r);
    return NULL;
}

static int resolve_host(const fetch_job_t *job, resolve_t **out, fail_t *f)
{
    resolve_t *r = calloc(1, sizeof *r);
    if (!r) {
        set_fail(f, 500, "out of memory");
        return -1;
    }
    r->efd = eventfd(0, EFD_CLOEXEC | EFD_NONBLOCK);
    if (r->efd < 0) {
        set_fail(f, 500, "eventfd() failed: %s", strerror(errno));
        free(r);
        return -1;
    }
    snprintf(r->host, sizeof r->host, "%s", job->host);
    snprintf(r->port, sizeof r->port, "%d", job->port);
    atomic_init(&r->refs, 2);
    atomic_init(&r->done, 0);

    pthread_attr_t attr;
    pthread_t t;
    int prc = pthread_attr_init(&attr);
    if (prc == 0) {
        prc = pthread_attr_setdetachstate(&attr, PTHREAD_CREATE_DETACHED);
        if (prc == 0)
            prc = pthread_attr_setstacksize(&attr, FETCH_STACK);
        if (prc == 0)
            prc = pthread_create(&t, &attr, resolve_main, r);
        pthread_attr_destroy(&attr);
    }
    if (prc != 0) {
        close(r->efd);
        free(r);
        set_fail(f, 500, "cannot create resolver thread");
        return -1;
    }

    int w = wait_fd(r->efd, POLLIN, mono_ms() + IO_TIMEOUT_MS);
    if (w != W_READY || !atomic_load_explicit(&r->done, memory_order_acquire)) {
        resolve_unref(r);
        if (w == W_TIMEOUT)
            set_fail(f, 504, "timeout (%d s) while resolving host '%s'", IO_TIMEOUT_MS / 1000,
                     job->host);
        else
            fail_from_wait(f, w, "resolving");
        return -1;
    }
    if (r->rc != 0) {
        if (r->rc == EAI_MEMORY)
            set_fail(f, 500, "out of memory in getaddrinfo");
        else if (r->rc == EAI_SYSTEM)
            set_fail(f, 500, "getaddrinfo system error: %s", strerror(r->sys_errno));
        else
            set_fail(f, 502, "cannot resolve host '%s': %s", job->host, gai_strerror(r->rc));
        resolve_unref(r);
        return -1;
    }
    *out = r;
    return 0;
}

static int connect_upstream(const fetch_job_t *job, int *out_fd, fail_t *f)
{
    resolve_t *rs = NULL;
    if (resolve_host(job, &rs, f) < 0)
        return -1;
    struct addrinfo *res = rs->res;

    set_fail(f, 502, "cannot connect to %s:%d", job->host, job->port);
    int result = -1;
    for (struct addrinfo *ai = res; ai; ai = ai->ai_next) {
        int fd = socket(ai->ai_family, ai->ai_socktype | SOCK_NONBLOCK | SOCK_CLOEXEC,
                        ai->ai_protocol);
        if (fd < 0) {
            if (errno == EMFILE || errno == ENFILE || errno == ENOMEM || errno == ENOBUFS) {
                set_fail(f, 500, "socket() failed: %s", strerror(errno));
                break;
            }
            continue;
        }
        int64_t deadline = mono_ms() + IO_TIMEOUT_MS;
        int err = 0;
        if (connect(fd, ai->ai_addr, ai->ai_addrlen) < 0) {
            if (errno != EINPROGRESS) {
                err = errno;
            } else {
                int w = wait_fd(fd, POLLOUT, deadline);
                if (w == W_READY) {
                    socklen_t sl = sizeof err;
                    if (getsockopt(fd, SOL_SOCKET, SO_ERROR, &err, &sl) < 0)
                        err = errno;
                } else {
                    close(fd);
                    fail_from_wait(f, w, "connecting to");
                    if (w != W_TIMEOUT)
                        break;
                    continue;
                }
            }
        }
        if (err == 0) {
            *out_fd = fd;
            result = 0;
            break;
        }
        close(fd);
        if (err == ETIMEDOUT)
            set_fail(f, 504, "connection to %s:%d timed out", job->host, job->port);
        else
            set_fail(f, 502, "cannot connect to %s:%d: %s", job->host, job->port, strerror(err));
    }
    resolve_unref(rs);
    return result;
}

static int send_all(int fd, const char *buf, size_t len, fail_t *f)
{
    size_t off = 0;
    int64_t deadline = mono_ms() + IO_TIMEOUT_MS;
    while (off < len) {
        ssize_t n = send(fd, buf + off, len - off, MSG_NOSIGNAL | MSG_DONTWAIT);
        if (n > 0) {
            off += (size_t)n;
            deadline = mono_ms() + IO_TIMEOUT_MS;
            continue;
        }
        if (n < 0 && errno == EINTR)
            continue;
        if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
            int w = wait_fd(fd, POLLOUT, deadline);
            if (w != W_READY)
                return fail_from_wait(f, w, "writing to");
            continue;
        }
        set_fail(f, 502, "failed to send request to target server: %s", strerror(errno));
        return -1;
    }
    return 0;
}

static ssize_t recv_wait(int fd, void *buf, size_t len, fail_t *f)
{
    int64_t deadline = mono_ms() + IO_TIMEOUT_MS;
    for (;;) {
        ssize_t n = recv(fd, buf, len, MSG_DONTWAIT);
        if (n >= 0)
            return n;
        if (errno == EINTR)
            continue;
        if (errno == EAGAIN || errno == EWOULDBLOCK) {
            int w = wait_fd(fd, POLLIN, deadline);
            if (w != W_READY) {
                fail_from_wait(f, w, "reading from");
                return -1;
            }
            continue;
        }
        set_fail(f, 502, "connection to target server broken: %s", strerror(errno));
        return -1;
    }
}

static int no_body_status(int s)
{
    return s < 200 || s == 204 || s == 304;
}

static int do_fetch(fetch_job_t *job, int *fd, fail_t *f)
{
    entry_t *e = job->entry;
    char *hb = NULL;
    http_response_t resp;
    memset(&resp, 0, sizeof resp);
    int rc = -1;

    if (connect_upstream(job, fd, f) < 0)
        return -1;
    LOG_DEBUG("connected sock=%d to %s:%d for %s", *fd, job->host, job->port, entry_key(e));
    if (send_all(*fd, job->req, job->req_len, f) < 0)
        return -1;

    hb = malloc(HTTP_MAX_RESP_HEAD);
    if (!hb) {
        set_fail(f, 500, "out of memory");
        return -1;
    }
    size_t got = 0, head_len = 0, scan = 0;
    while (!head_len) {
        if (got == HTTP_MAX_RESP_HEAD) {
            set_fail(f, 502, "response headers from target server are too large");
            goto out;
        }
        ssize_t n = recv_wait(*fd, hb + got, HTTP_MAX_RESP_HEAD - got, f);
        if (n < 0)
            goto out;
        if (n == 0) {
            set_fail(f, 502, "target server closed the connection before sending full headers");
            goto out;
        }
        got += (size_t)n;
        for (; scan + 4 <= got; scan++) {
            if (memcmp(hb + scan, "\r\n\r\n", 4) == 0) {
                head_len = scan + 4;
                break;
            }
        }
    }

    const char *perr = "";
    if (http_parse_response(hb, head_len, &resp, &perr) < 0) {
        set_fail(f, 502, "target server returned an invalid HTTP response: %s", perr);
        goto out;
    }
    if (resp.chunked) {
        set_fail(f, 502, "chunked responses from target server are not supported");
        goto out;
    }

    size_t body_total = 0;
    int known = 0;
    if (no_body_status(resp.status)) {
        known = 1;
    } else if (resp.has_cl) {
        known = 1;
        body_total = resp.cl;
    }

    int prc = entry_publish_head(e, resp.head_out, resp.head_out_len, resp.status, resp.has_cl,
                                 resp.cl);
    resp.head_out = NULL;
    if (prc != ENTRY_OK) {
        set_fail(f, 500, "failed to publish response headers");
        goto out;
    }

    size_t received = 0;
    size_t extra = got - head_len;
    char buf[16384];
    if (extra > 0 && !(known && body_total == 0)) {
        if (known && extra > body_total)
            extra = body_total;
        int ar = entry_append(e, hb + head_len, extra);
        if (ar == ENTRY_NOMEM) {
            set_fail(f, 500, "out of memory");
            goto out;
        }
        if (ar == ENTRY_ABORT) {
            set_fail(f, 503, "download aborted: no more clients");
            goto out;
        }
        received = extra;
    }
    while (!known || received < body_total) {
        size_t want = sizeof buf;
        if (known && body_total - received < want)
            want = body_total - received;
        ssize_t n = recv_wait(*fd, buf, want, f);
        if (n < 0)
            goto out;
        if (n == 0) {
            if (known) {
                set_fail(f, 502, "target server closed the connection before the full response "
                                 "was received (%zu of %zu bytes)", received, body_total);
                goto out;
            }
            break;
        }
        int ar = entry_append(e, buf, (size_t)n);
        if (ar == ENTRY_NOMEM) {
            set_fail(f, 500, "out of memory");
            goto out;
        }
        if (ar == ENTRY_ABORT) {
            set_fail(f, 503, "download aborted: no more clients");
            goto out;
        }
        received += (size_t)n;
    }
    rc = 0;
out:
    http_response_free(&resp);
    free(hb);
    return rc;
}

static void *fetch_main(void *arg)
{
    fetch_job_t *job = arg;
    entry_t *e = job->entry;
    int fd = -1;
    fail_t f;
    memset(&f, 0, sizeof f);

    if (do_fetch(job, &fd, &f) == 0) {
        entry_finish(e);
        LOG_DEBUG("fetch done: %s", entry_key(e));
    } else {
        if (f.status == 503)
            LOG_NOTICE("fetch of %s interrupted: %s", entry_key(e), f.msg);
        else if (f.status >= 500 && f.status != 502 && f.status != 504)
            LOG_ERROR(fd, entry_key(e), "%s", f.msg);
        else
            LOG_WARN(fd, entry_key(e), "%d: %s", f.status, f.msg);
        entry_fail(e, f.status, f.msg);
    }
    if (fd >= 0)
        close(fd);
    entry_unref(e);
    fetch_job_free(job);

    pthread_mutex_lock(&g_act_mu);
    if (--g_active == 0)
        pthread_cond_broadcast(&g_act_cond);
    pthread_mutex_unlock(&g_act_mu);
    return NULL;
}

int fetcher_start(fetch_job_t *job)
{
    pthread_attr_t attr;
    if (pthread_attr_init(&attr) != 0)
        return -1;
    if (pthread_attr_setdetachstate(&attr, PTHREAD_CREATE_DETACHED) != 0 ||
        pthread_attr_setstacksize(&attr, FETCH_STACK) != 0) {
        pthread_attr_destroy(&attr);
        return -1;
    }
    pthread_mutex_lock(&g_act_mu);
    g_active++;
    pthread_mutex_unlock(&g_act_mu);

    pthread_t t;
    int rc = pthread_create(&t, &attr, fetch_main, job);
    pthread_attr_destroy(&attr);
    if (rc != 0) {
        pthread_mutex_lock(&g_act_mu);
        if (--g_active == 0)
            pthread_cond_broadcast(&g_act_cond);
        pthread_mutex_unlock(&g_act_mu);
        return -1;
    }
    return 0;
}

void fetcher_wait_all(void)
{
    pthread_mutex_lock(&g_act_mu);
    while (g_active > 0)
        pthread_cond_wait(&g_act_cond, &g_act_mu);
    pthread_mutex_unlock(&g_act_mu);
}
