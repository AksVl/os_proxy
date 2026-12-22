#define _GNU_SOURCE
#include "worker.h"

#include <errno.h>
#include <fcntl.h>
#include <poll.h>
#include <pthread.h>
#include <stdatomic.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <unistd.h>

#include "fetcher.h"
#include "http.h"
#include "log.h"
#include "proxy.h"
#include "util.h"

#define REQ_TIMEOUT_MS 30000
#define SEND_BUDGET 16

typedef enum { SS_READ_REQ, SS_STREAM, SS_SEND_ERR } sess_state_t;

typedef struct worker worker_t;

typedef struct session {
    struct session *prev, *next;
    worker_t *w;
    int fd;
    sess_state_t st;
    int dead;
    int want_out;
    int peer_eof;

    char *in;
    size_t in_len, in_cap;
    size_t head_len;
    size_t body_len;
    int64_t deadline;

    char *url;
    entry_t *entry;
    reader_t rd;
    int reader_added;
    size_t head_off;

    char *out;
    size_t out_len, out_off;
} session_t;

struct worker {
    pthread_t thr;
    int started;
    notifier_t notifier;
    int wake_r;
    pthread_mutex_t in_mu;
    int *in_fds;
    size_t in_n, in_cap;
    atomic_int nsessions;
    session_t *sessions;
    cache_t *cache;
};

static struct {
    worker_t *w;
    int n;
} g_pool;

static void sess_kill(session_t *s)
{
    if (s->dead)
        return;
    s->dead = 1;
    if (s->reader_added)
        entry_remove_reader(s->entry, &s->rd);
    if (s->entry)
        entry_unref(s->entry);
    s->entry = NULL;
    if (s->fd >= 0) {
        close(s->fd);
        s->fd = -1;
    }
    atomic_fetch_sub(&s->w->nsessions, 1);
}

static void sess_free(session_t *s)
{
    free(s->in);
    free(s->url);
    free(s->out);
    free(s);
}

static void sess_flush_err(session_t *s)
{
    while (s->out_off < s->out_len) {
        ssize_t n = send(s->fd, s->out + s->out_off, s->out_len - s->out_off,
                         MSG_NOSIGNAL | MSG_DONTWAIT);
        if (n > 0) {
            s->out_off += (size_t)n;
            continue;
        }
        if (n < 0 && errno == EINTR)
            continue;
        if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
            s->want_out = 1;
            return;
        }
        LOG_WARN(s->fd, s->url, "failed to send error response: %s", strerror(errno));
        sess_kill(s);
        return;
    }
    shutdown(s->fd, SHUT_WR);
    char tmp[1024];
    while (recv(s->fd, tmp, sizeof tmp, MSG_DONTWAIT) > 0) {
    }
    sess_kill(s);
}

static void sess_fail(session_t *s, int status, const char *detail)
{
    if (s->dead)
        return;
    if (status == 500)
        LOG_ERROR(s->fd, s->url, "%d %s: %s", status, http_reason(status), detail);
    else
        LOG_WARN(s->fd, s->url, "%d %s: %s", status, http_reason(status), detail);
    size_t len;
    char *buf = http_build_error(status, detail, &len);
    if (!buf) {
        LOG_ERROR(s->fd, s->url, "cannot allocate error response");
        sess_kill(s);
        return;
    }
    free(s->out);
    s->out = buf;
    s->out_len = len;
    s->out_off = 0;
    s->st = SS_SEND_ERR;
    s->want_out = 0;
    sess_flush_err(s);
}

static void sess_progress(session_t *s)
{
    for (int iter = 0; iter < SEND_BUDGET; iter++) {
        if (s->dead || s->st != SS_STREAM)
            return;
        entry_view_t v;
        entry_peek(s->entry, &s->rd, &v);

        if (v.state == ES_FAILED) {
            if (s->head_off == 0) {
                sess_fail(s, v.err_status, v.err_msg);
            } else {
                LOG_WARN(s->fd, s->url, "download failed after headers were sent (%s); "
                                         "closing client connection", v.err_msg);
                sess_kill(s);
            }
            return;
        }
        if (v.state == ES_PENDING) {
            s->want_out = 0;
            return;
        }

        const char *p;
        size_t len;
        int is_head = s->head_off < v.head_len;
        if (is_head) {
            p = v.head + s->head_off;
            len = v.head_len - s->head_off;
        } else if (v.data_len > 0) {
            p = (const char *)v.data;
            len = v.data_len;
        } else {
            if (v.state == ES_DONE) {
                LOG_MSG("sock=%d done: %s", s->fd, s->url);
                sess_kill(s);
            } else {
                s->want_out = 0;
            }
            return;
        }

        ssize_t n = send(s->fd, p, len, MSG_NOSIGNAL | MSG_DONTWAIT);
        if (n < 0) {
            if (errno == EINTR)
                continue;
            if (errno == EAGAIN || errno == EWOULDBLOCK) {
                s->want_out = 1;
                return;
            }
            LOG_WARN(s->fd, s->url, "client connection lost: %s", strerror(errno));
            sess_kill(s);
            return;
        }
        if (is_head)
            s->head_off += (size_t)n;
        else
            entry_consume(s->entry, &s->rd, (size_t)n);
    }
    s->want_out = 1;
}

static void sess_dispatch(session_t *s)
{
    worker_t *w = s->w;
    http_request_t req;
    const char *err = "";
    int st = http_parse_request(s->in, s->head_len, &req, &err);
    if (st != 0) {
        sess_fail(s, st, err);
        return;
    }

    int is_get = strcmp(req.method, "GET") == 0;
    char *key = http_request_key(&req);
    if (!key) {
        http_request_free(&req);
        sess_fail(s, 500, "out of memory");
        return;
    }
    free(s->url);
    s->url = key;
    LOG_MSG("sock=%d %s http://%s", s->fd, req.method, key);

    const char *body = s->in + s->head_len;
    size_t body_len = is_get ? 0 : s->body_len;

    entry_t *e;
    int created = 1;
    if (is_get)
        e = cache_acquire(w->cache, key, &created);
    else
        e = entry_create_private(w->cache, key);
    if (!e) {
        http_request_free(&req);
        sess_fail(s, 500, "cannot allocate cache entry");
        return;
    }
    s->entry = e;
    if (entry_add_reader(e, &s->rd, &w->notifier) < 0) {
        http_request_free(&req);
        sess_fail(s, 500, "out of memory");
        return;
    }
    s->reader_added = 1;
    s->st = SS_STREAM;

    if (created) {
        fetch_job_t *job = calloc(1, sizeof *job);
        if (job) {
            snprintf(job->host, sizeof job->host, "%s", req.host);
            job->port = req.port;
            job->req = http_build_upstream(&req, body, body_len, &job->req_len);
        }
        if (!job || !job->req) {
            fetch_job_free(job);
            http_request_free(&req);
            entry_fail(e, 500, "out of memory");
            sess_progress(s);
            return;
        }
        job->entry = e;
        entry_ref(e);
        if (fetcher_start(job) < 0) {
            fetch_job_free(job);
            entry_unref(e);
            entry_fail(e, 500, "cannot create server thread");
        }
    } else {
        LOG_MSG("sock=%d cache hit / joined in-flight download: %s", s->fd, key);
    }
    http_request_free(&req);
    free(s->in);
    s->in = NULL;
    s->in_len = s->in_cap = 0;
    sess_progress(s);
}

static void sess_headers_ready(session_t *s)
{
    if (s->head_len > HTTP_MAX_HEAD) {
        sess_fail(s, 400, "request headers are too large (limit 16 KB)");
        return;
    }
    http_request_t req;
    const char *err = "";
    int st = http_parse_request(s->in, s->head_len, &req, &err);
    if (st != 0) {
        sess_fail(s, st, err);
        return;
    }
    int has_body_method = strcmp(req.method, "GET") != 0;
    int need_cl = strcmp(req.method, "POST") == 0 || strcmp(req.method, "PUT") == 0;
    int chunked = req.chunked;
    int has_cl = req.has_cl;
    size_t cl = req.cl;
    http_request_free(&req);
    (void)has_body_method;

    if (chunked) {
        sess_fail(s, 501, "chunked request bodies are not supported");
        return;
    }
    if (need_cl && !has_cl) {
        sess_fail(s, 411, "Content-Length is required");
        return;
    }
    if (has_cl && cl > HTTP_MAX_BODY) {
        sess_fail(s, 413, "request body is too large");
        return;
    }
    s->body_len = has_cl ? cl : 0;
    size_t total = s->head_len + s->body_len;
    if (total > s->in_cap) {
        char *p = realloc(s->in, total);
        if (!p) {
            sess_fail(s, 500, "out of memory");
            return;
        }
        s->in = p;
        s->in_cap = total;
    }
}

static void sess_read_request(session_t *s)
{
    if (s->in_len == s->in_cap) {
        size_t ncap = s->in_cap ? s->in_cap * 2 : 4096;
        if (s->head_len == 0 && ncap > HTTP_MAX_HEAD)
            ncap = HTTP_MAX_HEAD;
        if (ncap == s->in_cap) {
            sess_fail(s, 400, "request headers are too large (limit 16 KB)");
            return;
        }
        char *p = realloc(s->in, ncap);
        if (!p) {
            sess_fail(s, 500, "out of memory");
            return;
        }
        s->in = p;
        s->in_cap = ncap;
    }
    ssize_t n = recv(s->fd, s->in + s->in_len, s->in_cap - s->in_len, MSG_DONTWAIT);
    if (n < 0) {
        if (errno == EAGAIN || errno == EWOULDBLOCK || errno == EINTR)
            return;
        LOG_WARN(s->fd, s->url, "recv failed: %s", strerror(errno));
        sess_kill(s);
        return;
    }
    if (n == 0) {
        if (s->in_len == 0)
            sess_kill(s);
        else
            sess_fail(s, 400, "unexpected end of request");
        return;
    }
    size_t old = s->in_len;
    s->in_len += (size_t)n;
    s->deadline = mono_ms() + REQ_TIMEOUT_MS;

    if (s->head_len == 0) {
        size_t from = old >= 3 ? old - 3 : 0;
        for (size_t i = from; i + 4 <= s->in_len; i++) {
            if (memcmp(s->in + i, "\r\n\r\n", 4) == 0) {
                s->head_len = i + 4;
                break;
            }
        }
        if (s->head_len == 0) {
            if (s->in_len >= HTTP_MAX_HEAD)
                sess_fail(s, 400, "request headers are too large (limit 16 KB)");
            return;
        }
        sess_headers_ready(s);
        if (s->dead || s->st != SS_READ_REQ)
            return;
    }
    if (s->in_len >= s->head_len + s->body_len)
        sess_dispatch(s);
}

static void sess_drain_client(session_t *s)
{
    char tmp[1024];
    ssize_t n = recv(s->fd, tmp, sizeof tmp, MSG_DONTWAIT);
    if (n == 0) {
        s->peer_eof = 1;
    } else if (n < 0 && errno != EAGAIN && errno != EWOULDBLOCK && errno != EINTR) {
        LOG_WARN(s->fd, s->url, "client connection lost: %s", strerror(errno));
        sess_kill(s);
    }
}

static void sess_handle_events(session_t *s, short rev)
{
    if (rev & POLLNVAL) {
        sess_kill(s);
        return;
    }
    if (s->st == SS_READ_REQ) {
        if (rev & (POLLIN | POLLHUP | POLLERR))
            sess_read_request(s);
        return;
    }
    if (rev & POLLERR) {
        LOG_WARN(s->fd, s->url, "socket error, dropping client");
        sess_kill(s);
        return;
    }
    if (s->st == SS_STREAM && (rev & (POLLIN | POLLHUP))) {
        sess_drain_client(s);
        if (s->dead)
            return;
        if ((rev & POLLHUP) && !(rev & POLLIN)) {
            sess_kill(s);
            return;
        }
    }
    if (rev & POLLOUT) {
        s->want_out = 0;
        if (s->st == SS_STREAM)
            sess_progress(s);
        else if (s->st == SS_SEND_ERR)
            sess_flush_err(s);
    }
}

static void worker_add_session(worker_t *w, int fd)
{
    session_t *s = calloc(1, sizeof *s);
    if (!s) {
        LOG_ERROR(fd, NULL, "cannot allocate session");
        atomic_fetch_sub(&w->nsessions, 1);
        http_reject(fd, 500, "out of memory");
        return;
    }
    s->w = w;
    s->fd = fd;
    s->st = SS_READ_REQ;
    s->deadline = mono_ms() + REQ_TIMEOUT_MS;
    s->next = w->sessions;
    if (w->sessions)
        w->sessions->prev = s;
    w->sessions = s;
}

static void worker_sweep(worker_t *w)
{
    for (session_t *s = w->sessions, *n; s; s = n) {
        n = s->next;
        if (!s->dead)
            continue;
        if (s->prev)
            s->prev->next = s->next;
        else
            w->sessions = s->next;
        if (s->next)
            s->next->prev = s->prev;
        sess_free(s);
    }
}

static void worker_take_incoming(worker_t *w)
{
    int *fds = NULL;
    size_t n = 0;
    pthread_mutex_lock(&w->in_mu);
    fds = w->in_fds;
    n = w->in_n;
    w->in_fds = NULL;
    w->in_n = w->in_cap = 0;
    pthread_mutex_unlock(&w->in_mu);
    for (size_t i = 0; i < n; i++)
        worker_add_session(w, fds[i]);
    free(fds);
}

static void *worker_main(void *arg)
{
    worker_t *w = arg;
    struct pollfd *pfds = NULL;
    session_t **map = NULL;
    size_t cap = 0;

    for (;;) {
        size_t n = 0;
        for (session_t *s = w->sessions; s; s = s->next)
            n++;
        if (n + 2 > cap) {
            size_t ncap = (n + 2) * 2;
            struct pollfd *np = realloc(pfds, ncap * sizeof *np);
            if (!np) {
                LOG_ERROR(-1, NULL, "worker: out of memory for poll set");
                break;
            }
            pfds = np;
            session_t **nm = realloc(map, ncap * sizeof *nm);
            if (!nm) {
                LOG_ERROR(-1, NULL, "worker: out of memory for poll set");
                break;
            }
            map = nm;
            cap = ncap;
        }
        pfds[0] = (struct pollfd){g_shutdown_fd, POLLIN, 0};
        pfds[1] = (struct pollfd){w->wake_r, POLLIN, 0};
        size_t m = 2;
        int64_t now = mono_ms();
        int64_t timeout = -1;
        for (session_t *s = w->sessions; s; s = s->next) {
            if (s->dead)
                continue;
            short ev = 0;
            if (s->st == SS_READ_REQ) {
                ev = POLLIN;
                int64_t rem = s->deadline - now;
                if (rem < 0)
                    rem = 0;
                if (timeout < 0 || rem < timeout)
                    timeout = rem;
            } else if (s->st == SS_STREAM) {
                if (!s->peer_eof)
                    ev |= POLLIN;
                if (s->want_out)
                    ev |= POLLOUT;
            } else {
                ev = POLLOUT;
            }
            if (ev == 0)
                continue;
            pfds[m] = (struct pollfd){s->fd, ev, 0};
            map[m] = s;
            m++;
        }

        int rc = poll(pfds, m, timeout > INT32_MAX ? INT32_MAX : (int)timeout);
        if (rc < 0) {
            if (errno == EINTR)
                continue;
            LOG_ERROR(-1, NULL, "worker: poll failed: %s", strerror(errno));
            break;
        }
        if (pfds[0].revents & POLLIN)
            break;

        for (size_t i = 2; i < m; i++)
            if (pfds[i].revents && !map[i]->dead)
                sess_handle_events(map[i], pfds[i].revents);

        if (pfds[1].revents & POLLIN) {
            char tmp[256];
            while (read(w->wake_r, tmp, sizeof tmp) > 0) {
            }
            worker_take_incoming(w);
            for (session_t *s = w->sessions; s; s = s->next)
                if (!s->dead && s->st == SS_STREAM)
                    sess_progress(s);
        }

        now = mono_ms();
        for (session_t *s = w->sessions; s; s = s->next) {
            if (!s->dead && s->st == SS_READ_REQ && s->deadline <= now) {
                if (s->in_len == 0)
                    sess_kill(s);
                else
                    sess_fail(s, 408, "timed out waiting for the request");
            }
        }
        worker_sweep(w);
    }

    worker_take_incoming(w);
    for (session_t *s = w->sessions; s; s = s->next)
        sess_kill(s);
    worker_sweep(w);
    free(pfds);
    free(map);
    return NULL;
}

static void worker_destroy(worker_t *w)
{
    if (w->notifier.wake_fd >= 0)
        close(w->notifier.wake_fd);
    if (w->wake_r >= 0)
        close(w->wake_r);
    free(w->in_fds);
    pthread_mutex_destroy(&w->in_mu);
}

int worker_pool_start(int nthreads, cache_t *cache)
{
    g_pool.w = calloc((size_t)nthreads, sizeof *g_pool.w);
    if (!g_pool.w)
        return -1;
    g_pool.n = nthreads;
    for (int i = 0; i < nthreads; i++) {
        worker_t *w = &g_pool.w[i];
        w->cache = cache;
        w->notifier.wake_fd = -1;
        w->wake_r = -1;
        atomic_init(&w->nsessions, 0);
        if (pthread_mutex_init(&w->in_mu, NULL) != 0) {
            g_pool.n = i;
            return -1;
        }
        int p[2];
        if (pipe2(p, O_NONBLOCK | O_CLOEXEC) < 0) {
            LOG_ERROR(-1, NULL, "pipe2 failed: %s", strerror(errno));
            pthread_mutex_destroy(&w->in_mu);
            g_pool.n = i;
            return -1;
        }
        w->wake_r = p[0];
        w->notifier.wake_fd = p[1];
        if (pthread_create(&w->thr, NULL, worker_main, w) != 0) {
            LOG_ERROR(-1, NULL, "cannot create client thread");
            worker_destroy(w);
            g_pool.n = i;
            return -1;
        }
        w->started = 1;
    }
    return 0;
}

int worker_pool_assign(int fd)
{
    int total = 0;
    worker_t *best = NULL;
    for (int i = 0; i < g_pool.n; i++) {
        worker_t *w = &g_pool.w[i];
        int ns = atomic_load(&w->nsessions);
        total += ns;
        if (!best || ns < atomic_load(&best->nsessions))
            best = w;
    }
    if (!best || total >= g_cfg.max_sessions)
        return -1;

    pthread_mutex_lock(&best->in_mu);
    if (best->in_n == best->in_cap) {
        size_t ncap = best->in_cap ? best->in_cap * 2 : 16;
        int *p = realloc(best->in_fds, ncap * sizeof *p);
        if (!p) {
            pthread_mutex_unlock(&best->in_mu);
            return -1;
        }
        best->in_fds = p;
        best->in_cap = ncap;
    }
    best->in_fds[best->in_n++] = fd;
    atomic_fetch_add(&best->nsessions, 1);
    pthread_mutex_unlock(&best->in_mu);

    ssize_t n = write(best->notifier.wake_fd, "w", 1);
    (void)n;
    return 0;
}

void worker_pool_join(void)
{
    for (int i = 0; i < g_pool.n; i++) {
        if (g_pool.w[i].started) {
            pthread_join(g_pool.w[i].thr, NULL);
            g_pool.w[i].started = 0;
        }
    }
}

void worker_pool_free(void)
{
    for (int i = 0; i < g_pool.n; i++)
        worker_destroy(&g_pool.w[i]);
    free(g_pool.w);
    g_pool.w = NULL;
    g_pool.n = 0;
}
