#define _GNU_SOURCE
#include <errno.h>
#include <fcntl.h>
#include <getopt.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <unistd.h>

#include "cache.h"
#include "fetcher.h"
#include "http.h"
#include "log.h"
#include "proxy.h"
#include "util.h"
#include "worker.h"

config_t g_cfg = {
    .port = 8080,
    .client_threads = 4,
    .max_sessions = 1024,
    .cache_initial = 1u << 20,
    .cache_max = 10u << 20,
    .cache_ttl_sec = 5,
};

int g_shutdown_fd = -1;
static int g_signal_wfd = -1;

static void on_signal(int sig)
{
    (void)sig;
    int saved = errno;
    char c = 1;
    ssize_t n = write(g_signal_wfd, &c, 1);
    (void)n;
    errno = saved;
}

static void usage(FILE *out, const char *prog)
{
    fprintf(out,
            "Usage: %s [options]\n"
            "Caching multithreaded HTTP/1.0 proxy.\n\n"
            "Options:\n"
            "  -p, --port N               listening port (default 8080)\n"
            "  -t, --max-client-threads N size of the client thread pool (default 4)\n"
            "      --cache-initial-size S initial cache size, bytes or K/M/G suffix (default 1M)\n"
            "      --cache-max-size S     maximum cache size (default 10M)\n"
            "      --cache-ttl SEC        cache entry lifetime in seconds (default 5)\n"
            "      --max-sessions N       max simultaneous client sessions, above it the proxy\n"
            "                             answers 503 (default 1024)\n"
            "  -l, --log-level LEVEL      ERROR, WARN, NOTICE, LOG or DEBUG (default NOTICE)\n"
            "  -h, --help                 show this help\n",
            prog);
}

static int parse_int(const char *s, long lo, long hi, long *out)
{
    char *end = NULL;
    errno = 0;
    long v = strtol(s, &end, 10);
    if (errno != 0 || end == s || *end != '\0' || v < lo || v > hi)
        return -1;
    *out = v;
    return 0;
}

static int parse_args(int argc, char **argv)
{
    static const struct option opts[] = {
        {"port", required_argument, NULL, 'p'},
        {"max-client-threads", required_argument, NULL, 't'},
        {"help", no_argument, NULL, 'h'},
        {"log-level", required_argument, NULL, 'l'},
        {"cache-initial-size", required_argument, NULL, 1001},
        {"cache-max-size", required_argument, NULL, 1002},
        {"cache-ttl", required_argument, NULL, 1003},
        {"max-sessions", required_argument, NULL, 1004},
        {NULL, 0, NULL, 0}};
    int c;
    long v;
    while ((c = getopt_long(argc, argv, "p:t:hl:", opts, NULL)) != -1) {
        switch (c) {
        case 'p':
            if (parse_int(optarg, 1, 65535, &v) < 0) {
                fprintf(stderr, "invalid port: %s\n", optarg);
                return -1;
            }
            g_cfg.port = (int)v;
            break;
        case 't':
            if (parse_int(optarg, 1, 1024, &v) < 0) {
                fprintf(stderr, "invalid thread count: %s\n", optarg);
                return -1;
            }
            g_cfg.client_threads = (int)v;
            break;
        case 'l': {
            log_level_t lvl;
            if (log_level_from_name(optarg, &lvl) < 0) {
                fprintf(stderr, "invalid log level: %s\n", optarg);
                return -1;
            }
            log_set_level(lvl);
            break;
        }
        case 1001:
            if (parse_size(optarg, &g_cfg.cache_initial) < 0) {
                fprintf(stderr, "invalid size: %s\n", optarg);
                return -1;
            }
            break;
        case 1002:
            if (parse_size(optarg, &g_cfg.cache_max) < 0 || g_cfg.cache_max == 0) {
                fprintf(stderr, "invalid size: %s\n", optarg);
                return -1;
            }
            break;
        case 1003:
            if (parse_int(optarg, 0, 86400 * 30, &v) < 0) {
                fprintf(stderr, "invalid ttl: %s\n", optarg);
                return -1;
            }
            g_cfg.cache_ttl_sec = (int)v;
            break;
        case 1004:
            if (parse_int(optarg, 1, 1000000, &v) < 0) {
                fprintf(stderr, "invalid session limit: %s\n", optarg);
                return -1;
            }
            g_cfg.max_sessions = (int)v;
            break;
        case 'h':
            usage(stdout, argv[0]);
            exit(0);
        default:
            usage(stderr, argv[0]);
            return -1;
        }
    }
    if (optind < argc) {
        fprintf(stderr, "unexpected argument: %s\n", argv[optind]);
        usage(stderr, argv[0]);
        return -1;
    }
    if (g_cfg.cache_initial > g_cfg.cache_max) {
        LOG_WARN(-1, NULL,
                 "--cache-initial-size (%zu) is larger than --cache-max-size (%zu), "
                 "using %zu as the initial size",
                 g_cfg.cache_initial, g_cfg.cache_max, g_cfg.cache_max);
        g_cfg.cache_initial = g_cfg.cache_max;
    }
    return 0;
}

static int setup_signals(void)
{
    int p[2];
    if (pipe2(p, O_NONBLOCK | O_CLOEXEC) < 0) {
        LOG_ERROR(-1, NULL, "pipe2 failed: %s", strerror(errno));
        return -1;
    }
    g_shutdown_fd = p[0];
    g_signal_wfd = p[1];

    struct sigaction sa;
    memset(&sa, 0, sizeof sa);
    sa.sa_handler = on_signal;
    sigemptyset(&sa.sa_mask);
    if (sigaction(SIGINT, &sa, NULL) < 0 || sigaction(SIGTERM, &sa, NULL) < 0) {
        LOG_ERROR(-1, NULL, "sigaction failed: %s", strerror(errno));
        return -1;
    }
    sa.sa_handler = SIG_IGN;
    if (sigaction(SIGPIPE, &sa, NULL) < 0) {
        LOG_ERROR(-1, NULL, "sigaction(SIGPIPE) failed: %s", strerror(errno));
        return -1;
    }
    return 0;
}

static int make_listener(int port)
{
    int fd = socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
    if (fd < 0) {
        LOG_ERROR(-1, NULL, "socket failed: %s", strerror(errno));
        return -1;
    }
    int one = 1;
    if (setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof one) < 0) {
        LOG_ERROR(fd, NULL, "setsockopt(SO_REUSEADDR) failed: %s", strerror(errno));
        close(fd);
        return -1;
    }
    struct sockaddr_in a;
    memset(&a, 0, sizeof a);
    a.sin_family = AF_INET;
    a.sin_addr.s_addr = htonl(INADDR_ANY);
    a.sin_port = htons((uint16_t)port);
    if (bind(fd, (struct sockaddr *)&a, sizeof a) < 0) {
        LOG_ERROR(fd, NULL, "bind to port %d failed: %s", port, strerror(errno));
        close(fd);
        return -1;
    }
    if (listen(fd, 128) < 0) {
        LOG_ERROR(fd, NULL, "listen failed: %s", strerror(errno));
        close(fd);
        return -1;
    }
    return fd;
}

static void accept_one(int lfd, int *spare)
{
    int fd = accept4(lfd, NULL, NULL, SOCK_NONBLOCK | SOCK_CLOEXEC);
    if (fd < 0) {
        if (errno == EMFILE || errno == ENFILE) {
            LOG_ERROR(lfd, NULL, "accept: out of file descriptors");
            if (*spare >= 0) {
                close(*spare);
                *spare = -1;
                int fd2 = accept4(lfd, NULL, NULL, SOCK_NONBLOCK | SOCK_CLOEXEC);
                if (fd2 >= 0)
                    http_reject(fd2, 503, "proxy is out of file descriptors");
                *spare = open("/dev/null", O_RDONLY | O_CLOEXEC);
            }
        } else if (errno != EAGAIN && errno != EINTR && errno != ECONNABORTED) {
            LOG_ERROR(lfd, NULL, "accept failed: %s", strerror(errno));
        }
        return;
    }
    int one = 1;
    if (setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof one) < 0)
        LOG_DEBUG("setsockopt(TCP_NODELAY) failed: %s", strerror(errno));
    if (worker_pool_assign(fd) < 0) {
        LOG_WARN(fd, NULL, "503: session limit reached, rejecting client");
        http_reject(fd, 503, "the proxy is overloaded, try again later");
    }
}

int main(int argc, char **argv)
{
    if (parse_args(argc, argv) < 0)
        return 2;
    if (log_start() == 0)
        atexit(log_stop);
    else
        LOG_WARN(-1, NULL, "cannot start the logger thread, logging synchronously");
    if (setup_signals() < 0)
        return 1;

    cache_t *cache = cache_create(g_cfg.cache_initial, g_cfg.cache_max,
                                  (int64_t)g_cfg.cache_ttl_sec * 1000);
    if (!cache) {
        LOG_ERROR(-1, NULL, "cannot create cache");
        return 1;
    }
    int rc = 1;
    int lfd = -1;
    int spare = -1;
    int pool_started = 0;

    if (worker_pool_start(g_cfg.client_threads, cache) < 0)
        goto shutdown;
    pool_started = 1;

    lfd = make_listener(g_cfg.port);
    if (lfd < 0)
        goto shutdown;
    spare = open("/dev/null", O_RDONLY | O_CLOEXEC);

    LOG_NOTICE("Proxy listening on port %d (client threads: %d, cache: initial %zu / max %zu bytes, "
               "ttl %d s)", g_cfg.port, g_cfg.client_threads, g_cfg.cache_initial,
               g_cfg.cache_max, g_cfg.cache_ttl_sec);

    struct pollfd p[2] = {{lfd, POLLIN, 0}, {g_shutdown_fd, POLLIN, 0}};
    for (;;) {
        int n = poll(p, 2, -1);
        if (n < 0) {
            if (errno == EINTR)
                continue;
            LOG_ERROR(lfd, NULL, "poll failed: %s", strerror(errno));
            break;
        }
        if (p[1].revents & POLLIN)
            break;
        if (p[0].revents & POLLIN)
            accept_one(lfd, &spare);
    }
    rc = 0;

shutdown:
    LOG_NOTICE("Received shutdown signal");
    {
        char c = 1;
        ssize_t w = write(g_signal_wfd, &c, 1);
        (void)w;
    }
    if (lfd >= 0) {
        close(lfd);
        LOG_NOTICE("Stopped accepting new connections");
    }
    if (spare >= 0)
        close(spare);
    if (pool_started)
        worker_pool_join();
    LOG_NOTICE("All connections closed");
    fetcher_wait_all();
    cache_destroy(cache);
    LOG_NOTICE("All threads have finished");
    worker_pool_free();
    close(g_shutdown_fd);
    close(g_signal_wfd);
    LOG_NOTICE("Proxy finished");
    return rc;
}
