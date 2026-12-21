#include "accept.h"
#include "auth.h"
#include "postgres.h"
#include "service.h"
#include "wire.h"

#include <arpa/inet.h>
#include <errno.h>
#include <fcntl.h>
#include <poll.h>
#include <pthread.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/resource.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <time.h>
#include <unistd.h>

enum { WORKERS = 32, QUEUE = 1024, HEADERS = 2048, TIMEOUT = 5000 };

typedef struct {
    int fd;
    int64_t deadline;
    size_t length;
    char bytes[514];
} Header;

typedef struct {
    Header header;
    size_t end;
    const Identity *identity;
} Job;

static volatile sig_atomic_t stopped;
static pthread_mutex_t gate = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t available = PTHREAD_COND_INITIALIZER;
static size_t head, queued, queue_limit, header_limit, tenant_limit;

// Leave room for the listener, workers' sockets, directory handles and files.
// Under descriptor pressure, shed new work before storage starts to fail.
static bool size_limits(void) {
    struct rlimit lim;
    if (getrlimit(RLIMIT_NOFILE, &lim) || lim.rlim_cur < 256)
        return false;
    queue_limit = lim.rlim_cur < 512 ? 32 : (lim.rlim_cur < 4096 ? 128 : QUEUE);
    rlim_t available_fds = lim.rlim_cur - queue_limit - 160;
    header_limit = available_fds < HEADERS ? (size_t)available_fds : HEADERS;
    return true;
}
static Job jobs[QUEUE];
static size_t *active;
static bool draining;
static size_t accepted, admitted, rejected;

static void stop(int sig) {
    (void)sig;
    stopped = 1;
}

static bool enqueue(const Header *h, size_t end, const Identity *id) {
    pthread_mutex_lock(&gate);
    bool ok = queued < queue_limit && active[id->index] < tenant_limit;
    if (ok) {
        ++active[id->index];
        jobs[(head + queued) % QUEUE] = (Job){*h, end, id};
        ++queued;
        ++admitted;
        pthread_cond_signal(&available);
    }
    pthread_mutex_unlock(&gate);
    return ok;
}

static void run(Job *job) {
    Header *h = &job->header;
    if (now_ms() >= h->deadline) {
        (void)send(h->fd, "ERR BUSY\n", 9, 0);
        return;
    }
    char *words[10];
    Request r = {.fd = h->fd,
                 .deadline_ms = h->deadline,
                 .pending = (unsigned char *)h->bytes + job->end + 1,
                 .available = h->length - job->end - 1,
                 .tenant = job->identity->index,
                 .tenant_name = job->identity->tenant,
                 .principal = job->identity->principal,
                 .argv = words};
    // The event loop has checked the token and the printable header bytes.
    if (split_words(h->bytes + 65, words, 10, &r.argc))
        service_handle(&r);
    else
        reply(&r, "ERR BAD");
}

// Errors can precede a request body. Drain only bytes already available,
// with a fixed budget, so a slow sender cannot extend our deadline.
static void finish(int fd) {
    (void)shutdown(fd, SHUT_WR);
    char discarded[4096];
    for (int i = 0; i < 4; i++) {
        if (recv(fd, discarded, sizeof(discarded), 0) <= 0)
            break;
    }
    close(fd);
}

static void *worker(void *arg) {
    (void)arg;
    for (;;) {
        pthread_mutex_lock(&gate);
        while (!queued && !draining)
            pthread_cond_wait(&available, &gate);
        if (!queued) {
            pthread_mutex_unlock(&gate);
#ifdef WITH_POSTGRES
            postgres_disconnect();
#endif
            return NULL;
        }
        Job job = jobs[head];
        head = (head + 1) % QUEUE;
        --queued;
        pthread_mutex_unlock(&gate);
        run(&job);
        finish(job.header.fd);
        pthread_mutex_lock(&gate);
        --active[job.identity->index];
        pthread_mutex_unlock(&gate);
    }
}

static void reject(int fd, const char *msg) {
    ++rejected;
    // Best effort only. Never block the accept loop on a slow reader.
    size_t sent = 0, length = strlen(msg);
    for (int i = 0; i < 4 && sent < length; ++i) {
        ssize_t n = send(fd, msg + sent, length - sent, 0);
        if (n > 0)
            sent += (size_t)n;
        else if (n == 0 || errno != EINTR)
            break;
    }
    finish(fd);
}

// Return true once ownership has passed to the queue or the fd has been closed.
static bool consume(Header *h) {
    size_t before = h->length;
    ssize_t n = recv(h->fd, h->bytes + before, sizeof(h->bytes) - before, 0);
    if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK || errno == EINTR))
        return false;
    if (n <= 0) {
        close(h->fd);
        return true;
    }
    h->length += (size_t)n;
    for (size_t i = before; i < h->length; ++i) {
        int c = (unsigned char)h->bytes[i];
        if (c == '\n') {
            h->bytes[i] = '\0';
            if (!i || i > 512 || h->bytes[0] == ' ' || h->bytes[i - 1] == ' ' ||
                strstr(h->bytes, "  ") || !strchr(h->bytes, ' ')) {
                reject(h->fd, "ERR BAD\n");
                return true;
            }
            char *sep = strchr(h->bytes, ' ');
            *sep = '\0';
            const Identity *id = auth_lookup(h->bytes);
            memset(h->bytes, 0, (size_t)(sep - h->bytes));
            if (!id)
                reject(h->fd, "ERR AUTH\n");
            else if (!enqueue(h, i, id))
                reject(h->fd, "ERR BUSY\n");
            return true;
        }
        if (c < 32 || c > 126) {
            reject(h->fd, "ERR BAD\n");
            return true;
        }
    }
    if (h->length <= 512)
        return false;
    reject(h->fd, "ERR BAD\n");
    return true;
}

static bool nonblock(int fd) {
    int flags = fcntl(fd, F_GETFL);
    return flags >= 0 && fcntl(fd, F_SETFL, flags | O_NONBLOCK) == 0;
}

static bool serve(int listener) {
    static struct pollfd fds[HEADERS + 1];
    static Header headers[HEADERS + 1];
    fds[0] = (struct pollfd){.fd = listener, .events = POLLIN};
    size_t live = 0;
    bool ok = true;
    while (!stopped) {
        if (poll(fds, (nfds_t)live + 1, 100) < 0) {
            if (errno == EINTR)
                continue;
            ok = false;
            break;
        }
        int64_t now = now_ms();
        // Compact from the back. The swapped-in entry has already been examined.
        for (size_t i = live; i; --i) {
            if (headers[i].deadline <= now)
                close(fds[i].fd);
            else if (!fds[i].revents || !consume(&headers[i]))
                continue;
            headers[i] = headers[live];
            fds[i] = fds[live--];
        }
        if (!(fds[0].revents & POLLIN))
            continue;
        for (size_t i = 0; i < 64 && !stopped; ++i) {
            int fd = accept(listener, NULL, NULL);
            if (fd < 0) {
                AcceptAction action = classify_accept(errno);
                if (action == ACCEPT_BACKOFF)
                    nanosleep(&(struct timespec){.tv_nsec = 10000000}, NULL);
                else if (action == ACCEPT_FATAL) {
                    ok = false;
                    stopped = 1;
                }
                break;
            }
            ++accepted;
            if (!nonblock(fd)) {
                close(fd);
                continue;
            }
            if (live == header_limit) {
                reject(fd, "ERR BUSY\n");
                continue;
            }
            ++live;
            fds[live] = (struct pollfd){.fd = fd, .events = POLLIN};
            headers[live] = (Header){.fd = fd, .deadline = now_ms() + TIMEOUT};
        }
    }
    for (size_t i = 1; i <= live; ++i)
        close(fds[i].fd);
    return ok;
}

static bool start(uint16_t port, size_t workers) {
    struct sockaddr_in addr = {
        .sin_family = AF_INET, .sin_port = htons(port), .sin_addr.s_addr = htonl(INADDR_LOOPBACK)};
    socklen_t len = sizeof(addr);
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd == -1)
        return false;
    if (!nonblock(fd) || setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &(int){1}, sizeof(int)) ||
        bind(fd, (struct sockaddr *)&addr, len) || listen(fd, 512) ||
        getsockname(fd, (struct sockaddr *)&addr, &len)) {
        close(fd);
        return false;
    }
    // Deliver shutdown signals to the event loop alone.
    sigset_t mask, oldmask;
    sigemptyset(&mask);
    sigaddset(&mask, SIGINT);
    sigaddset(&mask, SIGTERM);
    if (pthread_sigmask(SIG_BLOCK, &mask, &oldmask)) {
        close(fd);
        return false;
    }
    tenant_limit = workers / 4;
    pthread_t pool[WORKERS];
    size_t n = 0;
    while (n < workers && !pthread_create(&pool[n], NULL, worker, NULL))
        ++n;
    bool ok = false;
    if (!pthread_sigmask(SIG_SETMASK, &oldmask, NULL) && n == workers) {
        printf("READY %u\n", (unsigned)ntohs(addr.sin_port));
        if (fflush(stdout) == 0)
            ok = serve(fd);
    }
    close(fd);
    pthread_mutex_lock(&gate);
    draining = true;
    pthread_cond_broadcast(&available);
    pthread_mutex_unlock(&gate);
    for (size_t i = 0; i < n; ++i)
        pthread_join(pool[i], NULL);
    fprintf(stderr, "accepted=%zu admitted=%zu rejected=%zu\n", accepted, admitted, rejected);
    return ok;
}

int main(int argc, char **argv) {
    umask(077);
    uint64_t port, limit;
    if (argc != 5 || !decimal(argv[1], 65535, &port) || !decimal(argv[4], 4096, &limit) || !limit) {
        fprintf(stderr, "usage: %s PORT MANIFEST ROOT LIMIT\n", argv[0]);
        return 2;
    }
    struct sigaction sa = {.sa_handler = stop};
    sigemptyset(&sa.sa_mask);
    if (sigaction(SIGTERM, &sa, NULL) || sigaction(SIGINT, &sa, NULL) ||
        signal(SIGPIPE, SIG_IGN) == SIG_ERR)
        return 1;
    if (!size_limits()) {
        fputs("server needs a descriptor limit of at least 256\n", stderr);
        return 1;
    }
    uint64_t workers = WORKERS;
#ifdef WITH_POSTGRES
    const char *budget = getenv("DB_SESSIONS");
    if (budget && (!decimal(budget, WORKERS, &workers) || workers < 4)) {
        fputs("DB_SESSIONS must be between 4 and 32\n", stderr);
        return 2;
    }
#endif
    size_t tenants = auth_load(argv[2]);
    bool ok = false;
    if (tenants && (active = calloc(tenants, sizeof(*active)))) {
#ifdef WITH_POSTGRES
        if (!strcmp(argv[3], "@postgres") && postgres_init((size_t)limit))
            ok = start((uint16_t)port, (size_t)workers);
#else
        if (strcmp(argv[3], "@postgres") && service_init(argv[3], tenants, (size_t)limit)) {
            ok = start((uint16_t)port, (size_t)workers);
            service_destroy();
        }
#endif
    }
    free(active);
    auth_destroy();
    if (!ok)
        fputs("server failed: check manifest, local resources and port\n", stderr);
    return ok ? 0 : 1;
}
