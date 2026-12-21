#include "wire.h"
#include <errno.h>
#include <poll.h>
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <time.h>

bool decimal(const char *s, uint64_t max, uint64_t *out) {
    if (!*s || (s[0] == '0' && s[1]))
        return false;
    uint64_t n = 0;
    for (; *s; ++s) {
        unsigned d = (unsigned)(*s - '0');
        if (d > 9 || d > max || n > (max - d) / 10)
            return false;
        n = n * 10 + d;
    }
    *out = n;
    return true;
}

bool name_valid(const char *s) {
    size_t n = strlen(s);
    return n && n <= 64 && strspn(s, "abcdefghijklmnopqrstuvwxyz0123456789_-") == n;
}

bool hex_valid(const char *s, size_t length) {
    return strlen(s) == length && strspn(s, "0123456789abcdef") == length;
}

void hex_encode(const unsigned char *src, size_t len, char *dst) {
    static const char alphabet[] = "0123456789abcdef";
    for (size_t i = 0; i < len; ++i) {
        *dst++ = alphabet[src[i] >> 4];
        *dst++ = alphabet[src[i] & 15];
    }
    *dst = '\0';
}

bool split_words(char *line, char **words, size_t limit, size_t *count) {
    size_t n = 0;
    for (;;) {
        if (!*line || *line == ' ' || n == limit)
            return false;
        words[n++] = line;
        char *p = strchr(line, ' ');
        if (!p)
            break;
        *p = '\0';
        line = p + 1;
    }
    *count = n;
    return n >= 1;
}

int64_t now_ms(void) {
    struct timespec t;
    if (clock_gettime(CLOCK_MONOTONIC, &t) != 0)
        abort();
    return (int64_t)t.tv_sec * 1000 + t.tv_nsec / 1000000;
}

static bool wait_ready(Request *r, short events) {
    struct pollfd p = {.fd = r->fd, .events = events};
    for (;;) {
        int64_t left = r->deadline_ms - now_ms();
        if (left <= 0)
            return false;
        int n = poll(&p, 1, (int)left);
        if (n < 0 && errno == EINTR)
            continue;
        return n > 0 && (p.revents & (events | POLLHUP | POLLERR));
    }
}

bool read_exact(Request *r, void *buf, size_t len) {
    unsigned char *p = buf;
    size_t from_header = len < r->available ? len : r->available;
    if (from_header) {
        memcpy(p, r->pending, from_header);
        p += from_header;
        len -= from_header;
        r->pending += from_header;
        r->available -= from_header;
    }
    while (len) {
        if (now_ms() >= r->deadline_ms)
            return false;
        ssize_t n = recv(r->fd, p, len, 0);
        if (n > 0) {
            len -= (size_t)n;
            p += n;
        } else if (n == 0 || (errno != EINTR && errno != EAGAIN && errno != EWOULDBLOCK) ||
                   !wait_ready(r, POLLIN))
            return false;
    }
    return true;
}

bool write_all(Request *r, const void *buf, size_t len) {
    const unsigned char *p = buf;
    while (len) {
        if (now_ms() >= r->deadline_ms)
            return false;
        ssize_t n = send(r->fd, p, len, 0);
        if (n > 0) {
            len -= (size_t)n;
            p += n;
        } else if (n == 0 || (errno != EINTR && errno != EAGAIN && errno != EWOULDBLOCK) ||
                   !wait_ready(r, POLLOUT))
            return false;
    }
    return true;
}

bool reply(Request *r, const char *fmt, ...) {
    char message[513];
    va_list args;
    va_start(args, fmt);
    int n = vsnprintf(message, sizeof(message), fmt, args);
    va_end(args);
    if (n < 0 || (size_t)n >= sizeof(message))
        return false;
    message[n] = '\n';
    return write_all(r, message, (size_t)n + 1);
}
