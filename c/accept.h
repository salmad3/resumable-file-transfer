#ifndef ACCEPT_H
#define ACCEPT_H

#include <errno.h>

typedef enum { ACCEPT_RETRY, ACCEPT_BACKOFF, ACCEPT_FATAL } AcceptAction;

// Linux can report a pending connection's network error through accept().
// Pause on those errors and resource pressure to avoid a tight retry loop.
static inline AcceptAction classify_accept(int error) {
    if (error == EINTR || error == EAGAIN || error == EWOULDBLOCK || error == ECONNABORTED ||
        error == ECONNRESET)
        return ACCEPT_RETRY;
    switch (error) {
    case EMFILE:
    case ENFILE:
    case ENOBUFS:
    case ENOMEM:
    case ENETDOWN:
    case ENETUNREACH:
    case EHOSTDOWN:
    case EHOSTUNREACH:
    case EPROTO:
    case ENOPROTOOPT:
    case EOPNOTSUPP:
#ifdef ENONET
    case ENONET:
#endif
        return ACCEPT_BACKOFF;
    default:
        return ACCEPT_FATAL;
    }
}

#endif
