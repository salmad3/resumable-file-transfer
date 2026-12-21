#include "../c/accept.h"

#include <stdio.h>
#include <stdlib.h>

static void check(int error, AcceptAction expected) {
    AcceptAction actual = classify_accept(error);
    if (actual != expected) {
        fprintf(stderr, "accept errno %d returned %d, expected %d\n", error, actual, expected);
        exit(EXIT_FAILURE);
    }
}

int main(void) {
    const int retry[] = {EINTR, EAGAIN, EWOULDBLOCK, ECONNRESET, ECONNABORTED};
    const int backoff[] = {EMFILE,    ENFILE,       ENOBUFS, ENOMEM,      ENETDOWN,  ENETUNREACH,
                           EHOSTDOWN, EHOSTUNREACH, EPROTO,  ENOPROTOOPT, EOPNOTSUPP};
    for (size_t i = 0; i < sizeof retry / sizeof *retry; ++i)
        check(retry[i], ACCEPT_RETRY);
    for (size_t i = 0; i < sizeof backoff / sizeof *backoff; ++i)
        check(backoff[i], ACCEPT_BACKOFF);
#ifdef __linux__
    check(ENONET, ACCEPT_BACKOFF);
#endif
    check(EBADF, ACCEPT_FATAL);
    check(EINVAL, ACCEPT_FATAL);
    check(ENOTSOCK, ACCEPT_FATAL);
    return 0;
}
