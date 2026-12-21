#include "postgres.h"

#ifdef WITH_POSTGRES
#include "wire.h"
#include <errno.h>
#include <libpq-fe.h>
#include <poll.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/un.h>

/* One session per worker, opened on demand. Only replace a connection
 * before submitting a command. Lost replies have an unknown outcome. */
static _Thread_local PGconn *db;
static _Thread_local bool warned;
static char quota[5];

static bool populated(const char *key) {
    const char *s = getenv(key);
    return s && *s;
}

static bool valid_name(const char *name) {
    if (!name || !*name || strlen(name) > 63)
        return false;
    for (; *name; ++name)
        if (*name < 32 || *name > 126)
            return false;
    return true;
}

bool postgres_init(size_t limit) {
    const char *host = getenv("PGHOST"), *port = getenv("PGPORT");
    uint64_t number;
    if (!host || *host != '/' || strchr(host, ',') || populated("PGHOSTADDR") ||
        populated("PGSERVICE") || !port || !decimal(port, 65535, &number) || !number ||
        strlen(host) + sizeof("/.s.PGSQL.") + strlen(port) >
            sizeof(((struct sockaddr_un *)0)->sun_path) ||
        !valid_name(getenv("PGUSER")) || !valid_name(getenv("PGDATABASE")))
        return false;
    int n = snprintf(quota, sizeof quota, "%zu", limit);
    return n > 0 && n < (int)sizeof quota;
}

void postgres_disconnect(void) {
    if (db)
        PQfinish(db);
    db = NULL;
}

/* A canceled synchronous replication wait can commit locally and send a
 * warning instead of an error. Suppress notice text and fail the request. */
static void notice(void *arg, const PGresult *res) {
    (void)arg;
    const char *severity = PQresultErrorField(res, PG_DIAG_SEVERITY_NONLOCALIZED);
    if (!severity || strcmp(severity, "WARNING") == 0)
        warned = true;
}

static bool wait_db(short events, int64_t deadline) {
    struct pollfd p = {.fd = PQsocket(db), .events = events};
    while (p.fd >= 0) {
        int64_t left = deadline - now_ms();
        if (left <= 0)
            return false;
        int n = poll(&p, 1, (int)left);
        if (n < 0 && errno == EINTR)
            continue;
        return n > 0 && (p.revents & events) != 0;
    }
    return false;
}

static bool connect_db(int64_t deadline) {
    if (db && PQstatus(db) == CONNECTION_OK) {
        /* An idle session has no outstanding replies. Retire it on EOF
         * or pending input (including a shutdown notice) before sending. */
        struct pollfd idle = {.fd = PQsocket(db), .events = POLLIN};
        if (idle.fd >= 0 && poll(&idle, 1, 0) == 0)
            return true;
    }
    postgres_disconnect();
    const char *keys[] = {
        "host", "port", "user", "dbname", "target_session_attrs", "options", "application_name",
        NULL};
    const char *values[] = {getenv("PGHOST"),
                            getenv("PGPORT"),
                            getenv("PGUSER"),
                            getenv("PGDATABASE"),
                            "read-write",
                            "-c synchronous_commit=remote_apply -c client_min_messages=warning "
                            "-c statement_timeout=3500 -c lock_timeout=2500",
                            "transfer-c",
                            NULL};
    db = PQconnectStartParams(keys, values, 0);
    if (!db)
        return false;
    PQsetNoticeReceiver(db, notice, NULL);
    while (now_ms() < deadline) {
        PostgresPollingStatusType state = PQconnectPoll(db);
        if (state == PGRES_POLLING_OK)
            return PQsetnonblocking(db, 1) == 0;
        if (state != PGRES_POLLING_READING && state != PGRES_POLLING_WRITING)
            break;
        if (!wait_db(state == PGRES_POLLING_READING ? POLLIN : POLLOUT, deadline))
            break;
    }
    return false;
}

static bool await_result(int64_t deadline) {
    while (PQisBusy(db))
        if (!wait_db(POLLIN, deadline) || !PQconsumeInput(db))
            return false;
    return true;
}

static PGresult *execute(const char *const *args, int length, int64_t deadline) {
    static const char sql[] = "SELECT result, payload FROM "
                              "transfer.apply($1::text,$2::text,$3::integer,$4::text,$5::bytea)";
    const int lengths[] = {0, 0, 0, 0, length};
    const int formats[] = {0, 0, 0, 0, 1};
    if (!connect_db(deadline) || now_ms() >= deadline)
        return NULL;
    /* Startup diagnostics precede this statement's commit boundary. */
    warned = false;
    if (!PQsendQueryParams(db, sql, 5, NULL, args, lengths, formats, 1))
        return NULL;
    int pending;
    while ((pending = PQflush(db)) > 0)
        if (!wait_db(POLLIN | POLLOUT, deadline) || !PQconsumeInput(db))
            return NULL;
    if (pending < 0 || !await_result(deadline))
        return NULL;

    /* Wait for ReadyForQuery, including warnings and deferred errors
     * following the row. Never acknowledge a partial result. */
    PGresult *row = PQgetResult(db);
    if (!row || PQresultStatus(row) != PGRES_TUPLES_OK || !await_result(deadline)) {
        PQclear(row);
        return NULL;
    }
    PGresult *extra = PQgetResult(db);
    if (extra || warned || PQtransactionStatus(db) != PQTRANS_IDLE ||
        PQstatus(db) != CONNECTION_OK) {
        PQclear(extra);
        PQclear(row);
        return NULL;
    }
    return row;
}

static bool valid_reply(const Request *r, const char *line, int len) {
    static const char *const errors[] = {"ERR BAD",     "ERR BUSY",   "ERR IO",     "ERR FULL",
                                         "ERR MISSING", "ERR EXISTS", "ERR OFFSET", "ERR DIGEST"};
    for (size_t i = 0; i < sizeof errors / sizeof *errors; ++i)
        if (!strcmp(line, errors[i]))
            return !len;
    const char *op = r->argv[0];
    if (!strcmp(op, "ABORT"))
        return !len && !strcmp(line, "OK");
    if (!strcmp(op, "STAT")) {
        uint64_t size;
        return !len && (!strncmp(line, "OK PART ", 8) || !strncmp(line, "OK DONE ", 8)) &&
               decimal(line + 8, 64 << 20, &size);
    }
    // The service has already validated every command number.
    if (!strcmp(op, "PUT")) {
        unsigned long total = strtoul(r->argv[2], NULL, 10);
        unsigned long offset = strtoul(r->argv[3], NULL, 10) + strtoul(r->argv[4], NULL, 10);
        char expected[32];
        snprintf(expected, sizeof expected, "OK %s %lu", total == offset ? "DONE" : "PART", offset);
        return !len && !strcmp(line, expected);
    }
    if (strcmp(op, "GET") || strncmp(line, "OK DATA ", 8))
        return false;
    uint64_t total, size;
    unsigned long offset = strtoul(r->argv[2], NULL, 10);
    unsigned long limit = strtoul(r->argv[3], NULL, 10);
    char text[513], *words[2];
    size_t count;
    strcpy(text, line + 8);
    if (!split_words(text, words, 2, &count) || count != 2 ||
        !decimal(words[0], 64 << 20, &total) || !decimal(words[1], 1 << 20, &size) ||
        offset > total || size != (uint64_t)len)
        return false;
    return size == (total - offset < limit ? total - offset : limit);
}

static bool valid_row(const Request *request, const PGresult *row) {
    /* Request binary fields so bytea needs no escaping. OIDs 25 and 17
     * denote the text and bytea columns of the function's return type. */
    if (PQntuples(row) != 1 || PQnfields(row) != 2 || PQgetisnull(row, 0, 0) ||
        PQgetisnull(row, 0, 1) || PQftype(row, 0) != 25 || PQftype(row, 1) != 17)
        return false;
    const char *line = PQgetvalue(row, 0, 0);
    int size = PQgetlength(row, 0, 0);
    if (size < 2 || size > 512)
        return false;
    for (int i = 0; i < size; ++i)
        if (line[i] < 32 || line[i] > 126)
            return false;
    int len = PQgetlength(row, 0, 1);
    return valid_reply(request, line, len);
}

void postgres_execute(Request *r, const unsigned char *body, size_t length) {
    char command[448];
    size_t used = 0;
    for (size_t i = 0; i < r->argc; i++) {
        int n = snprintf(command + used, sizeof command - used, "%s%s", i ? " " : "", r->argv[i]);
        if (n <= 0 || (size_t)n >= sizeof command - used) {
            reply(r, "ERR BAD");
            return;
        }
        used += (size_t)n;
    }
    const char *args[] = {r->tenant_name, r->principal, quota, command,
                          body ? (const char *)body : ""};
    // Leave time to report ERR IO, including for a stalled synchronous commit.
    int64_t deadline = now_ms() + 4500;
    if (deadline > r->deadline_ms - 100)
        deadline = r->deadline_ms - 100;
    PGresult *row = deadline > now_ms() ? execute(args, (int)length, deadline) : NULL;
    if (!row || !valid_row(r, row)) {
        postgres_disconnect();
        reply(r, "ERR IO");
    } else if (reply(r, "%s", PQgetvalue(row, 0, 0))) {
        write_all(r, PQgetvalue(row, 0, 1), (size_t)PQgetlength(row, 0, 1));
    }
    PQclear(row);
}
#endif
