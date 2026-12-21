#include "postgres.h"
#include "service.h"
#include "wire.h"

#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <inttypes.h>
#include <openssl/evp.h>
#include <pthread.h>
#include <stdlib.h>
#include <string.h>
#include <sys/file.h>
#include <sys/stat.h>
#include <unistd.h>

enum {
    HASH_LEN = 64,
    FILE_NAME = HASH_LEN + sizeof(".blob"),
    CHUNK_LIMIT = 1 << 20,
    OBJECT_LIMIT = 64 << 20,
    DIRECTORY_FLAGS = O_RDONLY | O_CLOEXEC | O_NOFOLLOW | O_DIRECTORY
};

typedef struct {
    pthread_mutex_t lock;
    bool counted;
    size_t used;
} Tenant;

typedef struct {
    enum { PUT, GET, STAT, ABORT } op;
    const char *hash;
    char part[FILE_NAME];
    char blob[FILE_NAME];
    uint64_t total;
    uint64_t offset;
    uint64_t size;
    unsigned char *data;
} Transfer;

typedef enum { PART, DONE, DATA, REMOVED, IO, MISSING, EXISTS, OFFSET, FULL, DIGEST } Result;

static int root_fd = -1;
static Tenant *accounts;
static size_t account_count;
static size_t capacity;

/* Match Go's macOS flush policy for files and directory entries. Only
 * an unsupported full flush permits falling back to an ordinary sync. */
static int sync_storage(int fd) {
    int result;
    do {
#ifdef F_FULLFSYNC
        result = fcntl(fd, F_FULLFSYNC, 0);
        if (result < 0 && errno == ENOTSUP)
            result = fsync(fd);
#else
        result = fsync(fd);
#endif
    } while (result < 0 && errno == EINTR);
    return result;
}

static bool private_directory(int fd) {
    struct stat s;
    return fstat(fd, &s) == 0 && S_ISDIR(s.st_mode) && s.st_uid == geteuid() &&
           (s.st_mode & 07777) == 0700;
}

void service_destroy(void) {
    while (account_count != 0)
        pthread_mutex_destroy(&accounts[--account_count].lock);
    free(accounts);
    accounts = NULL;
    if (root_fd != -1)
        close(root_fd);
    root_fd = -1;
}

bool service_init(const char *root, size_t tenants, size_t limit) {
    if (root_fd != -1)
        return false;
    account_count = 0;
    capacity = limit;
    root_fd = open(root, DIRECTORY_FLAGS);
    if (root_fd < 0 || !private_directory(root_fd) || flock(root_fd, LOCK_EX | LOCK_NB) != 0)
        goto fail;
    accounts = calloc(tenants, sizeof(*accounts));
    if (!accounts)
        goto fail;
    while (account_count < tenants) {
        if (pthread_mutex_init(&accounts[account_count].lock, NULL) != 0)
            goto fail;
        account_count++;
    }
    return true;
fail:
    service_destroy();
    return false;
}

static void object_name(char *out, const char *hash, const char *suffix) {
    memcpy(out, hash, HASH_LEN);
    memcpy(out + HASH_LEN, suffix, FILE_NAME - HASH_LEN);
}

static bool parse(Request *r, Transfer *t) {
    char **a = r->argv;
    if (r->argc < 2 || !hex_valid(a[1], HASH_LEN))
        return false;
    t->hash = a[1];
    object_name(t->part, t->hash, ".part");
    object_name(t->blob, t->hash, ".blob");
    if (r->argc == 2) {
        if (strcmp(a[0], "STAT") == 0)
            t->op = STAT;
        else if (strcmp(a[0], "ABORT") == 0)
            t->op = ABORT;
        else
            return false;
        return true;
    }
    if (r->argc == 4 && strcmp(a[0], "GET") == 0) {
        t->op = GET;
        return decimal(a[2], OBJECT_LIMIT, &t->offset) && decimal(a[3], CHUNK_LIMIT, &t->size) &&
               t->size != 0;
    }
    t->op = PUT;
    return r->argc == 5 && strcmp(a[0], "PUT") == 0 && decimal(a[2], OBJECT_LIMIT, &t->total) &&
           decimal(a[3], t->total, &t->offset) && decimal(a[4], CHUNK_LIMIT, &t->size) &&
           t->size <= t->total - t->offset && (t->size != 0 || t->total == 0);
}

static bool regular(const struct stat *s) {
    return S_ISREG(s->st_mode) && s->st_uid == geteuid() && (s->st_mode & 07777) == 0600 &&
           s->st_size >= 0 && s->st_size <= OBJECT_LIMIT;
}

/* The only legal pair of links is a publish interrupted before unlinking
 * the staging name. Check both names even if the blob is listed first. */
static bool count_entry(int dir, const char *name, size_t *used, char *stale) {
    if (strlen(name) != FILE_NAME - 1)
        return false;

    char hash[HASH_LEN + 1] = {0};
    memcpy(hash, name, HASH_LEN);
    bool part = strcmp(name + HASH_LEN, ".part") == 0;
    if (!hex_valid(hash, HASH_LEN) || (!part && strcmp(name + HASH_LEN, ".blob") != 0))
        return false;

    struct stat here, there;
    if (fstatat(dir, name, &here, AT_SYMLINK_NOFOLLOW) != 0 || !regular(&here))
        return false;

    char other[FILE_NAME];
    object_name(other, hash, part ? ".blob" : ".part");
    if (fstatat(dir, other, &there, AT_SYMLINK_NOFOLLOW) != 0) {
        if (errno != ENOENT || here.st_nlink != 1)
            return false;
    } else {
        if (here.st_nlink != 2 || here.st_dev != there.st_dev || here.st_ino != there.st_ino)
            return false;
        if (part) {
            memcpy(stale, name, FILE_NAME);
            return true;
        }
    }
    ++*used;
    return true;
}

static bool inventory(int dir, Tenant *tenant) {
    for (;;) {
        int copy = openat(dir, ".", DIRECTORY_FLAGS);
        if (copy < 0)
            return false;
        DIR *stream = fdopendir(copy);
        if (!stream) {
            close(copy);
            return false;
        }
        char stale[FILE_NAME] = {0};
        size_t used = 0;
        bool ok;
        for (;;) {
            errno = 0;
            struct dirent *e = readdir(stream);
            if (!e) {
                ok = errno == 0;
                break;
            }
            if (strcmp(e->d_name, ".") == 0 || strcmp(e->d_name, "..") == 0)
                continue;
            if (!count_entry(dir, e->d_name, &used, stale)) {
                ok = false;
                break;
            }
        }
        if (closedir(stream) != 0 || !ok)
            return false;
        if (!*stale) {
            if (sync_storage(dir) != 0)
                return false;
            tenant->used = used;
            tenant->counted = true;
            return true;
        }
        /* Never mutate a directory during enumeration. Normally at most
         * one publish per tenant can be interrupted. */
        if (sync_storage(dir) != 0 || unlinkat(dir, stale, 0) != 0)
            return false;
    }
}

static int open_tenant(Tenant *tenant, const char *name) {
    if (!tenant->counted) {
        if (mkdirat(root_fd, name, 0700) != 0 && errno != EEXIST)
            return -1;
        if (sync_storage(root_fd) != 0)
            return -1;
    }
    int dir = openat(root_fd, name, DIRECTORY_FLAGS);
    if (dir < 0)
        return -1;
    if (!private_directory(dir) || (!tenant->counted && !inventory(dir, tenant))) {
        close(dir);
        return -1;
    }
    return dir;
}

static bool disk_read(int fd, unsigned char *buf, size_t size, off_t offset) {
    while (size) {
        ssize_t n = pread(fd, buf, size, offset);
        if (n < 0 && errno == EINTR)
            continue;
        if (n <= 0)
            return false;
        buf += n;
        offset += n;
        size -= (size_t)n;
    }
    return true;
}

static bool disk_append(int fd, const Transfer *t) {
    size_t written = 0;
    while (written < t->size) {
        ssize_t n =
            pwrite(fd, t->data + written, (size_t)t->size - written, (off_t)(t->offset + written));
        if (n < 0 && errno == EINTR)
            continue;
        if (n <= 0)
            return false;
        written += (size_t)n;
    }
    return sync_storage(fd) == 0;
}

static Result verify(int fd, const Transfer *t) {
    EVP_MD_CTX *ctx = EVP_MD_CTX_new();
    unsigned char buf[32768], digest[EVP_MAX_MD_SIZE];
    unsigned int len;
    char hex[HASH_LEN + 1];
    Result result = IO;
    if (!ctx || EVP_DigestInit_ex(ctx, EVP_sha256(), NULL) != 1)
        goto out;
    for (uint64_t pos = 0; pos < t->total;) {
        size_t n = (size_t)(t->total - pos);
        if (n > sizeof(buf))
            n = sizeof(buf);
        if (!disk_read(fd, buf, n, (off_t)pos) || EVP_DigestUpdate(ctx, buf, n) != 1)
            goto out;
        pos += n;
    }
    if (EVP_DigestFinal_ex(ctx, digest, &len) != 1 || len != HASH_LEN / 2)
        goto out;
    hex_encode(digest, len, hex);
    result = strcmp(t->hash, hex) == 0 ? DONE : DIGEST;
out:
    EVP_MD_CTX_free(ctx);
    return result;
}

static Result discard(int dir, Tenant *tenant, const Transfer *t, Result result) {
    if (unlinkat(dir, t->part, 0) != 0 || sync_storage(dir) != 0)
        return IO;
    tenant->used--;
    return result;
}

static Result append(int dir, Tenant *tenant, Transfer *t, bool create) {
    if (create && tenant->used >= capacity)
        return FULL;

    int flags = O_RDWR | O_CLOEXEC | O_NOFOLLOW | O_NONBLOCK;
    if (create)
        flags |= O_CREAT | O_EXCL;
    int fd = openat(dir, t->part, flags, 0600);
    if (fd < 0)
        return IO;
    if (create)
        tenant->used++;

    Result result = IO;
    if (!disk_append(fd, t)) {
        /* A failed rollback is ambiguous. Invalidate the count and let
         * the next STAT discover the actual length. */
        if (create) {
            if (unlinkat(dir, t->part, 0) == 0)
                (void)sync_storage(dir);
        } else if (ftruncate(fd, (off_t)t->offset) == 0) {
            (void)sync_storage(fd);
        }
    } else {
        t->offset += t->size;
        result = t->offset == t->total ? verify(fd, t) : PART;
    }
    if (close(fd) != 0)
        return IO;
    if (result == DIGEST)
        return discard(dir, tenant, t, DIGEST);
    if (result == PART)
        return !create || sync_storage(dir) == 0 ? PART : IO;
    if (result != DONE)
        return IO;

    /* The durable link must precede removal of the only staging name. */
    if (linkat(dir, t->part, dir, t->blob, 0) != 0 || sync_storage(dir) != 0 ||
        unlinkat(dir, t->part, 0) != 0 || sync_storage(dir) != 0)
        return IO;
    return DONE;
}

static Result fetch(int dir, Transfer *t) {
    if (t->offset > t->total)
        return OFFSET;
    if (t->size > t->total - t->offset)
        t->size = t->total - t->offset;
    int fd = openat(dir, t->blob, O_RDONLY | O_CLOEXEC | O_NOFOLLOW | O_NONBLOCK);
    if (fd < 0)
        return IO;
    bool ok = disk_read(fd, t->data, (size_t)t->size, (off_t)t->offset);
    return close(fd) == 0 && ok ? DATA : IO;
}

static Result apply(int dir, Tenant *tenant, Transfer *t) {
    struct stat s;
    if (fstatat(dir, t->blob, &s, AT_SYMLINK_NOFOLLOW) == 0) {
        if (!regular(&s) || s.st_nlink != 1)
            return IO;
        t->total = (uint64_t)s.st_size;
        if (t->op == GET)
            return fetch(dir, t);
        return t->op == STAT ? DONE : EXISTS;
    }
    if (errno != ENOENT)
        return IO;
    if (t->op == GET)
        return MISSING;

    bool create = fstatat(dir, t->part, &s, AT_SYMLINK_NOFOLLOW) != 0;
    if (create ? errno != ENOENT : !regular(&s) || s.st_nlink != 1)
        return IO;
    uint64_t current = create ? 0 : (uint64_t)s.st_size;
    if (t->op == PUT) {
        if (current != t->offset)
            return OFFSET;
        return append(dir, tenant, t, create);
    }
    if (create)
        return MISSING;
    if (t->op == ABORT)
        return discard(dir, tenant, t, REMOVED);
    t->offset = current;
    return PART;
}

static void respond(Request *r, const Transfer *t, Result result) {
    static const char *const errors[] = {
        [IO] = "IO",         [MISSING] = "MISSING", [EXISTS] = "EXISTS",
        [OFFSET] = "OFFSET", [FULL] = "FULL",       [DIGEST] = "DIGEST",
    };
    switch (result) {
    case PART:
        reply(r, "OK PART %" PRIu64, t->offset);
        break;
    case DONE:
        reply(r, "OK DONE %" PRIu64, t->total);
        break;
    case DATA:
        if (reply(r, "OK DATA %" PRIu64 " %" PRIu64, t->total, t->size) && t->size)
            write_all(r, t->data, (size_t)t->size);
        break;
    case REMOVED:
        reply(r, "OK");
        break;
    default:
        reply(r, "ERR %s", errors[result]);
    }
}

void service_handle(Request *r) {
    Transfer t = {0};
    if (!parse(r, &t)) {
        reply(r, "ERR BAD");
        return;
    }
    if (t.size) {
        t.data = malloc((size_t)t.size);
        if (!t.data) {
            reply(r, "ERR IO");
            return;
        }
        if (t.op == PUT && !read_exact(r, t.data, (size_t)t.size)) {
            free(t.data);
            reply(r, "ERR BAD");
            return;
        }
    }

#ifdef WITH_POSTGRES
    postgres_execute(r, t.op == PUT ? t.data : NULL, t.op == PUT ? (size_t)t.size : 0);
    free(t.data);
    return;
#endif
    Tenant *tenant = &accounts[r->tenant];
    Result result = IO;
    pthread_mutex_lock(&tenant->lock);
    if (now_ms() >= r->deadline_ms) {
        pthread_mutex_unlock(&tenant->lock);
        free(t.data);
        return;
    }
    int dir = open_tenant(tenant, r->tenant_name);
    if (dir >= 0) {
        if (now_ms() >= r->deadline_ms) {
            if (close(dir) != 0)
                tenant->counted = false;
            pthread_mutex_unlock(&tenant->lock);
            free(t.data);
            return;
        }
        result = apply(dir, tenant, &t);
        if (close(dir) != 0)
            result = IO;
    }
    /* After any ambiguous disk failure, rebuild usage and finish cleanup
     * before admitting another operation for this tenant. */
    if (result == IO)
        tenant->counted = false;
    pthread_mutex_unlock(&tenant->lock);

    respond(r, &t, result);
    free(t.data);
}
