#include "auth.h"
#include "service.h"

#include <fcntl.h>
#include <openssl/evp.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>

enum { MAX_KEYS = 65536, MAX_LINE = 194 };
static Identity *keys;
static size_t count;

static int by_tenant(const void *a, const void *b) {
    return strcmp(((const Identity *)a)->tenant, ((const Identity *)b)->tenant);
}

static int by_digest(const void *a, const void *b) {
    return strcmp(((const Identity *)a)->digest, ((const Identity *)b)->digest);
}

static bool parse_key(char *s, Identity *key) {
    char *tenant = strchr(s, ' ');
    if (!tenant)
        return false;
    *tenant++ = '\0';
    char *owner = strchr(tenant, ' ');
    if (!owner)
        return false;
    *owner++ = '\0';
    if (!hex_valid(s, 64) || !name_valid(tenant) || !name_valid(owner))
        return false;
    strcpy(key->digest, s);
    strcpy(key->tenant, tenant);
    strcpy(key->principal, owner);
    return true;
}

size_t auth_load(const char *path) {
    struct stat st;
    int fd = open(path, O_RDONLY | O_NONBLOCK | O_NOFOLLOW);
    if (fd < 0)
        return 0;
    if (fstat(fd, &st) < 0 || !S_ISREG(st.st_mode) || st.st_uid != geteuid() ||
        (st.st_mode & 077) || st.st_size <= 0 || st.st_size > MAX_KEYS * (MAX_LINE + 1)) {
        close(fd);
        return 0;
    }
    FILE *in = fdopen(fd, "r");
    if (!in) {
        close(fd);
        return 0;
    }
    size_t capacity = 16, length = 0;
    char line[MAX_LINE + 1];
    keys = calloc(capacity, sizeof(*keys));
    if (!keys)
        goto invalid;
    int ch;
    while ((ch = fgetc(in)) != EOF) {
        if (ch != '\n') {
            if (length == MAX_LINE || ch < 32 || ch > 126)
                goto invalid;
            line[length++] = (char)ch;
            continue;
        }
        if (count == MAX_KEYS)
            goto invalid;
        if (count == capacity) {
            capacity *= 2;
            Identity *larger = realloc(keys, capacity * sizeof(*keys));
            if (!larger)
                goto invalid;
            keys = larger;
        }
        line[length] = '\0';
        if (!parse_key(line, &keys[count]))
            goto invalid;
        ++count;
        length = 0;
    }
    if (ferror(in) || length || !count)
        goto invalid;
    fclose(in);
    qsort(keys, count, sizeof(*keys), by_tenant);
    size_t tenants = 0;
    for (size_t i = 0; i < count; ++i) {
        if (!i || by_tenant(&keys[i - 1], &keys[i]))
            ++tenants;
        keys[i].index = tenants - 1;
    }
    qsort(keys, count, sizeof(*keys), by_digest);
    for (size_t i = 1; i < count; ++i) {
        if (!by_digest(&keys[i - 1], &keys[i]))
            return 0;
    }
    return tenants;
invalid:
    fclose(in);
    return 0;
}

const Identity *auth_lookup(const char *token) {
    unsigned char digest[EVP_MAX_MD_SIZE];
    unsigned int len;
    Identity probe;
    if (!hex_valid(token, 64) || !EVP_Digest(token, 64, digest, &len, EVP_sha256(), NULL) ||
        len != 32)
        return NULL;
    hex_encode(digest, len, probe.digest);
    return bsearch(&probe, keys, count, sizeof(*keys), by_digest);
}

void auth_destroy(void) {
    free(keys);
    keys = NULL;
    count = 0;
}
