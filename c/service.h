#ifndef SERVICE_H
#define SERVICE_H

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

typedef struct {
    size_t tenant;
    const char *tenant_name;
    const char *principal;
    size_t argc;
    char **argv;
    int fd;
    int64_t deadline_ms;
    const unsigned char *pending;
    size_t available;
} Request;

bool service_init(const char *root, size_t tenants, size_t limit);
void service_destroy(void);
void service_handle(Request *r);

bool reply(Request *r, const char *fmt, ...) __attribute__((format(printf, 2, 3)));
bool read_exact(Request *r, void *buf, size_t len);
bool write_all(Request *r, const void *buf, size_t len);
bool decimal(const char *s, uint64_t max, uint64_t *out);
bool name_valid(const char *s);
bool hex_valid(const char *s, size_t length);
void hex_encode(const unsigned char *src, size_t len, char *dst);

#endif
