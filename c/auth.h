#ifndef AUTH_H
#define AUTH_H
#include <stdbool.h>
#include <stddef.h>

typedef struct {
    char digest[65];
    char tenant[65];
    char principal[65];
    size_t index;
} Identity;

size_t auth_load(const char *path);
const Identity *auth_lookup(const char *token);
void auth_destroy(void);
#endif
