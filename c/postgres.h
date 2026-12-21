#ifndef POSTGRES_H
#define POSTGRES_H

#include "service.h"

#ifdef WITH_POSTGRES
bool postgres_init(size_t limit);
void postgres_execute(Request *r, const unsigned char *body, size_t length);
void postgres_disconnect(void);
#endif

#endif
