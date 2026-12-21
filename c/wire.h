#ifndef WIRE_H
#define WIRE_H
#include "service.h"

int64_t now_ms(void);
bool split_words(char *line, char **words, size_t limit, size_t *count);
#endif
