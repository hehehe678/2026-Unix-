#ifndef COMMON_H
#define COMMON_H

#include <stddef.h>

#define REQUEST_LIMIT 512
#define HEADER_LIMIT 96
#define LIST_LIMIT (1024 * 1024)

int parse_number(const char *text, int min, int max);
int valid_name(const char *name);
int send_all(int fd, const void *data, size_t size);

#endif
