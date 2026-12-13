#include "common.h"

#include <errno.h>
#include <fcntl.h>
#include <inttypes.h>
#include <netdb.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <unistd.h>

static int connect_server(const char *host, const char *port)
{
    struct addrinfo hints = {.ai_family = AF_UNSPEC, .ai_socktype = SOCK_STREAM};
    struct addrinfo *addresses;
    int error = getaddrinfo(host, port, &hints, &addresses);
    if (error) {
        fprintf(stderr, "resolve: %s\n", gai_strerror(error));
        return -1;
    }
    int fd = -1;
    for (struct addrinfo *p = addresses; p; p = p->ai_next) {
        fd = socket(p->ai_family, p->ai_socktype | SOCK_CLOEXEC, p->ai_protocol);
        if (fd < 0)
            continue;
        struct timeval timeout = {.tv_sec = 30};
        if (setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout)) == 0 &&
            setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &timeout, sizeof(timeout)) == 0 &&
            connect(fd, p->ai_addr, p->ai_addrlen) == 0)
            break;
        close(fd);
        fd = -1;
    }
    freeaddrinfo(addresses);
    if (fd < 0)
        perror("connect");
    return fd;
}

static int read_header(int fd, char *header)
{
    for (size_t i = 0; i < HEADER_LIMIT - 1; ++i) {
        ssize_t n;
        do {
            n = recv(fd, header + i, 1, 0);
        } while (n < 0 && errno == EINTR);
        if (n != 1 || header[i] == '\0')
            return -1;
        if (header[i] == '\n') {
            header[i] = '\0';
            return 0;
        }
    }
    return -1;
}

static int receive_body(int socket_fd, int output_fd, uintmax_t size)
{
    char buffer[65536];
    while (size) {
        size_t count = size < sizeof(buffer) ? (size_t)size : sizeof(buffer);
        ssize_t n = recv(socket_fd, buffer, count, 0);
        if (n < 0 && errno == EINTR)
            continue;
        if (n <= 0) {
            fprintf(stderr, "Transfer incomplete or timed out\n");
            return -1;
        }
        for (ssize_t written = 0; written < n;) {
            ssize_t step = write(output_fd, buffer + written, (size_t)(n - written));
            if (step < 0 && errno == EINTR)
                continue;
            if (step <= 0) {
                perror("write");
                return -1;
            }
            written += step;
        }
        size -= (uintmax_t)n;
    }
    return 0;
}

int main(int argc, char **argv)
{
    if (argc < 4 || parse_number(argv[2], 1, 65535) < 0 ||
        !((argc == 4 && !strcmp(argv[3], "list")) ||
          ((argc == 5 || argc == 6) && !strcmp(argv[3], "get") && valid_name(argv[4])))) {
        fprintf(stderr, "Usage: %s HOST PORT list\n"
                        "       %s HOST PORT get FILENAME [OUTPUT]\n", argv[0], argv[0]);
        return 1;
    }
    int fd = connect_server(argv[1], argv[2]);
    if (fd < 0)
        return 1;
    char request[REQUEST_LIMIT], header[HEADER_LIMIT];
    if (argc == 4)
        strcpy(request, "LIST\n");
    else
        snprintf(request, sizeof(request), "GET %s\n", argv[4]);
    int result = 1;
    if (send_all(fd, request, strlen(request)) < 0) {
        perror("send");
        goto done;
    }
    if (read_header(fd, header) < 0) {
        fprintf(stderr, "Invalid or incomplete response\n");
        goto done;
    }
    if (!strncmp(header, "ERR ", 4)) {
        fprintf(stderr, "Server: %s\n", header + 4);
        goto done;
    }
    if (strncmp(header, "OK ", 3) || header[3] < '0' || header[3] > '9') {
        fprintf(stderr, "Invalid response\n");
        goto done;
    }
    char *end;
    errno = 0;
    uintmax_t size = strtoumax(header + 3, &end, 10);
    if (errno || *end || size > INT64_MAX || (argc == 4 && size > LIST_LIMIT)) {
        fprintf(stderr, "Invalid response size\n");
        goto done;
    }
    const char *path = argc == 6 ? argv[5] : argc == 5 ? argv[4] : NULL;
    int output = path ? open(path, O_WRONLY | O_CREAT | O_EXCL | O_CLOEXEC, 0644) : STDOUT_FILENO;
    if (output < 0) {
        perror("create output (existing files are never overwritten)");
        goto done;
    }
    result = receive_body(fd, output, size) < 0;
    if (path) {
        if (close(output) < 0) {
            perror("close output");
            result = 1;
        }
        if (result)
            unlink(path);
        else
            printf("Downloaded %s -> %s (%ju bytes)\n", argv[4], path, size);
    }
done:
    close(fd);
    return result;
}
