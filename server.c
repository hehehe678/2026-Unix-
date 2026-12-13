#include "common.h"

#include <arpa/inet.h>
#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <getopt.h>
#include <inttypes.h>
#include <pthread.h>
#include <signal.h>
#include <stdarg.h>
#include <stdatomic.h>
#include <stdbool.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/epoll.h>
#include <sys/sendfile.h>
#include <sys/signalfd.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/syscall.h>
#include <time.h>
#include <unistd.h>

#define MAX_CLIENTS 256
#define IO_BUDGET (1024 * 1024)

typedef struct Connection {
    atomic_bool active;
    int fd, file;
    char request[REQUEST_LIMIT], header[HEADER_LIMIT];
    size_t used, header_size, header_sent;
    char *body;
    off_t size, offset;
    struct Connection *next;
} Connection;

typedef struct {
    int epoll_fd, root_fd, delay_ms;
    pthread_mutex_t mutex;
    pthread_cond_t ready;
    Connection *head, *tail;
    bool stopped;
    Connection clients[MAX_CLIENTS];
} Server;

static void log_message(const char *format, ...)
{
    char stamp[32];
    time_t now = time(NULL);
    struct tm local;
    localtime_r(&now, &local);
    strftime(stamp, sizeof(stamp), "%H:%M:%S", &local);
    flockfile(stdout);
    printf("[%s tid=%ld] ", stamp, syscall(SYS_gettid));
    va_list args;
    va_start(args, format);
    vprintf(format, args);
    va_end(args);
    putchar('\n');
    funlockfile(stdout);
}

static void close_connection(Connection *c, const char *reason)
{
    log_message("%s fd=%d bytes=%jd/%jd", reason, c->fd,
                (intmax_t)c->offset, (intmax_t)c->size);
    close(c->fd);
    if (c->file >= 0)
        close(c->file);
    free(c->body);
    atomic_store(&c->active, false);
}

static void rearm(Server *s, Connection *c, uint32_t events)
{
    struct epoll_event event = {.events = events | EPOLLONESHOT, .data.ptr = c};
    if (epoll_ctl(s->epoll_fd, EPOLL_CTL_MOD, c->fd, &event) < 0)
        close_connection(c, "REARM_ERROR");
    /* Rearming transfers ownership; do not access c after this point. */
}

static void reject(Connection *c, const char *reason)
{
    c->header_size = (size_t)snprintf(c->header, sizeof(c->header), "ERR %s\n", reason);
}

static int list_files(Server *s, Connection *c)
{
    int fd = openat(s->root_fd, ".", O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    if (fd < 0)
        return -1;
    DIR *dir = fdopendir(fd);
    if (!dir) {
        close(fd);
        return -1;
    }
    size_t size = 0;
    FILE *out = open_memstream(&c->body, &size);
    if (!out) {
        closedir(dir);
        return -1;
    }
    int result = 0;
    struct dirent *entry;
    for (;;) {
        errno = 0;
        entry = readdir(dir);
        if (!entry) {
            if (errno)
                result = -1;
            break;
        }
        struct stat st;
        if (!valid_name(entry->d_name) ||
            fstatat(fd, entry->d_name, &st, AT_SYMLINK_NOFOLLOW) < 0 ||
            !S_ISREG(st.st_mode))
            continue;
        if (fprintf(out, "%jd\t%s\n", (intmax_t)st.st_size, entry->d_name) < 0 ||
            ftell(out) > LIST_LIMIT) {
            result = -1;
            break;
        }
    }
    if (fclose(out) != 0)
        result = -1;
    closedir(dir);
    c->size = (off_t)size;
    return result;
}

static void prepare_response(Server *s, Connection *c)
{
    if (strcmp(c->request, "LIST") &&
        (strncmp(c->request, "GET ", 4) || !valid_name(c->request + 4))) {
        reject(c, "invalid request");
        return;
    }
    log_message("REQUEST fd=%d %s", c->fd, c->request);
    if (s->delay_ms) {
        log_message("DELAY fd=%d milliseconds=%d", c->fd, s->delay_ms);
        struct timespec delay = {s->delay_ms / 1000, (s->delay_ms % 1000) * 1000000L};
        while (nanosleep(&delay, &delay) < 0 && errno == EINTR) {}
    }
    if (!strcmp(c->request, "LIST")) {
        if (list_files(s, c) < 0) {
            c->size = 0;
            reject(c, "cannot list directory");
            return;
        }
    } else {
        c->file = openat(s->root_fd, c->request + 4,
                         O_RDONLY | O_NOFOLLOW | O_NONBLOCK | O_CLOEXEC);
        struct stat st;
        if (c->file < 0 || fstat(c->file, &st) < 0 || !S_ISREG(st.st_mode)) {
            reject(c, "file unavailable");
            return;
        }
        c->size = st.st_size;
        log_message("SENDFILE fd=%d file=%s bytes=%jd", c->fd,
                    c->request + 4, (intmax_t)c->size);
    }
    c->header_size = (size_t)snprintf(c->header, sizeof(c->header),
                                     "OK %jd\n", (intmax_t)c->size);
}

static int read_request(Connection *c)
{
    while (c->used < sizeof(c->request) - 1) {
        ssize_t n = recv(c->fd, c->request + c->used,
                         sizeof(c->request) - 1 - c->used, 0);
        if (n < 0 && errno == EINTR)
            continue;
        if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK))
            return 0;
        if (n <= 0)
            return -1;
        if (memchr(c->request + c->used, '\0', (size_t)n)) {
            reject(c, "invalid request");
            return 1;
        }
        c->used += (size_t)n;
        char *end = memchr(c->request, '\n', c->used);
        if (end) {
            if (end != c->request + c->used - 1) {
                reject(c, "one request per connection");
                return 1;
            }
            *end = '\0';
            return 1;
        }
    }
    reject(c, "request too long");
    return 1;
}

static void serve(Server *s, Connection *c)
{
    if (!c->header_size) {
        int result = read_request(c);
        if (result < 0) {
            close_connection(c, "DISCONNECTED");
            return;
        }
        if (!result) {
            rearm(s, c, EPOLLIN);
            return;
        }
        if (!c->header_size)
            prepare_response(s, c);
    }
    size_t budget = IO_BUDGET;
    while (c->header_sent < c->header_size || c->offset < c->size) {
        ssize_t n;
        if (c->header_sent < c->header_size) {
            n = send(c->fd, c->header + c->header_sent,
                     c->header_size - c->header_sent, MSG_NOSIGNAL);
            if (n > 0)
                c->header_sent += (size_t)n;
        } else {
            size_t count = c->size - c->offset < (off_t)budget ?
                           (size_t)(c->size - c->offset) : budget;
            if (c->file >= 0)
                n = sendfile(c->fd, c->file, &c->offset, count);
            else {
                n = send(c->fd, c->body + c->offset, count, MSG_NOSIGNAL);
                if (n > 0)
                    c->offset += n;
            }
            if (n > 0)
                budget -= (size_t)n;
        }
        if (n < 0 && errno == EINTR)
            continue;
        if ((!budget && c->offset < c->size) ||
            (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK))) {
            rearm(s, c, EPOLLOUT);
            return;
        }
        if (n <= 0) {
            close_connection(c, "TRANSFER_ERROR");
            return;
        }
    }
    close_connection(c, c->header[0] == 'O' ? "DONE" : "REJECTED");
}

static void *worker(void *arg)
{
    Server *s = arg;
    log_message("WORKER_START");
    for (;;) {
        pthread_mutex_lock(&s->mutex);
        while (!s->head && !s->stopped)
            pthread_cond_wait(&s->ready, &s->mutex);
        if (s->stopped) {
            pthread_mutex_unlock(&s->mutex);
            break;
        }
        Connection *c = s->head;
        s->head = c->next;
        if (!s->head)
            s->tail = NULL;
        pthread_mutex_unlock(&s->mutex);
        serve(s, c);
    }
    log_message("WORKER_STOP");
    return NULL;
}

static void accept_clients(Server *s, int listener)
{
    for (int i = 0; i < 64; ++i) {
        int fd = accept4(listener, NULL, NULL, SOCK_NONBLOCK | SOCK_CLOEXEC);
        if (fd < 0) {
            if (errno == EINTR)
                continue;
            if (errno != EAGAIN && errno != EWOULDBLOCK)
                log_message("ACCEPT_ERROR %s", strerror(errno));
            return;
        }
        Connection *c = NULL;
        for (int j = 0; j < MAX_CLIENTS; ++j) {
            bool expected = false;
            if (atomic_compare_exchange_strong(&s->clients[j].active, &expected, true)) {
                c = &s->clients[j];
                break;
            }
        }
        if (!c) {
            const char busy[] = "ERR server busy\n";
            (void)send(fd, busy, sizeof(busy) - 1, MSG_NOSIGNAL);
            close(fd);
            continue;
        }
        c->fd = fd;
        c->file = -1;
        c->used = c->header_size = c->header_sent = 0;
        c->size = c->offset = 0;
        c->body = NULL;
        c->next = NULL;
        log_message("ACCEPT fd=%d", fd);
        struct epoll_event event = {.events = EPOLLIN | EPOLLONESHOT, .data.ptr = c};
        if (epoll_ctl(s->epoll_fd, EPOLL_CTL_ADD, fd, &event) < 0)
            close_connection(c, "REGISTER_ERROR");
    }
}

static int add_fd(int epoll_fd, int fd, void *tag)
{
    struct epoll_event event = {.events = EPOLLIN, .data.ptr = tag};
    return epoll_ctl(epoll_fd, EPOLL_CTL_ADD, fd, &event);
}

static void usage(const char *program)
{
    fprintf(stderr, "Usage: %s [--bind IPv4] [--port 8888] [--root ./share] "
                    "[--threads 4] [--delay-ms 0]\n", program);
}

int main(int argc, char **argv)
{
    const char *bind_ip = "127.0.0.1", *root = "./share";
    int port = 8888, threads = 4, delay = 0, option;
    const struct option options[] = {
        {"bind", required_argument, NULL, 'b'},
        {"port", required_argument, NULL, 'p'},
        {"root", required_argument, NULL, 'r'},
        {"threads", required_argument, NULL, 't'},
        {"delay-ms", required_argument, NULL, 'd'},
        {"help", no_argument, NULL, 'h'},
        {NULL, 0, NULL, 0}
    };
    while ((option = getopt_long(argc, argv, "", options, NULL)) != -1) {
        switch (option) {
        case 'b': bind_ip = optarg; break;
        case 'p': port = parse_number(optarg, 1, 65535); break;
        case 'r': root = optarg; break;
        case 't': threads = parse_number(optarg, 1, 64); break;
        case 'd': delay = parse_number(optarg, 0, 5000); break;
        case 'h': usage(argv[0]); return 0;
        default: usage(argv[0]); return 1;
        }
    }
    struct sockaddr_in address = {.sin_family = AF_INET};
    if (optind != argc || port < 0 || threads < 0 || delay < 0 ||
        inet_pton(AF_INET, bind_ip, &address.sin_addr) != 1) {
        usage(argv[0]);
        return 1;
    }
    address.sin_port = htons((uint16_t)port);
    setvbuf(stdout, NULL, _IOLBF, 0);
    signal(SIGPIPE, SIG_IGN);
    sigset_t mask;
    sigemptyset(&mask);
    sigaddset(&mask, SIGINT);
    sigaddset(&mask, SIGTERM);
    int error = pthread_sigmask(SIG_BLOCK, &mask, NULL);
    if (error) {
        fprintf(stderr, "pthread_sigmask: %s\n", strerror(error));
        return 1;
    }
    Server *s = calloc(1, sizeof(*s));
    if (!s) {
        perror("calloc");
        return 1;
    }
    s->delay_ms = delay;
    s->root_fd = open(root, O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    s->epoll_fd = epoll_create1(EPOLL_CLOEXEC);
    int listener = socket(AF_INET, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0);
    int signal_fd = signalfd(-1, &mask, SFD_NONBLOCK | SFD_CLOEXEC);
    int enabled = 1, result = 1, started = 0;
    pthread_t workers[64];
    if (s->root_fd < 0 || s->epoll_fd < 0 || listener < 0 || signal_fd < 0) {
        perror("initialize");
        goto cleanup;
    }
    if (setsockopt(listener, SOL_SOCKET, SO_REUSEADDR, &enabled, sizeof(enabled)) < 0 ||
        bind(listener, (struct sockaddr *)&address, sizeof(address)) < 0 ||
        listen(listener, 128) < 0 ||
        add_fd(s->epoll_fd, listener, &listener) < 0 ||
        add_fd(s->epoll_fd, signal_fd, &signal_fd) < 0) {
        perror("listen/epoll");
        goto cleanup;
    }
    if ((error = pthread_mutex_init(&s->mutex, NULL))) {
        fprintf(stderr, "pthread_mutex_init: %s\n", strerror(error));
        goto cleanup;
    }
    if ((error = pthread_cond_init(&s->ready, NULL))) {
        fprintf(stderr, "pthread_cond_init: %s\n", strerror(error));
        pthread_mutex_destroy(&s->mutex);
        goto cleanup;
    }
    for (int i = 0; i < MAX_CLIENTS; ++i)
        atomic_init(&s->clients[i].active, false);
    for (; started < threads; ++started) {
        error = pthread_create(&workers[started], NULL, worker, s);
        if (error) {
            fprintf(stderr, "pthread_create: %s\n", strerror(error));
            goto stop;
        }
    }
    log_message("READY bind=%s port=%d root=%s workers=%d max_clients=%d delay_ms=%d",
                bind_ip, port, root, threads, MAX_CLIENTS, delay);
    result = 0;
    bool running = true;
    while (running) {
        struct epoll_event events[64];
        int count = epoll_wait(s->epoll_fd, events, 64, -1);
        if (count < 0) {
            if (errno == EINTR)
                continue;
            perror("epoll_wait");
            result = 1;
            break;
        }
        for (int i = 0; i < count; ++i) {
            if (events[i].data.ptr == &signal_fd) {
                struct signalfd_siginfo info;
                if (read(signal_fd, &info, sizeof(info)) == (ssize_t)sizeof(info)) {
                    log_message("SHUTDOWN signal=%u", info.ssi_signo);
                    running = false;
                    break;
                }
            } else if (events[i].data.ptr == &listener) {
                accept_clients(s, listener);
            } else {
                Connection *c = events[i].data.ptr;
                pthread_mutex_lock(&s->mutex);
                c->next = NULL;
                if (s->tail)
                    s->tail->next = c;
                else
                    s->head = c;
                s->tail = c;
                pthread_cond_signal(&s->ready);
                pthread_mutex_unlock(&s->mutex);
            }
        }
    }
stop:
    pthread_mutex_lock(&s->mutex);
    s->stopped = true;
    pthread_cond_broadcast(&s->ready);
    pthread_mutex_unlock(&s->mutex);
    for (int i = 0; i < started; ++i)
        pthread_join(workers[i], NULL);
    for (int i = 0; i < MAX_CLIENTS; ++i)
        if (atomic_load(&s->clients[i].active))
            close_connection(&s->clients[i], "SHUTDOWN_CLOSE");
    pthread_cond_destroy(&s->ready);
    pthread_mutex_destroy(&s->mutex);
cleanup:
    if (listener >= 0) close(listener);
    if (signal_fd >= 0) close(signal_fd);
    if (s->epoll_fd >= 0) close(s->epoll_fd);
    if (s->root_fd >= 0) close(s->root_fd);
    free(s);
    return result;
}
