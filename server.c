#include "mylib_error_functions.h"
#include <sys/epoll.h>
#include <fcntl.h>
#include <sys/socket.h>
#include <arpa/inet.h>
#include <netinet/in.h>
#include <netdb.h>
#include <time.h>
#include <signal.h>

#define BUF_SPACE 1024
#define SHARED_CAP 65536
#define BACKLOG_LIMIT (4 * BUF_SPACE)
#define STALL_TIMEOUT 10
#define MAX_CLIENTS 100
#define EPOLL_TIMEOUT 1000

/*
    The shared circular buffer.
    write_end is a monotonic counter — it only ever increases.
    To index into the array: shared_buf[write_end % SHARED_CAP].
*/
u8 shared_buf[SHARED_CAP];
size_t write_end = 0;

/*
    Per-client state.
    fd             : client socket file descriptor
    pos            : monotonic read pointer into shared_buf (how far this client has been sent)
    inlen          : number of valid bytes currently sitting in buf[]
    buf            : per-client input buffer for partially received lines
    last_progress  : timestamp of the last successful read or write for this client
*/
typedef struct
{
    int fd;
    size_t pos;
    u16 inlen;
    char buf[BUF_SPACE];
    struct timespec last_progress;
} Record;

/* Global roster of connected clients. */
static Record *clients[MAX_CLIENTS];
static int client_count = 0;

/* The listener fd — stored separately so we can compare against it in the event loop. */
static int listner_fd = -1;

/* ====================================================================
   Utility functions
   ==================================================================== */

int set_nonblocking(int fd)
{
    int flags = fcntl(fd, F_GETFL, 0);
    if (flags == -1)
    {
        return -1;
    }
    if (fcntl(fd, F_SETFL, flags | O_NONBLOCK) == -1)
    {
        return -1;
    }
    return 0;
}

/*
    Helper: find the index of a newline character in buf, bounded by len.
    Returns the index of the first '\n', or -1 if not found.
*/
int find_newline(const char *buf, u16 len)
{
    for (int i = 0; i < len; ++i)
    {
        if (buf[i] == '\n')
            return i;
    }
    return -1;
}

/* ====================================================================
   Socket setup
   ==================================================================== */

int create_listner(int port)
{
    int fd, opt = 1;

    struct sockaddr_in addr;
    socklen_t len = sizeof(addr);

    memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    if (inet_pton(AF_INET, "127.0.0.1", &addr.sin_addr) != 1)
    {
        return -1;
    }
    addr.sin_port = htons((uint16_t)port);

    if ((fd = socket(AF_INET, SOCK_STREAM, 0)) < 0)
    {
        return -1;
    }
    if (set_nonblocking(fd) == -1)
    {
        close(fd);
        return -1;
    }
    if (setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt)) == -1)
    {
        close(fd);
        return -1;
    }
    if (bind(fd, (struct sockaddr *)&addr, len) == -1)
    {
        close(fd);
        return -1;
    }
    if (listen(fd, MAX_CLIENTS) == -1)
    {
        close(fd);
        return -1;
    }
    printf("Listener created on port %d (fd %d)\n", port, fd);
    return fd;
}

/* ====================================================================
   Epoll helpers
   ==================================================================== */

/*
    Register the listener fd with epoll.
    The listener does NOT get a Record in the clients[] roster.
    We store a separately allocated Record just so epoll can hand us
    the fd back via events[i].data.ptr, but we never put it in clients[].

    Return: 0 on success, -1 on error.
*/
int add_listner_to_epoll(int epfd, int fd)
{
    struct epoll_event ev;
    ev.events = EPOLLIN | EPOLLET;

    Record *tmp = (Record *)malloc(sizeof(Record));
    if (tmp == NULL)
    {
        ml_print_err_no("Malloc (listener): ");
        return -1;
    }
    tmp->fd = fd;
    tmp->inlen = 0;
    tmp->pos = 0;

    ev.data.ptr = tmp;
    if (epoll_ctl(epfd, EPOLL_CTL_ADD, fd, &ev) == -1)
    {
        ml_print_err_no("epoll_ctl (listener): ");
        free(tmp);
        return -1;
    }
    return 0;
}

/*
    Register a client fd with epoll and add it to the global roster.

    Return: pointer to the new Record on success, NULL on error.
    The function does NOT close the fd on failure — the caller must do that.
*/
Record *add_client_to_epoll(int epfd, int fd, int event)
{
    if (client_count >= MAX_CLIENTS)
    {
        ml_warn("Client limit reached.");
        return NULL;
    }

    struct epoll_event ev;
    ev.events = event;

    Record *tmp = (Record *)malloc(sizeof(Record));
    if (tmp == NULL)
    {
        ml_print_err_no("Malloc (client): ");
        return NULL;
    }

    tmp->fd = fd;
    tmp->inlen = 0;
    tmp->pos = write_end; /* new clients only see future messages */
    clock_gettime(CLOCK_MONOTONIC, &tmp->last_progress);

    ev.data.ptr = tmp;
    if (epoll_ctl(epfd, EPOLL_CTL_ADD, fd, &ev) == -1)
    {
        ml_print_err_no("epoll_ctl (client): ");
        free(tmp);
        return NULL;
    }

    clients[client_count++] = tmp;
    return tmp;
}

int update_events(int epfd, Record *c, uint32_t event)
{
    struct epoll_event ev;
    ev.events = event;
    ev.data.ptr = c;
    if (epoll_ctl(epfd, EPOLL_CTL_MOD, c->fd, &ev) == -1)
    {
        return -1;
    }
    return 0;
}

/* ====================================================================
   Client roster management
   ==================================================================== */

/*
    Find the index of a client in the roster by fd.
    Returns the index, or -1 if not found.
*/
int find_index(int fd)
{
    for (int i = 0; i < client_count; i++)
    {
        if (clients[i]->fd == fd)
        {
            return i;
        }
    }
    return -1;
}

/*
    Remove a client from epoll, close its socket, remove it from
    the roster, and free its Record.

    Return: 0 on success, -1 if epoll_ctl failed (client is still removed).
*/
int remove_client(int epfd, Record *client)
{
    int flag = 0;

    if (epoll_ctl(epfd, EPOLL_CTL_DEL, client->fd, NULL) == -1)
    {
        flag = -1;
    }

    /* Remove from the roster (swap-with-last for O(1) removal). */
    int idx = find_index(client->fd);
    if (idx >= 0)
    {
        clients[idx] = clients[--client_count];
    }

    close(client->fd);
    free(client);

    return flag;
}

/*
    Return the smallest pos among all connected clients.
    If there are no clients, returns write_end (meaning everything is consumed).
*/
size_t lowest_pos(void)
{
    size_t min_pos = write_end;
    for (int i = 0; i < client_count; i++)
    {
        if (clients[i]->pos < min_pos)
        {
            min_pos = clients[i]->pos;
        }
    }
    return min_pos;
}

/* ====================================================================
   Listener handler — accept new connections in a loop until EAGAIN
   ==================================================================== */

/*
    Return: 0 on success (EAGAIN reached), -1 on fatal error.
*/
int handle_listner(int epfd)
{
    for (;;)
    {
        int fd = accept(listner_fd, NULL, NULL);
        if (fd < 0)
        {
            if (errno == EAGAIN || errno == EWOULDBLOCK)
            {
                return 0;
            }
            if (errno == EINTR)
            {
                continue;
            }
            return -1;
        }

        if (set_nonblocking(fd) == -1)
        {
            ml_print_err_no("fcntl (nonblock): ");
            close(fd);
            continue;
        }

        Record *client = add_client_to_epoll(epfd, fd, EPOLLIN | EPOLLET);
        if (client == NULL)
        {
            close(fd);
            continue;
        }

        printf("New client connected (fd %d, total %d)\n", fd, client_count);
    }
}

/* ====================================================================
   Read handler — drain the client's socket into client->buf
   ==================================================================== */

/*
    Return:
        0  : EAGAIN — all available data has been read.
        1  : client input buffer is full (no room left in buf[]).
       -1  : client disconnected or a fatal read error.
*/
int handle_read(Record *client)
{
    ssize_t n;
    for (;;)
    {
        if (client->inlen == BUF_SPACE)
        {
            return 1;
        }

        n = read(client->fd, client->buf + client->inlen, BUF_SPACE - client->inlen);
        if (n > 0)
        {
            client->inlen += (u16)n;
            clock_gettime(CLOCK_MONOTONIC, &client->last_progress);
            continue;
        }
        else if (n == 0)
        {
            return -1; /* peer closed */
        }
        else
        {
            if (errno == EAGAIN || errno == EWOULDBLOCK)
            {
                return 0;
            }
            else if (errno == EINTR)
            {
                continue;
            }
            else
            {
                return -1;
            }
        }
    }
}

/* ====================================================================
   Extract complete lines from client->buf into the shared circular buffer
   ==================================================================== */

/*
    Copies every complete line (terminated by '\n') from client->buf
    into shared_buf.  Remaining partial data is shifted to the front
    of client->buf.

    Uses a compaction strategy: if there is not enough room at the tail
    of shared_buf, we shift the live data left so that the lowest-pos
    byte lands at index 0, and adjust every client's pos accordingly.

    Return:
        0  : success (all complete lines copied).
       -1  : shared buffer is truly full (even after compaction).
             The caller should drop the offending client.
*/
int extract_to_buffer(Record *client)
{
    int index;
    while (client->inlen != 0 &&
           (index = find_newline(client->buf, client->inlen)) != -1)
    {
        size_t line_len = (size_t)index + 1;

        /* Check if we have room.  If not, try compacting. */
        if (SHARED_CAP - write_end < line_len)
        {
            size_t min_pos = lowest_pos();

            if (min_pos == 0)
            {
                /* Buffer is genuinely full — no consumed data to reclaim. */
                return -1;
            }

            /* Shift live data to the front of shared_buf. */
            size_t live = write_end - min_pos;
            memmove(shared_buf, shared_buf + min_pos, live);

            /* Adjust every client's pos and write_end. */
            for (int i = 0; i < client_count; i++)
            {
                clients[i]->pos -= min_pos;
            }
            write_end -= min_pos;

            /* Re-check after compaction. */
            if (SHARED_CAP - write_end < line_len)
            {
                return -1;
            }
        }

        /* Copy the complete line into shared_buf. */
        memcpy(shared_buf + write_end, client->buf, line_len);
        write_end += line_len;

        /* Shift remaining data in client->buf to the front. */
        memmove(client->buf, client->buf + line_len, client->inlen - line_len);
        client->inlen -= (u16)line_len;
    }

    return 0;
}

/* ====================================================================
   Write handler — send pending data from shared_buf to a single client
   ==================================================================== */

/*
    Writes as much pending data as possible from shared_buf to client->fd.
    Advances client->pos for each byte written.

    Return:
        0  : all pending data has been sent (or EAGAIN reached).
       -1  : fatal write error — caller should drop the client.
*/
int handle_write(Record *client)
{
    while (client->pos < write_end)
    {
        size_t pending = write_end - client->pos;

        /* Because we use compaction (not wrap-around), pos and write_end
           are always valid direct indices into shared_buf.  No modulo needed. */
        size_t chunk = pending;

        ssize_t n = write(client->fd, shared_buf + client->pos, chunk);
        if (n == -1)
        {
            if (errno == EAGAIN || errno == EWOULDBLOCK)
            {
                /* Socket buffer full — try again next EPOLLOUT. */
                return 0;
            }
            else if (errno == EINTR)
            {
                continue;
            }
            else
            {
                return -1;
            }
        }

        client->pos += (size_t)n;
        clock_gettime(CLOCK_MONOTONIC, &client->last_progress);
    }

    return 0;
}

/* ====================================================================
   Enable EPOLLOUT on every client that has pending data
   ==================================================================== */

void wake_writers(int epfd)
{
    for (int i = 0; i < client_count; i++)
    {
        if (clients[i]->pos < write_end)
        {
            update_events(epfd, clients[i], EPOLLIN | EPOLLOUT | EPOLLET);
        }
    }
}

/* ====================================================================
   Stall-timeout sweep — drop clients that haven't made progress
   ==================================================================== */

void sweep_stale_clients(int epfd)
{
    struct timespec now;
    clock_gettime(CLOCK_MONOTONIC, &now);

    for (int i = 0; i < client_count; /* no increment */)
    {
        long elapsed = now.tv_sec - clients[i]->last_progress.tv_sec;
        if (elapsed > STALL_TIMEOUT)
        {
            printf("Dropping stale client (fd %d, idle %lds)\n",
                   clients[i]->fd, elapsed);
            remove_client(epfd, clients[i]);
            /* Don't increment i — roster shifted left via swap-with-last. */
        }
        else
        {
            i++;
        }
    }
}

/* ====================================================================
   main — the event loop
   ==================================================================== */

int main(int argc, char *argv[])
{
    if (argc != 2)
    {
        ml_fatal("Usage: ./server <port>");
    }

    int port = ml_str_to_num(argv[1]);

    if (!IN_RANGE(port, 0, 65535))
    {
        ml_fatal("Invalid port.");
    }

    /* Ignore SIGPIPE so a disconnecting client doesn't kill the server. */
    signal(SIGPIPE, SIG_IGN);

    /* Create the listener socket. */
    listner_fd = create_listner(port);
    if (listner_fd == -1)
    {
        ml_err_exit("Listener socket: ");
    }

    /* Create the epoll instance. */
    int epfd = epoll_create1(0);
    if (epfd == -1)
    {
        ml_err_exit("epoll_create1: ");
    }

    /* Register the listener (not in clients[]). */
    if (add_listner_to_epoll(epfd, listner_fd) == -1)
    {
        ml_err_exit("Failed to add listener to epoll.");
    }

    struct epoll_event events[MAX_CLIENTS];
    int n;

    /* ---- main event loop ---- */
    for (;;)
    {
        n = epoll_wait(epfd, events, MAX_CLIENTS, EPOLL_TIMEOUT);
        if (n == -1)
        {
            if (errno == EINTR)
            {
                continue;
            }
            ml_err_exit("epoll_wait: ");
        }

        for (int i = 0; i < n; i++)
        {
            Record *record = (Record *)events[i].data.ptr;

            /* ---- Handle errors / hangups ---- */
            if (events[i].events & (EPOLLERR | EPOLLHUP))
            {
                if (record->fd != listner_fd)
                {
                    remove_client(epfd, record);
                }
                continue;
            }

            /* ---- EPOLLIN ---- */
            if (events[i].events & EPOLLIN)
            {
                /* Listener socket — accept new connections. */
                if (record->fd == listner_fd)
                {
                    if (handle_listner(epfd) == -1)
                    {
                        ml_err_exit("Listener handler: ");
                    }
                    continue;
                }

                /* Client socket — read data. */
                size_t old_write_end = write_end;
                int res = handle_read(record);

                if (res == -1)
                {
                    /* Client disconnected or fatal error. */
                    remove_client(epfd, record);
                    continue;
                }

                /* Extract complete lines from client->buf into shared_buf. */
                if (extract_to_buffer(record) == -1)
                {
                    /* Shared buffer full even after compaction — drop this client. */
                    printf("Shared buffer full, dropping client (fd %d)\n", record->fd);
                    remove_client(epfd, record);
                    continue;
                }

                /* If new data was added to shared_buf, wake all clients for writing. */
                if (write_end > old_write_end)
                {
                    wake_writers(epfd);
                }

                /*
                    If the client's input buffer is completely full AND there
                    are no complete lines in it (no '\n'), the client is sending
                    a line longer than BUF_SPACE — that's a protocol violation.
                    Drop the client.
                */
                if (res == 1 && record->inlen == BUF_SPACE)
                {
                    printf("Client input buffer full with no newline, dropping (fd %d)\n",
                           record->fd);
                    remove_client(epfd, record);
                    continue;
                }
            }

            /* ---- EPOLLOUT ---- */
            if (events[i].events & EPOLLOUT)
            {
                if (record->fd == listner_fd)
                {
                    continue;
                }

                if (handle_write(record) == -1)
                {
                    /* Fatal write error — drop the client. */
                    remove_client(epfd, record);
                    continue;
                }

                /* If the client is fully caught up, stop watching for EPOLLOUT. */
                if (record->pos >= write_end)
                {
                    update_events(epfd, record, EPOLLIN | EPOLLET);
                }
            }
        }

        /* ---- Periodic sweep: drop clients that haven't made progress ---- */
        sweep_stale_clients(epfd);
    }

    /* Unreachable, but keeps the compiler happy. */
    close(epfd);
    close(listner_fd);
    return 0;
}
