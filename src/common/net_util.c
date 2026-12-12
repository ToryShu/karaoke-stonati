#include <errno.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/types.h>
#include "net_util.h"

int send_msg(int fd, const sock_msg_t *m)
{
    const char *p = (const char *)m;
    size_t tot = 0;

    while (tot < sizeof(*m)) {
        ssize_t n = send(fd, p + tot, sizeof(*m) - tot, MSG_NOSIGNAL);
        if (n < 0) {
            if (errno == EINTR) continue;
            return -1;
        }
        tot += (size_t)n;
    }
    return 0;
}

int recv_msg(int fd, sock_msg_t *m)
{
    char *p = (char *)m;
    size_t tot = 0;

    while (tot < sizeof(*m)) {
        ssize_t n = recv(fd, p + tot, sizeof(*m) - tot, 0);
        if (n == 0) return 0;
        if (n < 0) {
            if (errno == EINTR) continue;
            return -1;
        }
        tot += (size_t)n;
    }
    return 1;
}

void make_reply(sock_msg_t *m, int cmd, int err, const char *text)
{
    memset(m, 0, sizeof(*m));
    m->cmd = cmd;
    m->err = err;
    if (text)
        strncpy(m->text, text, TEXT_LEN - 1);
}