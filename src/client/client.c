#define _POSIX_C_SOURCE 200809L
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <poll.h>
#include <arpa/inet.h>
#include <sys/socket.h>
#include "protocol.h"
#include "net_util.h"

static void print_rsp(const sock_msg_t *m)
{
    printf("[CLIENT] cmd=%d err=%d testo=\"%s\"\n", m->cmd, m->err, m->text);
}

int main(int argc, char **argv)
{
    if (argc < 3) {
        fprintf(stderr, "Uso: %s <ip_server> <ruolo 1-5>\n", argv[0]);
        return 1;
    }
    int role = atoi(argv[2]);

    int fd = socket(AF_INET, SOCK_STREAM, 0);
    struct sockaddr_in a;
    memset(&a, 0, sizeof(a));
    a.sin_family = AF_INET;
    a.sin_port = htons(SERVER_PORT);
    if (inet_pton(AF_INET, argv[1], &a.sin_addr) != 1) {
        fprintf(stderr, "IP non valido\n");
        return 1;
    }
    if (connect(fd, (struct sockaddr *)&a, sizeof(a)) < 0) {
        perror("connect");
        return 1;
    }

    sock_msg_t m, rsp;
    memset(&m, 0, sizeof(m));
    m.cmd = CMD_HELLO;
    m.role = role;
    send_msg(fd, &m);

    if (recv_msg(fd, &rsp) != 1) {
        printf("[CLIENT] connessione chiusa dal server\n");
        return 1;
    }
    print_rsp(&rsp);
    if (rsp.cmd != RSP_OK) { close(fd); return 1; }

    printf("Scrivi 'quit' per uscire.\n");

    struct pollfd p[2] = {
        { .fd = STDIN_FILENO, .events = POLLIN },
        { .fd = fd,           .events = POLLIN }
    };

    for (;;) {
        if (poll(p, 2, -1) < 0) break;

        if (p[1].revents & (POLLIN | POLLHUP)) {
            int r = recv_msg(fd, &rsp);
            if (r != 1) { printf("[CLIENT] server disconnesso\n"); break; }
            print_rsp(&rsp);
            if (rsp.cmd == RSP_SHUTDOWN) break;
        }
        
        if (p[0].revents & POLLIN) {
            char line[256], word[16] = "", a[NAME_LEN] = "", b[SONG_LEN] = "";
            if (!fgets(line, sizeof(line), stdin)) break;
            if (sscanf(line, "%15s %31s %63s", word, a, b) < 1) continue;

            memset(&m, 0, sizeof(m));
            m.role = role;
            strncpy(m.name, a, NAME_LEN - 1);
            strncpy(m.song, b, SONG_LEN - 1);

            if      (!strcmp(word, "quit"))     m.cmd = CMD_QUIT;
            else if (!strcmp(word, "debut"))    m.cmd = CMD_REG_DEBUT;
            else if (!strcmp(word, "bis"))      m.cmd = CMD_REG_BIS;
            else if (!strcmp(word, "next"))     m.cmd = CMD_NEXT_SINGER;
            else if (!strcmp(word, "end"))      m.cmd = CMD_END_SONG;
            else if (!strcmp(word, "status"))   m.cmd = CMD_STATUS;
            else if (!strcmp(word, "withdraw")) m.cmd = CMD_WITHDRAW;
            else if (!strcmp(word, "rules"))    m.cmd = CMD_CHECK_RULES;
            else {
                printf("Comandi: debut <nome> <brano> | bis <nome> <brano> | next | end | status | withdraw <nome> | rules | quit\n");
                continue;
            }
            send_msg(fd, &m);
        }
    }
    close(fd);
    return 0;
}