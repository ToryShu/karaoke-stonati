#ifndef NET_UTIL_H
#define NET_UTIL_H

#include "protocol.h"

/* 0 = ok, -1 = errore */
int send_msg(int fd, const sock_msg_t *m);

/* 1 = ok, 0 = connessione chiusa, -1 = errore */
int recv_msg(int fd, sock_msg_t *m);

/* riempie un messaggio di risposta */
void make_reply(sock_msg_t *m, int cmd, int err, const char *text);

#endif