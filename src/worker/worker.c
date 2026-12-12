#define _XOPEN_SOURCE 700
#include <errno.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <sys/ipc.h>
#include <sys/msg.h>
#include "protocol.h"

/* STUB: risponde a tutto con un OK. Il collega lo sostituira' con
 * lo scheduler vero (scaletta, regola dei turni, memoria condivisa). */

static volatile sig_atomic_t g_stop = 0;

static void on_signal(int sig)
{
    (void)sig;
    g_stop = 1;
}

int main(void)
{
    setvbuf(stdout, NULL, _IOLBF, 0);

    struct sigaction sa;
    memset(&sa, 0, sizeof(sa));
    sa.sa_handler = on_signal;          /* niente SA_RESTART: msgrcv esce con EINTR */
    sigemptyset(&sa.sa_mask);
    sigaction(SIGINT, &sa, NULL);
    sigaction(SIGTERM, &sa, NULL);

    key_t kreq = ftok(IPC_PATH, PROJ_MQ_REQ);
    key_t krsp = ftok(IPC_PATH, PROJ_MQ_RSP);
    int qreq = msgget(kreq, 0);
    int qrsp = msgget(krsp, 0);
    if (qreq < 0 || qrsp < 0) {
        perror("[WORKER] msgget");
        return 1;
    }
    printf("[WORKER] pronto (versione stub)\n");

    const char *delay = getenv("STUB_DELAY");   /* per provare il buffer pieno */

    while (!g_stop) {
        mq_msg_t m;
        ssize_t n = msgrcv(qreq, &m, MQ_PAYLOAD_SIZE, MQ_TYPE_REQUEST, 0);
        if (n < 0) {
            if (errno == EINTR) continue;
            break;                      /* coda rimossa o errore */
        }
        if (delay) sleep((unsigned)atoi(delay));

        mq_msg_t r = m;
        r.mtype = (long)m.slot + 1;
        r.cmd = RSP_OK;
        r.err = ERR_NONE;
        snprintf(r.text, MQ_TEXT_LEN, "[stub] ricevuto cmd=%d dal ruolo %d", m.cmd, m.role);
        printf("[WORKER] slot %d: cmd=%d\n", m.slot, m.cmd);
        if (msgsnd(qrsp, &r, MQ_PAYLOAD_SIZE, 0) < 0 && errno != EINTR)
            break;
    }
    printf("[WORKER] terminato\n");
    return 0;
}