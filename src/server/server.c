#define _POSIX_C_SOURCE 200809L
#include <errno.h>
#include <pthread.h>
#include <signal.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include "protocol.h"
#include "net_util.h"

/* ---------- stato dei client ---------- */
typedef struct {
    int             active;
    int             fd;
    int             role;
    pthread_mutex_t send_lock;   /* piu' thread scriveranno sullo stesso socket */
} client_t;

static client_t        clients[MAX_CLIENTS];
static pthread_mutex_t clients_lock = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t  clients_cv   = PTHREAD_COND_INITIALIZER;
static int             active_count = 0;

static volatile sig_atomic_t g_stop = 0;

/* ---------- utilita' ---------- */
static void log_msg(const char *fmt, ...) __attribute__((format(printf, 1, 2)));
#include <stdarg.h>
static void log_msg(const char *fmt, ...)
{
    va_list ap;
    va_start(ap, fmt);
    printf("[SERVER] ");
    vprintf(fmt, ap);
    printf("\n");
    va_end(ap);
}

/* invio protetto verso un client (usabile da piu' thread) */
static int send_to_slot(int slot, const sock_msg_t *m)
{
    pthread_mutex_lock(&clients[slot].send_lock);
    int r = send_msg(clients[slot].fd, m);
    pthread_mutex_unlock(&clients[slot].send_lock);
    return r;
}

static void on_signal(int sig)
{
    (void)sig;
    g_stop = 1;
}

/* ---------- thread di un client ---------- */
static void *client_thread(void *arg)
{
    int slot = (int)(intptr_t)arg;
    int fd = clients[slot].fd;
    sock_msg_t m, rsp;

    /* 1) handshake: il primo messaggio deve essere HELLO con ruolo valido */
    int r = recv_msg(fd, &m);
    if (r != 1 || m.cmd != CMD_HELLO ||
        m.role < ROLE_DEBUT || m.role > ROLE_BOARD) {
        make_reply(&rsp, RSP_ERR, ERR_BAD_ROLE, "HELLO non valido");
        send_to_slot(slot, &rsp);
        goto out;
    }
    clients[slot].role = m.role;
    log_msg("slot %d connesso, ruolo %d", slot, m.role);

    make_reply(&rsp, RSP_OK, ERR_NONE, "Benvenuto al karaoke");
    rsp.role = m.role;
    send_to_slot(slot, &rsp);

    /* 2) ciclo dei comandi */
    while (!g_stop) {
        r = recv_msg(fd, &m);
        if (r != 1) break;                 /* disconnessione o chiusura */

        if (m.cmd == CMD_QUIT) {
            make_reply(&rsp, RSP_OK, ERR_NONE, "Arrivederci");
            send_to_slot(slot, &rsp);
            break;
        }

        /* TODO (prossimo passo): inserire la richiesta nel buffer limitato */
        log_msg("slot %d: comando %d (non ancora gestito)", slot, m.cmd);
        make_reply(&rsp, RSP_ERR, ERR_INTERNAL, "Comando non ancora implementato");
        send_to_slot(slot, &rsp);
    }

out:
    log_msg("slot %d disconnesso", slot);
    pthread_mutex_lock(&clients_lock);
    close(fd);
    clients[slot].active = 0;
    clients[slot].fd = -1;
    clients[slot].role = ROLE_NONE;
    active_count--;
    pthread_cond_broadcast(&clients_cv);
    pthread_mutex_unlock(&clients_lock);
    return NULL;
}

/* ---------- arresto ordinato ---------- */
static void shutdown_clients(void)
{
    sock_msg_t bye;
    make_reply(&bye, RSP_SHUTDOWN, ERR_SHUTDOWN, "Il server sta terminando");

    pthread_mutex_lock(&clients_lock);
    for (int i = 0; i < MAX_CLIENTS; i++) {
        if (clients[i].active) {
            send_to_slot(i, &bye);
            shutdown(clients[i].fd, SHUT_RDWR);   /* sblocca la recv del thread */
        }
    }
    while (active_count > 0)
        pthread_cond_wait(&clients_cv, &clients_lock);
    pthread_mutex_unlock(&clients_lock);
}

/* ---------- main ---------- */
int main(void)
{
    setvbuf(stdout, NULL, _IOLBF, 0);

    for (int i = 0; i < MAX_CLIENTS; i++) {
        clients[i].fd = -1;
        pthread_mutex_init(&clients[i].send_lock, NULL);
    }

    /* segnali: senza SA_RESTART cosi' accept() esce con EINTR */
    struct sigaction sa;
    memset(&sa, 0, sizeof(sa));
    sa.sa_handler = on_signal;
    sigemptyset(&sa.sa_mask);
    sigaction(SIGINT, &sa, NULL);
    sigaction(SIGTERM, &sa, NULL);

    int lfd = socket(AF_INET, SOCK_STREAM, 0);
    if (lfd < 0) { perror("socket"); return 1; }

    int yes = 1;
    setsockopt(lfd, SOL_SOCKET, SO_REUSEADDR, &yes, sizeof(yes));

    struct sockaddr_in addr;
    memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_ANY);
    addr.sin_port = htons(SERVER_PORT);

    if (bind(lfd, (struct sockaddr *)&addr, sizeof(addr)) < 0) {
        perror("bind"); return 1;
    }
    if (listen(lfd, 8) < 0) { perror("listen"); return 1; }

    log_msg("in ascolto sulla porta %d (max %d client)", SERVER_PORT, MAX_CLIENTS);

    while (!g_stop) {
        int cfd = accept(lfd, NULL, NULL);
        if (cfd < 0) {
            if (errno == EINTR) continue;     /* controlla g_stop */
            perror("accept");
            break;
        }

        /* cerca uno slot libero */
        pthread_mutex_lock(&clients_lock);
        int slot = -1;
        for (int i = 0; i < MAX_CLIENTS; i++)
            if (!clients[i].active) { slot = i; break; }

        if (slot < 0) {
            pthread_mutex_unlock(&clients_lock);
            sock_msg_t rej;
            make_reply(&rej, RSP_ERR, ERR_SERVER_FULL, "Server pieno: massimo 5 client");
            send_msg(cfd, &rej);
            close(cfd);
            log_msg("connessione rifiutata: server pieno");
            continue;
        }

        clients[slot].active = 1;
        clients[slot].fd = cfd;
        clients[slot].role = ROLE_NONE;
        active_count++;
        pthread_mutex_unlock(&clients_lock);

        /* TODO (passo successivo): al primo collegamento avviare il worker */

        pthread_t tid;
        pthread_attr_t attr;
        pthread_attr_init(&attr);
        pthread_attr_setdetachstate(&attr, PTHREAD_CREATE_DETACHED);
        if (pthread_create(&tid, &attr, client_thread, (void *)(intptr_t)slot) != 0) {
            perror("pthread_create");
            pthread_mutex_lock(&clients_lock);
            close(cfd);
            clients[slot].active = 0;
            clients[slot].fd = -1;
            active_count--;
            pthread_mutex_unlock(&clients_lock);
        }
        pthread_attr_destroy(&attr);
    }

    log_msg("arresto in corso: nessun nuovo accesso");
    close(lfd);                 /* nuovi collegamenti non piu' possibili */
    shutdown_clients();
    log_msg("terminato");
    return 0;
}