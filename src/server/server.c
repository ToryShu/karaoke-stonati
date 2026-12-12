#define _XOPEN_SOURCE 700
#include <errno.h>
#include <fcntl.h>
#include <pthread.h>
#include <signal.h>
#include <stdarg.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <unistd.h>
#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/ipc.h>
#include <sys/msg.h>
#include <sys/socket.h>
#include <sys/wait.h>
#include "protocol.h"
#include "net_util.h"
#include "ipc_util.h"

/* ---------- stato dei client ---------- */
typedef struct {
    int             active;
    int             fd;
    int             role;
    pthread_mutex_t send_lock;   /* piu' thread scrivono sullo stesso socket */
} client_t;

static client_t        clients[MAX_CLIENTS];
static pthread_mutex_t clients_lock = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t  clients_cv   = PTHREAD_COND_INITIALIZER;
static int             active_count = 0;
static int             next_req_id  = 1;
static pthread_mutex_t req_id_lock  = PTHREAD_MUTEX_INITIALIZER;

static volatile sig_atomic_t g_stop = 0;
static volatile sig_atomic_t g_rx_stop = 0;

/* ---------- IPC e worker ---------- */
static int   qreq = -1, qrsp = -1;
static pid_t worker_pid = -1;
static pthread_t sender_tid, receiver_tid;

/* ---------- buffer limitato delle richieste ---------- */
typedef struct {
    mq_msg_t        items[REQ_BUFFER_SIZE];
    int             head, tail, count;
    int             stop;
    pthread_mutex_t lock;
    pthread_cond_t  not_full;
    pthread_cond_t  not_empty;
} req_buffer_t;

static req_buffer_t rbuf = {
    .lock = PTHREAD_MUTEX_INITIALIZER,
    .not_full = PTHREAD_COND_INITIALIZER,
    .not_empty = PTHREAD_COND_INITIALIZER
};

/* ---------- utilita' ---------- */
static void log_msg(const char *fmt, ...) __attribute__((format(printf, 1, 2)));
static void log_msg(const char *fmt, ...)
{
    va_list ap;
    va_start(ap, fmt);
    printf("[SERVER] ");
    vprintf(fmt, ap);
    printf("\n");
    va_end(ap);
}

static void on_signal(int sig)
{
    (void)sig;
    g_stop = 1;
}

/* SIGINT/SIGTERM li gestisce solo il thread principale */
static void block_signals(void)
{
    sigset_t s;
    sigemptyset(&s);
    sigaddset(&s, SIGINT);
    sigaddset(&s, SIGTERM);
    pthread_sigmask(SIG_BLOCK, &s, NULL);
}

static void unblock_signals(void)
{
    sigset_t s;
    sigemptyset(&s);
    sigaddset(&s, SIGINT);
    sigaddset(&s, SIGTERM);
    pthread_sigmask(SIG_UNBLOCK, &s, NULL);
}

static void sleep_ms(long ms)
{
    struct timespec ts = { ms / 1000, (ms % 1000) * 1000000L };
    nanosleep(&ts, NULL);
}

/* invio protetto verso un client */
static int send_to_slot(int slot, const sock_msg_t *m)
{
    pthread_mutex_lock(&clients[slot].send_lock);
    int r = send_msg(clients[slot].fd, m);
    pthread_mutex_unlock(&clients[slot].send_lock);
    return r;
}

/* ---------- conversione socket <-> coda ---------- */
static void to_mq(int slot, const sock_msg_t *s, mq_msg_t *m)
{
    memset(m, 0, sizeof(*m));
    m->mtype  = MQ_TYPE_REQUEST;
    m->slot   = slot;
    m->cmd    = s->cmd;
    m->role   = s->role;
    m->req_id = s->req_id;
    m->err    = s->err;
    m->type   = s->type;
    strncpy(m->name, s->name, NAME_LEN - 1);
    strncpy(m->song, s->song, SONG_LEN - 1);
    strncpy(m->text, s->text, MQ_TEXT_LEN - 1);
}

static void from_mq(const mq_msg_t *m, sock_msg_t *s)
{
    memset(s, 0, sizeof(*s));
    s->cmd    = m->cmd;
    s->role   = m->role;
    s->req_id = m->req_id;
    s->err    = m->err;
    s->type   = m->type;
    strncpy(s->name, m->name, NAME_LEN - 1);
    strncpy(s->song, m->song, SONG_LEN - 1);
    strncpy(s->text, m->text, MQ_TEXT_LEN - 1);
}

/* ---------- operazioni sul buffer ---------- */
/* 0 = inserito, -1 = buffer pieno (scaduta l'attesa), -2 = servizio in arresto */
static int buffer_put(const mq_msg_t *m)
{
    struct timespec ts;
    clock_gettime(CLOCK_REALTIME, &ts);
    ts.tv_sec += BUFFER_WAIT_SEC;

    int rc = 0;
    pthread_mutex_lock(&rbuf.lock);
    while (rbuf.count == REQ_BUFFER_SIZE && !rbuf.stop) {
        if (pthread_cond_timedwait(&rbuf.not_full, &rbuf.lock, &ts) == ETIMEDOUT)
            break;
    }
    if (rbuf.stop) {
        rc = -2;
    } else if (rbuf.count == REQ_BUFFER_SIZE) {
        rc = -1;
    } else {
        rbuf.items[rbuf.tail] = *m;
        rbuf.tail = (rbuf.tail + 1) % REQ_BUFFER_SIZE;
        rbuf.count++;
        pthread_cond_signal(&rbuf.not_empty);
    }
    pthread_mutex_unlock(&rbuf.lock);
    return rc;
}

/* 0 = estratto, -1 = arresto (le richieste rimaste sono annullate) */
static int buffer_get(mq_msg_t *out)
{
    pthread_mutex_lock(&rbuf.lock);
    while (rbuf.count == 0 && !rbuf.stop)
        pthread_cond_wait(&rbuf.not_empty, &rbuf.lock);
    if (rbuf.stop) {
        pthread_mutex_unlock(&rbuf.lock);
        return -1;
    }
    *out = rbuf.items[rbuf.head];
    rbuf.head = (rbuf.head + 1) % REQ_BUFFER_SIZE;
    rbuf.count--;
    pthread_cond_signal(&rbuf.not_full);
    pthread_mutex_unlock(&rbuf.lock);
    return 0;
}

/* ---------- thread mittente: buffer -> coda richieste ---------- */
static void *sender_thread(void *arg)
{
    (void)arg;
    block_signals();
    mq_msg_t m;

    while (buffer_get(&m) == 0) {
        for (;;) {
            if (msgsnd(qreq, &m, MQ_PAYLOAD_SIZE, IPC_NOWAIT) == 0)
                break;
            if (errno == EINTR) continue;
            if (errno == EAGAIN) {          /* coda piena: riprova */
                if (g_stop) break;
                sleep_ms(10);
                continue;
            }
            perror("[SERVER] msgsnd");
            break;
        }
    }

    pthread_mutex_lock(&rbuf.lock);
    int dropped = rbuf.count;
    pthread_mutex_unlock(&rbuf.lock);
    log_msg("mittente terminato (%d richieste annullate)", dropped);
    return NULL;
}

/* ---------- thread ricevitore: coda risposte -> client di origine ---------- */
static void *receiver_thread(void *arg)
{
    (void)arg;
    block_signals();
    mq_msg_t m;
    sock_msg_t out;

    while (!g_rx_stop) {
        ssize_t n = msgrcv(qrsp, &m, MQ_PAYLOAD_SIZE, 0, IPC_NOWAIT);
        if (n < 0) {
            if (errno == ENOMSG || errno == EAGAIN || errno == EINTR) {
                sleep_ms(5);
                continue;
            }
            break;
        }
        if (m.slot < 0 || m.slot >= MAX_CLIENTS) continue;

        from_mq(&m, &out);
        if (out.cmd == RSP_OK)
            ipc_summary_read(&out.summary);   /* copia dei dati sotto semaforo */
        pthread_mutex_lock(&clients_lock);
        if (clients[m.slot].active)
            send_to_slot(m.slot, &out);
        pthread_mutex_unlock(&clients_lock);
    }
    return NULL;
}

/* ---------- code e worker ---------- */
static int create_queue(char proj)
{
    key_t k = ftok(IPC_PATH, proj);
    if (k == (key_t)-1) { perror("ftok"); return -1; }
    int old = msgget(k, 0);                 /* elimina residui di un'esecuzione precedente */
    if (old >= 0) msgctl(old, IPC_RMID, NULL);
    int id = msgget(k, IPC_CREAT | IPC_EXCL | 0600);
    if (id < 0) perror("msgget");
    return id;
}

static void start_worker_once(void)
{
    if (worker_pid > 0) return;
    pid_t p = fork();
    if (p < 0) { perror("fork"); return; }
    if (p == 0) {
        execl("./karaoke_worker", "karaoke_worker", (char *)NULL);
        _exit(127);
    }
    worker_pid = p;
    log_msg("worker avviato (pid %d)", (int)p);
}

/* ---------- thread di un client ---------- */
static void reply_err(int slot, int err, const char *text)
{
    sock_msg_t rsp;
    make_reply(&rsp, RSP_ERR, err, text);
    send_to_slot(slot, &rsp);
}

static void *client_thread(void *arg)
{
    block_signals();
    int slot = (int)(intptr_t)arg;
    int fd = clients[slot].fd;
    sock_msg_t m, rsp;

    /* 1) handshake: HELLO con ruolo valido */
    int r = recv_msg(fd, &m);
    if (r != 1 || m.cmd != CMD_HELLO ||
        m.role < ROLE_DEBUT || m.role > ROLE_BOARD) {
        reply_err(slot, ERR_BAD_ROLE, "HELLO non valido");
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
        if (r != 1) break;

        if (m.cmd == CMD_QUIT) {
            make_reply(&rsp, RSP_OK, ERR_NONE, "Arrivederci");
            send_to_slot(slot, &rsp);
            break;
        }

        switch (m.cmd) {
        case CMD_REG_DEBUT:
        case CMD_REG_BIS:
        case CMD_NEXT_SINGER:
        case CMD_END_SONG:
        case CMD_STATUS:
        case CMD_WITHDRAW:
        case CMD_CHECK_RULES: {
            mq_msg_t q;
            to_mq(slot, &m, &q);
            q.role = clients[slot].role;    /* il ruolo e' quello dell'HELLO */

            if (m.cmd == CMD_REG_DEBUT || m.cmd == CMD_REG_BIS) {
                pthread_mutex_lock(&req_id_lock);
                q.req_id = next_req_id++;   /* numero di ricevuta */
                pthread_mutex_unlock(&req_id_lock);
            }

            int rc = buffer_put(&q);
            if (rc != 0) {
                /* risposta d'errore che porta con se' nome e ricevuta */
                make_reply(&rsp, RSP_ERR,
                           rc == -1 ? ERR_BUSY : ERR_SHUTDOWN,
                           rc == -1 ? "Buffer pieno: riprova tra poco"
                                    : "Servizio in arresto");
                rsp.req_id = q.req_id;
                strncpy(rsp.name, q.name, NAME_LEN - 1);
                strncpy(rsp.song, q.song, SONG_LEN - 1);
                send_to_slot(slot, &rsp);
            }
            /* se rc == 0 la risposta arrivera' dal worker */
            break;
        }
        default:
            reply_err(slot, ERR_INTERNAL, "Comando sconosciuto");
        }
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
    signal(SIGPIPE, SIG_IGN);

    for (int i = 0; i < MAX_CLIENTS; i++) {
        clients[i].fd = -1;
        pthread_mutex_init(&clients[i].send_lock, NULL);
    }

    struct sigaction sa;
    memset(&sa, 0, sizeof(sa));
    sa.sa_handler = on_signal;          /* senza SA_RESTART: accept() esce con EINTR */
    sigemptyset(&sa.sa_mask);
    sigaction(SIGINT, &sa, NULL);
    sigaction(SIGTERM, &sa, NULL);

    /* code di messaggi */
    qreq = create_queue(PROJ_MQ_REQ);
    qrsp = create_queue(PROJ_MQ_RSP);
    if (qreq < 0 || qrsp < 0) return 1;
    if (ipc_summary_create() < 0) {
        msgctl(qreq, IPC_RMID, NULL);
        msgctl(qrsp, IPC_RMID, NULL);
        ipc_summary_destroy();
        return 1;
    }

    /* thread di servizio (ereditano i segnali bloccati) */
    block_signals();
    if (pthread_create(&sender_tid, NULL, sender_thread, NULL) != 0 ||
        pthread_create(&receiver_tid, NULL, receiver_thread, NULL) != 0) {
        perror("pthread_create");
        return 1;
    }
    unblock_signals();

    int lfd = socket(AF_INET, SOCK_STREAM, 0);
    if (lfd < 0) { perror("socket"); return 1; }
    fcntl(lfd, F_SETFD, FD_CLOEXEC);

    int yes = 1;
    setsockopt(lfd, SOL_SOCKET, SO_REUSEADDR, &yes, sizeof(yes));

    struct sockaddr_in addr;
    memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_ANY);
    addr.sin_port = htons(SERVER_PORT);

    if (bind(lfd, (struct sockaddr *)&addr, sizeof(addr)) < 0) {
        perror("bind");
        msgctl(qreq, IPC_RMID, NULL);
        msgctl(qrsp, IPC_RMID, NULL);
        return 1;
    }
    if (listen(lfd, 8) < 0) { perror("listen"); return 1; }

    log_msg("in ascolto sulla porta %d (max %d client)", SERVER_PORT, MAX_CLIENTS);

    while (!g_stop) {
        int cfd = accept(lfd, NULL, NULL);
        if (cfd < 0) {
            if (errno == EINTR) continue;
            perror("accept");
            break;
        }
        fcntl(cfd, F_SETFD, FD_CLOEXEC);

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

        start_worker_once();            /* il servizio parte al primo collegamento */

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

    /* ----- arresto: regola = richieste accettate ma non ancora elaborate
     *       vengono ANNULLATE; i client ricevono RSP_SHUTDOWN ----- */
    log_msg("arresto in corso: nessun nuovo accesso");
    close(lfd);

    pthread_mutex_lock(&rbuf.lock);
    rbuf.stop = 1;
    pthread_cond_broadcast(&rbuf.not_full);
    pthread_cond_broadcast(&rbuf.not_empty);
    pthread_mutex_unlock(&rbuf.lock);

    shutdown_clients();
    pthread_join(sender_tid, NULL);

    if (worker_pid > 0) {
        kill(worker_pid, SIGTERM);
        waitpid(worker_pid, NULL, 0);
        log_msg("worker terminato");
    }

    g_rx_stop = 1;
    pthread_join(receiver_tid, NULL);
    ipc_summary_destroy();
    msgctl(qreq, IPC_RMID, NULL);
    msgctl(qrsp, IPC_RMID, NULL);
    log_msg("risorse IPC rimosse, terminato");
    return 0;
}