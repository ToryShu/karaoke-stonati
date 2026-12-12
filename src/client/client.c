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

/* ---------- ricevute (usate dai Client 1 e 2) ---------- */
#define MAX_RCPT 32
enum { RC_FREE = 0, RC_SENT = 1, RC_OK = 2 };   /* inviata / confermata */

typedef struct {
    int  state;
    int  id;
    char name[NAME_LEN];
    char song[SONG_LEN];
} rcpt_t;

static rcpt_t rcpt[MAX_RCPT];

static int find_active(const char *name)
{
    for (int i = 0; i < MAX_RCPT; i++)
        if (rcpt[i].state != RC_FREE && !strcmp(rcpt[i].name, name))
            return i;
    return -1;
}

static int count_active(void)
{
    int n = 0;
    for (int i = 0; i < MAX_RCPT; i++)
        if (rcpt[i].state != RC_FREE) n++;
    return n;
}

static int add_sent(const char *name, const char *song)
{
    for (int i = 0; i < MAX_RCPT; i++)
        if (rcpt[i].state == RC_FREE) {
            rcpt[i].state = RC_SENT;
            rcpt[i].id = 0;
            snprintf(rcpt[i].name, NAME_LEN, "%s", name);
            snprintf(rcpt[i].song, SONG_LEN, "%s", song);
            return i;
        }
    return -1;
}

static void print_receipts(void)
{
    int n = 0;
    printf("--- Le mie prenotazioni ---\n");
    for (int i = 0; i < MAX_RCPT; i++) {
        if (rcpt[i].state == RC_FREE) continue;
        n++;
        if (rcpt[i].state == RC_OK)
            printf("  ricevuta #%d  %s - %s  [accettata]\n",
                   rcpt[i].id, rcpt[i].name, rcpt[i].song);
        else
            printf("  (in attesa di conferma)  %s - %s\n",
                   rcpt[i].name, rcpt[i].song);
    }
    if (n == 0) printf("  nessuna\n");
}

/* ---------- gestione di una risposta del server ---------- */
static void handle_reply(int role, const sock_msg_t *r)
{
    if ((role == ROLE_DEBUT || role == ROLE_BIS) && r->name[0]) {
        int i = find_active(r->name);
        if (i >= 0 && rcpt[i].state == RC_SENT) {
            if (r->cmd == RSP_OK) {
                rcpt[i].state = RC_OK;
                rcpt[i].id = r->req_id;
                printf("[CLIENT] RICEVUTA #%d: %s - %s\n",
                       r->req_id, r->name, r->song);
                return;
            }
            rcpt[i].state = RC_FREE;     /* rifiutata: libera la voce */
            printf("[CLIENT] RIFIUTATA (err=%d): %s - %s\n",
                   r->err, r->name, r->text);
            return;
        }
    }
    printf("[CLIENT] cmd=%d err=%d testo=\"%s\"\n", r->cmd, r->err, r->text);
}

static int want_summary = 0;

static void print_summary(const summary_t *s)
{
    printf("--- Riepilogo karaoke ---\n");
    printf("  in attesa: %d debutti, %d bis | fatti: %d debutti, %d bis\n",
           s->debut_waiting, s->bis_waiting, s->debut_done, s->bis_done);
    if (s->mic_busy)
        printf("  sul palco: %s - %s (%s)\n", s->current_name, s->current_song,
               s->current_type == TYPE_BIS ? "bis" : "debutto");
    else
        printf("  microfono libero\n");
    printf("  debutti consecutivi dall'ultimo bis: %d\n", s->debut_streak);
}

/* ---------- main ---------- */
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
    printf("[CLIENT] cmd=%d err=%d testo=\"%s\"\n", rsp.cmd, rsp.err, rsp.text);
    if (rsp.cmd != RSP_OK) { close(fd); return 1; }

    if (role == ROLE_DEBUT)
        printf("== Postazione DEBUTTANTI ==\nComandi: debut <nome> <brano> | status | quit\n");
    else if (role == ROLE_BIS)
        printf("== Postazione BIS ==\nComandi: bis <nome> <brano> | status | quit\n");
    else
        printf("Comandi: next | end | status | withdraw <nome> | rules | quit\n");

    struct pollfd p[2] = {
        { .fd = STDIN_FILENO, .events = POLLIN },
        { .fd = fd,           .events = POLLIN }
    };

    for (;;) {
        if (poll(p, 2, -1) < 0) break;

        if (p[1].revents & (POLLIN | POLLHUP)) {
            int r = recv_msg(fd, &rsp);
            if (r != 1) { printf("[CLIENT] server disconnesso\n"); break; }
            handle_reply(role, &rsp);
            if (want_summary && (rsp.cmd == RSP_OK || rsp.cmd == RSP_ERR)) {
                if (rsp.cmd == RSP_OK) print_summary(&rsp.summary);
                want_summary = 0;
            }
        }

        if (p[0].revents & POLLIN) {
            char line[256], word[16] = "", n[NAME_LEN] = "", s[SONG_LEN] = "";
            if (!fgets(line, sizeof(line), stdin)) break;
            if (sscanf(line, "%15s %31s %63s", word, n, s) < 1) continue;

            memset(&m, 0, sizeof(m));
            m.role = role;
            snprintf(m.name, NAME_LEN, "%s", n);
            snprintf(m.song, SONG_LEN, "%s", s);

            if (!strcmp(word, "quit")) {
                m.cmd = CMD_QUIT;
            }
            else if (!strcmp(word, "status")) {
                if (role == ROLE_DEBUT || role == ROLE_BIS) print_receipts();
                m.cmd = CMD_STATUS;
            }
            else if (!strcmp(word, "debut") && role == ROLE_DEBUT) {
                if (!n[0] || !s[0]) { printf("Uso: debut <nome> <brano>\n"); continue; }
                if (find_active(n) >= 0) {
                    printf("[CLIENT] duplicato: '%s' ha gia' una richiesta attiva\n", n);
                    continue;
                }
                if (add_sent(n, s) < 0) { printf("[CLIENT] troppe prenotazioni\n"); continue; }
                m.cmd = CMD_REG_DEBUT;
            }
            else if (!strcmp(word, "bis") && role == ROLE_BIS) {
                if (!n[0] || !s[0]) { printf("Uso: bis <nome> <brano>\n"); continue; }
                if (find_active(n) >= 0) {
                    printf("[CLIENT] duplicato: '%s' ha gia' un bis in attesa\n", n);
                    continue;
                }
                if (count_active() >= MAX_BIS_WAITING) {
                    printf("[CLIENT] limite di attesa raggiunto (%d bis): riprova dopo\n",
                           MAX_BIS_WAITING);
                    continue;
                }
                if (add_sent(n, s) < 0) { printf("[CLIENT] troppe prenotazioni\n"); continue; }
                m.cmd = CMD_REG_BIS;
            }
            else if (!strcmp(word, "next")     && role == ROLE_STAGE)     m.cmd = CMD_NEXT_SINGER;
            else if (!strcmp(word, "end")      && role == ROLE_STAGE)     m.cmd = CMD_END_SONG;
            else if (!strcmp(word, "withdraw") && role == ROLE_PRESENTER) m.cmd = CMD_WITHDRAW;
            else if (!strcmp(word, "rules")    && role == ROLE_BOARD)     m.cmd = CMD_CHECK_RULES;
            else {
                printf("Comando non valido per questa postazione.\n");
                continue;
            }
            
            if (m.cmd == CMD_STATUS || m.cmd == CMD_CHECK_RULES) want_summary = 1;
            send_msg(fd, &m);
        }
    }
    close(fd);
    return 0;
}