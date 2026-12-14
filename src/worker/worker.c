#define _XOPEN_SOURCE 700
#include <errno.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <time.h>
#include <sys/ipc.h>
#include <sys/msg.h>
#include "protocol.h"
#include "ipc_util.h"

/* Il worker e' l'unico proprietario dello scheduler. Il server crea le
 * risorse IPC; il worker le apre e aggiorna il riepilogo condiviso. */
typedef struct debuted_node {
    char name[NAME_LEN];
    struct debuted_node *next;
} debuted_node_t;

typedef struct {
    int slot;
    int req_id;
    int type;
    char name[NAME_LEN];
    char song[SONG_LEN];
} singer_t;

static volatile sig_atomic_t g_stop = 0;
static singer_t debut_queue[MAX_SCHEDULE];
static singer_t bis_queue[MAX_BIS_WAITING];
static int debut_count = 0;
static int bis_count = 0;
static singer_t current;
static int mic_busy = 0;
static int debut_done = 0;
static int bis_done = 0;
static int debut_streak = 0;
static int history[HISTORY_LEN];
/* Numero di bis in attesa quando il turno e' stato assegnato. */
static int history_bis_waiting[HISTORY_LEN];
static int history_count = 0;
static debuted_node_t *debuted_names = NULL;
static int qreq = -1, qrsp = -1;

static void on_signal(int sig)
{
    (void)sig;
    g_stop = 1;
}

static int name_is_debuted(const char *name)
{
    for (debuted_node_t *p = debuted_names; p; p = p->next)
        if (strcmp(p->name, name) == 0) return 1;
    return 0;
}

static void remember_debut(const char *name)
{
    if (name_is_debuted(name)) return;
    debuted_node_t *node = malloc(sizeof(*node));
    if (!node) {
        perror("[WORKER] malloc storico debuttanti");
        return;
    }
    snprintf(node->name, sizeof(node->name), "%s", name);
    node->next = debuted_names;
    debuted_names = node;
}

static int name_is_pending_or_singing(const char *name)
{
    if (mic_busy && strcmp(current.name, name) == 0) return 1;
    for (int i = 0; i < debut_count; ++i)
        if (strcmp(debut_queue[i].name, name) == 0) return 1;
    for (int i = 0; i < bis_count; ++i)
        if (strcmp(bis_queue[i].name, name) == 0) return 1;
    return 0;
}

static void history_add(int type, int bis_waiting_at_turn)
{
    if (history_count < HISTORY_LEN) {
        history[history_count] = type;
        history_bis_waiting[history_count] = bis_waiting_at_turn;
        ++history_count;
    } else {
        memmove(history, history + 1, sizeof(history[0]) * (HISTORY_LEN - 1));
        memmove(history_bis_waiting, history_bis_waiting + 1,
                sizeof(history_bis_waiting[0]) * (HISTORY_LEN - 1));
        history[HISTORY_LEN - 1] = type;
        history_bis_waiting[HISTORY_LEN - 1] = bis_waiting_at_turn;
    }
}

static void publish_summary(void)
{
    if (ipc_summary_lock() < 0) {
        perror("[WORKER] ipc_summary_lock");
        return;
    }
    summary_t *s = ipc_summary_ptr();
    if (s) {
        memset(s, 0, sizeof(*s));
        s->debut_waiting = debut_count;
        s->bis_waiting = bis_count;
        s->debut_done = debut_done;
        s->bis_done = bis_done;
        s->mic_busy = mic_busy;
        s->current_type = mic_busy ? current.type : TYPE_DEBUT;
        if (mic_busy) {
            snprintf(s->current_name, sizeof(s->current_name), "%s", current.name);
            snprintf(s->current_song, sizeof(s->current_song), "%s", current.song);
        }
        s->debut_streak = debut_streak;
        s->history_count = history_count;
        memcpy(s->history, history, sizeof(history));
    }
    if (ipc_summary_unlock() < 0) perror("[WORKER] ipc_summary_unlock");
}

static void reply_to(const mq_msg_t *request, int cmd, int err, const char *text)
{
    mq_msg_t response = *request;
    response.mtype = (long)request->slot + 1;
    response.cmd = cmd;
    response.err = err;
    snprintf(response.text, sizeof(response.text), "%s", text ? text : "");

    while (!g_stop) {
        if (msgsnd(qrsp, &response, MQ_PAYLOAD_SIZE, IPC_NOWAIT) == 0) return;
        if (errno == EINTR) continue;
        if (errno == EAGAIN) { struct timespec ts = {0, 10000000L}; nanosleep(&ts, NULL); continue; }
        perror("[WORKER] msgsnd risposta");
        return;
    }
}

static void reply_ok(const mq_msg_t *m, const char *text)
{
    reply_to(m, RSP_OK, ERR_NONE, text);
}

static void reply_error(const mq_msg_t *m, int err, const char *text)
{
    reply_to(m, RSP_ERR, err, text);
}

static void queue_push(singer_t *dst, int *count, const mq_msg_t *m)
{
    singer_t *s = &dst[(*count)++];
    memset(s, 0, sizeof(*s));
    s->slot = m->slot;
    s->req_id = m->req_id;
    snprintf(s->name, sizeof(s->name), "%s", m->name);
    snprintf(s->song, sizeof(s->song), "%s", m->song);
}

static void queue_remove(singer_t *queue, int *count, int index)
{
    if (index < 0 || index >= *count) return;
    for (int i = index; i < *count - 1; ++i) queue[i] = queue[i + 1];
    --(*count);
}

static void format_schedule(char *out, size_t cap)
{
    size_t used = 0;
    int n = snprintf(out, cap, "Scaletta - debutti:");
    if (n < 0 || (size_t)n >= cap) return;
    used = (size_t)n;
    if (debut_count == 0) {
        n = snprintf(out + used, cap - used, " nessuno");
        if (n > 0) used += (size_t)n < cap - used ? (size_t)n : cap - used - 1;
    } else {
        for (int i = 0; i < debut_count && used < cap - 1; ++i) {
            n = snprintf(out + used, cap - used, "%s%s", i ? ", " : " ", debut_queue[i].name);
            if (n < 0 || (size_t)n >= cap - used) { used = cap - 1; break; }
            used += (size_t)n;
        }
    }
    if (used < cap - 1) {
        n = snprintf(out + used, cap - used, " | bis:");
        if (n > 0 && (size_t)n < cap - used) used += (size_t)n;
    }
    if (used >= cap - 1) return;
    if (bis_count == 0) {
        snprintf(out + used, cap - used, " nessuno");
    } else {
        for (int i = 0; i < bis_count && used < cap - 1; ++i) {
            n = snprintf(out + used, cap - used, "%s%s", i ? ", " : " ", bis_queue[i].name);
            if (n < 0 || (size_t)n >= cap - used) break;
            used += (size_t)n;
        }
    }
}

static int choose_next(void)
{
    if (debut_count > 0 && (debut_streak < DEBUT_STREAK_LIMIT || bis_count == 0))
        return TYPE_DEBUT;
    if (bis_count > 0) return TYPE_BIS;
    if (debut_count > 0) return TYPE_DEBUT;
    return -1;
}

static void handle_request(const mq_msg_t *m)
{
    char text[MQ_TEXT_LEN];
    if (m->slot < 0 || m->slot >= MAX_CLIENTS) return;

    switch (m->cmd) {
    case CMD_REG_DEBUT:
        if (m->role != ROLE_DEBUT) { reply_error(m, ERR_BAD_ROLE, "Ruolo non autorizzato per debut"); break; }
        if (!m->name[0] || !m->song[0]) { reply_error(m, ERR_INTERNAL, "Nome e brano obbligatori"); break; }
        if (name_is_pending_or_singing(m->name)) { reply_error(m, ERR_ALREADY_PENDING, "Questo cantante e' gia' in attesa o sul palco"); break; }
        if (debut_count + bis_count >= MAX_SCHEDULE) { reply_error(m, ERR_SCHEDULE_FULL, "Scaletta piena"); break; }
        queue_push(debut_queue, &debut_count, m);
        publish_summary();
        snprintf(text, sizeof(text), "Debutto accettato: %.31s (#%d)", m->name, m->req_id);
        reply_ok(m, text);
        break;

    case CMD_REG_BIS:
        if (m->role != ROLE_BIS) { reply_error(m, ERR_BAD_ROLE, "Ruolo non autorizzato per bis"); break; }
        if (!m->name[0] || !m->song[0]) { reply_error(m, ERR_INTERNAL, "Nome e brano obbligatori"); break; }
        if (!name_is_debuted(m->name)) { reply_error(m, ERR_NOT_DEBUTED, "Il cantante deve prima concludere un debutto"); break; }
        if (name_is_pending_or_singing(m->name)) { reply_error(m, ERR_ALREADY_PENDING, "Questo cantante e' gia' in attesa o sul palco"); break; }
        if (bis_count >= MAX_BIS_WAITING) { reply_error(m, ERR_BIS_LIMIT, "Limite dei bis in attesa raggiunto"); break; }
        if (debut_count + bis_count >= MAX_SCHEDULE) { reply_error(m, ERR_SCHEDULE_FULL, "Scaletta piena"); break; }
        queue_push(bis_queue, &bis_count, m);
        publish_summary();
        snprintf(text, sizeof(text), "Bis accettato: %.31s (#%d)", m->name, m->req_id);
        reply_ok(m, text);
        break;

    case CMD_NEXT_SINGER: {
        if (m->role != ROLE_STAGE) { reply_error(m, ERR_BAD_ROLE, "Comando riservato al palco"); break; }
        if (mic_busy) { reply_error(m, ERR_MIC_BUSY, "Microfono gia' occupato"); break; }
        int type = choose_next();
        if (type < 0) { reply_error(m, ERR_NO_SINGER, "Nessun cantante in attesa"); break; }
        int bis_waiting_at_turn = bis_count;
        if (type == TYPE_DEBUT) {
            current = debut_queue[0];
            current.type = TYPE_DEBUT;
            queue_remove(debut_queue, &debut_count, 0);
            ++debut_streak;
        } else {
            current = bis_queue[0];
            current.type = TYPE_BIS;
            queue_remove(bis_queue, &bis_count, 0);
            debut_streak = 0;
        }
        mic_busy = 1;
        history_add(type, bis_waiting_at_turn);
        publish_summary();
        snprintf(text, sizeof(text), "Sul palco: %s - %s (%s)", current.name, current.song,
                 type == TYPE_BIS ? "bis" : "debutto");
        reply_ok(m, text);
        break;
    }

    case CMD_END_SONG:
        if (m->role != ROLE_STAGE) { reply_error(m, ERR_BAD_ROLE, "Comando riservato al palco"); break; }
        if (!mic_busy) { reply_error(m, ERR_NO_ACTIVE_SONG, "Nessun brano in corso"); break; }
        if (current.type == TYPE_DEBUT) {
            remember_debut(current.name);
            ++debut_done;
            snprintf(text, sizeof(text), "Brano terminato: debutto di %s completato", current.name);
        } else {
            ++bis_done;
            snprintf(text, sizeof(text), "Brano terminato: bis di %s completato", current.name);
        }
        mic_busy = 0;
        memset(&current, 0, sizeof(current));
        publish_summary();
        reply_ok(m, text);
        break;

    case CMD_STATUS:
        format_schedule(text, sizeof(text));
        if (mic_busy) {
            size_t used = strlen(text);
            if (used < sizeof(text) - 1)
                snprintf(text + used, sizeof(text) - used, " | sul palco: %s", current.name);
        }
        reply_ok(m, text);
        break;

    case CMD_WITHDRAW: {
        if (m->role != ROLE_PRESENTER) { reply_error(m, ERR_BAD_ROLE, "Comando riservato al presentatore"); break; }
        int found = 0;
        for (int i = 0; i < debut_count; ++i) {
            if (strcmp(debut_queue[i].name, m->name) == 0) {
                queue_remove(debut_queue, &debut_count, i);
                found = 1;
                break;
            }
        }
        if (!found) {
            for (int i = 0; i < bis_count; ++i) {
                if (strcmp(bis_queue[i].name, m->name) == 0) {
                    queue_remove(bis_queue, &bis_count, i);
                    found = 1;
                    break;
                }
            }
        }
        if (!found) { reply_error(m, ERR_NOT_FOUND, "Richiesta in attesa non trovata"); break; }
        publish_summary();
        snprintf(text, sizeof(text), "Richiesta di %s ritirata dalla scaletta", m->name);
        reply_ok(m, text);
        break;
    }

    case CMD_CHECK_RULES: {
        if (m->role != ROLE_BOARD) { reply_error(m, ERR_BAD_ROLE, "Comando riservato al tabellone"); break; }
        int streak = 0, valid = 1;
        for (int i = 0; i < history_count; ++i) {
            if (history[i] == TYPE_DEBUT) {
                /* Se un bis era gia' in attesa, dopo il limite non si
                   poteva assegnare un altro debutto. */
                if (streak >= DEBUT_STREAK_LIMIT && history_bis_waiting[i] > 0)
                    valid = 0;
                ++streak;
            } else if (history[i] == TYPE_BIS) {
                streak = 0;
            }
        }
        if (valid)
            snprintf(text, sizeof(text), "Storico coerente: %d turni verificati", history_count);
        else
            snprintf(text, sizeof(text), "VIOLAZIONE: un debutto ha superato il limite di %d con bis in attesa", DEBUT_STREAK_LIMIT);
        publish_summary();
        reply_ok(m, text);
        break;
    }

    default:
        reply_error(m, ERR_INTERNAL, "Comando sconosciuto");
        break;
    }
}

int main(void)
{
    setvbuf(stdout, NULL, _IOLBF, 0);

    struct sigaction sa;
    memset(&sa, 0, sizeof(sa));
    sa.sa_handler = on_signal;
    sigemptyset(&sa.sa_mask);
    sigaction(SIGINT, &sa, NULL);
    sigaction(SIGTERM, &sa, NULL);

    key_t kreq = ftok(IPC_PATH, PROJ_MQ_REQ);
    key_t krsp = ftok(IPC_PATH, PROJ_MQ_RSP);
    if (kreq == (key_t)-1 || krsp == (key_t)-1) { perror("[WORKER] ftok"); return 1; }
    qreq = msgget(kreq, 0);
    qrsp = msgget(krsp, 0);
    if (qreq < 0 || qrsp < 0) { perror("[WORKER] msgget"); return 1; }
    if (ipc_summary_open() < 0) { fprintf(stderr, "[WORKER] impossibile aprire memoria condivisa\n"); return 1; }

    memset(&current, 0, sizeof(current));
    publish_summary();
    printf("[WORKER] scheduler pronto\n");

    while (!g_stop) {
        mq_msg_t request;
        ssize_t n = msgrcv(qreq, &request, MQ_PAYLOAD_SIZE, MQ_TYPE_REQUEST, 0);
        if (n < 0) {
            if (errno == EINTR) continue;
            if (errno == EIDRM || errno == EINVAL) break;
            perror("[WORKER] msgrcv");
            break;
        }
        printf("[WORKER] slot=%d cmd=%d\n", request.slot, request.cmd);
        handle_request(&request);
    }

    printf("[WORKER] terminato\n");
    /* Le risorse IPC sono create e rimosse dal server. All'uscita il kernel
       stacca automaticamente la memoria condivisa da questo processo. */
    while (debuted_names) {
        debuted_node_t *next = debuted_names->next;
        free(debuted_names);
        debuted_names = next;
    }
    return 0;
}
