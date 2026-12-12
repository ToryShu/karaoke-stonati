#ifndef PROTOCOL_H
#define PROTOCOL_H

#include <sys/types.h>

/* ================= RETE ================= */
#define SERVER_PORT   5050
#define MAX_CLIENTS   5

/* ================= LUNGHEZZE ================= */
#define NAME_LEN      32
#define SONG_LEN      64
#define TEXT_LEN      256
#define HISTORY_LEN   32      /* ultimi turni registrati (per Client 5) */

/* ================= POLITICA DI SERVIZIO ================= */
#define MAX_SCHEDULE        10  /* capienza scaletta (buffer limitato) */
#define MAX_BIS_WAITING      3  /* limite di bis in attesa */
#define DEBUT_STREAK_LIMIT   3  /* dopo 3 debutti di fila tocca a un bis */
#define REQ_BUFFER_SIZE     8   /* capienza buffer richieste (server) */
#define BUFFER_WAIT_SEC     2   /* attesa massima se il buffer e' pieno */

/* ================= CHIAVI IPC ================= */
#define IPC_PATH      "/tmp"
#define PROJ_MQ_REQ   'R'   /* coda richieste: server -> worker */
#define PROJ_MQ_RSP   'S'   /* coda risposte:  worker -> server */
#define PROJ_SHM      'M'   /* memoria condivisa (riepilogo)    */
#define PROJ_SEM      'E'   /* semaforo che protegge il riepilogo */

/* ================= RUOLI DEI CLIENT ================= */
typedef enum {
    ROLE_NONE = 0,
    ROLE_DEBUT = 1,       /* Client 1: iscrizioni debuttanti */
    ROLE_BIS = 2,         /* Client 2: richieste di bis      */
    ROLE_STAGE = 3,       /* Client 3: palco                 */
    ROLE_PRESENTER = 4,   /* Client 4: presentatore          */
    ROLE_BOARD = 5        /* Client 5: tabellone / verifica  */
} role_t;

/* ================= TIPO DI CANTANTE ================= */
typedef enum {
    TYPE_DEBUT = 0,
    TYPE_BIS = 1
} singer_type_t;

/* ================= COMANDI (client->server e risposte) ================= */
typedef enum {
    /* client -> server */
    CMD_HELLO = 1,        /* presentazione con il ruolo        */
    CMD_REG_DEBUT,        /* iscrizione debutto                */
    CMD_REG_BIS,          /* richiesta di bis                  */
    CMD_NEXT_SINGER,      /* il palco chiede il prossimo       */
    CMD_END_SONG,         /* fine brano, restituzione microfono */
    CMD_STATUS,           /* mostra cantante e scaletta        */
    CMD_WITHDRAW,         /* ritira una richiesta in attesa    */
    CMD_CHECK_RULES,      /* verifica rispetto dei turni       */
    CMD_QUIT,             /* disconnessione ordinata           */

    /* server -> client */
    RSP_OK = 100,
    RSP_ERR,
    RSP_SHUTDOWN          /* il server sta terminando          */
} cmd_t;

/* ================= CODICI DI ERRORE ================= */
typedef enum {
    ERR_NONE = 0,
    ERR_SERVER_FULL,      /* piu' di 5 client                  */
    ERR_BAD_ROLE,
    ERR_SCHEDULE_FULL,    /* scaletta piena                    */
    ERR_ALREADY_PENDING,  /* ha gia' una richiesta in attesa o sul palco */
    ERR_NOT_DEBUTED,      /* bis senza debutto concluso        */
    ERR_BIS_LIMIT,        /* troppi bis in attesa              */
    ERR_NOT_FOUND,        /* richiesta da ritirare non trovata */
    ERR_MIC_BUSY,         /* microfono gia' assegnato          */
    ERR_NO_SINGER,        /* nessun cantante in attesa         */
    ERR_NO_ACTIVE_SONG,   /* END_SONG senza brano in corso     */
    ERR_SHUTDOWN,         /* servizio in arresto               */
    ERR_INTERNAL,
    ERR_BUSY
} err_t;

/* ================= RIEPILOGO IN MEMORIA CONDIVISA ================= */
typedef struct {
    int  debut_waiting;
    int  bis_waiting;
    int  debut_done;
    int  bis_done;
    int  mic_busy;                 /* 0 libero, 1 occupato */
    int  current_type;             /* TYPE_DEBUT / TYPE_BIS */
    char current_name[NAME_LEN];
    char current_song[SONG_LEN];
    int  debut_streak;             /* debutti consecutivi dall'ultimo bis */
    int  history[HISTORY_LEN];     /* tipi assegnati, in ordine cronologico */
    int  history_count;
} summary_t;

/* ================= MESSAGGIO SU SOCKET (dimensione fissa) ================= */
typedef struct {
    int       cmd;          /* cmd_t */
    int       role;         /* role_t */
    int       req_id;       /* id richiesta (ricevuta)  */
    int       err;          /* err_t, valido nelle risposte */
    int       type;         /* singer_type_t */
    char      name[NAME_LEN];
    char      song[SONG_LEN];
    char      text[TEXT_LEN];   /* testo per scaletta/messaggi */
    summary_t summary;          /* copia dei dati per il monitoraggio */
} sock_msg_t;

/* ================= MESSAGGIO NELLE CODE SYSV ================= */
/* Compatto di proposito: su macOS la coda ha pochi KB.
 * Coda richieste: mtype = MQ_TYPE_REQUEST
 * Coda risposte : mtype = slot + 1 (la risposta torna al client di origine)
 * Il riepilogo (summary_t) NON viaggia nelle code: sta in memoria condivisa. */
#define MQ_TYPE_REQUEST  1L
#define MQ_TEXT_LEN      128

typedef struct {
    long mtype;
    int  slot;                  /* indice del client (0..MAX_CLIENTS-1) */
    int  cmd;
    int  role;
    int  req_id;
    int  err;
    int  type;
    char name[NAME_LEN];
    char song[SONG_LEN];
    char text[MQ_TEXT_LEN];
} mq_msg_t;

#define MQ_PAYLOAD_SIZE  (sizeof(mq_msg_t) - sizeof(long))

#endif /* PROTOCOL_H */