# Il karaoke degli stonati

Progetto di Sistemi Operativi (Traccia N.1, Gruppo 4). Server e client in C per
Linux/Unix: un solo microfono, debuttanti e bis, scaletta gestita da un server.

## Stato del lavoro

| Parte | Responsabile | Stato |
|---|---|---|
| Parte 1: server, socket, buffer, code, Client 1 e 2 | Viktoria | quasi finita |
| Parte 2: worker (scheduler), memoria condivisa, Client 3, 4, 5 | _nome amico_ | **da fare** |
| Documentazione e descrizione del progetto | _nomi_ | da fare |

## Struttura

```
include/protocol.h    CONTRATTO tra tutte le parti (non cambiare senza accordo)
include/net_util.h    send_msg / recv_msg / make_reply
src/common/           net_util.c
src/server/server.c   server (thread per client, buffer, code SysV)  [Parte 1]
src/worker/worker.c   worker: ATTUALMENTE UNO STUB da sostituire       [Parte 2]
src/client/client.c   client unico, il ruolo si sceglie da riga di comando
logs/                 registri delle prove
docs/                 documentazione
```

## Compilare ed eseguire

```bash
make            # crea karaoke_server, karaoke_client, karaoke_worker
./karaoke_server                      # avviare dalla cartella del progetto
./karaoke_client 127.0.0.1 <ruolo>    # ruolo 1..5, un terminale per client
```

Il server avvia da solo il worker (`./karaoke_worker`) al primo collegamento.
Per provare il buffer pieno: `STUB_DELAY=3 ./karaoke_server`.

Ruoli: 1 = debuttanti, 2 = bis, 3 = palco, 4 = presentatore, 5 = tabellone.

Note: su macOS le code System V sono piccole (il nostro messaggio e' 256 byte,
va bene) e `R_OK` e' un nome riservato. Per le prove finali usare Linux.
Se un'esecuzione termina male: `ipcs -q` e `ipcrm -Q <chiave>`.

## Architettura

```
client --socket--> thread del client --> BUFFER limitato (mutex+cond)
                                              |  thread mittente
                                              v
                                  coda richieste (SysV, mtype=1)
                                              |
                                           WORKER
                                              |
                                  coda risposte (SysV, mtype=slot+1)
                                              |  thread ricevitore
                                              v
                                   client di origine (socket)
```

Chiavi IPC: `ftok(IPC_PATH, PROJ_MQ_REQ)` e `ftok(IPC_PATH, PROJ_MQ_RSP)`.
Il **server crea e rimuove le due code**; il worker le apre con `msgget(key, 0)`.

## Cosa deve fare il worker (Parte 2)

Ciclo: `msgrcv` sulla coda richieste (mtype `MQ_TYPE_REQUEST`), elabora,
`msgsnd` sulla coda risposte.

**Regole obbligatorie per la risposta (`mq_msg_t`):**
1. `mtype = slot + 1` (cosi' torna al client di origine).
2. Copiare `slot`, `req_id`, `name`, `song` dalla richiesta. Il client li usa
   per abbinare la risposta alla prenotazione; senza `name` la ricevuta non
   viene riconosciuta, anche negli errori.
3. `cmd = RSP_OK` oppure `RSP_ERR`; in caso di errore `err` = codice `err_t`
   (vedi `protocol.h`) e un `text` breve.
4. Il `req_id` e' gia' assegnato dal server (numero di ricevuta).

**Comandi ricevuti (`cmd`) e comportamento atteso:**

| cmd | Chi lo invia | Cosa fare |
|---|---|---|
| `CMD_REG_DEBUT` | Client 1 | Accodare tra i debuttanti. `ERR_SCHEDULE_FULL` se scaletta piena (`MAX_SCHEDULE`). `ERR_ALREADY_PENDING` se quel nome ha gia' una richiesta in attesa o sul palco |
| `CMD_REG_BIS` | Client 2 | Come sopra, ma solo se il nome ha concluso un debutto (`ERR_NOT_DEBUTED`). `ERR_BIS_LIMIT` se ci sono gia' `MAX_BIS_WAITING` bis in attesa |
| `CMD_NEXT_SINGER` | Client 3 | Assegnare il microfono secondo la regola di turno. `ERR_MIC_BUSY` se gia' occupato, `ERR_NO_SINGER` se nessuno attende |
| `CMD_END_SONG` | Client 3 | Liberare il microfono, aggiornare i conteggi. `ERR_NO_ACTIVE_SONG` se nessun brano in corso |
| `CMD_STATUS` | tutti | Rispondere OK; il riepilogo e' in memoria condivisa |
| `CMD_WITHDRAW` | Client 4 | Ritirare una richiesta **in attesa** (nome in `name`), senza toccare il brano in corso. `ERR_NOT_FOUND` se assente |
| `CMD_CHECK_RULES` | Client 5 | Verificare dallo storico (`summary_t.history`) che la regola dei turni sia stata rispettata, esito in `text` |

**Regola di turno (da implementare e documentare):** i debutti hanno la
precedenza, ma dopo `DEBUT_STREAK_LIMIT` (3) debutti consecutivi, se c'e' un bis
in attesa, il prossimo microfono va al bis (cosi' il bis ha un'attesa massima).
Ordine di accettazione (FIFO) dentro ciascuna categoria. Un debutto concluso
rende il cantante idoneo al bis.

**Memoria condivisa e semaforo:** il worker aggiorna `summary_t` (vedi
`protocol.h`) in memoria condivisa (`PROJ_SHM`), protetta da un semaforo
(`PROJ_SEM`): wait prima di scrivere, post dopo. Il worker puo' crearli; vanno
rimossi alla chiusura (SIGTERM/SIGINT). Il server lo fara' anche come rete di sicurezza.

**Segnali:** il worker riceve SIGTERM dal server in chiusura: uscire dal
`msgrcv` (EINTR), rimuovere shm e semaforo, terminare.

## Client 3, 4, 5 (Parte 2)

Il file `src/client/client.c` ha gia' il ciclo con `poll`, i comandi per
ruolo e la gestione della risposta. Da fare:
- Client 3 (palco): `next` / `end`, mostrare chi sale e chi scende.
- Client 4 (presentatore): mostrare cantante corrente e scaletta (stampare
  `summary` ricevuto), `withdraw <nome>`.
- Client 5 (tabellone): `rules`, stampare l'esito della verifica turni.

## Cosa resta alla Parte 1 (Viktoria)

- Su `CMD_STATUS` / `CMD_CHECK_RULES` il server leggera' `summary_t` dalla
  memoria condivisa (sotto semaforo) e lo mettera' in `sock_msg_t.summary`.
- Rimozione di shm/semaforo nell'arresto del server.
- Log dei test: buffer pieno e arresto con richieste pendenti.

## Politiche di servizio (riassunto)

- Max 5 client; il sesto riceve `ERR_SERVER_FULL`; il posto si libera alla disconnessione.
- Buffer richieste di `REQ_BUFFER_SIZE`: se pieno il client attende fino a
  `BUFFER_WAIT_SEC` secondi, poi riceve `ERR_BUSY`.
- Arresto (SIGINT/SIGTERM): nessun nuovo accesso, richieste