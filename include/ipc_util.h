#ifndef IPC_UTIL_H
#define IPC_UTIL_H

#include "protocol.h"

/* Server: crea memoria condivisa + semaforo (rimuove eventuali residui). 0 = ok */
int  ipc_summary_create(void);

/* Worker: apre quelli gia' creati dal server. 0 = ok */
int  ipc_summary_open(void);

/* Accesso protetto dal semaforo (usato dal worker per scrivere):
 *   ipc_summary_lock(); summary_t *s = ipc_summary_ptr(); ...; ipc_summary_unlock(); */
int        ipc_summary_lock(void);
int        ipc_summary_unlock(void);
summary_t *ipc_summary_ptr(void);

/* Copia consistente del riepilogo (wait -> copia -> post). 0 = ok */
int  ipc_summary_read(summary_t *out);

/* Server: stacca e rimuove memoria condivisa e semaforo */
void ipc_summary_destroy(void);

#endif