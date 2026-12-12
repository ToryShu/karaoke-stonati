#define _XOPEN_SOURCE 700
#include <errno.h>
#include <stdio.h>
#include <string.h>
#include <sys/ipc.h>
#include <sys/sem.h>
#include <sys/shm.h>
#include "ipc_util.h"

union semun_k {
    int val;
    struct semid_ds *buf;
    unsigned short *array;
};

static int        shm_id = -1;
static int        sem_id = -1;
static summary_t *shm_ptr = NULL;

static int sem_change(int delta)
{
    struct sembuf sb = { 0, (short)delta, SEM_UNDO };   /* UNDO: se il processo muore il semaforo si libera */
    for (;;) {
        if (semop(sem_id, &sb, 1) == 0) return 0;
        if (errno == EINTR) continue;
        return -1;
    }
}

int ipc_summary_lock(void)   { return sem_change(-1); }
int ipc_summary_unlock(void) { return sem_change(+1); }
summary_t *ipc_summary_ptr(void) { return shm_ptr; }

int ipc_summary_create(void)
{
    key_t kshm = ftok(IPC_PATH, PROJ_SHM);
    key_t ksem = ftok(IPC_PATH, PROJ_SEM);
    if (kshm == (key_t)-1 || ksem == (key_t)-1) { perror("ftok"); return -1; }

    /* residui di un'esecuzione precedente */
    int old = shmget(kshm, 0, 0);
    if (old >= 0) shmctl(old, IPC_RMID, NULL);
    old = semget(ksem, 0, 0);
    if (old >= 0) semctl(old, 0, IPC_RMID);

    shm_id = shmget(kshm, sizeof(summary_t), IPC_CREAT | IPC_EXCL | 0600);
    if (shm_id < 0) { perror("shmget"); return -1; }
    shm_ptr = (summary_t *)shmat(shm_id, NULL, 0);
    if (shm_ptr == (summary_t *)-1) {
        perror("shmat");
        shm_ptr = NULL;
        shmctl(shm_id, IPC_RMID, NULL);
        return -1;
    }
    memset(shm_ptr, 0, sizeof(summary_t));

    sem_id = semget(ksem, 1, IPC_CREAT | IPC_EXCL | 0600);
    if (sem_id < 0) { perror("semget"); ipc_summary_destroy(); return -1; }
    union semun_k arg;
    arg.val = 1;                                   /* mutex binario */
    if (semctl(sem_id, 0, SETVAL, arg) < 0) {
        perror("semctl");
        ipc_summary_destroy();
        return -1;
    }
    return 0;
}

int ipc_summary_open(void)
{
    key_t kshm = ftok(IPC_PATH, PROJ_SHM);
    key_t ksem = ftok(IPC_PATH, PROJ_SEM);
    if (kshm == (key_t)-1 || ksem == (key_t)-1) { perror("ftok"); return -1; }

    shm_id = shmget(kshm, 0, 0);
    sem_id = semget(ksem, 1, 0);
    if (shm_id < 0 || sem_id < 0) { perror("shmget/semget"); return -1; }
    shm_ptr = (summary_t *)shmat(shm_id, NULL, 0);
    if (shm_ptr == (summary_t *)-1) { perror("shmat"); shm_ptr = NULL; return -1; }
    return 0;
}

int ipc_summary_read(summary_t *out)
{
    if (!shm_ptr) return -1;
    if (ipc_summary_lock() < 0) return -1;
    memcpy(out, shm_ptr, sizeof(*out));
    ipc_summary_unlock();
    return 0;
}

void ipc_summary_destroy(void)
{
    if (shm_ptr) { shmdt(shm_ptr); shm_ptr = NULL; }
    if (shm_id >= 0) { shmctl(shm_id, IPC_RMID, NULL); shm_id = -1; }
    if (sem_id >= 0) { semctl(sem_id, 0, IPC_RMID); sem_id = -1; }
}