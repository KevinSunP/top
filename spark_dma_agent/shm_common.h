#ifndef __SHM_COMMON_H__
#define __SHM_COMMON_H__

#include <stdlib.h>

long shm_getsize(char *name);

int shm_create_by_key(int key, size_t size, char **addr, int *shmid);

int shm_link_by_key(int key, size_t size, char *addr, int *shmid);

int shm_delete_by_key(int key, char *addr, int shmid);

int shm_create_by_name(char *name, size_t size, char **addr);

int shm_link_by_name(char *name, size_t size, char *addr);

int shm_delete_by_name(char *name);

#endif  // __SHM_COMMON_H__