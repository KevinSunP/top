#include <stdio.h>
#include <fcntl.h>
#include <unistd.h>
#include <sys/ipc.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <sys/shm.h>

#include "shm_common.h"

inline long
shm_getsize(char* name) {
    struct stat ret;
    char path[100] = {0};
    sprintf(path, "/dev/shm/%s", name);
    stat(path, &ret);
    return ret.st_size;
}

inline int
shm_create_by_key(int key, size_t size, char **addr, int *shmid) {
    *shmid = shmget(key, size, IPC_CREAT | 0666);
    if(*shmid < 0) {
        fprintf(stderr, "shmget key %d failed\n", key);
        return -1;
    }

    *addr = shmat(*shmid, NULL, 0);
    if(*addr == NULL) {
        fprintf(stderr, "shmat id %d failed\n", *shmid);
        return -1;
    }

    return 0;
}

inline int
shm_link_by_key(int key, size_t size, char *addr, int *shmid) {
    void *ret;

    *shmid = shmget(key, size, IPC_CREAT | 0666);
    if(*shmid < 0) {
        fprintf(stderr, "shmget key %d failed\n", key);
        return -1;
    }

    ret = shmat(*shmid, addr, 0);
    if(ret == (void *)-1) {
        fprintf(stderr, "shmat id %d failed for addr %p\n", *shmid, addr);
        perror("shmat");
        return -1;
    }

    return 0;
}

inline int
shm_delete_by_key(int key, char *addr, int shmid) {
    int ret = 0;

    if(addr) {
        ret = shmdt(addr);
        if(ret < 0) {
            fprintf(stderr, "shmdt addr %p failed\n", addr);
            return -1;
        }
    }

    ret = shmctl(shmid, IPC_RMID, NULL);
    if(ret < 0) {
        fprintf(stderr, "shmctl remove id %d failed\n", shmid);
        return -1;
    }
    
    return 0;
}

inline int
shm_create_by_name(char *name, size_t size, char **addr) {
    mode_t old_mask = umask(0);
    int fd = shm_open(name, O_CREAT | O_RDWR, 0666);
    umask(old_mask);
    if(fd < 0) {
        fprintf(stderr, "shm_open name %s failed\n", name);
        return -1;
    }

    if(ftruncate(fd, size) < 0) {
        fprintf(stderr, "ftruncate size %lu failed\n", size);
        return -1;
    }
    
    *addr = mmap(NULL, size, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
    close(fd);
    return 0;
}

inline int
shm_link_by_name(char *name, size_t size, char *addr) {
    void *ret;

    mode_t old_mask = umask(0);
    int fd = shm_open(name, O_CREAT | O_RDWR, 0666);
    umask(old_mask);
    if(fd < 0) {
        fprintf(stderr, "shm_open name %s failed\n", name);
        return -1;
    }

    if(ftruncate(fd, size) < 0) {
        fprintf(stderr, "ftruncate size %lu failed\n", size);
        return -1;
    }
    
    ret = mmap(addr, size, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
    if(ret == MAP_FAILED) {
        fprintf(stderr, "mmap failed for addr %p\n", addr);
        return -1;
    }

    close(fd);
    return 0;
}

inline int
shm_delete_by_name(char* name) {
    int fd, size;
    char *addr;

    mode_t old_mask = umask(0);
    fd = shm_open(name, O_CREAT | O_RDWR, 0666);
    umask(old_mask);
    if (fd < 0) {
        fprintf(stderr, "shm_open name %s failed\n", name);
        return -1;
    }

    size = shm_getsize(name);
    addr = (char *)mmap(NULL, size, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
    munmap(addr, size);
    shm_unlink(name);
    close(fd);

    return 0;
}
