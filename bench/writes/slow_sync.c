/* For LD_PRELOAD: each fsync and fdatasync waits SLOW_US instead, and adds a byte to /consul/syncs, whose
   length is their number. Consul does not go through libc, so this is for unsu alone. */
#include <fcntl.h>
#include <stdlib.h>
#include <time.h>
#include <unistd.h>

static int slow(void) {
    static int count = -1;
    if (count < 0)
        count = open("/consul/syncs", O_WRONLY | O_CREAT | O_APPEND | O_CLOEXEC, 0644);
    const char *env = getenv("SLOW_US");
    long us = env ? atol(env) : 0;
    struct timespec t = {us / 1000000, us % 1000000 * 1000};
    if (write(count, "x", 1) != 1)
        abort();
    nanosleep(&t, NULL);
    return 0;
}

int fsync(int fd) { (void)fd; return slow(); }
int fdatasync(int fd) { (void)fd; return slow(); }
