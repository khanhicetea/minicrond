#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif
#include <errno.h>
#include <time.h>
#include <fcntl.h>
#include <grp.h>
#include <limits.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <netdb.h>
#include <poll.h>
#include <pwd.h>
#include <signal.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/epoll.h>
#include <sys/eventfd.h>
#include <sys/file.h>
#include <sys/ioctl.h>
#include <sys/prctl.h>
#include <sys/resource.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/statvfs.h>
#include <sys/syscall.h>
#include <sys/time.h>
#include <sys/types.h>
#include <sys/un.h>
#include <sys/wait.h>
#include <unistd.h>

#ifndef SYS_pidfd_open
#define SYS_pidfd_open 434
#endif

#ifndef PIDFD_NONBLOCK
#define PIDFD_NONBLOCK O_NONBLOCK
#endif

// Signal self-pipe for async-signal-safe signal delivery
static volatile int g_sig_write_fd = -1;

static void mc_sig_handler(int sig) {
    int fd = g_sig_write_fd;
    if (fd >= 0) {
        uint8_t b = (uint8_t)(sig & 0xff);
        ssize_t r = write(fd, &b, 1);
        (void)r;
    }
}

int32_t mc_install_signal_pipe(int32_t *out_read_fd, int32_t *out_write_fd, int32_t include_chld) {
    int fds[2];
    if (pipe2(fds, O_NONBLOCK | O_CLOEXEC) != 0) {
        return -errno;
    }
    g_sig_write_fd = fds[1];
    signal(SIGPIPE, SIG_IGN);

    struct sigaction sa;
    memset(&sa, 0, sizeof(sa));
    sa.sa_handler = mc_sig_handler;
    sa.sa_flags = SA_RESTART;
    sigemptyset(&sa.sa_mask);

    int sigs[] = { SIGINT, SIGTERM, SIGHUP, SIGQUIT, SIGUSR1, SIGUSR2 };
    for (size_t i = 0; i < sizeof(sigs)/sizeof(sigs[0]); i++) {
        sigaction(sigs[i], &sa, NULL);
    }
    if (include_chld) {
        sigaction(SIGCHLD, &sa, NULL);
    }
    *out_read_fd = fds[0];
    *out_write_fd = fds[1];
    return 0;
}

void mc_uninstall_signal_pipe(int32_t read_fd, int32_t write_fd) {
    g_sig_write_fd = -1;
    if (read_fd >= 0) close(read_fd);
    if (write_fd >= 0) close(write_fd);
}

void mc_ignore_sigpipe(void) {
    signal(SIGPIPE, SIG_IGN);
}

// Parse NUL-separated string list (terminated by extra NUL or len bytes) into char* array
static char **parse_nul_list(const uint8_t *buf, size_t len, size_t *out_count) {
    size_t cap = 16;
    size_t n = 0;
    char **arr = (char **)malloc(cap * sizeof(char *));
    if (!arr) return NULL;
    size_t i = 0;
    while (i < len) {
        size_t start = i;
        while (i < len && buf[i] != 0) i++;
        size_t slen = i - start;
        char *s = (char *)malloc(slen + 1);
        if (!s) {
            for (size_t j = 0; j < n; j++) free(arr[j]);
            free(arr);
            return NULL;
        }
        if (slen > 0) memcpy(s, buf + start, slen);
        s[slen] = '\0';
        if (n + 1 >= cap) {
            cap *= 2;
            char **tmp = (char **)realloc(arr, cap * sizeof(char *));
            if (!tmp) {
                free(s);
                for (size_t j = 0; j < n; j++) free(arr[j]);
                free(arr);
                return NULL;
            }
            arr = tmp;
        }
        arr[n++] = s;
        if (i < len && buf[i] == 0) i++;
    }
    arr[n] = NULL;
    if (out_count) *out_count = n;
    return arr;
}

static void free_nul_list(char **arr) {
    if (!arr) return;
    for (size_t i = 0; arr[i] != NULL; i++) free(arr[i]);
    free(arr);
}

// Spawn child process with setpgid(0,0), optional uid/gid, cwd, clean argv/envp,
// separate stdout/stderr pipes, /dev/null stdin, and CLOEXEC error pipe.
// argv_buf and env_buf contain NUL-separated strings.
int32_t mc_spawn(
    const uint8_t *exe_ptr, size_t exe_len,
    const uint8_t *argv_ptr, size_t argv_len,
    const uint8_t *env_ptr, size_t env_len,
    const uint8_t *cwd_ptr, size_t cwd_len,
    int32_t use_cred, uint32_t uid, uint32_t gid,
    int32_t *out_pid, int32_t *out_stdout_fd, int32_t *out_stderr_fd
) {
    char *exe = (char *)malloc(exe_len + 1);
    if (!exe) return -ENOMEM;
    if (exe_len > 0) memcpy(exe, exe_ptr, exe_len);
    exe[exe_len] = '\0';

    char *cwd = NULL;
    if (cwd_len > 0) {
        cwd = (char *)malloc(cwd_len + 1);
        if (!cwd) { free(exe); return -ENOMEM; }
        memcpy(cwd, cwd_ptr, cwd_len);
        cwd[cwd_len] = '\0';
    }

    char **argv = parse_nul_list(argv_ptr, argv_len, NULL);
    char **envp = parse_nul_list(env_ptr, env_len, NULL);
    if (!argv || !envp) {
        free(exe); free(cwd); free_nul_list(argv); free_nul_list(envp);
        return -ENOMEM;
    }

    int out_p[2] = {-1, -1};
    int err_p[2] = {-1, -1};
    int exec_p[2] = {-1, -1};
    if (pipe2(out_p, O_CLOEXEC) != 0 || pipe2(err_p, O_CLOEXEC) != 0 || pipe2(exec_p, O_CLOEXEC) != 0) {
        int e = errno;
        if (out_p[0] >= 0) { close(out_p[0]); close(out_p[1]); }
        if (err_p[0] >= 0) { close(err_p[0]); close(err_p[1]); }
        if (exec_p[0] >= 0) { close(exec_p[0]); close(exec_p[1]); }
        free(exe); free(cwd); free_nul_list(argv); free_nul_list(envp);
        return -e;
    }

    // Set parent read ends non-blocking for epoll reactor
    fcntl(out_p[0], F_SETFL, O_NONBLOCK);
    fcntl(err_p[0], F_SETFL, O_NONBLOCK);

    pid_t pid = fork();
    if (pid < 0) {
        int e = errno;
        close(out_p[0]); close(out_p[1]);
        close(err_p[0]); close(err_p[1]);
        close(exec_p[0]); close(exec_p[1]);
        free(exe); free(cwd); free_nul_list(argv); free_nul_list(envp);
        return -e;
    }

    if (pid == 0) {
        // Child process
        close(out_p[0]);
        close(err_p[0]);
        close(exec_p[0]);

        // Reset signal dispositions to default
        signal(SIGPIPE, SIG_DFL);
        signal(SIGINT, SIG_DFL);
        signal(SIGTERM, SIG_DFL);
        signal(SIGHUP, SIG_DFL);
        signal(SIGQUIT, SIG_DFL);
        signal(SIGCHLD, SIG_DFL);

        if (setpgid(0, 0) != 0) {
            int e = errno;
            (void)!write(exec_p[1], &e, sizeof(e));
            _exit(127);
        }

        if (use_cred) {
            if (setgroups(0, NULL) != 0 && errno != EPERM) {
                int e = errno;
                (void)!write(exec_p[1], &e, sizeof(e));
                _exit(127);
            }
            if (setgid(gid) != 0 || setuid(uid) != 0) {
                int e = errno;
                (void)!write(exec_p[1], &e, sizeof(e));
                _exit(127);
            }
        }

        if (cwd && chdir(cwd) != 0) {
            int e = errno;
            (void)!write(exec_p[1], &e, sizeof(e));
            _exit(127);
        }

        int devnull = open("/dev/null", O_RDONLY);
        if (devnull >= 0) {
            if (devnull != 0) {
                dup2(devnull, 0);
                close(devnull);
            }
        }
        if (out_p[1] != 1) dup2(out_p[1], 1);
        if (err_p[1] != 2) dup2(err_p[1], 2);
        if (out_p[1] > 2) close(out_p[1]);
        if (err_p[1] > 2) close(err_p[1]);

        execve(exe, argv, envp);
        int e = errno;
        (void)!write(exec_p[1], &e, sizeof(e));
        _exit(127);
    }

    // Parent
    close(out_p[1]);
    close(err_p[1]);
    close(exec_p[1]);
    // Ensure pgid is set from parent too to avoid race
    setpgid(pid, pid);

    int child_err = 0;
    ssize_t n = read(exec_p[0], &child_err, sizeof(child_err));
    close(exec_p[0]);

    free(exe);
    free(cwd);
    free_nul_list(argv);
    free_nul_list(envp);

    if (n > 0) {
        close(out_p[0]);
        close(err_p[0]);
        int st = 0;
        waitpid(pid, &st, 0);
        return -(child_err != 0 ? child_err : EIO);
    }

    *out_pid = (int32_t)pid;
    *out_stdout_fd = out_p[0];
    *out_stderr_fd = err_p[0];
    return 0;
}

int32_t mc_pidfd_open(int32_t pid) {
    long fd = syscall(SYS_pidfd_open, (pid_t)pid, (unsigned int)PIDFD_NONBLOCK);
    if (fd < 0) return -errno;
    fcntl((int)fd, F_SETFD, FD_CLOEXEC);
    return (int32_t)fd;
}

// Returns: 1 = exited/reaped, 0 = still running (nohang), <0 = -errno
int32_t mc_wait4(
    int32_t pid, int32_t nohang,
    int32_t *out_exit_code, int32_t *out_signal,
    int64_t *out_user_us, int64_t *out_sys_us, int64_t *out_peak_rss_bytes
) {
    int status = 0;
    struct rusage ru;
    memset(&ru, 0, sizeof(ru));
    pid_t r;
    do {
        r = wait4((pid_t)pid, &status, nohang ? WNOHANG : 0, &ru);
    } while (r < 0 && errno == EINTR);
    if (r < 0) return -errno;
    if (r == 0) return 0;

    if (WIFEXITED(status)) {
        *out_exit_code = WEXITSTATUS(status);
        *out_signal = 0;
    } else if (WIFSIGNALED(status)) {
        *out_exit_code = -1;
        *out_signal = WTERMSIG(status);
    } else {
        *out_exit_code = -1;
        *out_signal = 0;
    }
    *out_user_us = (int64_t)ru.ru_utime.tv_sec * 1000000LL + (int64_t)ru.ru_utime.tv_usec;
    *out_sys_us = (int64_t)ru.ru_stime.tv_sec * 1000000LL + (int64_t)ru.ru_stime.tv_usec;
    *out_peak_rss_bytes = (int64_t)ru.ru_maxrss * 1024LL;
    return 1;
}

// PID 1 zombie reaper: returns reaped pid (>0), 0 if none ready, <0 on -errno
int32_t mc_pid1_reap_any(int32_t *out_exit_code, int32_t *out_signal) {
    int status = 0;
    pid_t r;
    do {
        r = waitpid(-1, &status, WNOHANG);
    } while (r < 0 && errno == EINTR);
    if (r < 0) return -errno;
    if (r == 0) return 0;
    if (WIFEXITED(status)) {
        *out_exit_code = WEXITSTATUS(status);
        *out_signal = 0;
    } else if (WIFSIGNALED(status)) {
        *out_exit_code = -1;
        *out_signal = WTERMSIG(status);
    } else {
        *out_exit_code = 0;
        *out_signal = 0;
    }
    return (int32_t)r;
}

int32_t mc_kill(int32_t pid, int32_t sig) {
    if (kill((pid_t)pid, sig) != 0) return -errno;
    return 0;
}

int32_t mc_killpg(int32_t pgid, int32_t sig) {
    if (pgid <= 0) return -EINVAL;
    if (kill(-(pid_t)pgid, sig) != 0) return -errno;
    return 0;
}

// Epoll wrappers
int32_t mc_epoll_create(void) {
    int fd = epoll_create1(EPOLL_CLOEXEC);
    return fd < 0 ? -errno : fd;
}

int32_t mc_epoll_add(int32_t epfd, int32_t fd, uint32_t events, uint64_t tag) {
    struct epoll_event ev;
    memset(&ev, 0, sizeof(ev));
    ev.events = events;
    ev.data.u64 = tag;
    if (epoll_ctl(epfd, EPOLL_CTL_ADD, fd, &ev) != 0) return -errno;
    return 0;
}

int32_t mc_epoll_del(int32_t epfd, int32_t fd) {
    if (epoll_ctl(epfd, EPOLL_CTL_DEL, fd, NULL) != 0) return -errno;
    return 0;
}

int32_t mc_epoll_wait(int32_t epfd, uint64_t *out_tags, uint32_t *out_events, int32_t max_events, int32_t timeout_ms) {
    if (max_events <= 0) return 0;
    if (max_events > 256) max_events = 256;
    struct epoll_event evs[256];
    int n;
    do {
        n = epoll_wait(epfd, evs, max_events, timeout_ms);
    } while (n < 0 && errno == EINTR);
    if (n < 0) return -errno;
    for (int i = 0; i < n; i++) {
        out_tags[i] = evs[i].data.u64;
        out_events[i] = evs[i].events;
    }
    return n;
}

int32_t mc_eventfd(void) {
    int fd = eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
    return fd < 0 ? -errno : fd;
}

int32_t mc_eventfd_signal(int32_t efd) {
    uint64_t v = 1;
    ssize_t r = write(efd, &v, sizeof(v));
    if (r < 0 && errno != EAGAIN) return -errno;
    return 0;
}

int32_t mc_eventfd_drain(int32_t efd) {
    uint64_t v = 0;
    while (read(efd, &v, sizeof(v)) > 0) {}
    return 0;
}

int32_t mc_fd_set_nonblock(int32_t fd, int32_t nonblock) {
    int flags = fcntl(fd, F_GETFL, 0);
    if (flags < 0) return -errno;
    if (nonblock) flags |= O_NONBLOCK;
    else flags &= ~O_NONBLOCK;
    if (fcntl(fd, F_SETFL, flags) != 0) return -errno;
    return 0;
}

// Returns >0 bytes read, 0 EOF, -EAGAIN if would block, or -errno
int64_t mc_fd_read(int32_t fd, uint8_t *buf, size_t len) {
    ssize_t r;
    do {
        r = read(fd, buf, len);
    } while (r < 0 && errno == EINTR);
    if (r < 0) return -(int64_t)errno;
    return (int64_t)r;
}

int64_t mc_fd_write(int32_t fd, const uint8_t *buf, size_t len) {
    ssize_t r;
    do {
        r = write(fd, buf, len);
    } while (r < 0 && errno == EINTR);
    if (r < 0) return -(int64_t)errno;
    return (int64_t)r;
}

int32_t mc_fd_close(int32_t fd) {
    if (fd < 0) return 0;
    if (close(fd) != 0) return -errno;
    return 0;
}

int32_t mc_fsync_fd(int32_t fd) {
    if (fsync(fd) != 0) return -errno;
    return 0;
}

int32_t mc_fsync_dir(const uint8_t *path_ptr, size_t path_len) {
    char *p = (char *)malloc(path_len + 1);
    if (!p) return -ENOMEM;
    memcpy(p, path_ptr, path_len);
    p[path_len] = '\0';
    int fd = open(p, O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    free(p);
    if (fd < 0) return -errno;
    int rc = fsync(fd) == 0 ? 0 : -errno;
    close(fd);
    return rc;
}

int32_t mc_open_lock(const uint8_t *path_ptr, size_t path_len, int32_t readonly, int32_t is_dir, int32_t *out_fd) {
    char *p = (char *)malloc(path_len + 1);
    if (!p) return -ENOMEM;
    memcpy(p, path_ptr, path_len);
    p[path_len] = '\0';
    int flags = O_CLOEXEC | O_NOFOLLOW;
    if (is_dir) {
        flags |= O_RDONLY | O_DIRECTORY;
    } else if (readonly) {
        flags |= O_RDONLY;
    } else {
        flags |= O_RDWR | O_CREAT;
    }
    int fd = open(p, flags, 0600);
    free(p);
    if (fd < 0) return -errno;
    *out_fd = fd;
    return 0;
}

int32_t mc_flock_fd(int32_t fd, int32_t nonblock) {
    int op = LOCK_EX | (nonblock ? LOCK_NB : 0);
    if (flock(fd, op) != 0) return -errno;
    return 0;
}

int32_t mc_ftruncate(int32_t fd, int64_t len) {
    if (ftruncate(fd, (off_t)len) != 0) return -errno;
    return 0;
}

int32_t mc_statvfs(const uint8_t *path_ptr, size_t path_len, uint64_t *out_total, uint64_t *out_avail) {
    char *p = (char *)malloc(path_len + 1);
    if (!p) return -ENOMEM;
    memcpy(p, path_ptr, path_len);
    p[path_len] = '\0';
    struct statvfs st;
    int rc = statvfs(p, &st);
    int e = errno;
    free(p);
    if (rc != 0) return -e;
    uint64_t frsize = st.f_frsize ? (uint64_t)st.f_frsize : (uint64_t)st.f_bsize;
    *out_total = (uint64_t)st.f_blocks * frsize;
    *out_avail = (uint64_t)st.f_bavail * frsize;
    return 0;
}

int32_t mc_lstat(
    const uint8_t *path_ptr, size_t path_len,
    uint32_t *out_uid, uint32_t *out_gid, uint32_t *out_mode,
    int64_t *out_size, int64_t *out_mtime_ns,
    int32_t *out_kind // 1=reg, 2=dir, 3=symlink, 4=socket, 0=other
) {
    char *p = (char *)malloc(path_len + 1);
    if (!p) return -ENOMEM;
    memcpy(p, path_ptr, path_len);
    p[path_len] = '\0';
    struct stat st;
    int rc = lstat(p, &st);
    int e = errno;
    free(p);
    if (rc != 0) return -e;
    *out_uid = (uint32_t)st.st_uid;
    *out_gid = (uint32_t)st.st_gid;
    *out_mode = (uint32_t)(st.st_mode & 07777);
    *out_size = (int64_t)st.st_size;
    *out_mtime_ns = (int64_t)st.st_mtim.tv_sec * 1000000000LL + (int64_t)st.st_mtim.tv_nsec;
    if (S_ISREG(st.st_mode)) *out_kind = 1;
    else if (S_ISDIR(st.st_mode)) *out_kind = 2;
    else if (S_ISLNK(st.st_mode)) *out_kind = 3;
    else if (S_ISSOCK(st.st_mode)) *out_kind = 4;
    else *out_kind = 0;
    return 0;
}

int64_t mc_readlink(const uint8_t *path_ptr, size_t path_len, uint8_t *out_buf, size_t out_cap) {
    char *p = (char *)malloc(path_len + 1);
    if (!p) return -ENOMEM;
    memcpy(p, path_ptr, path_len);
    p[path_len] = '\0';
    ssize_t n = readlink(p, (char *)out_buf, out_cap);
    int e = errno;
    free(p);
    if (n < 0) return -(int64_t)e;
    return (int64_t)n;
}

int32_t mc_chmod(const uint8_t *path_ptr, size_t path_len, uint32_t mode) {
    char *p = (char *)malloc(path_len + 1);
    if (!p) return -ENOMEM;
    memcpy(p, path_ptr, path_len);
    p[path_len] = '\0';
    int rc = chmod(p, (mode_t)mode);
    int e = errno;
    free(p);
    return rc == 0 ? 0 : -e;
}

uint32_t mc_geteuid(void) { return (uint32_t)geteuid(); }
uint32_t mc_getegid(void) { return (uint32_t)getegid(); }
int32_t mc_getpid(void) { return (int32_t)getpid(); }
int64_t mc_getpagesize(void) { return (int64_t)sysconf(_SC_PAGESIZE); }
int32_t mc_isatty(int32_t fd) { return isatty(fd) ? 1 : 0; }

int32_t mc_lookup_user(
    const uint8_t *name_ptr, size_t name_len, int32_t by_uid, uint32_t uid_in,
    uint32_t *out_uid, uint32_t *out_gid, uint8_t *home_buf, size_t home_cap, size_t *out_home_len
) {
    struct passwd pwd;
    struct passwd *res = NULL;
    char buf[4096];
    int rc;
    if (by_uid) {
        rc = getpwuid_r((uid_t)uid_in, &pwd, buf, sizeof(buf), &res);
    } else {
        char *name = (char *)malloc(name_len + 1);
        if (!name) return -ENOMEM;
        memcpy(name, name_ptr, name_len);
        name[name_len] = '\0';
        rc = getpwnam_r(name, &pwd, buf, sizeof(buf), &res);
        free(name);
    }
    if (rc != 0) return -rc;
    if (!res) return -ENOENT;
    *out_uid = (uint32_t)res->pw_uid;
    *out_gid = (uint32_t)res->pw_gid;
    size_t hlen = res->pw_dir ? strlen(res->pw_dir) : 0;
    if (hlen > home_cap) hlen = home_cap;
    if (hlen > 0) memcpy(home_buf, res->pw_dir, hlen);
    *out_home_len = hlen;
    return 0;
}

int32_t mc_lookup_group(const uint8_t *name_ptr, size_t name_len, int32_t by_gid, uint32_t gid_in, uint32_t *out_gid) {
    struct group grp;
    struct group *res = NULL;
    char buf[4096];
    int rc;
    if (by_gid) {
        rc = getgrgid_r((gid_t)gid_in, &grp, buf, sizeof(buf), &res);
    } else {
        char *name = (char *)malloc(name_len + 1);
        if (!name) return -ENOMEM;
        memcpy(name, name_ptr, name_len);
        name[name_len] = '\0';
        rc = getgrnam_r(name, &grp, buf, sizeof(buf), &res);
        free(name);
    }
    if (rc != 0) return -rc;
    if (!res) return -ENOENT;
    *out_gid = (uint32_t)res->gr_gid;
    return 0;
}

// Socket helpers for HTTP server/client over TCP and Unix domain sockets
int32_t mc_tcp_listen(const uint8_t *host_ptr, size_t host_len, uint16_t port) {
    char host[256];
    if (host_len >= sizeof(host)) return -EINVAL;
    memcpy(host, host_ptr, host_len);
    host[host_len] = '\0';
    char port_str[16];
    snprintf(port_str, sizeof(port_str), "%u", (unsigned)port);

    struct addrinfo hints, *res = NULL;
    memset(&hints, 0, sizeof(hints));
    hints.ai_family = AF_UNSPEC;
    hints.ai_socktype = SOCK_STREAM;
    hints.ai_flags = AI_PASSIVE;
    if (getaddrinfo(host_len > 0 ? host : NULL, port_str, &hints, &res) != 0 || !res) {
        return -EINVAL;
    }

    int fd = -1;
    int last_err = EADDRNOTAVAIL;
    for (struct addrinfo *ai = res; ai != NULL; ai = ai->ai_next) {
        fd = socket(ai->ai_family, ai->ai_socktype | SOCK_CLOEXEC, ai->ai_protocol);
        if (fd < 0) { last_err = errno; continue; }
        int one = 1;
        setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one));
        if (bind(fd, ai->ai_addr, ai->ai_addrlen) == 0 && listen(fd, 128) == 0) {
            break;
        }
        last_err = errno;
        close(fd);
        fd = -1;
    }
    freeaddrinfo(res);
    return fd < 0 ? -last_err : fd;
}

int32_t mc_tcp_connect(const uint8_t *host_ptr, size_t host_len, uint16_t port, int32_t timeout_ms) {
    char host[256];
    if (host_len >= sizeof(host)) return -EINVAL;
    memcpy(host, host_ptr, host_len);
    host[host_len] = '\0';
    char port_str[16];
    snprintf(port_str, sizeof(port_str), "%u", (unsigned)port);

    struct addrinfo hints, *res = NULL;
    memset(&hints, 0, sizeof(hints));
    hints.ai_family = AF_UNSPEC;
    hints.ai_socktype = SOCK_STREAM;
    if (getaddrinfo(host, port_str, &hints, &res) != 0 || !res) {
        return -EHOSTUNREACH;
    }

    int fd = -1;
    int last_err = ECONNREFUSED;
    for (struct addrinfo *ai = res; ai != NULL; ai = ai->ai_next) {
        fd = socket(ai->ai_family, ai->ai_socktype | SOCK_CLOEXEC, ai->ai_protocol);
        if (fd < 0) { last_err = errno; continue; }
        if (timeout_ms > 0) {
            struct timeval tv;
            tv.tv_sec = timeout_ms / 1000;
            tv.tv_usec = (timeout_ms % 1000) * 1000;
            setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
            setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof(tv));
        }
        if (connect(fd, ai->ai_addr, ai->ai_addrlen) == 0) {
            break;
        }
        last_err = errno;
        close(fd);
        fd = -1;
    }
    freeaddrinfo(res);
    return fd < 0 ? -last_err : fd;
}

int32_t mc_unix_listen(const uint8_t *path_ptr, size_t path_len, uint32_t mode) {
    struct sockaddr_un addr;
    memset(&addr, 0, sizeof(addr));
    if (path_len == 0 || path_len >= sizeof(addr.sun_path)) return -ENAMETOOLONG;
    addr.sun_family = AF_UNIX;
    memcpy(addr.sun_path, path_ptr, path_len);
    addr.sun_path[path_len] = '\0';

    // Check existing path: remove stale socket if ECONNREFUSED
    struct stat st;
    if (lstat(addr.sun_path, &st) == 0) {
        if (!S_ISSOCK(st.st_mode)) return -EEXIST;
        int probe = socket(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC, 0);
        if (probe >= 0) {
            int cr = connect(probe, (struct sockaddr *)&addr, sizeof(addr));
            int ce = errno;
            close(probe);
            if (cr == 0) return -EADDRINUSE;
            if (ce == ECONNREFUSED || ce == ENOENT) {
                unlink(addr.sun_path);
            } else {
                return -ce;
            }
        }
    }

    int fd = socket(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC, 0);
    if (fd < 0) return -errno;
    if (bind(fd, (struct sockaddr *)&addr, sizeof(addr)) != 0) {
        int e = errno;
        close(fd);
        return -e;
    }
    if (chmod(addr.sun_path, (mode_t)mode) != 0) {
        int e = errno;
        close(fd);
        unlink(addr.sun_path);
        return -e;
    }
    if (listen(fd, 128) != 0) {
        int e = errno;
        close(fd);
        unlink(addr.sun_path);
        return -e;
    }
    return fd;
}

int32_t mc_unix_connect(const uint8_t *path_ptr, size_t path_len, int32_t timeout_ms) {
    struct sockaddr_un addr;
    memset(&addr, 0, sizeof(addr));
    if (path_len == 0 || path_len >= sizeof(addr.sun_path)) return -ENAMETOOLONG;
    addr.sun_family = AF_UNIX;
    memcpy(addr.sun_path, path_ptr, path_len);
    addr.sun_path[path_len] = '\0';

    int fd = socket(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC, 0);
    if (fd < 0) return -errno;
    if (timeout_ms > 0) {
        struct timeval tv;
        tv.tv_sec = timeout_ms / 1000;
        tv.tv_usec = (timeout_ms % 1000) * 1000;
        setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
        setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof(tv));
    }
    if (connect(fd, (struct sockaddr *)&addr, sizeof(addr)) != 0) {
        int e = errno;
        close(fd);
        return -e;
    }
    return fd;
}

int32_t mc_accept(int32_t listen_fd) {
    int fd;
    do {
        fd = accept4(listen_fd, NULL, NULL, SOCK_CLOEXEC);
    } while (fd < 0 && errno == EINTR);
    return fd < 0 ? -errno : fd;
}

int32_t mc_unix_peer_uid(int32_t fd, uint32_t *out_uid) {
    struct ucred cred;
    socklen_t len = sizeof(cred);
    if (getsockopt(fd, SOL_SOCKET, SO_PEERCRED, &cred, &len) != 0) {
        return -errno;
    }
    *out_uid = (uint32_t)cred.uid;
    return 0;
}

int32_t mc_set_sock_timeouts(int32_t fd, int32_t rcv_ms, int32_t snd_ms) {
    if (rcv_ms >= 0) {
        struct timeval tv;
        tv.tv_sec = rcv_ms / 1000;
        tv.tv_usec = (rcv_ms % 1000) * 1000;
        if (setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv)) != 0) return -errno;
    }
    if (snd_ms >= 0) {
        struct timeval tv;
        tv.tv_sec = snd_ms / 1000;
        tv.tv_usec = (snd_ms % 1000) * 1000;
        if (setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof(tv)) != 0) return -errno;
    }
    return 0;
}

int32_t mc_poll_readable(int32_t fd, int32_t timeout_ms) {
    struct pollfd pfd;
    pfd.fd = fd;
    pfd.events = POLLIN;
    pfd.revents = 0;
    int r;
    do {
        r = poll(&pfd, 1, timeout_ms);
    } while (r < 0 && errno == EINTR);
    if (r < 0) return -errno;
    return r;
}

// Get current realtime Unix microseconds (for fast timestamps without FFI overhead)
int64_t mc_now_unix_us(void) {
    struct timespec ts;
    clock_gettime(CLOCK_REALTIME, &ts);
    return (int64_t)ts.tv_sec * 1000000LL + (int64_t)(ts.tv_nsec / 1000);
}

int64_t mc_now_mono_us(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (int64_t)ts.tv_sec * 1000000LL + (int64_t)(ts.tv_nsec / 1000);
}

void mc_sleep_ms(int32_t ms) {
    if (ms <= 0) return;
    struct timespec req;
    req.tv_sec = ms / 1000;
    req.tv_nsec = (long)(ms % 1000) * 1000000L;
    nanosleep(&req, NULL);
}

// Check if IP string is loopback (127.0.0.0/8 or ::1)
int32_t mc_is_loopback_ip(const uint8_t *host_ptr, size_t host_len) {
    char host[256];
    if (host_len == 0 || host_len >= sizeof(host)) return 0;
    memcpy(host, host_ptr, host_len);
    host[host_len] = '\0';
    struct in_addr a4;
    if (inet_pton(AF_INET, host, &a4) == 1) {
        uint32_t ip = ntohl(a4.s_addr);
        return ((ip >> 24) == 127) ? 1 : 0;
    }
    struct in6_addr a6;
    if (inet_pton(AF_INET6, host, &a6) == 1) {
        return IN6_IS_ADDR_LOOPBACK(&a6) ? 1 : 0;
    }
    return 0;
}

int32_t mc_is_valid_ip(const uint8_t *host_ptr, size_t host_len) {
    char host[256];
    if (host_len == 0 || host_len >= sizeof(host)) return 0;
    memcpy(host, host_ptr, host_len);
    host[host_len] = '\0';
    struct in_addr a4;
    if (inet_pton(AF_INET, host, &a4) == 1) return 1;
    struct in6_addr a6;
    if (inet_pton(AF_INET6, host, &a6) == 1) return 1;
    return 0;
}
