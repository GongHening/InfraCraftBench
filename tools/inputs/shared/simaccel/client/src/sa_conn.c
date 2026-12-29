/* sa_conn.c - the transport of libsimaccel.so (see sa_conn.h): the socket, connect and handshake, lazy reconnect, the I/O that the
 * threads inside a call do for the connection, deadlines, the pool of call slots and the fork guard. It is the only module that makes
 * system calls, and it makes them only through the sa_sys_* wrappers below. No thread is created.
 *
 * The scheme. One mutex per client, `mu`, protects everything: the connections, their engines, the
 * pool and the bookkeeping of the calls. Every call has a condition variable of its own. On a connection one call at a time is the
 * leader: only the leader polls the socket, reads, feeds the engine, answers PINGs and wakes the calls whose result it found. The
 * other calls wait on their own condition variable up to their own deadline and, when the leader's call ends, the oldest waiting
 * Step call that is not finished becomes the leader, falling back to the oldest unfinished call. Writing is done by whoever has bytes, under the lock and without blocking; what the
 * socket does not take stays in the engine and is written when the socket is writable again.
 *
 * System calls: apart from ppoll (the leader, without the lock) and connect (the one thread that holds t->connecting, without the
 * lock), every system call on a shared descriptor is made with the lock held and does not block (invariant I1). Every wait is
 * bounded by a deadline, so a defect shows as a missed deadline and not as a hang.
 *
 * I1 ... I14 in the comments name the invariants of the client. The test library checks them after every transition
 * (tx_check) and runs the self-check of the engine after every engine call; the release library has none of that.
 */
#include "sa_conn.h"

#include <errno.h>
#include <fcntl.h>
#include <poll.h>
#include <stdio.h>
#include <string.h>
#include <sys/eventfd.h>
#include <sys/mman.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/un.h>
#include <time.h>
#include <unistd.h>

#ifdef SIMACCEL_TESTING
#include "sa_conn_test.h"
#endif

#ifndef MADV_WIPEONFORK
#define MADV_WIPEONFORK 18
#endif

#define SA_PAGE          4096
#define SA_GUARD_MAGIC   0x5341475541524421ull
#define SA_SOCKS_MAX     8                    /* sockets remembered for a close in a forked child */
#define SA_RBUF_SIZE     65536u               /* the read buffer of a connection: holds a whole frame (at most 16393 bytes) with room */
#define SA_SLOT_BUF      4096u                /* initial size of the request and response buffers of a slot */
#define SA_SLOT_KEEP     65536u               /* a buffer above this size shrinks to SA_SLOT_BUF when the slot goes back to the pool */
#define SA_POOL_MAX      16                   /* idle slots that the pool keeps */
#define SA_PASSES_MAX    3                    /* rounds of "get a connection, find it unusable" that a call makes (I10) */
#define SA_PREREAD_NS    100000000ull         /* a connection that has not been read for this long is read before a call is sent on it */
#define SA_IOV_LOCAL     64
#define SA_NS_PER_S      1000000000ull

/* BEGIN sa_sys wrappers */
#ifdef SIMACCEL_TESTING
#define SA_SYS_INJECT(which, failure) \
    do { int ie_ = sa_test_syscall_hook(which); if (ie_ != 0) { errno = ie_; return (failure); } } while (0)
#else
#define SA_SYS_INJECT(which, failure) do { } while (0)
#endif

static inline int sa_sys_socket(void) {
    SA_SYS_INJECT(SA_TEST_SYS_SOCKET, -1);
    return socket(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC, 0);
}
static inline int sa_sys_connect(int fd, const struct sockaddr_un *a, socklen_t len) {
    SA_SYS_INJECT(SA_TEST_SYS_CONNECT, -1);
    return connect(fd, (const struct sockaddr *)a, len);
}
static inline int sa_sys_set_sndtimeo(int fd, uint64_t ns) {      /* the time that a blocking connect may wait for room in the backlog */
    struct timeval tv;
    if (ns < 1000u) ns = 1000u;                                    /* {0, 0} would mean "no limit" */
    tv.tv_sec = (time_t)(ns / SA_NS_PER_S);
    tv.tv_usec = (suseconds_t)((ns % SA_NS_PER_S) / 1000u);
    return setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof tv);
}
static inline int sa_sys_clear_sndtimeo(int fd) {
    struct timeval tv;
    tv.tv_sec = 0;
    tv.tv_usec = 0;
    return setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof tv);
}
static inline int sa_sys_set_nonblock(int fd) { return fcntl(fd, F_SETFL, O_NONBLOCK); }
static inline int sa_sys_eventfd(void) {
    SA_SYS_INJECT(SA_TEST_SYS_EVENTFD, -1);
    return eventfd(0, EFD_CLOEXEC | EFD_NONBLOCK);
}
static inline void *sa_sys_mmap_page(void) {
    SA_SYS_INJECT(SA_TEST_SYS_MMAP, MAP_FAILED);
    return mmap(NULL, SA_PAGE, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
}
static inline int sa_sys_munmap(void *p) { return munmap(p, SA_PAGE); }
static inline int sa_sys_madvise_wipe(void *p) {
    SA_SYS_INJECT(SA_TEST_SYS_MADVISE, -1);
    return madvise(p, SA_PAGE, MADV_WIPEONFORK);
}
static inline pid_t sa_sys_getpid(void) { return getpid(); }
static inline ssize_t sa_sys_sendmsg(int fd, const struct msghdr *m) {
    SA_SYS_INJECT(SA_TEST_SYS_SENDMSG, -1);
    return sendmsg(fd, m, MSG_DONTWAIT | MSG_NOSIGNAL);
}
static inline ssize_t sa_sys_recv(int fd, void *buf, size_t n) {
    SA_SYS_INJECT(SA_TEST_SYS_RECV, -1);
    return recv(fd, buf, n, MSG_DONTWAIT);
}
static inline ssize_t sa_sys_read(int fd, void *buf, size_t n) { return read(fd, buf, n); }
static inline ssize_t sa_sys_write(int fd, const void *buf, size_t n) { return write(fd, buf, n); }
static inline int sa_sys_ppoll(struct pollfd *f, nfds_t n, const struct timespec *timeout) {
    SA_SYS_INJECT(SA_TEST_SYS_PPOLL, -1);
    return ppoll(f, n, timeout, NULL);
}
static inline int sa_sys_fstat(int fd, struct stat *st) { return fstat(fd, st); }
static inline int sa_sys_close(int fd) { return close(fd); }
/* END sa_sys wrappers */

/* ---- the structures ---------------------------------------------------------------------------------------------------------- */

typedef struct sa_conn sa_conn;

enum { TC_NEW = 0, TC_SUBMITTED, TC_DONE };               /* I3: the state of a call */

struct sa_txcall {                                        /* a call slot */
    sa_h2_stream s;                                       /* the stream that the engine works on; must stay unmoved while submitted */
    pthread_cond_t cv;                                    /* CLOCK_MONOTONIC; the call waits here when it is not the leader */
    sa_tx *t;
    sa_conn *conn;                                        /* the connection of the call while it is submitted */
    uint8_t *req, *resp;
    uint32_t req_cap, resp_cap;
    uint32_t msg_len;
    sa_rpc rpc;
    uint64_t deadline_ns;
    int tstate, passes, retried;
    sa_txcall *wnext, *wprev;                             /* the calls of a connection, in the order of their submission */
    sa_txcall *anext, *aprev;                             /* every slot of the client */
    sa_txcall *fnext;                                     /* the list of idle slots */
#ifdef SIMACCEL_TESTING
    uint64_t abandon_at_ns;                               /* SA_TEST_ABANDON_AFTER_NS: when the call is given up on purpose */
#endif
};

struct sa_conn {                                          /* one connection with its engine */
    sa_tx *t;
    int fd, efd;                                          /* efd: the eventfd that wakes the leader out of ppoll */
    sa_h2 *h2;
    uint8_t *rbuf;                                        /* bytes read and not yet consumed by the engine (a partial frame at most) */
    size_t rlen;
    sa_txcall *leader;                                    /* I2 */
    sa_txcall *chead, *ctail;                             /* the calls on this connection, oldest first */
    int refs;                                             /* I9: calls attached, plus the connector while it handshakes */
    int polling, poll_out, poll_state;                    /* the leader is inside ppoll; with POLLOUT or not; the engine state it saw */
    int blocked;                                          /* the socket did not take everything: the leader has to wait for POLLOUT */
    int wake_pending;                                     /* the eventfd has been written and not yet read */
    uint64_t last_rx_ns;
    int sock_slot;                                        /* the entry of t->socks (I14), -1 if none */
    sa_conn *next;                                        /* t->conns */
};

struct sa_tx {
    pthread_mutex_t mu;
    pthread_cond_t conn_cv;                               /* broadcast when a connection attempt ends */
    char path[SA_SUN_PATH_MAX];
    uint32_t connect_timeout_ms;
    uint8_t *hs_req;
    uint32_t hs_len;
    sa_status_t (*hs_check)(const uint8_t *msg, size_t n, sa_err *e);

    sa_conn *conns;                                       /* every connection that is published, newest first */
    sa_conn *cur;                                         /* the one that new calls use */
    int connecting;                                       /* I10: one thread is connecting; it does not hold mu while it blocks */
    uint64_t conn_gen;                                    /* the number of the latest attempt */
    struct { uint64_t gen; int short_deadline; sa_err err; } fail;   /* how attempt `gen` failed */
    int had_conn;

    sa_txcall *slots;                                     /* every slot, in use or idle */
    sa_txcall *free_slots;
    int nfree;

    volatile uint64_t *guard;                             /* a page that a forked child sees as zeros (MADV_WIPEONFORK) */
    int guard_wipes;                                      /* madvise worked; otherwise the pid is compared */
    int use_getpid;
    pid_t pid;
    struct { int fd; dev_t dev; ino_t ino; int valid; } socks[SA_SOCKS_MAX];   /* I14 */

#ifdef SIMACCEL_TESTING
    sa_test_counters ctr;
    sa_h2_counters eng;                                   /* the counters of the engines that are gone */
    uint64_t write_max, read_max, abandon_after_ns;
    int fail_send_errno, inject_internal;
    int owned;                                            /* mu is held, by `owner` (checks I1 and I3) */
    pthread_t owner;
    int in_check;
    char violation[128];
#endif
};

#ifdef SIMACCEL_TESTING
#define CTR(t, field) ((t)->ctr.field++)
#define TX_CHECK(t, where) tx_check((t), (where))
#define H2_CHECK(c, where) h2_check((c), (where))
#else
#define CTR(t, field) ((void)(t))
#define TX_CHECK(t, where) ((void)(t))
#define H2_CHECK(c, where) ((void)(c))
#endif

/* ---- time, locking ----------------------------------------------------------------------------------------------------------- */

static inline void ts_from_ns(struct timespec *ts, uint64_t ns) {
    ts->tv_sec = (time_t)(ns / SA_NS_PER_S);
    ts->tv_nsec = (long)(ns % SA_NS_PER_S);
}

static void tx_lock(sa_tx *t) {
    pthread_mutex_lock(&t->mu);
#ifdef SIMACCEL_TESTING
    t->owner = pthread_self();
    t->owned = 1;
#endif
}

static void tx_unlock(sa_tx *t) {
#ifdef SIMACCEL_TESTING
    t->owned = 0;
#endif
    pthread_mutex_unlock(&t->mu);
}

/* Waits on cv up to the absolute CLOCK_MONOTONIC time deadline_ns; returns ETIMEDOUT at the deadline. mu is held on entry and exit. */
static int tx_wait(sa_tx *t, pthread_cond_t *cv, uint64_t deadline_ns) {
    struct timespec ts;
    int r;
    ts_from_ns(&ts, deadline_ns);
#ifdef SIMACCEL_TESTING
    t->owned = 0;
#endif
    r = pthread_cond_timedwait(cv, &t->mu, &ts);
#ifdef SIMACCEL_TESTING
    t->owner = pthread_self();
    t->owned = 1;
#endif
    return r;
}

static inline uint64_t eff_deadline(const sa_txcall *k) {       /* the deadline of the call, or the test's earlier moment of giving up */
#ifdef SIMACCEL_TESTING
    return k->abandon_at_ns < k->deadline_ns ? k->abandon_at_ns : k->deadline_ns;
#else
    return k->deadline_ns;
#endif
}

static inline int32_t rpc_prio(sa_rpc rpc) {                    /* the three calls that never queue in the device may use the reserved streams */
    return rpc == SA_RPC_GET_DEVICE_INFO || rpc == SA_RPC_GET_STATS || rpc == SA_RPC_RESET;
}

static void wake_leader(sa_conn *c);
static void conn_lost(sa_conn *c, const char *why);

/* ---- the checker of the test library (I1 ... I14) ---------------------------------------------------------------------------- */

#ifdef SIMACCEL_TESTING
/* A broken invariant: remember the first one, count it as an internal error, and make the damage small: the connection is declared
   dead (the calls on it end) and the leader is woken, so a defect shows at once and not as a call that runs to its deadline. */
static void violation(sa_tx *t, sa_conn *c, const char *what) {
    if (t->violation[0] == '\0') snprintf(t->violation, sizeof t->violation, "%s", what);
    (void)sa_internal_error(NULL, what);
    if (c && c->h2 && sa_h2_state(c->h2) != SA_H2_DEAD) conn_lost(c, "internal error");
}

static void h2_check(sa_conn *c, const char *where) {
    char why[64], msg[128];
    if (c->t->in_check) return;
    if (sa_h2_selfcheck(c->h2, why) != 0) {
        c->t->in_check = 1;
        snprintf(msg, sizeof msg, "engine self-check after %s: %s", where, why);
        violation(c->t, c, msg);
        c->t->in_check = 0;
    }
}

#define BAD(text)                                                                                                       \
    do {                                                                                                                \
        snprintf(msg, sizeof msg, "after %s: %s", where, text);                                                         \
        violation(t, c, msg);                                                                                           \
        t->in_check = 0;                                                                                                \
        return;                                                                                                         \
    } while (0)

static void tx_check(sa_tx *t, const char *where) {
    sa_conn *c;
    sa_txcall *k;
    char msg[128];
    int found_cur;
    if (t->in_check) return;
    t->in_check = 1;
    c = NULL;
    if (!t->owned || !pthread_equal(t->owner, pthread_self())) BAD("I1: a transition without the lock");
    found_cur = t->cur == NULL;
    for (c = t->conns; c; c = c->next) {
        int listed = 0, unfinished = 0, leader_listed = 0;
        if (c == t->cur) found_cur = 1;
        for (k = c->chead; k; k = k->wnext) {
            listed++;
            if (k->conn != c) BAD("a call is listed on a connection that is not its own");
            if ((k->s.done != 0) != (k->tstate == TC_DONE)) BAD("I3: the done flag and the state of a call disagree");
            if (!k->s.done) unfinished++;
            if (k == c->leader) leader_listed = 1;
        }
        if (c->leader && !leader_listed) BAD("I2: the leader is not one of the calls of the connection");
        if (unfinished > 0 && (!c->leader || c->leader->s.done)) BAD("I2: calls are waiting and there is no leader");
        if (c->refs < listed) BAD("I9: fewer references than calls");
        if (c->refs == 0 && c != t->cur) BAD("I9: a connection without references that is not the current one");
        if ((uint32_t)unfinished != sa_h2_active(c->h2)) BAD("I4: the engine and the transport disagree on the calls in flight");
        if (c->polling && !c->wake_pending &&
            ((c->leader && c->leader->s.done) || sa_h2_state(c->h2) != c->poll_state || (c->blocked && !c->poll_out)))
            BAD("I11: the leader should have been woken");
    }
    if (!found_cur) BAD("I9: the current connection is not in the list");
    t->in_check = 0;
}

/* I14: the entry of every live connection in the table of sockets names the descriptor that is open, by device and inode. */
static void socks_check(sa_tx *t, const char *where) {
    sa_conn *c = NULL;
    char msg[128];
    int i;
    if (t->in_check) return;
    t->in_check = 1;
    for (i = 0; i < SA_SOCKS_MAX; i++) {
        struct stat st;
        if (!__atomic_load_n(&t->socks[i].valid, __ATOMIC_ACQUIRE)) continue;
        if (sa_sys_fstat(t->socks[i].fd, &st) != 0 || !S_ISSOCK(st.st_mode) || st.st_dev != t->socks[i].dev ||
            st.st_ino != t->socks[i].ino)
            BAD("I14: an entry of the table of sockets does not name an open socket");
    }
    t->in_check = 0;
}
#endif

/* ---- the table of sockets (I14) ---------------------------------------------------------------------------------------------- */

/* Remembers the identity of the socket so that a child of a fork can close its copy, and only that, in sa_tx_close. The fields are
   filled first and `valid` is stored with release; when the socket is closed `valid` is cleared first (clear, then close). */
static void socks_add(sa_tx *t, sa_conn *c) {
    struct stat st;
    int i;
    c->sock_slot = -1;
    if (sa_sys_fstat(c->fd, &st) != 0) return;
    for (i = 0; i < SA_SOCKS_MAX; i++) {
        if (__atomic_load_n(&t->socks[i].valid, __ATOMIC_RELAXED)) continue;
        t->socks[i].fd = c->fd;
        t->socks[i].dev = st.st_dev;
        t->socks[i].ino = st.st_ino;
        __atomic_store_n(&t->socks[i].valid, 1, __ATOMIC_RELEASE);
        c->sock_slot = i;
        return;
    }
}

static void socks_remove(sa_tx *t, sa_conn *c) {
    if (c->sock_slot >= 0) {
        __atomic_store_n(&t->socks[c->sock_slot].valid, 0, __ATOMIC_RELEASE);
        c->sock_slot = -1;
    }
}

/* ---- the pool of call slots -------------------------------------------------------------------------------------------------- */

static void slot_destroy(sa_tx *t, sa_txcall *k) {
    if (k->aprev) k->aprev->anext = k->anext; else t->slots = k->anext;
    if (k->anext) k->anext->aprev = k->aprev;
    pthread_cond_destroy(&k->cv);
    sa_free(k->req);
    sa_free(k->resp);
    sa_free(k);
}

static sa_txcall *slot_new(sa_tx *t) {                    /* mu held */
    pthread_condattr_t ca;
    sa_txcall *k = (sa_txcall *)sa_malloc(sizeof *k);
    if (!k) return NULL;
    memset(k, 0, sizeof *k);
    k->req = (uint8_t *)sa_malloc(SA_SLOT_BUF);
    k->resp = (uint8_t *)sa_malloc(SA_SLOT_BUF);
    if (!k->req || !k->resp) {
        sa_free(k->req);
        sa_free(k->resp);
        sa_free(k);
        return NULL;
    }
    k->req_cap = SA_SLOT_BUF;
    k->resp_cap = SA_SLOT_BUF;
    pthread_condattr_init(&ca);
    pthread_condattr_setclock(&ca, CLOCK_MONOTONIC);
    if (pthread_cond_init(&k->cv, &ca) != 0) {
        pthread_condattr_destroy(&ca);
        sa_free(k->req);
        sa_free(k->resp);
        sa_free(k);
        return NULL;
    }
    pthread_condattr_destroy(&ca);
    k->t = t;
    k->anext = t->slots;
    if (t->slots) t->slots->aprev = k;
    t->slots = k;
    return k;
}

static sa_txcall *slot_get(sa_tx *t) {                    /* mu held */
    sa_txcall *k = t->free_slots;
    if (k) {
        t->free_slots = k->fnext;
        t->nfree--;
        k->fnext = NULL;
    } else {
        k = slot_new(t);
        if (!k) return NULL;
    }
    k->tstate = TC_NEW;
    k->conn = NULL;
    k->msg_len = 0;
    return k;
}

static void slot_put(sa_tx *t, sa_txcall *k) {            /* mu held */
    if (k->req_cap > SA_SLOT_KEEP) {
        uint8_t *p = (uint8_t *)sa_realloc(k->req, SA_SLOT_BUF);
        if (p) { k->req = p; k->req_cap = SA_SLOT_BUF; }
    }
    if (k->resp_cap > SA_SLOT_KEEP) {
        uint8_t *p = (uint8_t *)sa_realloc(k->resp, SA_SLOT_BUF);
        if (p) { k->resp = p; k->resp_cap = SA_SLOT_BUF; }
    }
    k->s.resp_len = 0;
    if (t->nfree < SA_POOL_MAX) {
        k->fnext = t->free_slots;
        t->free_slots = k;
        t->nfree++;
    } else {
        slot_destroy(t, k);
    }
}

sa_txcall *sa_tx_begin(sa_tx *t) {
    sa_txcall *k;
    if (!t || sa_tx_foreign(t)) return NULL;
    tx_lock(t);
    k = slot_get(t);
    tx_unlock(t);
    return k;
}

uint8_t *sa_tx_reserve(sa_txcall *k, uint32_t msg_len) {
    size_t need = (size_t)SA_H2_HEADROOM + msg_len;
    if (!k || msg_len > SA_MAX_MESSAGE) return NULL;
    if (need > k->req_cap) {
        size_t cap = (need + 4095u) & ~(size_t)4095u;
        uint8_t *p = (uint8_t *)sa_realloc(k->req, cap);
        if (!p) return NULL;
        k->req = p;
        k->req_cap = (uint32_t)cap;
    }
    k->msg_len = msg_len;
    return k->req + SA_H2_HEADROOM;
}

void sa_tx_end(sa_tx *t, sa_txcall *k) {
    if (!t || !k) return;
    tx_lock(t);
#ifdef SIMACCEL_TESTING
    if (k->tstate == TC_SUBMITTED) violation(t, k->conn, "I7: a slot goes back to the pool while the engine still holds its call");
#endif
    slot_put(t, k);
    tx_unlock(t);
}

/* ---- connections ------------------------------------------------------------------------------------------------------------- */

static void on_done(void *ctx, sa_h2_stream *s);

/* All the memory of a connection, and the engine; no descriptor yet. */
static sa_conn *conn_new(sa_tx *t) {
    sa_conn *c = (sa_conn *)sa_malloc(sizeof *c);
    if (!c) return NULL;
    memset(c, 0, sizeof *c);
    c->t = t;
    c->fd = -1;
    c->efd = -1;
    c->sock_slot = -1;
    c->rbuf = (uint8_t *)sa_malloc(SA_RBUF_SIZE);
    if (!c->rbuf) {
        sa_free(c);
        return NULL;
    }
    c->h2 = sa_h2_new(on_done, c);
    if (!c->h2) {
        sa_free(c->rbuf);
        sa_free(c);
        return NULL;
    }
    return c;
}

static void conn_destroy(sa_tx *t, sa_conn *c) {          /* c is not in t->conns */
#ifdef SIMACCEL_TESTING
    if (c->h2) {
        const sa_h2_counters *g = sa_h2_counters_of(c->h2);
        t->eng.frames_in += g->frames_in;
        t->eng.frames_out += g->frames_out;
        t->eng.bytes_in += g->bytes_in;
        t->eng.bytes_out += g->bytes_out;
        t->eng.late_frames += g->late_frames;
        t->eng.refused += g->refused;
    }
#endif
    sa_h2_free(c->h2);
    socks_remove(t, c);                                    /* I14: first clear the entry, then close the descriptor */
    if (c->fd >= 0) (void)sa_sys_close(c->fd);
    if (c->efd >= 0) (void)sa_sys_close(c->efd);
    sa_free(c->rbuf);
    sa_free(c);
}

static void conn_publish(sa_tx *t, sa_conn *c) {
    c->next = t->conns;
    t->conns = c;
}

static void close_conn(sa_tx *t, sa_conn *c) {            /* c is in t->conns */
    sa_conn **pp;
    for (pp = &t->conns; *pp; pp = &(*pp)->next) {
        if (*pp == c) {
            *pp = c->next;
            break;
        }
    }
    if (t->cur == c) t->cur = NULL;
    conn_destroy(t, c);
#ifdef SIMACCEL_TESTING
    socks_check(t, "close of a connection");
#endif
}

/* A connection that the engine has declared unusable is no longer the current one; one that nobody uses any more is closed (I9). */
static void conn_gc(sa_tx *t, sa_conn *c) {
    if (t->cur == c && sa_h2_state(c->h2) != SA_H2_OPEN) t->cur = NULL;
    if (c->refs == 0 && t->cur != c) close_conn(t, c);
}

/* ---- the engine's side of a call --------------------------------------------------------------------------------------------- */

static void on_done(void *ctx, sa_h2_stream *s) {
    sa_conn *c = (sa_conn *)ctx;
    sa_txcall *k = (sa_txcall *)((char *)s - offsetof(sa_txcall, s));
    k->tstate = TC_DONE;
    if (c->leader != k) {                                  /* the leader does not wait on its condition variable; the others do */
        pthread_cond_signal(&k->cv);
        CTR(c->t, cond_signal);
    }
}

static void stream_init(sa_txcall *k) {
    memset(&k->s, 0, sizeof k->s);
    k->s.rpc = k->rpc;
    k->s.prio = rpc_prio(k->rpc);
    k->s.deadline_ns = k->deadline_ns;
    k->s.req = k->req;
    k->s.msg_len = k->msg_len;
    k->s.resp = &k->resp;
    k->s.resp_cap = &k->resp_cap;
    k->s.http_status = -1;
    k->s.grpc_status = -1;
    k->tstate = TC_NEW;
#ifdef SIMACCEL_TESTING
    k->abandon_at_ns = UINT64_MAX;
#endif
}

/* Hands the call to the engine and lists it on the connection: -1 if the engine is no longer open for new streams. */
static int attach(sa_conn *c, sa_txcall *k) {
    stream_init(k);
    if (sa_h2_submit(c->h2, &k->s) != 0) return -1;
    H2_CHECK(c, "submit");
    k->conn = c;
    k->tstate = TC_SUBMITTED;
    c->refs++;
    k->wprev = c->ctail;
    k->wnext = NULL;
    if (c->ctail) c->ctail->wnext = k; else c->chead = k;
    c->ctail = k;
    return 0;
}

static void detach(sa_conn *c, sa_txcall *k) {
    if (k->wprev) k->wprev->wnext = k->wnext; else c->chead = k->wnext;
    if (k->wnext) k->wnext->wprev = k->wprev; else c->ctail = k->wprev;
    k->wprev = k->wnext = NULL;
    k->conn = NULL;
    c->refs--;
}

/* ---- waking the leader (I11) ------------------------------------------------------------------------------------------------- */

/* A transition that a thread other than the leader makes under the lock, and that the leader has to see (its call became done, the
   connection died or began to drain, the socket needs POLLOUT), is followed by this: one write to the eventfd while the leader is in
   ppoll. The leader re-reads all the state after it gets the lock back, so a wake-up is never needed for anything else. */
static void wake_leader(sa_conn *c) {
    uint64_t one = 1;
    ssize_t r;
    if (!c->polling) return;
    CTR(c->t, wake_leader);
    if (c->wake_pending) return;
    r = sa_sys_write(c->efd, &one, sizeof one);
    (void)r;
    c->wake_pending = 1;
    CTR(c->t, efd_write);
}

static void drain_efd(sa_conn *c) {
    uint64_t v;
    ssize_t r = sa_sys_read(c->efd, &v, sizeof v);
    (void)r;
    c->wake_pending = 0;
}

/* ---- reading, writing, losing a connection ----------------------------------------------------------------------------------- */

/* The socket is gone or unusable: every stream ends (not sent, or lost), the connection is no longer the current one, and the
   leader, if it is polling, is woken. */
static void conn_lost(sa_conn *c, const char *why) {
    sa_tx *t = c->t;
    sa_h2_fail_all(c->h2, why);
    H2_CHECK(c, "fail_all");
    if (t->cur == c) t->cur = NULL;
    wake_leader(c);
}

/* True if buf[0..n) begins with a whole HTTP/2 frame (9 bytes of header and the payload that the header announces). */
static int frame_complete(const uint8_t *buf, size_t n) {
    size_t len;
    if (n < 9) return 0;
    len = ((size_t)buf[0] << 16) | ((size_t)buf[1] << 8) | (size_t)buf[2];
    return n - 9 >= len;
}

/* One non-blocking read, fed to the engine. 1: bytes arrived; 0: nothing to read; -1: the connection ended or failed, `why` says how. */
static int rx_once(sa_conn *c, char *why, size_t whycap) {
    sa_tx *t = c->t;
    size_t room = SA_RBUF_SIZE - c->rlen, used;
    ssize_t r;
    char nb[16];
#ifdef SIMACCEL_TESTING
    if (t->read_max > 0 && t->read_max < room) room = (size_t)t->read_max;
#endif
    if (room == 0) {
        snprintf(why, whycap, "internal error: read buffer full");
#ifdef SIMACCEL_TESTING
        violation(t, c, "the read buffer is full and the engine consumes nothing");
#endif
        return -1;
    }
    for (;;) {
        r = sa_sys_recv(c->fd, c->rbuf + c->rlen, room);
        CTR(t, recv);
        if (r >= 0 || errno != EINTR) break;
    }
    if (r < 0) {
        int err = errno;
        if (err == EAGAIN || err == EWOULDBLOCK) return 0;
        snprintf(why, whycap, "recv: %s", sa_errno_name(err, nb));
        return -1;
    }
    if (r == 0) {
        snprintf(why, whycap, "connection closed by the server");
        return -1;
    }
    c->rlen += (size_t)r;
    c->last_rx_ns = sa_now_ns();
    do {                                                   /* the engine takes whole frames; a second round only if a whole frame is left */
        used = sa_h2_feed(c->h2, c->rbuf, c->rlen);
        H2_CHECK(c, "feed");
        if (used > c->rlen) used = c->rlen;
        if (used > 0 && used < c->rlen) memmove(c->rbuf, c->rbuf + used, c->rlen - used);
        c->rlen -= used;
    } while (used > 0 && frame_complete(c->rbuf, c->rlen) && sa_h2_state(c->h2) != SA_H2_DEAD);
    if (c->rlen >= SA_RBUF_SIZE && sa_h2_state(c->h2) != SA_H2_DEAD) {
        snprintf(why, whycap, "internal error: oversized frame");
#ifdef SIMACCEL_TESTING
        violation(t, c, "a frame larger than the read buffer was not refused by the engine");
#endif
        return -1;
    }
    return 1;
}

static int rx(sa_conn *c) {
    char why[64];
    int r = rx_once(c, why, sizeof why);
    if (r < 0) conn_lost(c, why);
    return r;
}

/* A write failed: the server may have answered and closed before. Whatever it sent is read first, so that a call whose answer is
   already in the socket is not reported lost. */
static void write_failed(sa_conn *c, int err) {
    char why[64], nb[16], scrap[64];
    int i;
    for (i = 0; i < 64; i++) {
        if (sa_h2_state(c->h2) == SA_H2_DEAD) break;
        if (rx_once(c, scrap, sizeof scrap) <= 0) break;
    }
    snprintf(why, sizeof why, "write: %s", sa_errno_name(err, nb));
    conn_lost(c, why);
}

#ifdef SIMACCEL_TESTING
static int trim_iov(struct iovec *iov, int n, size_t limit) {    /* keep the first `limit` bytes; returns the number of entries left */
    int i;
    for (i = 0; i < n; i++) {
        if (iov[i].iov_len >= limit) {
            iov[i].iov_len = limit;
            return i + 1;
        }
        limit -= iov[i].iov_len;
    }
    return n;
}
#endif

/* Writes what the engine has to send, without blocking. Only the bytes that the socket took are committed in the engine; the rest
   stays there (the tail of a frame that was cut, the frames that were not reached) and goes out when the socket is writable. */
static void flush(sa_conn *c) {
    sa_tx *t = c->t;
    struct iovec iov[SA_IOV_LOCAL];
    struct msghdr mh;
    for (;;) {
        size_t nbytes = 0;
        int n = sa_h2_out(c->h2, iov, SA_IOV_LOCAL, &nbytes, sa_now_ns());
        ssize_t w;
        H2_CHECK(c, "out");
        if (n <= 0) {
            c->blocked = 0;
            return;
        }
        if (nbytes == 0) {                                 /* a plan that holds no byte: close it all the same */
            sa_h2_out_done(c->h2, 0);
            c->blocked = 0;
            return;
        }
#ifdef SIMACCEL_TESTING
        if (t->write_max > 0 && t->write_max < nbytes) n = trim_iov(iov, n, (size_t)t->write_max);
#endif
        memset(&mh, 0, sizeof mh);
        mh.msg_iov = iov;
        mh.msg_iovlen = (size_t)n;
#ifdef SIMACCEL_TESTING
        if (t->fail_send_errno != 0) {
            errno = t->fail_send_errno;
            t->fail_send_errno = 0;
            w = -1;
        } else {
            w = sa_sys_sendmsg(c->fd, &mh);
        }
#else
        w = sa_sys_sendmsg(c->fd, &mh);
#endif
        CTR(t, sendmsg);
        if (w < 0) {
            int err = errno;
            if (err == EINTR) continue;
            if (err == EAGAIN || err == EWOULDBLOCK) {
                w = 0;
            } else {
                sa_h2_out_done(c->h2, 0);                  /* every plan is closed before the engine is fed again (reading the socket) */
                H2_CHECK(c, "out_done");
                write_failed(c, err);
                return;
            }
        }
        sa_h2_out_done(c->h2, (size_t)w);
        H2_CHECK(c, "out_done");
        if ((size_t)w < nbytes) {                          /* the socket is full (or the test cut the write): wait for POLLOUT */
            CTR(t, partial_write);
            c->blocked = 1;
            if (!c->poll_out) wake_leader(c);
            return;
        }
    }
}

/* ---- the leader scheme -------------------------------------------------------------------------------------------------------- */

/* The call is given up: the engine forgets it (and sends RST_STREAM if the request had begun), the call is done with a missed
   deadline. Done by the call itself, whether it is the leader or a follower. */
static void abandon(sa_conn *c, sa_txcall *k) {
    sa_h2_cancel(c->h2, &k->s);
    H2_CHECK(c, "cancel");
    k->s.done = SA_H2_DONE_DEADLINE;
    k->tstate = TC_DONE;
    flush(c);
    if (c->leader != k && sa_h2_state(c->h2) != SA_H2_OPEN) wake_leader(c);   /* the engine judged the connection finished */
}

/* Prefer the oldest unfinished Step, then the oldest unfinished call (signalled), or nobody. A no-op unless k is the leader, so
   every exit of a call may call it and the role is handed over exactly once. */
static void hand_over(sa_conn *c, sa_txcall *k) {
    sa_txcall *n;
    if (c->leader != k) return;
    for (n = c->chead; n; n = n->wnext)
        if (n != k && !n->s.done) break;
    /* A Step waits for the device, so it can service short calls without
       repeatedly handing the connection between short-lived callers. */
    if (n) {
        sa_txcall *p;
        for (p = n; p; p = p->wnext)
            if (p != k && !p->s.done && p->rpc == SA_RPC_STEP) { n = p; break; }
    }
    c->leader = n;
    if (n) {
        CTR(c->t, leader_takeover);
        pthread_cond_signal(&n->cv);
        CTR(c->t, cond_signal);
    }
}

#ifdef SIMACCEL_TESTING
static void inject_internal_error(sa_conn *c) {            /* SA_TEST_INJECT_INTERNAL: a follower finds a broken invariant */
    violation(c->t, c, "injected by the test");
}
#endif

/* The call ended in a way the engine did not report: only a defect gets here. */
static void force_complete(sa_conn *c, sa_txcall *k) {
    sa_h2_cancel(c->h2, &k->s);
    k->s.done = SA_H2_DONE_PROTO;
    k->tstate = TC_DONE;
    snprintf(k->s.message, sizeof k->s.message, "internal error: the connection ended without ending the call");
#ifdef SIMACCEL_TESTING
    violation(c->t, c, "a call is not done though its connection is dead");
#endif
}

/* The leader's loop (mu held; returns with mu held, the call done). */
static void lead(sa_conn *c, sa_txcall *k) {
    sa_tx *t = c->t;
    while (!k->s.done) {
        uint64_t now = sa_now_ns(), dl = eff_deadline(k);
        struct pollfd pf[2];
        struct timespec ts;
        int r, perr = 0;
        if (now >= dl) {
            abandon(c, k);
            break;
        }
        pf[0].fd = c->fd;
        pf[0].events = (short)(POLLIN | (c->blocked ? POLLOUT : 0));
        pf[0].revents = 0;
        pf[1].fd = c->efd;
        pf[1].events = POLLIN;
        pf[1].revents = 0;
        ts_from_ns(&ts, dl - now);
        c->polling = 1;
        c->poll_out = c->blocked;
        c->poll_state = sa_h2_state(c->h2);
        TX_CHECK(t, "before ppoll");
        tx_unlock(t);
        r = sa_sys_ppoll(pf, 2, &ts);                      /* I1: the only blocking call, without the lock, by the leader */
        if (r < 0) perr = errno;
        tx_lock(t);
        c->polling = 0;
        CTR(t, ppoll);
        if (r < 0) {
            char why[64], nb[16];
            if (perr == EINTR) continue;                   /* a signal of the host: the time left is computed again at the top */
            snprintf(why, sizeof why, "ppoll: %s", sa_errno_name(perr, nb));
            conn_lost(c, why);
            break;
        }
        if (pf[1].revents & POLLIN) drain_efd(c);
        if (pf[0].revents & ~POLLOUT) (void)rx(c);
        flush(c);
        if (!k->s.done) TX_CHECK(t, "leader loop");        /* a leader whose call is done has not yet handed the role over */
        if (sa_h2_state(c->h2) == SA_H2_DEAD) break;
    }
    if (!k->s.done) force_complete(c, k);
}

/* The call waits for its own end: as the leader when the role is its own, otherwise on its condition variable. Returns with the call
   done and the leader role handed over if it had it. */
static void await_done(sa_conn *c, sa_txcall *k) {
    sa_tx *t = c->t;
    while (!k->s.done) {
        uint64_t dl;
        int r;
        if (!c->leader) c->leader = k;
        if (c->leader == k) {
            lead(c, k);
            continue;
        }
        dl = eff_deadline(k);
        CTR(t, cond_wait);
        r = tx_wait(t, &k->cv, dl);
        if (!k->s.done && c->leader != k && (r == ETIMEDOUT || sa_now_ns() >= dl)) {
            abandon(c, k);
            TX_CHECK(t, "abandon by a follower");
        }
    }
    hand_over(c, k);
    TX_CHECK(t, "end of a call");
}

/* ---- connect, handshake, reconnect -------------------------------------------------------------------------------------------- */

/* The handshake on a new connection that nobody else can see yet: one GetDeviceInfo through the normal machinery, with the calling
   thread as the leader. 0 when the daemon is of a version that this library accepts. */
static sa_status_t handshake(sa_tx *t, sa_conn *c, uint64_t deadline, int reconnect, sa_err *e) {
    sa_txcall *k = slot_get(t);
    sa_status_t st;
    uint8_t *p;
    int from_check = 0;
    if (!k) return sa_err_set(e, SA_ERR_CLIENT, 0, -1, "out of memory");
    p = sa_tx_reserve(k, t->hs_len);
    if (!p) {
        slot_put(t, k);
        return sa_err_set(e, SA_ERR_CLIENT, 0, -1, "out of memory");
    }
    if (t->hs_len) memcpy(p, t->hs_req, t->hs_len);
    k->rpc = SA_RPC_GET_DEVICE_INFO;
    k->deadline_ns = deadline;
    k->msg_len = t->hs_len;
    k->passes = 1;
    k->retried = 1;
    if (attach(c, k) != 0) {
        slot_put(t, k);
        return sa_err_set(e, SA_ERR_UNAVAILABLE, 14, -1, "handshake: the new connection is not usable");
    }
    flush(c);
    await_done(c, k);
    detach(c, k);
    st = sa_map_done(&k->s, sa_now_ns(), e);
    if (st == SA_OK) {
        if (k->s.resp_len < 5) {
            st = sa_err_set(e, SA_ERR_PROTOCOL, 13, -1, "the handshake answer has no message");
        } else if (t->hs_check) {
            st = t->hs_check(k->resp + 5, k->s.resp_len - 5, e);
            from_check = 1;
        }
    }
    slot_put(t, k);
    if (st != SA_OK && !from_check) {                      /* say which step failed, keep the code */
        char saved[SA_MSG_MAX];
        int32_t grpc = e->grpc_code, idx = e->index;
        memcpy(saved, e->message, sizeof saved);
        saved[sizeof saved - 1] = '\0';
        st = sa_err_set(e, st, grpc, idx, "handshake: %s", saved);
    }
    if (st != SA_OK && reconnect && st < 100 && st != SA_ERR_VERSION_MISMATCH) {
        /* an application code of the handshake must not reach a call that has nothing to do with it */
        st = sa_err_set(e, SA_ERR_UNAVAILABLE, 14, -1, "handshake answered with status %d", (int)st);
    }
    return st;
}

/* Connects, makes the connection non-blocking and runs the handshake; mu is held on entry and exit and is released only for the
   blocking connect (and by the handshake's own waits). The caller has t->connecting. On success the connection is published (listed)
   but not made current. */
static sa_status_t establish(sa_tx *t, uint64_t deadline, int reconnect, sa_conn **out, sa_err *e) {
    sa_conn *c;
    struct sockaddr_un addr;
    socklen_t alen;
    size_t plen = strlen(t->path);
    int fd, rc = -1, err = 0;
    uint64_t now;
    char nb[16];
    sa_status_t st;

    *out = NULL;
    c = conn_new(t);
    if (!c) return sa_err_set(e, SA_ERR_CLIENT, 0, -1, "out of memory");
    if (sa_now_ns() >= deadline) {
        conn_destroy(t, c);
        return sa_err_set(e, SA_ERR_DEADLINE_EXCEEDED, 4, -1, "no time left to connect to %s", t->path);
    }
    fd = sa_sys_socket();
    if (fd < 0) {
        err = errno;
        conn_destroy(t, c);
        return sa_err_set(e, SA_ERR_UNAVAILABLE, 14, -1, "socket: %s", sa_errno_name(err, nb));
    }
    c->fd = fd;
    memset(&addr, 0, sizeof addr);
    addr.sun_family = AF_UNIX;
    memcpy(addr.sun_path, t->path, plen);
    alen = (socklen_t)(offsetof(struct sockaddr_un, sun_path) + plen + 1);

    tx_unlock(t);                                          /* I1: the blocking connect, by the holder of t->connecting, without the lock */
    for (;;) {
        now = sa_now_ns();
        if (now >= deadline) {
            rc = -1;
            err = EAGAIN;
            break;
        }
        if (sa_sys_set_sndtimeo(fd, deadline - now) != 0) {
            rc = -1;
            err = errno;
            break;
        }
        rc = sa_sys_connect(fd, &addr, alen);
        if (rc == 0) break;
        err = errno;
        if (err != EINTR) break;
    }
    tx_lock(t);
    CTR(t, connect);
    if (rc != 0) {
        conn_destroy(t, c);
        if (err == EAGAIN || err == EWOULDBLOCK)           /* no room in the backlog of the server for the whole time we may wait */
            return sa_err_set(e, SA_ERR_DEADLINE_EXCEEDED, 4, -1, "connect %s: the server did not accept within the time allowed", t->path);
        return sa_err_set(e, SA_ERR_UNAVAILABLE, 14, -1, "connect %s: %s", t->path, sa_errno_name(err, nb));
    }
    (void)sa_sys_clear_sndtimeo(fd);
    if (sa_sys_set_nonblock(fd) != 0) {
        err = errno;
        conn_destroy(t, c);
        return sa_err_set(e, SA_ERR_UNAVAILABLE, 14, -1, "fcntl: %s", sa_errno_name(err, nb));
    }
    c->efd = sa_sys_eventfd();
    if (c->efd < 0) {
        err = errno;
        conn_destroy(t, c);
        return sa_err_set(e, SA_ERR_UNAVAILABLE, 14, -1, "eventfd: %s", sa_errno_name(err, nb));
    }
    socks_add(t, c);
    c->last_rx_ns = sa_now_ns();
    st = handshake(t, c, deadline, reconnect, e);
    if (st != SA_OK) {
        conn_destroy(t, c);
        return st;
    }
    c->last_rx_ns = sa_now_ns();
    conn_publish(t, c);
#ifdef SIMACCEL_TESTING
    socks_check(t, "new connection");
#endif
    *out = c;
    return SA_OK;
}

/* The connection that a call is to use: the current one if it is open, else a new one made by this thread (or by the thread that is
   already making one; then the result of that attempt is taken over). Returns NULL with *e filled. mu is held on entry and exit and
   may be released inside. */
static sa_conn *usable_conn(sa_tx *t, sa_txcall *k, sa_err *e) {
    for (;;) {
        sa_conn *c = t->cur, *nc = NULL;
        uint64_t now, lim, dl, gen;
        int short_dl;
        sa_status_t st;
        if (c) {
            if (sa_h2_state(c->h2) == SA_H2_OPEN) return c;
            conn_gc(t, c);
        }
        now = sa_now_ns();
        if (now >= k->deadline_ns) {
            sa_err_set(e, SA_ERR_DEADLINE_EXCEEDED, 4, -1, "deadline passed while waiting for a connection");
            return NULL;
        }
        if (t->connecting) {                               /* I10: someone is connecting; wait for that attempt */
            gen = t->conn_gen;
            while (t->connecting && sa_now_ns() < k->deadline_ns) (void)tx_wait(t, &t->conn_cv, k->deadline_ns);
            if (t->connecting) {
                sa_err_set(e, SA_ERR_DEADLINE_EXCEEDED, 4, -1, "deadline passed while another call was connecting");
                return NULL;
            }
            if (t->cur) continue;                          /* it worked (the loop checks that the connection is still open) */
            if (t->fail.gen == gen && !(t->fail.err.code == SA_ERR_DEADLINE_EXCEEDED && t->fail.short_deadline)) {
                *e = t->fail.err;                          /* the attempt we waited for failed: its failure is ours */
                CTR(t, conn_fail_shared);
                return NULL;
            }
            continue;                                      /* the attempt timed out on its initiator's own short deadline: try ourselves */
        }
        t->connecting = 1;
        gen = ++t->conn_gen;
        lim = now + (uint64_t)t->connect_timeout_ms * 1000000ull;
        short_dl = k->deadline_ns < lim;                   /* the initiator's own deadline is the earlier one */
        dl = short_dl ? k->deadline_ns : lim;
        st = establish(t, dl, 1, &nc, e);
        t->connecting = 0;
        if (st == SA_OK) {
            t->cur = nc;
            if (t->had_conn) CTR(t, reconnect);
            t->had_conn = 1;
        } else {
            t->fail.gen = gen;
            t->fail.short_deadline = short_dl;
            t->fail.err = *e;
        }
        pthread_cond_broadcast(&t->conn_cv);
        if (st != SA_OK) return NULL;
        return nc;
    }
}

/* ---- the fork guard ----------------------------------------------------------------------------------------------------------- */

static int guard_init(sa_tx *t) {
    void *p = sa_sys_mmap_page();
    if (p == MAP_FAILED) return -1;
    t->guard = (volatile uint64_t *)p;
    t->guard_wipes = sa_sys_madvise_wipe(p) == 0;
    if (!t->guard_wipes) {                                  /* a kernel without MADV_WIPEONFORK: compare the pid instead */
        t->pid = sa_sys_getpid();
        t->use_getpid = 1;
    }
    *t->guard = SA_GUARD_MAGIC;
    return 0;
}

int sa_tx_foreign(const sa_tx *t) {
    if (!t) return 0;
    if (__atomic_load_n(&t->use_getpid, __ATOMIC_ACQUIRE)) return sa_sys_getpid() != t->pid;
    return *t->guard != SA_GUARD_MAGIC;
}

/* ---- open, close -------------------------------------------------------------------------------------------------------------- */

static void tx_destroy(sa_tx *t) {
    while (t->conns) close_conn(t, t->conns);
    while (t->slots) slot_destroy(t, t->slots);
    pthread_cond_destroy(&t->conn_cv);
    pthread_mutex_destroy(&t->mu);
    sa_free(t->hs_req);
    if (t->guard) (void)sa_sys_munmap((void *)t->guard);
    sa_free(t);
}

sa_status_t sa_tx_open(const sa_tx_opts *o, sa_tx **out, sa_err *e) {
    sa_tx *t;
    sa_conn *c = NULL;
    sa_status_t st;
    pthread_condattr_t ca;
    uint64_t deadline;
    sa_err local;

    if (out) *out = NULL;
    if (!e) e = &local;
    if (!o || !out || !memchr(o->path, '\0', sizeof o->path) || o->path[0] == '\0' || (o->hs_len > 0 && !o->hs_req))
        return sa_err_set(e, SA_ERR_CLIENT, 0, -1, "bad options for the transport");
    t = (sa_tx *)sa_malloc(sizeof *t);
    if (!t) return sa_err_set(e, SA_ERR_CLIENT, 0, -1, "out of memory");
    memset(t, 0, sizeof *t);
    memcpy(t->path, o->path, sizeof t->path);
    t->connect_timeout_ms = o->connect_timeout_ms;
    t->hs_len = o->hs_len;
    t->hs_check = o->hs_check;
    if (o->hs_len > 0) {
        t->hs_req = (uint8_t *)sa_malloc(o->hs_len);
        if (!t->hs_req) {
            sa_free(t);
            return sa_err_set(e, SA_ERR_CLIENT, 0, -1, "out of memory");
        }
        memcpy(t->hs_req, o->hs_req, o->hs_len);
    }
    pthread_condattr_init(&ca);
    pthread_condattr_setclock(&ca, CLOCK_MONOTONIC);
    pthread_mutex_init(&t->mu, NULL);
    if (pthread_cond_init(&t->conn_cv, &ca) != 0) {
        pthread_condattr_destroy(&ca);
        pthread_mutex_destroy(&t->mu);
        sa_free(t->hs_req);
        sa_free(t);
        return sa_err_set(e, SA_ERR_CLIENT, 0, -1, "out of memory");
    }
    pthread_condattr_destroy(&ca);
    if (guard_init(t) != 0) {
        t->guard = NULL;
        tx_destroy(t);
        return sa_err_set(e, SA_ERR_CLIENT, 0, -1, "out of memory");
    }

    deadline = sa_now_ns() + (uint64_t)o->connect_timeout_ms * 1000000ull;
    tx_lock(t);
    t->connecting = 1;
    t->conn_gen = 1;
    st = establish(t, deadline, 0, &c, e);
    t->connecting = 0;
    if (st == SA_OK) {
        t->cur = c;
        t->had_conn = 1;
    }
    tx_unlock(t);
    if (st != SA_OK) {
        tx_destroy(t);
        return st;
    }
    *out = t;
    return SA_OK;
}

static void foreign_close(sa_tx *t) {
    /* A child of a fork: no lock (another thread of the parent may have held it), no shutdown (the descriptors are shared with the
       parent), and no walk through the connections (a thread of the parent may have been changing the list when the fork came). The
       table of sockets has what is needed: close the descriptors that are still the sockets of the entry, by device and inode. */
    struct stat st;
    int i;
    for (i = 0; i < SA_SOCKS_MAX; i++) {
        if (!__atomic_load_n(&t->socks[i].valid, __ATOMIC_ACQUIRE)) continue;
        if (sa_sys_fstat(t->socks[i].fd, &st) == 0 && S_ISSOCK(st.st_mode) && st.st_dev == t->socks[i].dev &&
            st.st_ino == t->socks[i].ino)
            (void)sa_sys_close(t->socks[i].fd);
    }
    if (t->guard) (void)sa_sys_munmap((void *)t->guard);
    sa_free(t);
}

void sa_tx_close(sa_tx *t) {
    if (!t) return;
    if (sa_tx_foreign(t)) {
        foreign_close(t);
        return;
    }
    tx_lock(t);
    t->cur = NULL;
    while (t->conns) close_conn(t, t->conns);
    tx_unlock(t);
    tx_destroy(t);
}

/* ---- the call ----------------------------------------------------------------------------------------------------------------- */

sa_status_t sa_tx_call(sa_tx *t, sa_txcall *k, sa_rpc rpc, uint32_t msg_len, uint64_t deadline_ns, const uint8_t **msg,
                       uint32_t *msg_n, sa_err *e) {
    sa_err local;
    sa_conn *c;
    sa_status_t st;

    if (msg) *msg = NULL;
    if (msg_n) *msg_n = 0;
    if (!e) e = &local;
    if (!t || !k || (unsigned)rpc >= (unsigned)SA_RPC_COUNT || msg_len > SA_MAX_MESSAGE ||
        (size_t)msg_len + SA_H2_HEADROOM > k->req_cap)
        return SA_INTERNAL_ERROR(e, "sa_tx_call arguments");
    if (sa_tx_foreign(t)) return sa_err_set(e, SA_ERR_CLIENT, 0, -1, "client of the parent process used after fork");
    k->rpc = rpc;
    k->msg_len = msg_len;
    k->deadline_ns = deadline_ns;
    k->passes = 0;
    k->retried = 0;

    tx_lock(t);
    CTR(t, calls);
again:
    if (++k->passes > SA_PASSES_MAX) {                     /* I10: a server that closes every connection at once must not keep us here */
        CTR(t, passes_exceeded);
        tx_unlock(t);
        return sa_err_set(e, SA_ERR_UNAVAILABLE, 14, -1, "connection keeps closing");
    }
    if (sa_now_ns() >= k->deadline_ns) {
        tx_unlock(t);
        return sa_err_set(e, SA_ERR_DEADLINE_EXCEEDED, 4, -1, "deadline passed before the call was sent");
    }
    c = usable_conn(t, k, e);
    if (!c) {
        tx_unlock(t);
        return e->code;
    }
    if (!c->leader && sa_now_ns() - c->last_rx_ns >= SA_PREREAD_NS) {
        /* The connection has been quiet: read what the server sent meanwhile (a keep-alive PING, GOAWAY, the end of the file) before
           a request goes out on it. A hot loop never gets here. */
        c->last_rx_ns = sa_now_ns();
        (void)rx(c);
        if (sa_h2_state(c->h2) != SA_H2_OPEN) {
            conn_gc(t, c);
            goto again;
        }
    }
    if (attach(c, k) != 0) {
        conn_gc(t, c);
        goto again;
    }
    flush(c);
    if (!c->leader) c->leader = k;                          /* nobody leads this connection: this call does */
#ifdef SIMACCEL_TESTING
    if (t->abandon_after_ns != 0) k->abandon_at_ns = sa_now_ns() + t->abandon_after_ns;
    if (t->inject_internal && c->leader != k) {
        t->inject_internal = 0;
        inject_internal_error(c);
    }
#endif
    if (!k->s.done || c->leader != k) TX_CHECK(t, "submit");
    await_done(c, k);
    detach(c, k);
    conn_gc(t, c);
    if (k->s.done == SA_H2_DONE_NOT_SENT && !k->retried) {  /* not a byte of the request was written: one more try on a new connection */
        k->retried = 1;
        CTR(t, retry_not_sent);
        goto again;
    }
    if (k->s.done == SA_H2_DONE_REFUSED) CTR(t, refused);
    tx_unlock(t);

    st = sa_map_done(&k->s, sa_now_ns(), e);
    if (st == SA_OK) {
        if (k->s.resp_len < 5) return sa_err_set(e, SA_ERR_PROTOCOL, 13, -1, "the response has no message");
        if (msg) *msg = k->resp + 5;
        if (msg_n) *msg_n = k->s.resp_len - 5;
    }
    return st;
}

/* ---- the test library's views ------------------------------------------------------------------------------------------------- */

#ifdef SIMACCEL_TESTING
void sa_tx_fault(sa_tx *t, int32_t what, int64_t arg) {
    if (!t) return;
    if (what == SA_TEST_FORCE_GETPID) {
        t->pid = sa_sys_getpid();
        __atomic_store_n(&t->use_getpid, (arg != 0 || !t->guard_wipes) ? 1 : 0, __ATOMIC_RELEASE);
        return;
    }
    if (sa_tx_foreign(t)) return;
    tx_lock(t);
    switch (what) {
    case SA_TEST_WRITE_MAX: t->write_max = arg > 0 ? (uint64_t)arg : 0; break;
    case SA_TEST_READ_MAX: t->read_max = arg > 0 ? (uint64_t)arg : 0; break;
    case SA_TEST_FAIL_NEXT_SEND: t->fail_send_errno = (int)arg; break;
    case SA_TEST_SET_NEXT_STREAM_ID: if (t->cur) sa_h2_test_set_next_id(t->cur->h2, (uint32_t)arg); break;
    case SA_TEST_ABANDON_AFTER_NS: t->abandon_after_ns = arg > 0 ? (uint64_t)arg : 0; break;
    case SA_TEST_INJECT_INTERNAL: t->inject_internal = arg != 0; break;
    default: break;                                        /* FAIL_ALLOC_AT and FAIL_SYSCALL are per thread: sa_test_fault sets them itself */
    }
    tx_unlock(t);
}

void sa_tx_counters(const sa_tx *tc, struct sa_test_counters *out) {
    sa_tx *t = (sa_tx *)tc;                                /* the lock is not part of the logical state */
    sa_conn *c;
    sa_h2_counters sum;
    if (!out) return;
    memset(out, 0, sizeof *out);
    if (!t || sa_tx_foreign(t)) return;
    tx_lock(t);
    *out = t->ctr;
    sum = t->eng;
    for (c = t->conns; c; c = c->next) {
        const sa_h2_counters *g = sa_h2_counters_of(c->h2);
        sum.frames_in += g->frames_in;
        sum.frames_out += g->frames_out;
        sum.bytes_in += g->bytes_in;
        sum.bytes_out += g->bytes_out;
        sum.late_frames += g->late_frames;
        sum.refused += g->refused;
    }
    out->frames_in = sum.frames_in;
    out->frames_out = sum.frames_out;
    out->bytes_in = sum.bytes_in;
    out->bytes_out = sum.bytes_out;
    out->late_frames = sum.late_frames;
    out->internal_error = 0;                               /* the whole process counts these: sa_test_counters_get fills it */
    tx_unlock(t);
}

const char *sa_tx_test_violation(const sa_tx *t) { return t ? t->violation : ""; }
#endif
