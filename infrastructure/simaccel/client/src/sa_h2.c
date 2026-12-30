/* sa_h2.c - the HTTP/2 client engine of libsimaccel.so (see sa_h2.h): frames, per-stream state, two-level flow control, SETTINGS, PING,
 * GOAWAY, RST_STREAM and the gRPC message framing. Sans-I/O: no system call, no thread, no lock and no clock (the time is an argument);
 * the tests and the fuzz drivers feed it bytes. Called inside the client lock, not reentrant: the done callback must not call back.
 *
 * What the code below keeps true (the numbers name the invariants of the client, I1 ... I14):
 *
 *  - A stream is PENDING (submitted, no stream id) or OPEN (its HEADERS have been written, at least in part: it has an id). A PENDING
 *    stream waits in one of two FIFO queues (prio first) until the peer's MAX_CONCURRENT_STREAMS has room; two slots are reserved for
 *    the prio RPCs (I13). The ids are given in sa_h2_out_done, in the order of the bytes on the wire, so they increase strictly (I5).
 *  - sa_h2_out plans the next write without changing the committed state; sa_h2_out_done commits the written prefix of that plan. What
 *    was half written is copied to the tail buffer, which is always the first thing of the next plan (I6). Nothing else may be called
 *    between the two.
 *  - After the done callback of a stream, after sa_h2_cancel and after fail_all the engine holds no pointer into the stream or its
 *    buffers (I4). A frame that arrives for a stream id at or below max_committed that the stream table does not know belongs to a
 *    closed or abandoned stream: it is accounted and dropped, never an error (I12). Only an id above max_committed is idle.
 *  - A connection error makes the state DEAD, completes every stream, queues one GOAWAY and swallows everything that is fed afterwards.
 *
 * The request of a stream is "prefix + message" (the 5 bytes of the gRPC message prefix, then msg_len bytes). The prefix is written
 * by sa_h2_submit into the last 5 bytes of the headroom of the request buffer; the HEADERS frame and the header of the first DATA
 * frame are written, at each sa_h2_out, right before it. So the usual request is one iovec: HEADERS, DATA header, prefix, message. */
#include "sa_h2.h"

#include <string.h>

#include "sa_hpack.h"

/* ---- constants ------------------------------------------------------------------------------------------------------------------ */

enum { FT_DATA = 0, FT_HEADERS = 1, FT_PRIORITY = 2, FT_RST_STREAM = 3, FT_SETTINGS = 4, FT_PUSH_PROMISE = 5, FT_PING = 6,
       FT_GOAWAY = 7, FT_WINDOW_UPDATE = 8, FT_CONTINUATION = 9 };
enum { FL_END_STREAM = 0x01, FL_ACK = 0x01, FL_END_HEADERS = 0x04, FL_PADDED = 0x08, FL_PRIORITY = 0x20 };
enum { E_NO_ERROR = 0, E_PROTOCOL = 1, E_INTERNAL = 2, E_FLOW_CONTROL = 3, E_FRAME_SIZE = 6, E_REFUSED_STREAM = 7, E_CANCEL = 8,
       E_COMPRESSION = 9, E_ENHANCE_YOUR_CALM = 11 };
enum { S_HEADER_TABLE_SIZE = 1, S_ENABLE_PUSH = 2, S_MAX_CONCURRENT_STREAMS = 3, S_INITIAL_WINDOW_SIZE = 4, S_MAX_FRAME_SIZE = 5,
       S_MAX_HEADER_LIST_SIZE = 6 };

#define FRAME_HDR          9u
#define MAX_FRAME          16384u          /* the largest payload in both directions: the default SETTINGS_MAX_FRAME_SIZE, never raised */
#define BODY_PREFIX        5u              /* the gRPC message prefix: compression flag and big-endian length */
#define HDR_BLOCK_MAX      65536u          /* a header block above this is skipped, its stream fails */
#define RECV_STREAM_WIN    8388608u        /* the INITIAL_WINDOW_SIZE we announce: above the largest message, so no stream-level update */
#define RECV_CONN_WIN      16777216        /* the connection window after the opening WINDOW_UPDATE: 65535 + 16711681 */
#define RECV_REFILL        4194304u        /* the connection window is refilled whenever this much has been consumed */
#define MAX_OPEN           1024u           /* the most streams open at a time, whatever the peer allows */
#define MAX_WINDOW         0x7FFFFFFFLL
#define TAIL_CAP           (FRAME_HDR + MAX_FRAME)
#define CTRL_INIT          1024u
#define CTRL_MAX           65536u          /* queued control frames above this: the peer floods us */
#define PLAN_ITEMS         128
#define PLAN_HDRS          64
#define PLAN_SENDERS       64
#define PLAN_IOV           128
#define DEFAULT_MAX_STREAMS 100u           /* until the server says (RFC 9113 section 6.5.2 advises 100) */
#define ROTATE_AT          (1u << 30)      /* the connection drains once the next stream id reaches this (IOP-11) */
#define HB_INIT            512u

enum { ST_NONE = 0, ST_PENDING = 1, ST_OPEN = 2, ST_MASK = 0xFF, ST_REQ_DONE = 0x100 };   /* p.st: the state, and the flag that END_STREAM was written */
#define RX_BLOCKS(s)  ((s)->p.nhdr & 3u)                  /* p.nhdr: the header blocks received (0..2) and, above, the DATA bytes received */
#define RX_BYTES(s)   ((s)->p.nhdr >> 2)

enum { PI_TAIL, PI_CTRL, PI_NEW, PI_DATA };
enum { BUG_ID = 1, BUG_I13 = 2, BUG_TAIL = 4 };

/* ---- the engine ------------------------------------------------------------------------------------------------------------------- */

typedef struct plan_item {
    uint8_t kind, fin;
    sa_h2_stream *s;
    uint32_t id;        /* PI_NEW: the stream id this item will get */
    uint32_t hlen;      /* PI_NEW: bytes of the HEADERS frame (header and block) */
    uint32_t dlen;      /* payload bytes of the DATA frame of the item (PI_NEW: 0 = none) */
    uint32_t off;       /* PI_DATA: where in "prefix + message" the payload starts */
    uint32_t hidx;      /* PI_DATA: the header of the frame is phdr[hidx] */
    size_t len;         /* PI_TAIL, PI_CTRL: bytes */
} plan_item;

typedef struct sender {   /* a stream that has request bytes to send, with the window as the plan sees it */
    sa_h2_stream *s;
    uint64_t off, total;
    int64_t swin;
    uint32_t id;
} sender;

typedef struct hctx {     /* the state of the check of one response header block */
    sa_h2_stream *s;
    int trailers, seen_status, seen_regular;
    const char *err;
} hctx;

struct sa_h2 {
    sa_h2_done_fn done_cb;
    void *done_ctx;
    int state;
    /* what the peer allows */
    uint32_t peer_max_streams;
    int64_t peer_iw;                    /* INITIAL_WINDOW_SIZE of the peer: the send window of a new stream */
    int64_t cwin;                       /* the connection send window */
    /* streams */
    uint32_t next_id, max_committed;
    sa_h2_stream *open[MAX_OPEN];       /* sorted by id */
    uint32_t n_open, n_open_reg;        /* all open streams, and those that are not prio */
    sa_h2_stream *pq_head[2], *pq_tail[2];   /* [0] prio, [1] the others */
    uint32_t n_pend[2];
    uint32_t n_active;
    /* what we allow the peer */
    int64_t rwin;                       /* the room left in the connection window we gave the peer */
    uint32_t rconsumed;                 /* consumed since the last WINDOW_UPDATE we sent */
    int goaway_seen;
    uint32_t goaway_last;
    /* the header block that is being received */
    uint32_t cont_sid;                  /* != 0: a HEADERS without END_HEADERS is waiting for its CONTINUATION frames */
    uint8_t *hb;
    size_t hb_len, hb_cap;
    int hb_store, hb_end_stream;
    const char *hb_fail;
    /* output */
    uint8_t *ctrl;                      /* control frames to send (the connection preface first) */
    size_t ctrl_len, ctrl_off, ctrl_cap;
    int ctrl_fail;
    size_t tail_len, tail_off;
    uint8_t tail[TAIL_CAP];
    plan_item plan[PLAN_ITEMS];
    int plan_n;
    size_t plan_total;
    uint8_t phdr[PLAN_HDRS][FRAME_HDR];
    int phdr_n;
    sender snd[PLAN_SENDERS];
    unsigned bugs;
    sa_h2_counters ctr;
    hctx hc;
    uint8_t scratch[2 * SA_HPACK_STR_MAX];
};

/* ---- small helpers ---------------------------------------------------------------------------------------------------------------- */

static uint32_t rd24(const uint8_t *p) { return ((uint32_t)p[0] << 16) | ((uint32_t)p[1] << 8) | (uint32_t)p[2]; }
static uint32_t rd32(const uint8_t *p) {
    return ((uint32_t)p[0] << 24) | ((uint32_t)p[1] << 16) | ((uint32_t)p[2] << 8) | (uint32_t)p[3];
}
static void wr32(uint8_t *p, uint32_t v) {
    p[0] = (uint8_t)(v >> 24);
    p[1] = (uint8_t)(v >> 16);
    p[2] = (uint8_t)(v >> 8);
    p[3] = (uint8_t)v;
}
static void frame_header(uint8_t *p, uint32_t len, unsigned type, unsigned flags, uint32_t sid) {
    p[0] = (uint8_t)(len >> 16);
    p[1] = (uint8_t)(len >> 8);
    p[2] = (uint8_t)len;
    p[3] = (uint8_t)type;
    p[4] = (uint8_t)flags;
    wr32(p + 5, sid);
}
static uint64_t body_total(const sa_h2_stream *s) { return (uint64_t)BODY_PREFIX + (uint64_t)s->msg_len; }

/* ---- streams: the queues, the table of open streams, the limits ----------------------------------------------------------------- */

static unsigned qclass(const sa_h2_stream *s) { return s->prio != 0 ? 0u : 1u; }

static void pq_push(sa_h2 *h, sa_h2_stream *s) {
    unsigned q = qclass(s);
    s->p.next = NULL;
    s->p.prev = h->pq_tail[q];
    if (h->pq_tail[q]) h->pq_tail[q]->p.next = s;
    else h->pq_head[q] = s;
    h->pq_tail[q] = s;
    h->n_pend[q]++;
}

static void pq_remove(sa_h2 *h, sa_h2_stream *s) {
    unsigned q = qclass(s);
    sa_h2_stream *nx = (sa_h2_stream *)s->p.next, *pv = (sa_h2_stream *)s->p.prev;
    if (pv) pv->p.next = nx;
    else h->pq_head[q] = nx;
    if (nx) nx->p.prev = pv;
    else h->pq_tail[q] = pv;
    s->p.next = s->p.prev = NULL;
    h->n_pend[q]--;
}

#define NOT_FOUND 0xFFFFFFFFu

static uint32_t open_find(const sa_h2 *h, uint32_t id) {
    uint32_t lo = 0, hi = h->n_open;
    while (lo < hi) {
        uint32_t mid = lo + (hi - lo) / 2;
        if (h->open[mid]->p.id < id) lo = mid + 1;
        else hi = mid;
    }
    return (lo < h->n_open && h->open[lo]->p.id == id) ? lo : NOT_FOUND;
}

static sa_h2_stream *stream_by_id(const sa_h2 *h, uint32_t id) {
    uint32_t i = open_find(h, id);
    return i == NOT_FOUND ? NULL : h->open[i];
}

static void open_insert(sa_h2 *h, sa_h2_stream *s) {   /* ids are given in increasing order, so the table stays sorted by appending */
    h->open[h->n_open++] = s;
    if (s->prio == 0) h->n_open_reg++;
}

static void open_remove_at(sa_h2 *h, uint32_t i) {
    sa_h2_stream *s = h->open[i];
    memmove(&h->open[i], &h->open[i + 1], (size_t)(h->n_open - i - 1) * sizeof h->open[0]);
    h->n_open--;
    if (s->prio == 0) h->n_open_reg--;
}

static uint32_t eff_max(const sa_h2 *h) { return h->peer_max_streams < MAX_OPEN ? h->peer_max_streams : MAX_OPEN; }
static uint32_t reserved_for(uint32_t m) { return m >= 8 ? 2u : (m >= 2 ? 1u : 0u); }

/* May one more stream of this class be opened when `vopen` streams are open, `vreg` of them not prio? (I13) */
static int can_open(const sa_h2 *h, uint32_t vopen, uint32_t vreg, int prio) {
    uint32_t m = eff_max(h);
    if (vopen >= m) return 0;
    if (!prio && vreg >= m - reserved_for(m)) return 0;
    return 1;
}

/* ---- control frames ------------------------------------------------------------------------------------------------------------ */

static uint8_t *ctrl_reserve(sa_h2 *h, size_t n) {
    size_t live = h->ctrl_len - h->ctrl_off;
    if (live + n > CTRL_MAX) return NULL;
    if (h->ctrl_len + n > h->ctrl_cap) {
        if (h->ctrl_off > 0) {                              /* first make room by dropping what was written */
            memmove(h->ctrl, h->ctrl + h->ctrl_off, live);
            h->ctrl_len = live;
            h->ctrl_off = 0;
        }
        if (h->ctrl_len + n > h->ctrl_cap) {
            size_t cap = h->ctrl_cap * 2;
            uint8_t *np;
            while (cap < h->ctrl_len + n) cap *= 2;
            if (cap > CTRL_MAX) cap = CTRL_MAX;
            np = (uint8_t *)sa_realloc(h->ctrl, cap);
            if (!np) return NULL;
            h->ctrl = np;
            h->ctrl_cap = cap;
        }
    }
    return h->ctrl + h->ctrl_len;
}

/* Queues one frame. -1: no room (the failure is remembered: an unsent control frame is a broken connection, see settle). */
static int ctrl_frame(sa_h2 *h, unsigned type, unsigned flags, uint32_t sid, const uint8_t *payload, size_t plen) {
    uint8_t *p = ctrl_reserve(h, FRAME_HDR + plen);
    if (!p) {
        h->ctrl_fail = 1;
        return -1;
    }
    frame_header(p, (uint32_t)plen, type, flags, sid);
    if (plen) memcpy(p + FRAME_HDR, payload, plen);
    h->ctrl_len += FRAME_HDR + plen;
    h->ctr.frames_out++;
    return 0;
}

static void queue_rst(sa_h2 *h, uint32_t sid, uint32_t code) {
    uint8_t pl[4];
    wr32(pl, code);
    (void)ctrl_frame(h, FT_RST_STREAM, 0, sid, pl, 4);
}

static void queue_window_update(sa_h2 *h, uint32_t sid, uint32_t inc) {
    uint8_t pl[4];
    wr32(pl, inc);
    (void)ctrl_frame(h, FT_WINDOW_UPDATE, 0, sid, pl, 4);
}

static void queue_goaway(sa_h2 *h, uint32_t code, const char *why) {
    uint8_t pl[8 + 64];
    size_t n = why ? strlen(why) : 0;
    if (n > 64) n = 64;
    wr32(pl, 0);                      /* the server starts no stream: the last one we processed is 0 */
    wr32(pl + 4, code);
    if (n) memcpy(pl + 8, why, n);
    (void)ctrl_frame(h, FT_GOAWAY, 0, 0, pl, 8 + n);
}

/* ---- finishing streams ------------------------------------------------------------------------------------------------------------- */

static void copy_msg(sa_h2_stream *s, const char *msg) {
    size_t n = strlen(msg);
    if (n > sizeof s->message - 1) n = sizeof s->message - 1;
    memcpy(s->message, msg, n);
    s->message[n] = '\0';
}

/* The stream leaves the engine with this result. `rst`: the peer may still consider it open, send RST_STREAM(CANCEL). The done callback
   comes last: it may free the stream. */
static void stream_finish(sa_h2 *h, sa_h2_stream *s, int done, uint32_t code, const char *msg, int rst) {
    unsigned st = (unsigned)s->p.st & ST_MASK;
    if (st == ST_NONE) return;
    if (st == ST_PENDING) {
        pq_remove(h, s);
    } else {
        uint32_t i = open_find(h, s->p.id);
        if (i != NOT_FOUND) open_remove_at(h, i);
        if (rst && h->state != SA_H2_DEAD) queue_rst(h, s->p.id, E_CANCEL);
    }
    h->n_active--;
    s->p.st = ST_NONE;
    s->done = done;
    s->h2_code = code;
    if (msg) copy_msg(s, msg);
    if (done == SA_H2_DONE_REFUSED) h->ctr.refused++;
    if (h->done_cb) h->done_cb(h->done_ctx, s);
}

static void stream_error(sa_h2 *h, sa_h2_stream *s, uint32_t code, const char *why) {
    stream_finish(h, s, SA_H2_DONE_PROTO, code, why, 1);
}

/* The streams without an id cannot be sent on this connection any more: they complete as NOT_SENT. */
static void fail_pending(sa_h2 *h, uint32_t code, const char *why) {
    unsigned q;
    for (q = 0; q < 2; q++)
        while (h->pq_head[q]) stream_finish(h, h->pq_head[q], SA_H2_DONE_NOT_SENT, code, why, 0);
}

/* Every stream completes: the ones without an id NOT_SENT, the others `open_done`. */
static void fail_streams(sa_h2 *h, int open_done, uint32_t code, const char *why) {
    fail_pending(h, code, why);
    while (h->n_open > 0) stream_finish(h, h->open[0], open_done, code, why, 0);
}

static void conn_error(sa_h2 *h, uint32_t code, const char *why) {
    if (h->state == SA_H2_DEAD) return;
    queue_goaway(h, code, why);
    h->state = SA_H2_DEAD;
    h->ctrl_fail = 0;
    h->cont_sid = 0;
    fail_streams(h, SA_H2_DONE_PROTO, code, why);
}

/* A control frame that could not be queued (the peer floods us, or out of memory) leaves the connection in a state that the peer does
   not expect: it ends. */
static void settle(sa_h2 *h) {
    if (h->ctrl_fail && h->state != SA_H2_DEAD) conn_error(h, E_ENHANCE_YOUR_CALM, "cannot queue control frames");
    h->ctrl_fail = 0;
}

/* The next stream id has reached 2^30: no more streams on this connection (IOP-11). The open ones finish; the others go to a new one. */
static void maybe_rotate(sa_h2 *h) {
    if (h->state == SA_H2_OPEN && h->next_id >= ROTATE_AT) {
        h->state = SA_H2_DRAINING;
        fail_pending(h, 0, "the stream ids of the connection are used up");
    }
}

/* ---- creation --------------------------------------------------------------------------------------------------------------------- */

sa_h2 *sa_h2_new(sa_h2_done_fn done, void *ctx) {
    static const uint8_t k_preface[] = "PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n";
    static const uint8_t k_settings[18] = {
        0x00, 0x01, 0x00, 0x00, 0x00, 0x00,           /* HEADER_TABLE_SIZE = 0: the server's headers need no dynamic table */
        0x00, 0x02, 0x00, 0x00, 0x00, 0x00,           /* ENABLE_PUSH = 0 */
        0x00, 0x04, 0x00, 0x80, 0x00, 0x00,           /* INITIAL_WINDOW_SIZE = 8 MiB */
    };
    sa_h2 *h = (sa_h2 *)sa_malloc(sizeof *h);
    if (!h) return NULL;
    memset(h, 0, sizeof *h);
    h->ctrl = (uint8_t *)sa_malloc(CTRL_INIT);
    if (!h->ctrl) {
        sa_free(h);
        return NULL;
    }
    h->ctrl_cap = CTRL_INIT;
    h->done_cb = done;
    h->done_ctx = ctx;
    h->state = SA_H2_OPEN;
    h->peer_max_streams = DEFAULT_MAX_STREAMS;
    h->peer_iw = 65535;
    h->cwin = 65535;
    h->next_id = 1;
    h->rwin = RECV_CONN_WIN;
    h->goaway_last = 0x7FFFFFFFu;
    memcpy(h->ctrl, k_preface, sizeof k_preface - 1);
    h->ctrl_len = sizeof k_preface - 1;
    (void)ctrl_frame(h, FT_SETTINGS, 0, 0, k_settings, sizeof k_settings);
    queue_window_update(h, 0, RECV_CONN_WIN - 65535);
    return h;
}

void sa_h2_free(sa_h2 *h) {
    if (!h) return;
    sa_free(h->hb);
    sa_free(h->ctrl);
    sa_free(h);
}

/* ---- submit and cancel ---------------------------------------------------------------------------------------------------------------- */

int sa_h2_submit(sa_h2 *h, sa_h2_stream *s) {
    uint8_t *prefix;
    if (h->state != SA_H2_OPEN) return -1;
    s->done = 0;
    s->http_status = -1;
    s->grpc_status = -1;
    s->ctype_ok = 0;
    s->committed = 0;
    s->h2_code = 0;
    s->resp_len = 0;
    s->message[0] = '\0';
    s->p.id = 0;
    s->p.st = ST_PENDING;
    s->p.swin = 0;
    s->p.sent = 0;
    s->p.nhdr = 0;
    s->p.next = s->p.prev = NULL;
    prefix = s->req + SA_H2_HEADROOM - BODY_PREFIX;
    prefix[0] = 0;                                    /* not compressed */
    wr32(prefix + 1, s->msg_len);
    pq_push(h, s);
    h->n_active++;
    return 0;
}

void sa_h2_cancel(sa_h2 *h, sa_h2_stream *s) {
    unsigned st = (unsigned)s->p.st & ST_MASK;
    if (st == ST_PENDING) {
        pq_remove(h, s);
    } else if (st == ST_OPEN) {
        uint32_t i = open_find(h, s->p.id);
        if (i != NOT_FOUND) open_remove_at(h, i);
        if (h->state != SA_H2_DEAD) queue_rst(h, s->p.id, E_CANCEL);
    } else {
        return;
    }
    h->n_active--;
    s->p.st = ST_NONE;
    settle(h);
}

void sa_h2_fail_all(sa_h2 *h, const char *why) {
    if (h->state == SA_H2_DEAD) return;
    h->state = SA_H2_DEAD;
    h->cont_sid = 0;
    h->ctrl_len = h->ctrl_off = 0;                    /* the socket is gone: nothing can be sent any more */
    h->tail_len = h->tail_off = 0;
    h->plan_n = 0;
    fail_streams(h, SA_H2_DONE_LOST, 0, why ? why : "the connection was lost");
}

/* ---- receiving: the response ------------------------------------------------------------------------------------------------------ */

#define NAME_IS(lit) (nlen == sizeof(lit) - 1 && memcmp(name, (lit), sizeof(lit) - 1) == 0)

static int hex_digit(uint8_t c) {
    if (c >= '0' && c <= '9') return c - '0';
    if (c >= 'A' && c <= 'F') return c - 'A' + 10;
    if (c >= 'a' && c <= 'f') return c - 'a' + 10;
    return -1;
}

/* grpc-message: percent-decoded (a sequence that is not %XX stays as it is); NUL becomes '?' so that nothing is lost to the C string. */
static void pct_decode(char *dst, size_t cap, const uint8_t *src, size_t n) {
    size_t i = 0, o = 0;
    while (i < n && o + 1 < cap) {
        uint8_t c = src[i];
        if (c == '%' && i + 2 < n && hex_digit(src[i + 1]) >= 0 && hex_digit(src[i + 2]) >= 0) {
            c = (uint8_t)(hex_digit(src[i + 1]) * 16 + hex_digit(src[i + 2]));
            i += 3;
        } else {
            i++;
        }
        if (c == 0) dst[o++] = '?';
        else dst[o++] = (char)c;
    }
    dst[o] = '\0';
}

static int parse_decimal(const uint8_t *v, size_t n, int32_t *out) {
    int32_t x = 0;
    size_t i;
    if (n == 0 || n > 9) return -1;
    for (i = 0; i < n; i++) {
        if (v[i] < '0' || v[i] > '9') return -1;
        x = x * 10 + (v[i] - '0');
    }
    *out = x;
    return 0;
}

/* One header field of a response. The rules of the header fields (2.6): the only pseudo-header field is :status, exactly once, before
   the regular fields, and only in the headers (also the trailers-only response), not in the trailers; names have no upper-case letter. */
static int hdr_cb(void *ctx, const uint8_t *name, size_t nlen, const uint8_t *val, size_t vlen, int trunc) {
    hctx *c = (hctx *)ctx;
    sa_h2_stream *s = c->s;
    size_t i;
    (void)trunc;
    if (nlen == 0) {
        c->err = "empty header field name";
        return 1;
    }
    for (i = 0; i < nlen; i++) {
        if (name[i] >= 'A' && name[i] <= 'Z') {
            c->err = "upper-case letter in a header field name";
            return 1;
        }
    }
    if (name[0] == ':') {
        if (c->trailers) {
            c->err = "pseudo-header field in the trailers";
            return 1;
        }
        if (c->seen_regular) {
            c->err = "pseudo-header field after a regular header field";
            return 1;
        }
        if (!NAME_IS(":status")) {
            c->err = "unknown pseudo-header field in the response";
            return 1;
        }
        if (c->seen_status) {
            c->err = "two :status fields";
            return 1;
        }
        c->seen_status = 1;
        {
            int32_t x;
            if (vlen != 3 || parse_decimal(val, vlen, &x) != 0) {
                c->err = "bad :status";
                return 1;
            }
            s->http_status = x;
        }
        return 0;
    }
    c->seen_regular = 1;
    if (NAME_IS("content-type")) {
        if (!c->trailers) s->ctype_ok = (vlen >= 16 && memcmp(val, "application/grpc", 16) == 0) ? 1 : 0;
    } else if (NAME_IS("grpc-status")) {
        int32_t x;
        if (parse_decimal(val, vlen, &x) != 0) {
            c->err = "bad grpc-status";
            return 1;
        }
        s->grpc_status = x;
    } else if (NAME_IS("grpc-message")) {
        pct_decode(s->message, sizeof s->message, val, vlen);
    } else if (NAME_IS("grpc-encoding")) {
        if (!(vlen == 8 && memcmp(val, "identity", 8) == 0)) {
            c->err = "unsupported grpc-encoding";
            return 1;
        }
    }
    return 0;
}

/* Makes room in the response buffer of the stream for `need` bytes in all. 0, or -1 when memory runs out. */
static int resp_ensure(sa_h2_stream *s, size_t need) {
    size_t cap = *s->resp_cap, ncap, limit;
    uint8_t *np;
    if (need <= cap) return 0;
    limit = s->resp_len >= BODY_PREFIX ? (size_t)BODY_PREFIX + rd32(*s->resp + 1) : (size_t)BODY_PREFIX + SA_MAX_MESSAGE;
    ncap = cap * 2;
    if (ncap < need) ncap = need;
    if (ncap < 4096) ncap = 4096;
    if (ncap > limit) ncap = limit;
    if (ncap < need) ncap = need;
    np = (uint8_t *)sa_realloc(*s->resp, ncap);
    if (!np) return -1;
    *s->resp = np;
    *s->resp_cap = (uint32_t)ncap;
    return 0;
}

/* The payload of a DATA frame goes to the response buffer: exactly one message, uncompressed, of at most 4 MiB. NULL, or the reason. */
static const char *body_append(sa_h2_stream *s, const uint8_t *p, size_t n) {
    static const char k_oom[] = "out of memory while receiving the response";
    while (n > 0) {
        size_t have = s->resp_len, k;
        if (have < BODY_PREFIX) {
            k = BODY_PREFIX - have;
            if (k > n) k = n;
            if (resp_ensure(s, have + k) != 0) return k_oom;
            memcpy(*s->resp + have, p, k);
            s->resp_len += (uint32_t)k;
            p += k;
            n -= k;
            if (s->resp_len == BODY_PREFIX) {
                const uint8_t *b = *s->resp;
                if (b[0] != 0) return "compressed response message";
                if (rd32(b + 1) > SA_MAX_MESSAGE) return "response message larger than 4 MiB";
            }
        } else {
            uint64_t room = (uint64_t)BODY_PREFIX + rd32(*s->resp + 1) - have;
            if (n > room) return "more than one message in the response";
            if (resp_ensure(s, have + n) != 0) return k_oom;
            memcpy(*s->resp + have, p, n);
            s->resp_len += (uint32_t)n;
            n = 0;
        }
    }
    return NULL;
}

/* The response is complete (END_STREAM on the trailers): the message must be whole. */
static void stream_complete(sa_h2 *h, sa_h2_stream *s) {
    if (s->resp_len > 0 && s->resp_len < BODY_PREFIX) {
        stream_error(h, s, E_PROTOCOL, "response message ends inside its prefix");
    } else if (s->resp_len >= BODY_PREFIX && (uint64_t)s->resp_len != (uint64_t)BODY_PREFIX + rd32(*s->resp + 1)) {
        stream_error(h, s, E_PROTOCOL, "response message shorter than its declared length");
    } else {
        stream_finish(h, s, SA_H2_DONE_RESPONSE, 0, NULL, ((unsigned)s->p.st & ST_REQ_DONE) == 0);
    }
}

/* A complete header block of stream `sid` (END_HEADERS received). */
static void block_done(sa_h2 *h, uint32_t sid, const uint8_t *blk, size_t n, int end_stream) {
    sa_h2_stream *s = stream_by_id(h, sid);
    int rc;
    if (!s) return;                                   /* closed or abandoned: dropped, not decoded (the table has size 0, no state) */
    if (h->hb_fail) {
        stream_error(h, s, E_PROTOCOL, h->hb_fail);
        return;
    }
    h->hc.s = s;
    h->hc.trailers = RX_BLOCKS(s) >= 1;
    h->hc.seen_status = h->hc.seen_regular = 0;
    h->hc.err = NULL;
    rc = sa_hpack_decode(blk, n, h->scratch, hdr_cb, &h->hc);
    if (rc < 0) {
        conn_error(h, E_COMPRESSION, "bad header block");
        return;
    }
    if (rc == 0 && !h->hc.trailers && !h->hc.seen_status) {
        h->hc.err = "the response has no :status";
        rc = 1;
    }
    if (rc != 0) {
        stream_error(h, s, E_PROTOCOL, h->hc.err ? h->hc.err : "bad header field");
        return;
    }
    s->p.nhdr += 1;
    if (end_stream) stream_complete(h, s);
    else if (RX_BLOCKS(s) >= 2) stream_error(h, s, E_PROTOCOL, "trailers without END_STREAM");
}

/* ---- receiving: the frames ----------------------------------------------------------------------------------------------------------- */

enum { CL_CONN, CL_EVEN, CL_IDLE, CL_OPEN, CL_CLOSED };

/* What a stream id is for the frames that arrive (2.5): stream 0, a stream the server starts (not allowed: push is off), idle (above the
   largest id we have written), open (in the table), or closed or abandoned (at or below it, not in the table). */
static int classify(const sa_h2 *h, uint32_t sid, sa_h2_stream **out) {
    sa_h2_stream *s;
    if (sid == 0) return CL_CONN;
    if ((sid & 1u) == 0) return CL_EVEN;
    if (sid > h->max_committed) return CL_IDLE;
    s = stream_by_id(h, sid);
    if (s) {
        *out = s;
        return CL_OPEN;
    }
    return CL_CLOSED;
}

static void bad_stream_id(sa_h2 *h, int cl) {
    conn_error(h, E_PROTOCOL, cl == CL_IDLE ? "frame on an idle stream" : "frame on stream 0 or on a stream the server started");
}

static void on_data(sa_h2 *h, unsigned flags, uint32_t sid, const uint8_t *pl, uint32_t len) {
    sa_h2_stream *s = NULL;
    uint32_t off = 0, pad = 0, dlen, rx;
    const char *why;
    int cl = classify(h, sid, &s);
    if (cl != CL_OPEN && cl != CL_CLOSED) {
        bad_stream_id(h, cl);
        return;
    }
    if (flags & FL_PADDED) {
        if (len < 1) {
            conn_error(h, E_FRAME_SIZE, "padded DATA frame without its padding length");
            return;
        }
        pad = pl[0];
        off = 1;
        if (pad > len - 1) {
            conn_error(h, E_PROTOCOL, "padding longer than the DATA frame");
            return;
        }
    }
    dlen = len - off - pad;
    /* The whole payload is charged to the connection window - padding too, and also on a stream that is gone (I12). */
    if ((int64_t)len > h->rwin) {
        conn_error(h, E_FLOW_CONTROL, "the server overran the connection window");
        return;
    }
    h->rwin -= len;
    h->rconsumed += len;
    if (h->rconsumed >= RECV_REFILL) {
        queue_window_update(h, 0, h->rconsumed);
        h->rwin += h->rconsumed;
        h->rconsumed = 0;
    }
    if (cl == CL_CLOSED) {
        h->ctr.late_frames++;
        return;
    }
    if (RX_BLOCKS(s) == 0) {
        stream_error(h, s, E_PROTOCOL, "DATA before the response headers");
        return;
    }
    rx = RX_BYTES(s) + len;
    if (rx > RECV_STREAM_WIN) {
        stream_error(h, s, E_FLOW_CONTROL, "the server overran the stream window");
        return;
    }
    s->p.nhdr = (s->p.nhdr & 3u) | (rx << 2);
    why = body_append(s, pl + off, dlen);
    if (why) {
        stream_error(h, s, E_PROTOCOL, why);
        return;
    }
    if (flags & FL_END_STREAM) stream_error(h, s, E_PROTOCOL, "the response ended without trailers");
}

static void hb_reset(sa_h2 *h) {
    h->hb_len = 0;
    h->hb_fail = NULL;
}

static void hb_append(sa_h2 *h, const uint8_t *p, size_t n) {
    if (!h->hb_store || h->hb_fail || n == 0) return;        /* nothing to add: and h->hb may not exist yet (memcpy of a null pointer is undefined) */
    if (h->hb_len + n > HDR_BLOCK_MAX) {
        h->hb_fail = "header block larger than 64 KiB";
        return;
    }
    if (h->hb_len + n > h->hb_cap) {
        size_t cap = h->hb_cap ? h->hb_cap * 2 : HB_INIT;
        uint8_t *np;
        while (cap < h->hb_len + n) cap *= 2;
        np = (uint8_t *)sa_realloc(h->hb, cap);
        if (!np) {
            h->hb_fail = "out of memory while receiving the response headers";
            return;
        }
        h->hb = np;
        h->hb_cap = cap;
    }
    memcpy(h->hb + h->hb_len, p, n);
    h->hb_len += n;
}

static void on_headers(sa_h2 *h, unsigned flags, uint32_t sid, const uint8_t *pl, uint32_t len) {
    sa_h2_stream *s = NULL;
    uint32_t off = 0, pad = 0;
    int cl = classify(h, sid, &s);
    if (cl != CL_OPEN && cl != CL_CLOSED) {
        bad_stream_id(h, cl);
        return;
    }
    if (flags & FL_PADDED) {
        if (len < 1) {
            conn_error(h, E_FRAME_SIZE, "padded HEADERS frame without its padding length");
            return;
        }
        pad = pl[0];
        off = 1;
    }
    if (flags & FL_PRIORITY) {
        if (len < off + 5) {
            conn_error(h, E_FRAME_SIZE, "HEADERS frame too short for its priority fields");
            return;
        }
        off += 5;
    }
    if (off + pad > len) {
        conn_error(h, E_PROTOCOL, "padding longer than the HEADERS frame");
        return;
    }
    if (cl == CL_CLOSED) h->ctr.late_frames++;
    hb_reset(h);
    h->hb_end_stream = (flags & FL_END_STREAM) != 0;
    h->hb_store = cl == CL_OPEN;
    if (flags & FL_END_HEADERS) {
        block_done(h, sid, pl + off, len - off - pad, h->hb_end_stream);
        return;
    }
    h->cont_sid = sid;
    hb_append(h, pl + off, len - off - pad);
}

static void on_continuation(sa_h2 *h, unsigned flags, uint32_t sid, const uint8_t *pl, uint32_t len) {
    if (h->cont_sid == 0 || sid != h->cont_sid) {
        conn_error(h, E_PROTOCOL, "CONTINUATION without a header block to continue");
        return;
    }
    if (!h->hb_store) h->ctr.late_frames++;
    hb_append(h, pl, len);
    if (flags & FL_END_HEADERS) {
        h->cont_sid = 0;
        block_done(h, sid, h->hb, h->hb_len, h->hb_end_stream);
    }
}

static void on_rst_stream(sa_h2 *h, uint32_t sid, const uint8_t *pl, uint32_t len) {
    sa_h2_stream *s = NULL;
    int cl;
    uint32_t code;
    if (len != 4) {
        conn_error(h, E_FRAME_SIZE, "RST_STREAM frame is not 4 bytes");
        return;
    }
    cl = classify(h, sid, &s);
    if (cl == CL_CLOSED) {
        h->ctr.late_frames++;
        return;
    }
    if (cl != CL_OPEN) {
        bad_stream_id(h, cl);
        return;
    }
    code = rd32(pl);
    if (code == E_REFUSED_STREAM) stream_finish(h, s, SA_H2_DONE_REFUSED, code, "the server refused the stream: the request was not processed", 0);
    else stream_finish(h, s, SA_H2_DONE_RESET, code, "the server reset the stream", 0);
}

static void on_priority(sa_h2 *h, uint32_t sid, uint32_t len) {
    sa_h2_stream *s = NULL;
    if (len != 5) {
        conn_error(h, E_FRAME_SIZE, "PRIORITY frame is not 5 bytes");
        return;
    }
    if (sid == 0) {
        conn_error(h, E_PROTOCOL, "PRIORITY frame on stream 0");
        return;
    }
    if (classify(h, sid, &s) == CL_CLOSED) h->ctr.late_frames++;      /* otherwise ignored: also on idle and server streams, where it is allowed */
}

static void on_window_update(sa_h2 *h, uint32_t sid, const uint8_t *pl, uint32_t len) {
    sa_h2_stream *s = NULL;
    uint32_t inc;
    int cl;
    if (len != 4) {
        conn_error(h, E_FRAME_SIZE, "WINDOW_UPDATE frame is not 4 bytes");
        return;
    }
    inc = rd32(pl) & 0x7FFFFFFFu;
    cl = classify(h, sid, &s);
    if (cl == CL_CONN) {
        if (inc == 0) {
            conn_error(h, E_PROTOCOL, "WINDOW_UPDATE of 0 on the connection");
            return;
        }
        if (h->cwin + (int64_t)inc > MAX_WINDOW) {
            conn_error(h, E_FLOW_CONTROL, "connection window above 2^31-1");
            return;
        }
        h->cwin += inc;
    } else if (cl == CL_CLOSED) {
        h->ctr.late_frames++;                          /* also with an increment of 0 */
    } else if (cl == CL_OPEN) {
        if (inc == 0) {
            stream_error(h, s, E_PROTOCOL, "WINDOW_UPDATE of 0 on a stream");
        } else if (s->p.swin + (int64_t)inc > MAX_WINDOW) {
            stream_error(h, s, E_FLOW_CONTROL, "stream window above 2^31-1");
        } else {
            s->p.swin += inc;
        }
    } else {
        bad_stream_id(h, cl);
    }
}

static void on_settings(sa_h2 *h, unsigned flags, uint32_t sid, const uint8_t *pl, uint32_t len) {
    uint32_t i;
    if (sid != 0) {
        conn_error(h, E_PROTOCOL, "SETTINGS frame on a stream");
        return;
    }
    if (flags & FL_ACK) {
        if (len != 0) conn_error(h, E_FRAME_SIZE, "SETTINGS acknowledgement with a payload");
        return;
    }
    if (len % 6 != 0) {
        conn_error(h, E_FRAME_SIZE, "SETTINGS frame is not a multiple of 6 bytes");
        return;
    }
    for (i = 0; i < len; i += 6) {
        unsigned id = ((unsigned)pl[i] << 8) | pl[i + 1];
        uint32_t v = rd32(pl + i + 2);
        switch (id) {
        case S_ENABLE_PUSH:
            if (v != 0) {
                conn_error(h, E_PROTOCOL, "SETTINGS_ENABLE_PUSH other than 0 from a server");
                return;
            }
            break;
        case S_MAX_CONCURRENT_STREAMS:
            h->peer_max_streams = v;
            break;
        case S_INITIAL_WINDOW_SIZE: {
            int64_t delta;
            uint32_t k;
            if (v > 0x7FFFFFFFu) {
                conn_error(h, E_FLOW_CONTROL, "INITIAL_WINDOW_SIZE above 2^31-1");
                return;
            }
            delta = (int64_t)v - h->peer_iw;
            for (k = 0; k < h->n_open; k++) {          /* every open stream gets the difference; a window may become negative */
                if (h->open[k]->p.swin + delta > MAX_WINDOW) {
                    conn_error(h, E_FLOW_CONTROL, "stream window above 2^31-1 after SETTINGS");
                    return;
                }
            }
            for (k = 0; k < h->n_open; k++) h->open[k]->p.swin += delta;
            h->peer_iw = (int64_t)v;
            break;
        }
        case S_MAX_FRAME_SIZE:
            if (v < 16384u || v > 16777215u) {
                conn_error(h, E_PROTOCOL, "SETTINGS_MAX_FRAME_SIZE out of range");
                return;
            }
            break;
        default:                                       /* HEADER_TABLE_SIZE, MAX_HEADER_LIST_SIZE and unknown settings: nothing to do */
            break;
        }
    }
    (void)ctrl_frame(h, FT_SETTINGS, FL_ACK, 0, NULL, 0);
}

static void on_ping(sa_h2 *h, unsigned flags, uint32_t sid, const uint8_t *pl, uint32_t len) {
    if (sid != 0) {
        conn_error(h, E_PROTOCOL, "PING frame on a stream");
        return;
    }
    if (len != 8) {
        conn_error(h, E_FRAME_SIZE, "PING frame is not 8 bytes");
        return;
    }
    if (!(flags & FL_ACK)) (void)ctrl_frame(h, FT_PING, FL_ACK, 0, pl, 8);       /* every PING gets its own payload back */
}

static void on_goaway(sa_h2 *h, uint32_t sid, const uint8_t *pl, uint32_t len) {
    uint32_t last, code;
    if (sid != 0) {
        conn_error(h, E_PROTOCOL, "GOAWAY frame on a stream");
        return;
    }
    if (len < 8) {
        conn_error(h, E_FRAME_SIZE, "GOAWAY frame shorter than 8 bytes");
        return;
    }
    last = rd32(pl) & 0x7FFFFFFFu;
    code = rd32(pl + 4);
    if (!h->goaway_seen || last < h->goaway_last) h->goaway_last = last;
    h->goaway_seen = 1;
    if (h->state == SA_H2_OPEN) h->state = SA_H2_DRAINING;
    /* The streams above last_stream_id were not processed; the ones without an id cannot be sent on this connection any more. */
    while (h->n_open > 0 && h->open[h->n_open - 1]->p.id > h->goaway_last)
        stream_finish(h, h->open[h->n_open - 1], SA_H2_DONE_REFUSED, code, "the server is going away (GOAWAY): the request was not processed", 0);
    fail_pending(h, code, "the server is going away (GOAWAY): the request was not sent");
}

static void frame(sa_h2 *h, unsigned type, unsigned flags, uint32_t sid, const uint8_t *pl, uint32_t len) {
    if (h->cont_sid != 0 && (type != FT_CONTINUATION || sid != h->cont_sid)) {
        conn_error(h, E_PROTOCOL, "frame inside a header block");
        return;
    }
    switch (type) {
    case FT_DATA:          on_data(h, flags, sid, pl, len); break;
    case FT_HEADERS:       on_headers(h, flags, sid, pl, len); break;
    case FT_PRIORITY:      on_priority(h, sid, len); break;
    case FT_RST_STREAM:    on_rst_stream(h, sid, pl, len); break;
    case FT_SETTINGS:      on_settings(h, flags, sid, pl, len); break;
    case FT_PUSH_PROMISE:  conn_error(h, E_PROTOCOL, "PUSH_PROMISE although push is disabled"); break;
    case FT_PING:          on_ping(h, flags, sid, pl, len); break;
    case FT_GOAWAY:        on_goaway(h, sid, pl, len); break;
    case FT_WINDOW_UPDATE: on_window_update(h, sid, pl, len); break;
    case FT_CONTINUATION:  on_continuation(h, flags, sid, pl, len); break;
    default:               break;                                   /* a frame of a type we do not know is ignored (RFC 9113 section 4.1) */
    }
}

size_t sa_h2_feed(sa_h2 *h, const uint8_t *p, size_t n) {
    size_t used = 0;
    if (h->state == SA_H2_DEAD) return n;
    while (used < n) {
        const uint8_t *f = p + used;
        size_t avail = n - used;
        uint32_t len;
        if (avail < FRAME_HDR) break;
        len = rd24(f);
        if (len > MAX_FRAME) {                          /* judged at the header: a frame that never fits must not stall the connection */
            conn_error(h, E_FRAME_SIZE, "frame larger than 16384 bytes");
            h->ctr.bytes_in += n - used;
            return n;
        }
        if (avail < FRAME_HDR + len) break;
        used += FRAME_HDR + len;
        h->ctr.frames_in++;
        h->ctr.bytes_in += FRAME_HDR + len;
        frame(h, f[3], f[4], rd32(f + 5) & 0x7FFFFFFFu, f + FRAME_HDR, len);
        settle(h);
        if (h->state == SA_H2_DEAD) {
            h->ctr.bytes_in += n - used;
            return n;
        }
    }
    return used;
}

/* ---- sending ------------------------------------------------------------------------------------------------------------------------ */

static size_t item_size(const plan_item *it) {
    switch (it->kind) {
    case PI_TAIL:
    case PI_CTRL: return it->len;
    case PI_NEW:  return it->hlen + (it->dlen ? FRAME_HDR + it->dlen : 0);
    default:      return FRAME_HDR + it->dlen;
    }
}

int sa_h2_out(sa_h2 *h, struct iovec *iov, int max_iov, size_t *nbytes, uint64_t now_ns) {
    int n_iov = 0, budget;
    size_t total = 0;
    uint32_t next_id = h->next_id, vopen = h->n_open, vreg = h->n_open_reg;
    int64_t vcwin = h->cwin;
    unsigned nsnd = 0, i, q;
    plan_item *it;
    h->plan_n = 0;
    h->phdr_n = 0;
    h->plan_total = 0;
    if (nbytes) *nbytes = 0;
    budget = max_iov < PLAN_IOV ? max_iov : PLAN_IOV;
    if (budget < 1) return 0;

#define ADD_IOV(base, n)                                  \
    do {                                                  \
        iov[n_iov].iov_base = (void *)(base);             \
        iov[n_iov].iov_len = (n);                         \
        n_iov++;                                          \
        total += (n);                                     \
    } while (0)

    if (h->tail_len > h->tail_off) {                      /* the rest of a frame that was half written: always first (I6) */
        it = &h->plan[h->plan_n++];
        memset(it, 0, sizeof *it);
        it->kind = PI_TAIL;
        it->len = h->tail_len - h->tail_off;
        ADD_IOV(h->tail + h->tail_off, it->len);
    }
    if (h->ctrl_len > h->ctrl_off && n_iov < budget) {
        it = &h->plan[h->plan_n++];
        memset(it, 0, sizeof *it);
        it->kind = PI_CTRL;
        it->len = h->ctrl_len - h->ctrl_off;
        ADD_IOV(h->ctrl + h->ctrl_off, it->len);
    }
    if (h->state == SA_H2_DEAD) goto done;

    /* the streams that have request bytes to send, in id order */
    for (i = 0; i < h->n_open && nsnd < PLAN_SENDERS; i++) {
        sa_h2_stream *s = h->open[i];
        if (s->p.sent < body_total(s) && s->p.swin > 0) {
            sender *sd = &h->snd[nsnd++];
            sd->s = s;
            sd->off = s->p.sent;
            sd->total = body_total(s);
            sd->swin = s->p.swin;
            sd->id = s->p.id;
        }
    }

    /* new streams: the HEADERS and the first DATA frame in one iovec, prio streams first, as the limits of the peer allow */
    for (q = 0; q < 2 && h->state == SA_H2_OPEN; q++) {
        sa_h2_stream *s;
        for (s = h->pq_head[q]; s; s = (sa_h2_stream *)s->p.next) {
            uint8_t blk[SA_HPACK_REQ_MAX];
            uint8_t *dh, *hs;
            size_t hl;
            uint64_t tot = body_total(s);
            int64_t lim;
            uint32_t l1;
            if (s->deadline_ns <= now_ns) continue;       /* out of time: its caller abandons it */
            if (!can_open(h, vopen, vreg, s->prio != 0)) break;
            if (n_iov >= budget || h->plan_n >= PLAN_ITEMS || nsnd >= PLAN_SENDERS || next_id >= ROTATE_AT) goto rounds;
            hl = sa_hpack_request(blk, s->rpc, s->deadline_ns - now_ns);
            lim = (int64_t)MAX_FRAME;
            if ((int64_t)tot < lim) lim = (int64_t)tot;
            if (h->peer_iw < lim) lim = h->peer_iw;
            if (vcwin < lim) lim = vcwin;
            l1 = lim > 0 ? (uint32_t)lim : 0;
            dh = s->req + SA_H2_HEADROOM - BODY_PREFIX - FRAME_HDR;      /* where the DATA header goes: right before the prefix */
            hs = dh - hl - FRAME_HDR;                                    /* the HEADERS frame ends where the DATA header begins */
            memcpy(dh - hl, blk, hl);
            frame_header(hs, (uint32_t)hl, FT_HEADERS, FL_END_HEADERS, next_id);
            if (l1) frame_header(dh, l1, FT_DATA, (uint64_t)l1 == tot ? FL_END_STREAM : 0, next_id);
            it = &h->plan[h->plan_n++];
            memset(it, 0, sizeof *it);
            it->kind = PI_NEW;
            it->s = s;
            it->id = next_id;
            it->hlen = (uint32_t)(FRAME_HDR + hl);
            it->dlen = l1;
            it->fin = (uint64_t)l1 == tot;
            ADD_IOV(hs, FRAME_HDR + hl + (l1 ? FRAME_HDR + l1 : 0u));
            {
                sender *sd = &h->snd[nsnd++];
                sd->s = s;
                sd->off = l1;
                sd->total = tot;
                sd->swin = h->peer_iw - (int64_t)l1;
                sd->id = next_id;
            }
            vcwin -= l1;
            vopen++;
            if (!s->prio) vreg++;
            next_id += 2;
        }
    }

rounds:
    /* the other DATA frames: one frame per stream in a round, round after round while the windows and the iovecs last */
    {
        int progress = 1;
        while (progress) {
            progress = 0;
            for (i = 0; i < nsnd; i++) {
                sender *sd = &h->snd[i];
                const uint8_t *body;
                uint8_t *fh;
                int64_t lim;
                uint32_t l;
                if (sd->off >= sd->total || sd->swin <= 0 || vcwin <= 0) continue;
                if (n_iov + 2 > budget || h->plan_n >= PLAN_ITEMS || h->phdr_n >= PLAN_HDRS) goto done;
                lim = (int64_t)MAX_FRAME;
                if ((int64_t)(sd->total - sd->off) < lim) lim = (int64_t)(sd->total - sd->off);
                if (sd->swin < lim) lim = sd->swin;
                if (vcwin < lim) lim = vcwin;
                l = (uint32_t)lim;
                body = sd->s->req + SA_H2_HEADROOM - BODY_PREFIX;
                fh = h->phdr[h->phdr_n];
                frame_header(fh, l, FT_DATA, sd->off + l == sd->total ? FL_END_STREAM : 0, sd->id);
                it = &h->plan[h->plan_n++];
                memset(it, 0, sizeof *it);
                it->kind = PI_DATA;
                it->s = sd->s;
                it->id = sd->id;
                it->dlen = l;
                it->off = (uint32_t)sd->off;
                it->hidx = (uint32_t)h->phdr_n;
                it->fin = sd->off + l == sd->total;
                h->phdr_n++;
                ADD_IOV(fh, FRAME_HDR);
                ADD_IOV(body + sd->off, l);
                sd->off += l;
                sd->swin -= l;
                vcwin -= l;
                progress = 1;
            }
        }
    }
done:
#undef ADD_IOV
    h->plan_total = total;
    if (nbytes) *nbytes = total;
    return n_iov;
}

static void tail_set(sa_h2 *h, const uint8_t *src, size_t n) {
    if (h->tail_len != 0) h->bugs |= BUG_TAIL;           /* the tail was written in full before this item: cannot be */
    memcpy(h->tail, src, n);
    h->tail_off = 0;
    h->tail_len = n;
}

/* The HEADERS of a new stream are on the wire, at least in part: it has its id now. */
static void commit_open(sa_h2 *h, const plan_item *it) {
    sa_h2_stream *s = it->s;
    if (it->id != h->next_id) h->bugs |= BUG_ID;
    if (!can_open(h, h->n_open, h->n_open_reg, s->prio != 0)) h->bugs |= BUG_I13;
    pq_remove(h, s);
    s->p.id = it->id;
    s->p.st = ST_OPEN;
    s->p.swin = h->peer_iw;
    s->p.sent = 0;
    s->committed = 1;
    h->next_id = it->id + 2;
    h->max_committed = it->id;
    open_insert(h, s);
    h->ctr.frames_out++;
}

static void commit_data(sa_h2 *h, sa_h2_stream *s, uint32_t dlen, int fin) {
    s->p.swin -= dlen;
    h->cwin -= dlen;
    s->p.sent += dlen;
    if (fin) s->p.st |= ST_REQ_DONE;
    h->ctr.frames_out++;
}

static void commit_full(sa_h2 *h, const plan_item *it) {
    switch (it->kind) {
    case PI_TAIL:
        h->tail_len = h->tail_off = 0;
        break;
    case PI_CTRL:
        h->ctrl_off += it->len;
        if (h->ctrl_off >= h->ctrl_len) h->ctrl_off = h->ctrl_len = 0;
        break;
    case PI_NEW:
        commit_open(h, it);
        if (it->dlen) commit_data(h, it->s, it->dlen, it->fin);
        break;
    default:
        commit_data(h, it->s, it->dlen, it->fin);
        break;
    }
}

/* The write ended inside this item after k bytes (0 < k < its size). A frame that is in the memory of the caller is copied to the tail
   buffer, so that the call can be abandoned and its memory freed whatever the socket does. */
static void commit_partial(sa_h2 *h, const plan_item *it, size_t k) {
    switch (it->kind) {
    case PI_TAIL:
        h->tail_off += k;
        break;
    case PI_CTRL:
        h->ctrl_off += k;
        break;
    case PI_NEW: {
        uint8_t *dh = it->s->req + SA_H2_HEADROOM - BODY_PREFIX - FRAME_HDR;
        uint8_t *hs = dh - it->hlen;
        commit_open(h, it);                                    /* a stream whose HEADERS are half written has its id */
        if (k < it->hlen) {
            tail_set(h, hs + k, it->hlen - k);
        } else if (k > it->hlen) {
            size_t kd = k - it->hlen;
            commit_data(h, it->s, it->dlen, it->fin);          /* the DATA frame was begun: it is committed whole, the tail has the rest */
            tail_set(h, dh + kd, FRAME_HDR + it->dlen - kd);
        }
        break;
    }
    default: {
        const uint8_t *body = it->s->req + SA_H2_HEADROOM - BODY_PREFIX;
        commit_data(h, it->s, it->dlen, it->fin);
        if (k < FRAME_HDR) {
            if (h->tail_len != 0) h->bugs |= BUG_TAIL;
            memcpy(h->tail, h->phdr[it->hidx] + k, FRAME_HDR - k);
            memcpy(h->tail + (FRAME_HDR - k), body + it->off, it->dlen);
            h->tail_off = 0;
            h->tail_len = FRAME_HDR - k + it->dlen;
        } else {
            tail_set(h, body + it->off + (k - FRAME_HDR), it->dlen - (k - FRAME_HDR));
        }
        break;
    }
    }
}

void sa_h2_out_done(sa_h2 *h, size_t written) {
    size_t left = written > h->plan_total ? h->plan_total : written;
    int i;
    h->ctr.bytes_out += left;
    for (i = 0; i < h->plan_n && left > 0; i++) {
        const plan_item *it = &h->plan[i];
        size_t sz = item_size(it);
        if (left >= sz) {
            commit_full(h, it);
            left -= sz;
        } else {
            commit_partial(h, it, left);
            left = 0;
        }
    }
    h->plan_n = 0;
    h->plan_total = 0;
    maybe_rotate(h);
}

int sa_h2_want_out(const sa_h2 *h) {
    uint32_t i;
    if (h->tail_len > h->tail_off || h->ctrl_len > h->ctrl_off) return 1;
    if (h->state == SA_H2_DEAD) return 0;
    if (h->state == SA_H2_OPEN) {
        if (h->pq_head[0] && can_open(h, h->n_open, h->n_open_reg, 1)) return 1;
        if (h->pq_head[1] && can_open(h, h->n_open, h->n_open_reg, 0)) return 1;
    }
    if (h->cwin > 0) {
        for (i = 0; i < h->n_open; i++)
            if (h->open[i]->p.sent < body_total(h->open[i]) && h->open[i]->p.swin > 0) return 1;
    }
    return 0;
}

int sa_h2_state(const sa_h2 *h) { return h->state; }
uint32_t sa_h2_active(const sa_h2 *h) { return h->n_active; }
uint32_t sa_h2_max_committed(const sa_h2 *h) { return h->max_committed; }
const sa_h2_counters *sa_h2_counters_of(const sa_h2 *h) { return &h->ctr; }

#ifdef SIMACCEL_TESTING
void sa_h2_test_set_next_id(sa_h2 *h, uint32_t id) {
    if ((id & 1u) != 0 && id > h->max_committed && id <= 0x7FFFFFFDu) {
        h->next_id = id;
        maybe_rotate(h);
    }
}
#endif

/* ---- the self-check (after every engine call in a test build) --------------------------------------------------------------------------- */

static void why_set(char why[64], const char *msg) {
    size_t n = strlen(msg);
    if (n > 63) n = 63;
    if (why) {
        memcpy(why, msg, n);
        why[n] = '\0';
    }
}

#define BAD(msg)                \
    do {                        \
        why_set(why, (msg));    \
        return -1;              \
    } while (0)

int sa_h2_selfcheck(const sa_h2 *h, char why[64]) {
    uint32_t i, reg = 0, pend = 0, q;
    int k;
    if (h->state < SA_H2_OPEN || h->state > SA_H2_DEAD) BAD("state out of range");
    if ((h->next_id & 1u) == 0) BAD("I5: next_id is not odd");
    if (h->max_committed != 0 && ((h->max_committed & 1u) == 0 || h->next_id <= h->max_committed)) BAD("I5: next_id not above max_committed");
    if (h->bugs & BUG_ID) BAD("I5: a stream was committed out of order");
    if (h->bugs & BUG_I13) BAD("I13: a stream was opened above the limit");
    if (h->bugs & BUG_TAIL) BAD("I6: the tail was not empty");
    if (h->n_open > MAX_OPEN) BAD("too many open streams");
    for (i = 0; i < h->n_open; i++) {
        const sa_h2_stream *s = h->open[i];
        if (((unsigned)s->p.st & ST_MASK) != ST_OPEN) BAD("I4: a stream in the table is not open");
        if (s->done != 0) BAD("I4: a finished stream is in the table");
        if ((s->p.id & 1u) == 0 || s->p.id == 0 || s->p.id > h->max_committed) BAD("I5: bad id in the table");
        if (i > 0 && h->open[i - 1]->p.id >= s->p.id) BAD("I5: ids of the table are not increasing");
        if (s->p.sent > body_total(s)) BAD("a stream sent more than its request");
        if (s->p.swin > MAX_WINDOW || s->p.swin < -MAX_WINDOW - 1) BAD("stream window out of bounds");
        if (s->prio == 0) reg++;
    }
    if (reg != h->n_open_reg) BAD("count of regular open streams is wrong");
    for (q = 0; q < 2; q++) {
        const sa_h2_stream *s, *prev = NULL;
        uint32_t cnt = 0;
        for (s = h->pq_head[q]; s; s = (const sa_h2_stream *)s->p.next) {
            if (((unsigned)s->p.st & ST_MASK) != ST_PENDING) BAD("I4: a stream in the queue is not pending");
            if (s->done != 0) BAD("I4: a finished stream is in the queue");
            if (qclass(s) != q) BAD("I13: a stream is in the wrong queue");
            if (s->p.prev != prev) BAD("queue links are broken");
            prev = s;
            if (++cnt > h->n_pend[q]) BAD("queue is longer than its count");
        }
        if (cnt != h->n_pend[q] || h->pq_tail[q] != prev) BAD("queue count or tail is wrong");
        pend += cnt;
    }
    if (h->n_active != h->n_open + pend) BAD("count of active streams is wrong");
    if (h->cwin < 0 || h->cwin > MAX_WINDOW) BAD("connection window out of bounds");
    if (h->rwin < 0 || h->rwin > RECV_CONN_WIN) BAD("receive window out of bounds");
    if (h->rconsumed >= RECV_REFILL) BAD("receive window not refilled");
    if (h->tail_off > h->tail_len || h->tail_len > TAIL_CAP) BAD("tail out of bounds");
    if (h->ctrl_off > h->ctrl_len || h->ctrl_len > h->ctrl_cap) BAD("control buffer out of bounds");
    if (h->cont_sid != 0 && h->hb_len > HDR_BLOCK_MAX) BAD("header block out of bounds");
    if (h->plan_n > 0 && h->tail_len > h->tail_off && h->plan[0].kind != PI_TAIL) BAD("I6: the tail is not first in the plan");
    for (k = 0; k < h->plan_n; k++) {
        const plan_item *it = &h->plan[k];
        if (it->kind == PI_TAIL && k != 0) BAD("I6: the tail is not first in the plan");
        if ((it->kind == PI_NEW || it->kind == PI_DATA) && ((unsigned)it->s->p.st & ST_MASK) == ST_NONE) BAD("I4: the plan holds a stream that left");
    }
    return 0;
}
