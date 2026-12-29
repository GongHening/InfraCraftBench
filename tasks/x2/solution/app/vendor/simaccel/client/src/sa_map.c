/* sa_map.c - the mapping of the raw result of a stream (the DONE_* state, the HTTP status, the RST code, grpc-status) to SA_ERR_*
 * (see sa_conn.h). A pure function: no system call, no clock (the time is an argument), no state. Every transport driver uses it, and
 * tests/test_map.c checks it row by row.
 *
 * The rows (code, grpc_code; the message is English):
 *
 *   DONE_DEADLINE (set by the transport)                          DEADLINE_EXCEEDED, 4
 *   DONE_RESET, RST_STREAM(CANCEL), now within 5 ms of the
 *     deadline of the call or past it                             DEADLINE_EXCEEDED, 4   (the server's timer fired just before ours)
 *   DONE_RESET, RST_STREAM(CANCEL), the deadline is far           CANCELLED, 1
 *   DONE_RESET, ENHANCE_YOUR_CALM / INADEQUATE_SECURITY / other   PROTOCOL, 8 / 7 / 13     (gRPC's mapping of the error codes)
 *   DONE_REFUSED, DONE_LOST, DONE_NOT_SENT                        UNAVAILABLE, 14
 *   DONE_PROTO                                                    PROTOCOL, 13             (the reason is in s->message)
 *   DONE_RESPONSE, grpc-status 0 and one message                  SA_OK
 *   DONE_RESPONSE, grpc-status 0 but no message or not gRPC       PROTOCOL, 13
 *   DONE_RESPONSE, grpc-status 1 / 4 / 14                         CANCELLED / DEADLINE_EXCEEDED / UNAVAILABLE, the same number
 *   DONE_RESPONSE, any other grpc-status                          PROTOCOL, the number
 *   DONE_RESPONSE, no grpc-status                                 by the HTTP status, as gRPC maps it: 14 (429, 502, 503, 504) is
 *                                                                 UNAVAILABLE; 13 (400), 16 (401), 7 (403), 12 (404) and 2 (the rest,
 *                                                                 200 without a grpc-status included) are PROTOCOL with that number
 *
 * The code of a failure is never a Status of the daemon: those arrive in a message with grpc-status 0 and are decoded by the API layer.
 */
#include <stddef.h>
#include <stdint.h>

#include "sa_conn.h"

#define DEADLINE_SLACK_NS 5000000ull   /* a cancel this close to the deadline of the call is the deadline, not a cancel */

enum { G_CANCELLED = 1, G_UNKNOWN = 2, G_DEADLINE_EXCEEDED = 4, G_PERMISSION_DENIED = 7, G_RESOURCE_EXHAUSTED = 8, G_UNIMPLEMENTED = 12,
       G_INTERNAL = 13, G_UNAVAILABLE = 14, G_UNAUTHENTICATED = 16 };
enum { H2_REFUSED_STREAM = 7, H2_CANCEL = 8, H2_ENHANCE_YOUR_CALM = 11, H2_INADEQUATE_SECURITY = 12 };

static const char *const k_h2_names[] = {
    "NO_ERROR", "PROTOCOL_ERROR", "INTERNAL_ERROR", "FLOW_CONTROL_ERROR", "SETTINGS_TIMEOUT", "STREAM_CLOSED", "FRAME_SIZE_ERROR",
    "REFUSED_STREAM", "CANCEL", "COMPRESSION_ERROR", "CONNECT_ERROR", "ENHANCE_YOUR_CALM", "INADEQUATE_SECURITY", "HTTP_1_1_REQUIRED",
};

/* The length of the NUL-terminated text in a buffer of cap bytes (a buffer without a NUL counts as full). */
static size_t text_len(const char *s, size_t cap) {
    size_t n = 0;
    while (n < cap && s[n] != '\0') n++;
    return n;
}

/* Replaces the message of the record by the text of the server (grpc-message, or the reason of a DONE_PROTO) when there is one; the
   text is cleaned and cut by sa_msg_copy. */
static void use_text(sa_err *e, const sa_h2_stream *s) {
    size_t n = text_len(s->message, sizeof s->message);
    if (n > 0) sa_msg_copy(e->message, sizeof e->message, (const uint8_t *)s->message, n);
}

/* The record (code, grpc_code) with the text of the server, or the fallback text when the server gave none. */
static sa_status_t with_text(sa_err *e, sa_status_t code, int32_t grpc_code, const sa_h2_stream *s, const char *fallback) {
    sa_err_set(e, code, grpc_code, -1, "%s", fallback);
    use_text(e, s);
    return code;
}

/* gRPC's table of the HTTP status of a response without grpc-status (PROTOCOL-HTTP2.md). */
static int32_t http_to_grpc(int32_t http) {
    switch (http) {
    case 400: return G_INTERNAL;
    case 401: return G_UNAUTHENTICATED;
    case 403: return G_PERMISSION_DENIED;
    case 404: return G_UNIMPLEMENTED;
    case 429: case 502: case 503: case 504: return G_UNAVAILABLE;
    default: return G_UNKNOWN;
    }
}

static sa_status_t map_reset(const sa_h2_stream *s, uint64_t now_ns, sa_err *e) {
    uint32_t h2 = s->h2_code;
    const char *name = h2 < sizeof k_h2_names / sizeof k_h2_names[0] ? k_h2_names[h2] : "an unknown error";
    if (h2 == H2_CANCEL) {
        /* The server's timer and ours fire within a millisecond or two of each other, and which comes first is chance. */
        if (s->deadline_ns <= now_ns || s->deadline_ns - now_ns <= DEADLINE_SLACK_NS)
            return sa_err_set(e, SA_ERR_DEADLINE_EXCEEDED, G_DEADLINE_EXCEEDED, -1, "deadline exceeded (the server cancelled the call)");
        return sa_err_set(e, SA_ERR_CANCELLED, G_CANCELLED, -1, "the server cancelled the call");
    }
    if (h2 == H2_REFUSED_STREAM)
        return sa_err_set(e, SA_ERR_UNAVAILABLE, G_UNAVAILABLE, -1, "the server refused the call (REFUSED_STREAM): it was not processed");
    if (h2 == H2_ENHANCE_YOUR_CALM)
        return sa_err_set(e, SA_ERR_PROTOCOL, G_RESOURCE_EXHAUSTED, -1, "the server reset the call: %s", name);
    if (h2 == H2_INADEQUATE_SECURITY)
        return sa_err_set(e, SA_ERR_PROTOCOL, G_PERMISSION_DENIED, -1, "the server reset the call: %s", name);
    return sa_err_set(e, SA_ERR_PROTOCOL, G_INTERNAL, -1, "the server reset the call before the response was complete: %s", name);
}

static sa_status_t map_response(const sa_h2_stream *s, sa_err *e) {
    int32_t g = s->grpc_status;
    if (g < 0) {                                       /* no grpc-status: the HTTP status says what happened */
        int32_t mapped = http_to_grpc(s->http_status);
        const char *what = "the response has no grpc-status";
        sa_status_t code = mapped == G_UNAVAILABLE ? SA_ERR_UNAVAILABLE : SA_ERR_PROTOCOL;
        if (s->http_status != 200) return sa_err_set(e, code, mapped, -1, "HTTP status %d and no grpc-status", s->http_status);
        if (!s->ctype_ok) what = "the response is not a gRPC response (content-type) and has no grpc-status";
        return sa_err_set(e, code, mapped, -1, "%s", what);
    }
    if (g == 0) {
        if (!s->ctype_ok) return sa_err_set(e, SA_ERR_PROTOCOL, G_INTERNAL, -1, "the response is not a gRPC response (content-type)");
        if (s->resp_len < 5) return sa_err_set(e, SA_ERR_PROTOCOL, G_INTERNAL, -1, "the response has no message");
        return SA_OK;
    }
    switch (g) {
    case G_CANCELLED: return with_text(e, SA_ERR_CANCELLED, g, s, "grpc-status 1: cancelled");
    case G_DEADLINE_EXCEEDED: return with_text(e, SA_ERR_DEADLINE_EXCEEDED, g, s, "grpc-status 4: deadline exceeded");
    case G_UNAVAILABLE: return with_text(e, SA_ERR_UNAVAILABLE, g, s, "grpc-status 14: unavailable");
    default: break;
    }
    sa_err_set(e, SA_ERR_PROTOCOL, g, -1, "grpc-status %d", g);          /* any other status: the library does not expect it */
    use_text(e, s);
    return SA_ERR_PROTOCOL;
}

sa_status_t sa_map_done(const sa_h2_stream *s, uint64_t now_ns, sa_err *e) {
    switch (s->done) {
    case SA_H2_DONE_RESPONSE:
        return map_response(s, e);
    case SA_H2_DONE_RESET:
        return map_reset(s, now_ns, e);
    case SA_H2_DONE_REFUSED:
        return sa_err_set(e, SA_ERR_UNAVAILABLE, G_UNAVAILABLE, -1, "the server did not process the call (refused or past the last stream of a GOAWAY)");
    case SA_H2_DONE_NOT_SENT:
        return sa_err_set(e, SA_ERR_UNAVAILABLE, G_UNAVAILABLE, -1, "the connection was unusable and nothing of the call was sent");
    case SA_H2_DONE_LOST:
        return sa_err_set(e, SA_ERR_UNAVAILABLE, G_UNAVAILABLE, -1, "the connection was lost after the call was sent");
    case SA_H2_DONE_PROTO:
        return with_text(e, SA_ERR_PROTOCOL, G_INTERNAL, s, "protocol error");
    case SA_H2_DONE_DEADLINE:
        return sa_err_set(e, SA_ERR_DEADLINE_EXCEEDED, G_DEADLINE_EXCEEDED, -1, "deadline exceeded");
    default:
        /* RUNNING, or a number that no engine gives: an invariant of the transport is broken. (sa_internal_error is not for the pure
           modules, so the record is made by hand; the transport counts it where it sees it.) */
        return sa_err_set(e, SA_ERR_PROTOCOL, G_INTERNAL, -1, "internal error at sa_map_done");
    }
}
