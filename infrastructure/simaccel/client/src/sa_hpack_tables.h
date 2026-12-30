/* sa_hpack_tables.h - the shape of the generated tables of sa_hpack_tables.c (RFC 7541 Appendix B as a finite-state machine that reads
 * 4 bits at a time). Private to sa_hpack.c and sa_hpack_tables.c; the static table of Appendix A is declared in sa_hpack.h.
 *
 * Not one of the frozen headers: nothing outside the HPACK code may use it. */
#ifndef SA_HPACK_TABLES_H
#define SA_HPACK_TABLES_H

#include <stdint.h>

#include "sa_hpack.h"

#define SA_HUFF_STATES 256      /* 257 symbols make a tree of 256 internal nodes; state 0 is the root */
#define SA_HUFF_SYM    1        /* flags: the symbol .sym is complete */
#define SA_HUFF_FAIL   2        /* flags: the bits reached EOS, which a string must not contain */

struct sa_huff_trans { uint8_t next, flags, sym; };
extern const struct sa_huff_trans sa_huff_fsm[SA_HUFF_STATES][16];   /* [state][next 4 bits] */
extern const uint8_t sa_huff_accept[SA_HUFF_STATES];                 /* 1: a string may end in this state (padding: all ones, < 8 bits) */

#endif /* SA_HPACK_TABLES_H */
