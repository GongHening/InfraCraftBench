/* sa_client.h - struct sa_client, the object behind the opaque sa_client pointer of simaccel.h.
 *
 * Private to the API layer (sa_api.c) and to the test library (sa_test.c, which has to find the transport of a client). It is not one
 * of the six frozen headers: no other module includes it, and nothing outside the API layer depends on the fields.
 */
#ifndef SA_CLIENT_H
#define SA_CLIENT_H

#include <stdint.h>

#include "sa_conn.h"

struct sa_client {
    sa_tx *tx;                    /* the transport: connection, call slots, fork guard (sa_conn.h) */
    uint32_t call_ms;             /* the deadlines of the calls in milliseconds, the defaults substituted */
    uint32_t step_ms;
    uint32_t load_ms;
    uint32_t import_ms;
};

#endif /* SA_CLIENT_H */
