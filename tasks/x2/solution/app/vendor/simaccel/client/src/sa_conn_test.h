/* sa_conn_test.h - a test-only extra of the transport (libsimaccel-test.so and the test programs; never in the release library).
 *
 * Not one of the six frozen headers: it belongs to sa_conn.c, which defines what is declared here. sa_conn.h and simaccel_test.h
 * stay as they are; this file adds the one read-only view that the frozen interface has no room for: the text of the first broken
 * invariant that the checker of the test library found on a client.
 */
#ifndef SA_CONN_TEST_H
#define SA_CONN_TEST_H

#ifndef SIMACCEL_TESTING
#error "sa_conn_test.h is for the test library and the test programs: compile with -DSIMACCEL_TESTING"
#endif

#include "sa_conn.h"

/* The text of the first broken invariant (or failed engine self-check) that the checker found on this client, "" if none. Each
   violation also counts as an internal error (sa_test_counters.internal_error), which the tests assert to be 0. */
const char *sa_tx_test_violation(const sa_tx *t);

#endif /* SA_CONN_TEST_H */
