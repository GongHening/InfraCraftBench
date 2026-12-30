/* simtok_test.h - hooks of libsimtok for the tests; not part of the ABI of simtok.h. They exist only in a library
 * compiled with -DSIMTOK_TESTING (the release build does not export them). */
#ifndef SIMTOK_TEST_H
#define SIMTOK_TEST_H

#include <stddef.h>
#include <stdint.h>

#include "simtok.h"

#ifdef __cplusplus
extern "C" {
#endif

/* The pre-tokens of tokenizer.md section 3, rules 1 to 4, of a text: writes the end offset (exclusive)
 * of every piece to ends[] (at most cap) and returns the number of pieces. The pieces are consecutive
 * from offset 0; the first starts at 0 and piece k starts where piece k-1 ends. Needs no handle. */
SIMTOK_API size_t simtok_x_pretokenize(const uint8_t *text, size_t len, size_t *ends, size_t cap);

#ifdef __cplusplus
}
#endif

#endif /* SIMTOK_TEST_H */
