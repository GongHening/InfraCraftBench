// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
/* sac_pow.c - the normative definition of sac_pow_neg(x, s) = x^(-s) of the SimAccel device core
 * (simaccel_core.h, sections 1 and 3.8). This file is the definition; the prose in the header is a
 * summary. It has no dependency except <stdint.h> and <string.h>.
 *
 * The result of every call is a function of IEEE-754 binary64 operations only: + - * / and
 * comparisons, in the order written, plus conversions between small integers and binary64 (exact)
 * and a multiplication by a power of two (exact). No libm function, no fused multiply-add, no
 * extended precision. Build with -ffp-contract=off (GCC and Clang contract a*b+c into an FMA by
 * default when the target has one) and without -ffast-math. SimAccel's Python reference model
 * performs the same operations in the same order and is checked against this file bit for bit.
 *
 * Method.  x = 2^e * m with m in (0.7071, 1.4142]; ln m = 2 atanh(t), t = (m - 1) / (m + 1), by the
 * odd series in u = t^2 truncated after the u^10 term (truncation error < 1e-18 relative); log2 x =
 * e + ln m * log2(e); z = s * log2 x; x^(-s) = 2^(-z) = 2^(-n) * exp(-g) with n = floor(z) and
 * g = (z - n) * ln 2 in [0, ln 2), exp by its Taylor series truncated after the g^17 term
 * (truncation error < 1e-18 relative). A result that would be below 2^-1022 (z >= 1022) is exactly 0,
 * so denormals and flush-to-zero modes cannot matter.
 *
 * Accuracy (against the exact value, measured on 70000 pseudo-random points of the domain, the
 * edges and the largest exponents): relative error below 2e-13 (1.2e-13 at the largest exponents);
 * the error is dominated by the rounding of s * log2 x, which grows with z. The accuracy is a
 * property of the design, not part of the contract: the contract is the bit pattern this code
 * produces.
 *
 * Domain: x an integer in [1, 65536], s in [0.6, 120]. Any other argument (including NaN) returns
 * 0.0. */
#include <stdint.h>
#include <string.h>

#include "simaccel_core.h"

static const double K_SQRT2 = 0x1.6a09e667f3bcdp+0;
static const double K_LOG2E = 0x1.71547652b82fep+0;
static const double K_LN2 = 0x1.62e42fefa39efp-1;

/* 1 / (2k + 1), k = 0 .. 10, each the binary64 nearest to the exact quotient. */
static const double K_ATANH[11] = {
    0x1.0000000000000p+0, 0x1.5555555555555p-2, 0x1.999999999999ap-3, 0x1.2492492492492p-3,
    0x1.c71c71c71c71cp-4, 0x1.745d1745d1746p-4, 0x1.3b13b13b13b14p-4, 0x1.1111111111111p-4,
    0x1.e1e1e1e1e1e1ep-5, 0x1.af286bca1af28p-5, 0x1.8618618618618p-5};

/* (-1)^k / k!, k = 0 .. 17, each the binary64 nearest to the exact quotient. */
static const double K_EXPNEG[18] = {
    0x1.0000000000000p+0,  -0x1.0000000000000p+0, 0x1.0000000000000p-1,  -0x1.5555555555555p-3,
    0x1.5555555555555p-5,  -0x1.1111111111111p-7, 0x1.6c16c16c16c17p-10, -0x1.a01a01a01a01ap-13,
    0x1.a01a01a01a01ap-16, -0x1.71de3a556c734p-19, 0x1.27e4fb7789f5cp-22, -0x1.ae64567f544e4p-26,
    0x1.1eed8eff8d898p-29, -0x1.6124613a86d09p-33, 0x1.93974a8c07c9dp-37, -0x1.ae7f3e733b81fp-41,
    0x1.ae7f3e733b81fp-45, -0x1.952c77030ad4ap-49};

double sac_pow_neg(uint32_t x, double s) {
    int e, j, k;
    double m, t, u, p, z, g, q;
    uint64_t bits;

    if (x < 1u || x > 65536u || !(s >= 0.6 && s <= 120.0)) return 0.0;

    /* x = 2^e * m, m in [1, 2): exact, because x < 2^53. */
    e = 0;
    while ((2u << e) <= x) e++;
    m = (double)x / (double)(1u << e);
    if (m > K_SQRT2) { /* m in (sqrt 2, 2): halve (exact) so that m is in (0.7071, 1) */
        m = m * 0.5;
        e++;
    }

    t = (m - 1.0) / (m + 1.0);
    u = t * t;
    p = K_ATANH[10];
    for (k = 9; k >= 0; k--) p = K_ATANH[k] + u * p; /* two roundings per step, never an FMA */
    z = s * ((double)e + (((t + t) * p) * K_LOG2E));
    if (z >= 1022.0) return 0.0;

    k = (int)z;                      /* 0 <= z < 1022: truncation is floor */
    g = (z - (double)k) * K_LN2;     /* z - k is exact */
    q = K_EXPNEG[17];
    for (j = 16; j >= 0; j--) q = K_EXPNEG[j] + g * q;

    /* times 2^-k, built from its bit pattern: k <= 1021, so the factor is a normal number and so
     * is the product (q > 0.5 because g < ln 2). */
    bits = (uint64_t)(1023 - k) << 52;
    {
        double f;
        memcpy(&f, &bits, sizeof f);
        return q * f;
    }
}

static uint64_t fmix64(uint64_t x) {
    x ^= x >> 33;
    x *= 0xff51afd7ed558ccdull;
    x ^= x >> 33;
    x *= 0xc4ceb9fe1a85ec53ull;
    x ^= x >> 33;
    return x;
}

/* Test vector for the numeric kernel. Over the whole grid k = 1 .. 200 (s = 120.0 / k, the one
 * binary64 division) and x = 1 .. 65536:  sum (mod 2^64) of
 *     fmix64( bits(sac_pow_neg(x, s)) ^ (PHI * ((k << 32) | x)) ),   PHI = 0x9E3779B97F4A7C15. */
uint64_t sac_pow_grid_hash(void) {
    uint64_t h = 0, k, x;
    for (k = 1; k <= 200; k++) {
        double s = 120.0 / (double)k;
        for (x = 1; x <= 65536; x++) {
            double w = sac_pow_neg((uint32_t)x, s);
            uint64_t bits;
            memcpy(&bits, &w, sizeof bits);
            h += fmix64(bits ^ (0x9E3779B97F4A7C15ull * ((k << 32) | x)));
        }
    }
    return h;
}
