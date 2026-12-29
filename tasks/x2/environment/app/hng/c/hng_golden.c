// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
/*
 * hng_golden: checks the compiled library against a golden vector file.
 *
 *   hng_golden ../vectors/golden-v1.tsv ../vectors/golden-v2.tsv
 *
 * File format (one vector per line, '#' starts a comment line):
 *   <model name> TAB <input bytes as lower-case hex> TAB <128 comma-separated int16 values>
 * Exit status 0 when every vector matches, 1 on a mismatch or malformed file.
 */
#include "hng.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

static int hexval(int c) {
    if (c >= '0' && c <= '9') {
        return c - '0';
    }
    if (c >= 'a' && c <= 'f') {
        return c - 'a' + 10;
    }
    return -1;
}

/* Reads one line without its newline into a malloc'ed buffer; NULL at end of file. */
static char *read_line(FILE *f, size_t *len_out) {
    size_t cap = 4096;
    size_t len = 0;
    int c = 0;
    char *buf = (char *)malloc(cap);
    if (buf == NULL) {
        return NULL;
    }
    while ((c = fgetc(f)) != EOF) {
        if (c == '\n') {
            break;
        }
        if (len + 1 >= cap) {
            char *bigger;
            cap *= 2;
            bigger = (char *)realloc(buf, cap);
            if (bigger == NULL) {
                free(buf);
                return NULL;
            }
            buf = bigger;
        }
        buf[len++] = (char)c;
    }
    if (c == EOF && len == 0) {
        free(buf);
        return NULL;
    }
    buf[len] = '\0';
    *len_out = len;
    return buf;
}

static int check_line(char *line, unsigned char *input, const char *file, int lineno) {
    char *tab1;
    char *tab2;
    char *p;
    size_t hl;
    size_t n;
    size_t i;
    int16_t got[HNG_DIM];
    int model_id;
    int d;
    int status;

    tab1 = strchr(line, '\t');
    if (tab1 == NULL) {
        fprintf(stderr, "%s:%d: missing model/input separator\n", file, lineno);
        return -1;
    }
    *tab1 = '\0';
    tab2 = strchr(tab1 + 1, '\t');
    if (tab2 == NULL) {
        fprintf(stderr, "%s:%d: missing input/vector separator\n", file, lineno);
        return -1;
    }
    *tab2 = '\0';
    hl = strlen(tab1 + 1);
    if (hl % 2 != 0 || hl / 2 > HNG_MAX_INPUT) {
        fprintf(stderr, "%s:%d: bad input hex length\n", file, lineno);
        return -1;
    }
    n = hl / 2;
    for (i = 0; i < n; i++) {
        int hi = hexval((unsigned char)tab1[1 + 2 * i]);
        int lo = hexval((unsigned char)tab1[2 + 2 * i]);
        if (hi < 0 || lo < 0) {
            fprintf(stderr, "%s:%d: bad hex digit\n", file, lineno);
            return -1;
        }
        input[i] = (unsigned char)(hi * 16 + lo);
    }
    model_id = hng_model_id(line);
    if (model_id == 0) {
        fprintf(stderr, "%s:%d: unknown model %s\n", file, lineno, line);
        return -1;
    }
    status = hng_embed(model_id, input, n, got);
    if (status != HNG_OK) {
        fprintf(stderr, "%s:%d: hng_embed returned %d\n", file, lineno, status);
        return 1;
    }
    p = tab2 + 1;
    for (d = 0; d < HNG_DIM; d++) {
        char *end;
        long expected = strtol(p, &end, 10);
        if (end == p) {
            fprintf(stderr, "%s:%d: bad vector value %d\n", file, lineno, d);
            return -1;
        }
        if ((long)got[d] != expected) {
            fprintf(stderr, "%s:%d: %s dimension %d: got %d, expected %ld\n", file, lineno, line, d,
                    (int)got[d], expected);
            return 1;
        }
        p = end;
        if (d < HNG_DIM - 1) {
            if (*p != ',') {
                fprintf(stderr, "%s:%d: expected ',' after value %d\n", file, lineno, d);
                return -1;
            }
            p++;
        }
    }
    return 0;
}

int main(int argc, char **argv) {
    static unsigned char input[HNG_MAX_INPUT];
    int checked = 0;
    int failed = 0;
    int arg;

    if (argc < 2) {
        fprintf(stderr, "usage: hng_golden FILE.tsv [FILE.tsv ...]\n");
        return 64;
    }
    for (arg = 1; arg < argc; arg++) {
        FILE *f = fopen(argv[arg], "rb");
        char *line;
        size_t len = 0;
        int lineno = 0;
        if (f == NULL) {
            perror(argv[arg]);
            return 1;
        }
        while ((line = read_line(f, &len)) != NULL) {
            int result;
            lineno++;
            if (len == 0 || line[0] == '#') {
                free(line);
                continue;
            }
            result = check_line(line, input, argv[arg], lineno);
            free(line);
            if (result < 0) {
                fclose(f);
                return 1;
            }
            if (result > 0) {
                failed++;
            }
            checked++;
        }
        fclose(f);
    }
    printf("hng_golden: %s, %d vectors checked, %d mismatches\n", hng_version(), checked, failed);
    return (failed == 0 && checked > 0) ? 0 : 1;
}
