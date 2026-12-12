#include "alopex_fts_v2.h"
#include <string.h>

static const char *name(void) { return "graph"; }
static const char *identity(void) { return "fixture-v1"; }

static int32_t analyze(uint32_t purpose, const uint8_t *input, size_t len,
                       void *ctx, alopex_fts_emit_v2 emit, alopex_fts_diagnostic_v2 diagnostic) {
    static const char failure[] = "fixture rejected input";
    if (len == 6 && !memcmp(input, "reject", 6)) {
        diagnostic(ctx, (const uint8_t *)failure, sizeof(failure) - 1);
        return 7;
    }

    size_t pos = 0, i = 0;
    while (i < len) {
        if (input[i] == ' ') { ++i; continue; }
        size_t start = i;
        while (i < len && input[i] != ' ') ++i;
        ++pos;
        if ((purpose == ALOPEX_FTS_DOCUMENT || purpose == ALOPEX_FTS_HIGHLIGHT)
            && len - start >= 8 && !memcmp(input + start, "new york", 8)
            && (len == start + 8 || input[start + 8] == ' ')
            && !emit(ctx, (const uint8_t *)"nyc", 3, start, start + 8, pos, 2)) {
            return 1;
        }
        if (!emit(ctx, input + start, i - start, start, i, pos, 1)) return 1;
    }
    return 0;
}

const struct alopex_fts_analyzer_v2 *alopex_fts_descriptor_v2(void) {
    static const struct alopex_fts_analyzer_v2 descriptor = {
        2, sizeof(descriptor), name, identity, NULL, analyze
    };
    return &descriptor;
}
