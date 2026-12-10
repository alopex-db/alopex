#include "alopex_fts_v1.h"

static unsigned observed_purposes;
unsigned observed(void) { return observed_purposes; }
const char *alopex_fts_name_v1(void) { return "probe"; }
const char *alopex_fts_version_v1(void) { return "1"; }

int32_t alopex_fts_tokenize_v1(const uint8_t *text, size_t len, void *ctx,
                               alopex_fts_emit_v1 emit) {
    return 1; /* A purpose-aware host must use the optional entry point. */
}

int32_t alopex_fts_tokenize_for_v1(uint32_t purpose, const uint8_t *text,
                                   size_t len, void *ctx, alopex_fts_emit_v1 emit) {
    if (purpose < ALOPEX_FTS_DOCUMENT || purpose > ALOPEX_FTS_HIGHLIGHT)
        return 1;
    observed_purposes |= 1u << purpose;
    return len && !emit(ctx, text, len, 0, len);
}
