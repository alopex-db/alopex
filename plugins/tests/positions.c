#include "alopex_fts_v1.h"
#include <string.h>

const char *alopex_fts_name_v1(void) { return "positions"; }
const char *alopex_fts_version_v1(void) { return "1"; }
int32_t alopex_fts_tokenize_v1(const uint8_t *s, size_t n, void *ctx, alopex_fts_emit_v1 emit) {
    return 1;
}
int32_t alopex_fts_tokenize_positions_v1(uint32_t purpose, const uint8_t *s, size_t n,
                                         void *ctx, alopex_fts_emit_position_v1 emit) {
    size_t pos = 0, i = 0;
    while (i < n) {
        if (s[i] == ' ') { ++i; continue; }
        size_t start = i;
        while (i < n && s[i] != ' ') ++i;
        size_t len = i - start;
        if (!emit(ctx, s + start, len, start, i, ++pos)) return 1;
        if (len == strlen("東京") && !memcmp(s + start, "東京", len) &&
            !emit(ctx, (const uint8_t *)"とうきょう", strlen("とうきょう"), start, i, pos)) return 1;
    }
    return 0;
}
