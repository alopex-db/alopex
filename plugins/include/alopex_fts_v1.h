#ifndef ALOPEX_FTS_V1_H
#define ALOPEX_FTS_V1_H
#include <stdbool.h>
#include <stdint.h>
#include <stddef.h>

/* Trusted modules return immutable, process-lifetime NUL-terminated UTF-8.
 * The version identifies analysis semantics, including dictionary content. */
/* Optional initializer. The module directory is borrowed UTF-8, without NUL. */
int32_t alopex_fts_init_v1(const uint8_t *, size_t);
const char *alopex_fts_name_v1(void);
const char *alopex_fts_version_v1(void);
/* Emit UTF-8 normalized terms and original UTF-8 byte ranges synchronously
 * in document order. Stop on false. All buffers remain owned by the caller. */
typedef bool (*alopex_fts_emit_v1)(void *, const uint8_t *, size_t, size_t, size_t);
int32_t alopex_fts_tokenize_v1(const uint8_t *, size_t, void *, alopex_fts_emit_v1);
enum alopex_fts_purpose_v1 { ALOPEX_FTS_DOCUMENT=1, ALOPEX_FTS_QUERY=2, ALOPEX_FTS_PREFIX=3, ALOPEX_FTS_HIGHLIGHT=4 };
/* Optional. Hosts fall back to tokenize_v1 for older modules. */
int32_t alopex_fts_tokenize_for_v1(uint32_t purpose, const uint8_t *, size_t, void *, alopex_fts_emit_v1);
/* Optional positioned output. Positions begin at one and advance by one.
 * Alternatives at the same position must cover the same source byte range. */
typedef bool (*alopex_fts_emit_position_v1)(void *, const uint8_t *, size_t, size_t, size_t, size_t position);
int32_t alopex_fts_tokenize_positions_v1(uint32_t, const uint8_t *, size_t, void *, alopex_fts_emit_position_v1);
#endif
