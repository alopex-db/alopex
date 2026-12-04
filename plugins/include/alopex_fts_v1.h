#ifndef ALOPEX_FTS_V1_H
#define ALOPEX_FTS_V1_H
#include <stdbool.h>
#include <stdint.h>
#include <stddef.h>

/* Trusted modules return immutable, process-lifetime NUL-terminated UTF-8.
 * The version identifies analysis semantics, including dictionary content. */
const char *alopex_fts_name_v1(void);
const char *alopex_fts_version_v1(void);
/* Emit UTF-8 normalized terms and original UTF-8 byte ranges synchronously
 * in document order. Stop on false. All buffers remain owned by the caller. */
typedef bool (*alopex_fts_emit_v1)(void *, const uint8_t *, size_t, size_t, size_t);
int32_t alopex_fts_tokenize_v1(const uint8_t *, size_t, void *, alopex_fts_emit_v1);
#endif
