#ifndef ALOPEX_FTS_V2_H
#define ALOPEX_FTS_V2_H
#include "alopex_fts_v1.h"

/* Callbacks borrow bytes synchronously. Position is one-based and length is
 * positive. Emit in nondecreasing position order. Byte ranges index the
 * original input and may overlap. Return nonzero after reporting a failure.
 * Diagnostic text is UTF-8, at most 1024 bytes, and may reach SQL or HTTP
 * clients. Include a reason that can be acted on without private paths. */
typedef bool (*alopex_fts_emit_v2)(void *, const uint8_t *, size_t, size_t start,
                                  size_t end, size_t position, size_t length);
typedef void (*alopex_fts_diagnostic_v2)(void *, const uint8_t *, size_t);

struct alopex_fts_analyzer_v2 {
    uint32_t abi_version;
    size_t struct_size;
    const char *(*name)(void);
    /* Identity includes analysis rules, effective configuration and dictionary. */
    const char *(*identity)(void);
    int32_t (*init)(const uint8_t *, size_t, void *, alopex_fts_diagnostic_v2);
    int32_t (*analyze)(uint32_t, const uint8_t *, size_t, void *,
                       alopex_fts_emit_v2, alopex_fts_diagnostic_v2);
};

/* The returned descriptor and metadata live as long as the library is loaded. */
const struct alopex_fts_analyzer_v2 *alopex_fts_descriptor_v2(void);
#endif
