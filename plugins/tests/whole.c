#include "alopex_fts_v1.h"
const char *alopex_fts_name_v1(void) {return "whole";}
const char *alopex_fts_version_v1(void) {return "1";}
int32_t alopex_fts_tokenize_v1(const uint8_t *s,size_t n,void *c,alopex_fts_emit_v1 emit) {
    return n && !emit(c,s,n,0,n);
}
