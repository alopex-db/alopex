# SQL full-text search

Alopex v0.8.10 provides deterministic local full-text search over `TEXT`.
`TO_TSVECTOR`, `TO_TSQUERY`, `PLAINTO_TSQUERY`, `WEBSEARCH_TO_TSQUERY`,
`TS_RANK`, and `TS_HEADLINE` expose the scalar surface. `FTS_SEARCH` exposes
ranked row search and uses a matching `USING FTS` index when one exists.
The v0.8.10 scalar contract represents `tsvector` and `tsquery` values as
canonical `TEXT`; callers pass the output of the constructor functions to
`TS_RANK` and `TS_HEADLINE`.

## Quick start

```sql
CREATE TABLE docs (id INTEGER PRIMARY KEY, body TEXT);
INSERT INTO docs VALUES (1, 'the quick brown fox'), (2, 'database search');

SELECT row_id, document, rank, headline
FROM FTS_SEARCH('docs', 'body', 'quick');

CREATE INDEX docs_body_fts ON docs(body) USING FTS;
```

`FTS_SEARCH(table, column, query [, config])` returns the internal `row_id`, source
document, matched-token ratio, and a `<b>...</b>` headline. Results have the
same semantics before and after index creation. Inserts, updates, deletes,
index drops, and index rebuilds update the index transactionally.
The optional configuration defaults to `simple`; the executor uses only an
index with the same configuration and otherwise performs an equivalent scan.

## Token and query contract

- `simple` lowercases Unicode alphanumeric/underscore runs. CJK text is
  supported as deterministic Unicode runs; v0.8.10 does not claim dictionary
  segmentation or morphological analysis.
- `english` adds deterministic ASCII suffix reduction.
- `japanese` uses Lindera and compiled IPADIC. Official Japanese analyzer
  distribution archives include both the native `alopex-fts-japanese` module
  and the adjacent `ipadic/` dictionary, so the installed bundle works offline.
  Official release assets provide Linux x86_64, macOS arm64, and Windows x86_64
  bundles named `alopex-fts-japanese-{version}-{target}.tar.gz`.
  Set `ALOPEX_FTS_PLUGIN_PATHS` to the absolute module path and restart the
  process. An explicit `ALOPEX_FTS_IPADIC_DIR` can select a different compiled
  dictionary. To prepare an offline archive, run
  `python3 plugins/alopex-fts-japanese/package_offline.py LIBRARY COMPILED_IPADIC ARCHIVE`
  and extract it on a supported OS and architecture. Multiple module paths use
  the platform path-list separator. Removing a path and restarting disables
  that module. A query cannot select a library by filesystem path.
  Known words are matched by dictionary form; unknown words use their surface.
  The analyzer keeps particles and auxiliary verbs in the index. Queries over
  adjacent Japanese text preserve token adjacency as a phrase; whitespace or
  punctuation separates terms and combines them with AND. No particle stop list
  is applied, so users can search particles explicitly and headlines can mark
  them. Fullwidth Latin letters/digits and halfwidth Katakana are compatibility
  folded for matching while headlines retain the original UTF-8 byte spans.
  Select the same configuration for indexing and querying:

  ```sql
  CREATE INDEX articles_body ON articles(body) USING FTS WITH (config = japanese);
  SELECT headline FROM FTS_SEARCH('articles', 'body', '交通', 'japanese');
  ```

  Rust hosts may register an additional versioned tokenizer with
  `alopex_sql::fts::register_analyzer` before opening its indexes. Register the
  same implementation on each startup. Native modules can use the
  versioned descriptor in `plugins/include/alopex_fts_v2.h`. The host reads
  the analyzer identity after initialization and accepts older v1 modules
  through a compatibility adapter. The identity covers the analysis rules
  and effective dictionary. Rebuild an index after changing that identity.

  Document and highlight analysis share the same output. A token carries a
  one-based position, a positive position length and its original UTF-8 byte
  range. Overlapping ranges can represent both a compound and its constituent
  words. Query and prefix analysis use consecutive positions with unit
  lengths. Alternatives at one query position are joined by OR.
  Japanese document analysis includes both lemma and surface forms at the
  same position. Prefix input is analyzed in its surface form. Fullwidth Latin
  letters and digits are folded before analysis. For example, a query for
  `42` matches `４２`, and the headline highlights the original `４２`. Rank counts
  covered positions once, and headline merges overlapping byte ranges.
  `TO_TSVECTOR` returns an error if the position lengths cannot be represented
  in its current format. Existing simple and English indexes remain readable.
- `TO_TSQUERY` supports `&`, `|`, `!`, `<->`, parentheses, and the `:*`
  prefix suffix. Phrase operands containing `AND` or `NOT` are rejected.
  `PLAINTO_TSQUERY` joins distinct positions with `&`.
  `WEBSEARCH_TO_TSQUERY` supports quoted phrases, `-term`, and `OR`.
- FTS index format version `1` stores one posting per distinct normalized term
  and row. The tokenizer and version are part of the persisted-index contract.

Documents are limited to 1 MiB and 65,536 tokens, including alternatives.
Queries are limited to 4 KiB, 1,024 terms, and nesting depth 64.
`FTS_SEARCH` streams matches on both the scan and index paths. An unordered
query can stop once it has produced the requested rows. Ranking or sorting may
need to inspect all matches before returning the requested rows. `LIMIT`,
`OFFSET`, filters, joins, and `WITH TIES` use the normal SQL execution rules.

A configured `MemoryPolicy` can reject an operation that cannot fit its budget
or spill supported operations to disk. HTTP response size and output limits
apply independently. A streaming response can report an error after emitting
rows.

## Compatibility and distribution

Existing tables need no migration. Applications may create an FTS index
online and compare `FTS_SEARCH` results before and after creation; dropping the
index returns the same call to scan execution. Alopex v0.8.10 classifies all
full-text scalar functions and `FTS_SEARCH` as local-only in the distributed
read catalog, so a remote route fails before transport rather than silently
changing semantics.

The runnable SQL fixture is
[`scripts/demo/v08/demo_full_text_search.sql`](../scripts/demo/v08/demo_full_text_search.sql).
