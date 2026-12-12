use lindera::{dictionary::load_dictionary_from_path, mode::Mode, segmenter::Segmenter};
use std::borrow::Cow;
use std::ffi::{c_char, c_void, CString};
use std::sync::OnceLock;
use unicode_normalization::UnicodeNormalization;

static ANALYZER: OnceLock<JapaneseAnalyzer> = OnceLock::new();

struct JapaneseAnalyzer {
    normal: Segmenter,
    decompose: Segmenter,
    identity: CString,
}

type Emit = extern "C" fn(*mut c_void, *const u8, usize, usize, usize, usize, usize) -> bool;
type Diagnostic = extern "C" fn(*mut c_void, *const u8, usize);

#[repr(C)]
pub struct Descriptor {
    abi_version: u32,
    struct_size: usize,
    name: extern "C" fn() -> *const c_char,
    identity: extern "C" fn() -> *const c_char,
    init: extern "C" fn(*const u8, usize, *mut c_void, Diagnostic) -> i32,
    analyze: extern "C" fn(u32, *const u8, usize, *mut c_void, Emit, Diagnostic) -> i32,
}

#[no_mangle]
pub extern "C" fn alopex_fts_descriptor_v2() -> *const Descriptor {
    static DESCRIPTOR: Descriptor = Descriptor {
        abi_version: 2,
        struct_size: size_of::<Descriptor>(),
        name,
        identity,
        init,
        analyze,
    };
    &DESCRIPTOR
}

extern "C" fn name() -> *const c_char {
    c"japanese".as_ptr()
}

extern "C" fn identity() -> *const c_char {
    ANALYZER
        .get()
        .map_or(std::ptr::null(), |analyzer| analyzer.identity.as_ptr())
}

fn ffi_result(
    context: *mut c_void,
    diagnostic: Diagnostic,
    operation: impl FnOnce() -> Result<(), &'static str> + std::panic::UnwindSafe,
) -> i32 {
    let error = match std::panic::catch_unwind(operation) {
        Ok(Ok(())) => return 0,
        Ok(Err(error)) => error,
        Err(_) => "Japanese analyzer panicked",
    };
    diagnostic(context, error.as_ptr(), error.len());
    1
}

extern "C" fn init(
    data: *const u8,
    len: usize,
    context: *mut c_void,
    diagnostic: Diagnostic,
) -> i32 {
    ffi_result(context, diagnostic, || {
        if data.is_null() {
            return Err("missing Japanese analyzer module directory");
        }
        let bytes = unsafe { std::slice::from_raw_parts(data, len) };
        let dir =
            std::str::from_utf8(bytes).map_err(|_| "invalid Japanese analyzer module directory")?;
        let path = std::env::var_os("ALOPEX_FTS_IPADIC_DIR").map_or_else(
            || std::path::Path::new(dir).join("ipadic"),
            std::path::PathBuf::from,
        );
        let identity = dictionary_identity(&path).map_err(|_| "Japanese analyzer requires a readable external IPADIC dictionary; set ALOPEX_FTS_IPADIC_DIR or install ipadic alongside the module")?;
        if let Some(analyzer) = ANALYZER.get() {
            return if analyzer.identity == identity {
                Ok(())
            } else {
                Err("Japanese analyzer already initialized with a different dictionary")
            };
        }
        let dictionary = load_dictionary_from_path(&path).map_err(|_| {
            "could not load external IPADIC dictionary; verify compiled dictionary files"
        })?;
        ANALYZER
            .set(JapaneseAnalyzer {
                normal: Segmenter::new(Mode::Normal, dictionary.clone(), None),
                decompose: Segmenter::new(Mode::Decompose(Default::default()), dictionary, None),
                identity,
            })
            .map_err(|_| "Japanese analyzer was initialized concurrently")
    })
}

fn dictionary_identity(dir: &std::path::Path) -> std::io::Result<std::ffi::CString> {
    use sha2::{Digest, Sha256};
    let mut digest = Sha256::new();
    for file in [
        "char_def.bin",
        "dict.da",
        "dict.vals",
        "dict.words",
        "dict.wordsidx",
        "matrix.mtx",
        "unk.bin",
    ] {
        let mut input = std::fs::File::open(dir.join(file))?;
        let mut part = Sha256::new();
        std::io::copy(&mut input, &mut part)?;
        digest.update(part.finalize());
    }
    Ok(std::ffi::CString::new(format!(
        "lindera-0.43.3-ipadic-graph-v2-{:x}",
        digest.finalize()
    ))
    .unwrap())
}

extern "C" fn analyze(
    purpose: u32,
    input: *const u8,
    len: usize,
    context: *mut c_void,
    emit: Emit,
    diagnostic: Diagnostic,
) -> i32 {
    ffi_result(context, diagnostic, || {
        if input.is_null() || !(1..=4).contains(&purpose) {
            return Err("invalid Japanese analyzer input or purpose");
        }
        let input = unsafe { std::slice::from_raw_parts(input, len) };
        let input =
            std::str::from_utf8(input).map_err(|_| "Japanese analyzer input is not UTF-8")?;
        let analyzer = ANALYZER
            .get()
            .ok_or("Japanese analyzer is not initialized")?;
        let (folded, shifts) = fold_latin_width(input);
        let normal = words(&analyzer.normal, &folded, &shifts)?;
        let document = matches!(purpose, 1 | 4);
        let decomposed = if document {
            words(&analyzer.decompose, &folded, &shifts)?
        } else {
            Vec::new()
        };

        let mut position = 1;
        let mut cursor = 0;
        for word in &normal {
            // Only admit a decomposition whose subwords cover the whole original word.
            while decomposed
                .get(cursor)
                .is_some_and(|part| part.start < word.start)
            {
                cursor += 1;
            }
            let start = cursor;
            while decomposed
                .get(cursor)
                .is_some_and(|part| part.end <= word.end)
            {
                cursor += 1;
            }
            let parts = &decomposed[start..cursor];
            let refinements = parts.len() > 1
                && parts.first().is_some_and(|part| part.start == word.start)
                && parts.last().is_some_and(|part| part.end == word.end)
                && parts.windows(2).all(|pair| pair[0].end == pair[1].start);
            let length = if refinements { parts.len() } else { 1 };
            word.emit(context, emit, position, length, purpose)?;
            if refinements {
                for (offset, part) in parts.iter().enumerate() {
                    part.emit(context, emit, position + offset, 1, purpose)?;
                }
            }
            position += length;
        }
        Ok(())
    })
}

struct Word {
    start: usize,
    end: usize,
    lemma: String,
    surface: String,
}

impl Word {
    fn emit(
        &self,
        context: *mut c_void,
        emit: Emit,
        position: usize,
        length: usize,
        purpose: u32,
    ) -> Result<(), &'static str> {
        let send = |term: &str| {
            if emit(
                context,
                term.as_ptr(),
                term.len(),
                self.start,
                self.end,
                position,
                length,
            ) {
                Ok(())
            } else {
                Err("host rejected Japanese token")
            }
        };
        if purpose == 3 {
            return send(&self.surface);
        }
        send(&self.lemma)?;
        if matches!(purpose, 1 | 4) && self.surface != self.lemma {
            send(&self.surface)?;
        }
        Ok(())
    }
}

// Segment the folded text, but emit byte spans into the original document.
fn fold_latin_width(input: &str) -> (Cow<'_, str>, Vec<(usize, usize)>) {
    if !input.chars().any(is_width_variant) {
        return (Cow::Borrowed(input), Vec::new());
    }
    let mut folded = String::with_capacity(input.len());
    let mut shifts = Vec::new();
    let mut chars = input.char_indices().peekable();
    while let Some((offset, ch)) = chars.next() {
        let mut original_end = offset + ch.len_utf8();
        let mut unit = String::new();
        unit.push(ch);
        if matches!(ch, '\u{ff66}'..='\u{ff9d}')
            && chars
                .peek()
                .is_some_and(|(_, next)| matches!(next, '\u{ff9e}' | '\u{ff9f}'))
        {
            let (mark_offset, mark) = chars.next().unwrap();
            unit.push(mark);
            original_end = mark_offset + mark.len_utf8();
        }
        let normalized = unit.nfkc().collect::<String>();
        folded.push_str(&normalized);
        if normalized != unit {
            shifts.push((folded.len(), original_end - folded.len()));
        }
    }
    if folded == input {
        (Cow::Borrowed(input), Vec::new())
    } else {
        (Cow::Owned(folded), shifts)
    }
}

fn is_width_variant(ch: char) -> bool {
    matches!(ch, '\u{3000}' | '\u{ff01}'..='\u{ffef}')
}

fn words(
    segmenter: &Segmenter,
    input: &str,
    shifts: &[(usize, usize)],
) -> Result<Vec<Word>, &'static str> {
    let mut tokens = segmenter
        .segment(Cow::Borrowed(input))
        .map_err(|_| "Japanese segmentation failed")?;
    let mut words = Vec::new();
    for token in &mut tokens {
        let start = token.byte_start;
        let end = token.byte_end;
        let surface = input
            .get(start..end)
            .ok_or("Japanese tokenizer returned invalid UTF-8 offsets")?;
        if !surface.chars().any(|ch| ch.is_alphanumeric() || ch == '_') {
            continue;
        }
        // IPADIC column 6 is the dictionary form.
        let lemma = token
            .details()
            .get(6)
            .copied()
            .filter(|value| *value != "*" && !value.is_empty())
            .unwrap_or(surface);
        let original = |offset| {
            let i = shifts.partition_point(|&(boundary, _)| boundary <= offset);
            offset + i.checked_sub(1).map_or(0, |j| shifts[j].1)
        };
        words.push(Word {
            start: original(start),
            end: original(end),
            lemma: lemma.to_lowercase(),
            surface: surface.to_lowercase(),
        });
    }
    Ok(words)
}

#[cfg(test)]
mod tests {
    use super::fold_latin_width;

    #[test]
    fn folds_fullwidth_digits_and_halfwidth_voiced_katakana() {
        let (folded, shifts) = fold_latin_width("ＡＩ４２ ｶﾞｲﾄﾞ");
        assert_eq!(folded, "AI42 ガイド");
        assert!(!shifts.is_empty());
        assert!(folded.is_char_boundary(folded.len()));
    }

    #[test]
    fn preserves_original_span_length_after_width_folding() {
        let original = "番４２ｶﾞ";
        let (folded, shifts) = fold_latin_width(original);
        assert_eq!(folded, "番42ガ");
        let (last_boundary, cumulative_shift) = shifts.last().copied().unwrap();
        assert_eq!(last_boundary + cumulative_shift, original.len());
    }
}
