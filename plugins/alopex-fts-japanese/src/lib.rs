use std::ffi::{c_char, c_void};

#[no_mangle]
pub extern "C" fn alopex_fts_name_v1() -> *const c_char {
    c"japanese".as_ptr()
}
#[no_mangle]
pub extern "C" fn alopex_fts_version_v1() -> *const c_char {
    static ID: std::sync::LazyLock<Option<std::ffi::CString>> =
        std::sync::LazyLock::new(|| dictionary_identity().ok());
    ID.as_ref().map_or(std::ptr::null(), |s| s.as_ptr())
}

fn dictionary_identity() -> std::io::Result<std::ffi::CString> {
    use sha2::{Digest, Sha256};
    let dir = std::env::var_os("ALOPEX_FTS_IPADIC_DIR").ok_or(std::io::ErrorKind::NotFound)?;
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
        let mut input = std::fs::File::open(std::path::Path::new(&dir).join(file))?;
        let mut part = Sha256::new();
        std::io::copy(&mut input, &mut part)?;
        digest.update(part.finalize());
    }
    Ok(std::ffi::CString::new(format!(
        "lindera-0.43.3-ipadic-lemma-v1-{:x}",
        digest.finalize()
    ))
    .unwrap())
}

type Emit = extern "C" fn(*mut c_void, *const u8, usize, usize, usize) -> bool;

/// # Safety
/// The host supplies a valid UTF-8 buffer and synchronous callback for this invocation.
#[no_mangle]
pub unsafe extern "C" fn alopex_fts_tokenize_v1(
    input: *const u8,
    len: usize,
    context: *mut c_void,
    emit: Emit,
) -> i32 {
    let result = std::panic::catch_unwind(|| {
        let text = std::str::from_utf8(unsafe { std::slice::from_raw_parts(input, len) })
            .map_err(|e| e.to_string())?;
        tokenize(text, context, emit)
    });
    if matches!(result, Ok(Ok(()))) {
        0
    } else {
        1
    }
}

fn tokenize(input: &str, context: *mut c_void, emit: Emit) -> Result<(), String> {
    use lindera::{dictionary::load_dictionary_from_path, mode::Mode, segmenter::Segmenter};
    static SEGMENTER: std::sync::LazyLock<Result<Segmenter, String>> =
        std::sync::LazyLock::new(|| {
            let path = std::env::var_os("ALOPEX_FTS_IPADIC_DIR").ok_or(
                "Japanese analyzer requires an external IPADIC dictionary (ALOPEX_FTS_IPADIC_DIR)",
            )?;
            load_dictionary_from_path(std::path::Path::new(&path))
                .map(|dictionary| Segmenter::new(Mode::Normal, dictionary, None))
                .map_err(|error| error.to_string())
        });
    let segmenter = SEGMENTER.as_ref().map_err(Clone::clone)?;
    let mut words = segmenter
        .segment(std::borrow::Cow::Borrowed(input))
        .map_err(|error| error.to_string())?;

    for word in &mut words {
        let start = word.byte_start;
        let end = word.byte_end;
        let surface = &input[start..end];
        if !surface.chars().any(|ch| ch.is_alphanumeric() || ch == '_') {
            continue;
        }

        // IPADIC column 6 is the dictionary form; unknown words use the surface.
        let details = word.details();
        let lemma = details
            .get(6)
            .copied()
            .filter(|value| *value != "*")
            .unwrap_or(surface);
        let term = lemma.to_lowercase();
        if !emit(context, term.as_ptr(), term.len(), start, end) {
            return Err("rejected token".into());
        }
    }
    Ok(())
}
