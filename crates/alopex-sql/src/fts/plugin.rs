//! Version-one native tokenizer interface. Only administrator-configured libraries are loaded.
use super::{ANALYZERS, Analyzer, MAX_DOCUMENT_BYTES, MAX_TOKENS, Token};
use libloading::Library;
use std::collections::BTreeMap;
use std::ffi::{CStr, c_char, c_void};
use std::sync::LazyLock;

type Emit = extern "C" fn(*mut c_void, *const u8, usize, usize, usize) -> bool;
type Tokenize = unsafe extern "C" fn(*const u8, usize, *mut c_void, Emit) -> i32;
type Metadata = unsafe extern "C" fn() -> *const c_char;

struct Plugin {
    _library: Library,
    version: String,
    tokenize: Tokenize,
}

static PLUGINS: LazyLock<Result<BTreeMap<String, Plugin>, String>> = LazyLock::new(|| {
    let mut plugins = BTreeMap::new();
    if let Some(paths) = std::env::var_os("ALOPEX_FTS_PLUGIN_PATHS") {
        for path in std::env::split_paths(&paths) {
            if !path.is_absolute() {
                return Err("FTS plugin requires an absolute library path".into());
            }
            // The configured native module is trusted; its exports follow the v1 ABI.
            let lib = unsafe { Library::new(path) }.map_err(|e| e.to_string())?;
            let metadata = |symbol: &[u8]| -> Result<String, String> {
                let getter = unsafe { lib.get::<Metadata>(symbol) }.map_err(|e| e.to_string())?;
                let ptr = unsafe { getter() };
                if ptr.is_null() {
                    return Err("missing FTS plugin metadata".into());
                }
                unsafe { CStr::from_ptr(ptr) }
                    .to_str()
                    .map(str::to_owned)
                    .map_err(|e| e.to_string())
            };
            let name = metadata(b"alopex_fts_name_v1")?;
            let version = metadata(b"alopex_fts_version_v1")?;
            if version.is_empty()
                || name.is_empty()
                || !name
                    .bytes()
                    .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
                || ANALYZERS.iter().any(|a| a.name == name)
                || plugins.contains_key(&name)
            {
                return Err(format!("invalid or duplicate FTS plugin '{name}'"));
            }
            let tokenize = *unsafe { lib.get::<Tokenize>(b"alopex_fts_tokenize_v1") }
                .map_err(|e| e.to_string())?;
            plugins.insert(
                name,
                Plugin {
                    _library: lib,
                    version,
                    tokenize,
                },
            );
        }
    }
    Ok(plugins)
});

pub(super) fn find(config: &str) -> Result<Option<Analyzer>, String> {
    Ok(PLUGINS
        .as_ref()
        .map_err(Clone::clone)?
        .get_key_value(&config.to_ascii_lowercase())
        .map(|(name, p)| Analyzer {
            name,
            version: &p.version,
            tokens: run,
        }))
}

struct Output {
    tokens: Vec<Token>,
    rejected: bool,
}

extern "C" fn emit(
    context: *mut c_void,
    data: *const u8,
    len: usize,
    start: usize,
    end: usize,
) -> bool {
    // Both pointers are borrowed for the duration of this synchronous callback.
    let output = unsafe { &mut *context.cast::<Output>() };
    if output.rejected
        || data.is_null()
        || len == 0
        || len > MAX_DOCUMENT_BYTES
        || output.tokens.len() >= MAX_TOKENS
    {
        output.rejected = true;
        return false;
    }
    let Ok(text) = std::str::from_utf8(unsafe { std::slice::from_raw_parts(data, len) }) else {
        output.rejected = true;
        return false;
    };
    output.tokens.push(Token {
        text: text.into(),
        position: output.tokens.len() + 1,
        start,
        end,
    });
    true
}

fn run(name: &str, input: &str) -> Result<Vec<Token>, String> {
    let plugin = &PLUGINS.as_ref().map_err(Clone::clone)?[name];
    let mut output = Output {
        tokens: Vec::new(),
        rejected: false,
    };
    let status = unsafe {
        (plugin.tokenize)(
            input.as_ptr(),
            input.len(),
            (&mut output as *mut Output).cast(),
            emit,
        )
    };
    if status != 0 || output.rejected {
        return Err(format!("FTS plugin '{name}' failed (status {status})"));
    }
    Ok(output.tokens)
}
