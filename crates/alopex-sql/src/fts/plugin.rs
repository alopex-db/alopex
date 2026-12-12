//! Native tokenizer interfaces. Only administrator-configured libraries are loaded.
use super::{
    ANALYZERS, Analyzer, AnalyzerFn, MAX_DOCUMENT_BYTES, MAX_TOKENS, Token, TokenizePurpose,
};
use libloading::Library;
use std::collections::BTreeMap;
use std::ffi::{CStr, c_char, c_void};
use std::sync::LazyLock;

type Emit = extern "C" fn(*mut c_void, *const u8, usize, usize, usize) -> bool;
type Tokenize = unsafe extern "C" fn(*const u8, usize, *mut c_void, Emit) -> i32;
type WithPurpose = unsafe extern "C" fn(u32, *const u8, usize, *mut c_void, Emit) -> i32;
type PositionedEmit = extern "C" fn(*mut c_void, *const u8, usize, usize, usize, usize) -> bool;
type Positioned = unsafe extern "C" fn(u32, *const u8, usize, *mut c_void, PositionedEmit) -> i32;
type Metadata = unsafe extern "C" fn() -> *const c_char;

type GraphEmit = extern "C" fn(*mut c_void, *const u8, usize, usize, usize, usize, usize) -> bool;
type Diagnostic = extern "C" fn(*mut c_void, *const u8, usize);
type InitV2 = unsafe extern "C" fn(*const u8, usize, *mut c_void, Diagnostic) -> i32;
type AnalyzeV2 =
    unsafe extern "C" fn(u32, *const u8, usize, *mut c_void, GraphEmit, Diagnostic) -> i32;
const MAX_DIAGNOSTIC_BYTES: usize = 1024;
const DIAGNOSTIC_TRUNCATION_MARKER: &str = "[truncated]";

#[repr(C)]
struct DescriptorHeader {
    abi_version: u32,
    struct_size: usize,
}

#[repr(C)]
struct Descriptor {
    header: DescriptorHeader,
    name: Option<Metadata>,
    identity: Option<Metadata>,
    init: Option<InitV2>,
    analyze: Option<AnalyzeV2>,
}

enum EntryPoint {
    Legacy(Tokenize),
    WithPurpose(WithPurpose),
    Positioned(Positioned),
    Graph(AnalyzeV2),
}

struct Plugin {
    _library: Library,
    version: String,
    analyze: EntryPoint,
}

struct Registry {
    named: BTreeMap<String, Result<Plugin, String>>,
    load_errors: Vec<String>,
}

fn metadata(lib: &Library, symbol: &[u8]) -> Result<String, String> {
    let getter = unsafe { lib.get::<Metadata>(symbol) }.map_err(|e| e.to_string())?;
    read_metadata(*getter)
}

fn read_metadata(getter: Metadata) -> Result<String, String> {
    let ptr = unsafe { getter() };
    if ptr.is_null() {
        return Err("missing FTS plugin metadata".into());
    }
    unsafe { CStr::from_ptr(ptr) }
        .to_str()
        .map(str::to_owned)
        .map_err(|e| e.to_string())
}

fn load(path: &std::path::Path) -> Result<(String, Result<Plugin, String>), String> {
    if !path.is_absolute() {
        return Err("FTS plugin requires an absolute library path".into());
    }
    let lib = unsafe { Library::new(path) }.map_err(|e| e.to_string())?;
    type GetDescriptor = unsafe extern "C" fn() -> *const DescriptorHeader;
    let descriptor =
        if let Ok(get) = unsafe { lib.get::<GetDescriptor>(b"alopex_fts_descriptor_v2") } {
            let ptr = unsafe { get() };
            let header = unsafe { ptr.as_ref() }.ok_or("missing FTS plugin descriptor")?;
            if header.abi_version != 2 || header.struct_size < size_of::<Descriptor>() {
                return Err("unsupported FTS plugin descriptor version or size".into());
            }
            Some(unsafe { &*ptr.cast::<Descriptor>() })
        } else {
            None
        };
    let name = match descriptor {
        Some(api) => read_metadata(api.name.ok_or("missing FTS plugin name")?)?,
        None => metadata(&lib, b"alopex_fts_name_v1")?,
    };
    if name.is_empty()
        || !name
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
        || ANALYZERS.iter().any(|a| a.name == name)
    {
        return Err(format!("invalid or reserved FTS plugin name '{name}'"));
    }
    let plugin = (|| {
        if let Some(api) = descriptor {
            let analyze = api.analyze.ok_or("missing FTS plugin analyze callback")?;
            if let Some(init) = api.init {
                let dir = path
                    .parent()
                    .and_then(|p| p.to_str())
                    .ok_or("invalid FTS plugin directory")?;
                let mut output = Output::default();
                let status = unsafe {
                    init(
                        dir.as_ptr(),
                        dir.len(),
                        std::ptr::from_mut(&mut output).cast(),
                        diagnostic,
                    )
                };
                output.check(&name, status)?;
            }
            let identity = read_metadata(api.identity.ok_or("missing FTS plugin identity")?)?;
            if identity.is_empty() {
                return Err(format!("empty identity for FTS plugin '{name}'"));
            }
            return Ok(Plugin {
                _library: lib,
                version: format!("abi2:{identity}"),
                analyze: EntryPoint::Graph(analyze),
            });
        }

        type Init = unsafe extern "C" fn(*const u8, usize) -> i32;
        if let Ok(init) = unsafe { lib.get::<Init>(b"alopex_fts_init_v1") } {
            let dir = path
                .parent()
                .and_then(|p| p.to_str())
                .ok_or("invalid FTS plugin directory")?;
            if unsafe { init(dir.as_ptr(), dir.len()) } != 0 {
                return Err(format!("could not initialize FTS plugin '{name}'"));
            }
        }
        let version = metadata(&lib, b"alopex_fts_version_v1")?;
        if version.is_empty() {
            return Err(format!("empty version for FTS plugin '{name}'"));
        }
        let analyze =
            if let Ok(f) = unsafe { lib.get::<Positioned>(b"alopex_fts_tokenize_positions_v1") } {
                EntryPoint::Positioned(*f)
            } else if let Ok(f) = unsafe { lib.get::<WithPurpose>(b"alopex_fts_tokenize_for_v1") } {
                EntryPoint::WithPurpose(*f)
            } else {
                EntryPoint::Legacy(
                    *unsafe { lib.get::<Tokenize>(b"alopex_fts_tokenize_v1") }
                        .map_err(|error| error.to_string())?,
                )
            };
        Ok(Plugin {
            _library: lib,
            version,
            analyze,
        })
    })();
    Ok((name, plugin))
}

static PLUGINS: LazyLock<Registry> = LazyLock::new(|| {
    let mut registry = Registry {
        named: BTreeMap::new(),
        load_errors: Vec::new(),
    };
    if let Some(paths) = std::env::var_os("ALOPEX_FTS_PLUGIN_PATHS") {
        for path in plugin_paths(&paths) {
            match load(&path) {
                Ok((name, plugin)) => {
                    registry
                        .named
                        .entry(name.clone())
                        .and_modify(|slot| *slot = Err(format!("duplicate FTS plugin '{name}'")))
                        .or_insert(plugin);
                }
                Err(error) => registry.load_errors.push(error),
            }
        }
    }
    registry
});

fn plugin_paths(paths: &std::ffi::OsStr) -> Vec<std::path::PathBuf> {
    std::env::split_paths(paths)
        .filter(|path| !path.as_os_str().is_empty())
        .collect()
}

pub(super) fn contains_name(name: &str) -> bool {
    PLUGINS.named.contains_key(name)
}

pub(super) fn find(config: &str) -> Result<Option<Analyzer>, String> {
    if let Some((name, slot)) = PLUGINS.named.get_key_value(&config.to_ascii_lowercase()) {
        let plugin = slot.as_ref().map_err(Clone::clone)?;
        return Ok(Some(Analyzer {
            name,
            version: &plugin.version,
            tokens: AnalyzerFn::WithPurpose(run),
        }));
    }
    if !PLUGINS.load_errors.is_empty() {
        return Err(format!(
            "unavailable FTS analyzer '{config}': {}",
            PLUGINS.load_errors.join("; ")
        ));
    }
    Ok(None)
}

#[derive(Default)]
struct Output {
    tokens: Vec<Token>,
    rejected: bool,
    diagnostic: Option<String>,
}

impl Output {
    fn check(&self, name: &str, status: i32) -> Result<(), String> {
        if self.rejected {
            return Err(format!(
                "FTS plugin '{name}' emitted an invalid token or exceeded the token limit"
            ));
        }
        if status != 0 {
            let reason = self.diagnostic.as_deref().unwrap_or("no diagnostic");
            return Err(format!(
                "FTS plugin '{name}' failed (status {status}): {reason}"
            ));
        }
        Ok(())
    }
}

extern "C" fn diagnostic(context: *mut c_void, data: *const u8, len: usize) {
    if !data.is_null() {
        let bytes = unsafe { std::slice::from_raw_parts(data, len) };
        if let Some(message) = bounded_diagnostic(bytes) {
            unsafe { &mut *context.cast::<Output>() }.diagnostic = Some(message);
        }
    }
}

fn bounded_diagnostic(bytes: &[u8]) -> Option<String> {
    let message = std::str::from_utf8(bytes).ok()?;
    if message.len() <= MAX_DIAGNOSTIC_BYTES {
        return Some(message.to_owned());
    }
    let payload_limit = MAX_DIAGNOSTIC_BYTES - DIAGNOSTIC_TRUNCATION_MARKER.len();
    let mut end = payload_limit.min(message.len());
    while !message.is_char_boundary(end) {
        end -= 1;
    }
    Some(format!("{}{DIAGNOSTIC_TRUNCATION_MARKER}", &message[..end]))
}

extern "C" fn emit(
    context: *mut c_void,
    data: *const u8,
    len: usize,
    start: usize,
    end: usize,
) -> bool {
    let position = unsafe { (*context.cast::<Output>()).tokens.len() + 1 };
    emit_position(context, data, len, start, end, position)
}

extern "C" fn emit_position(
    context: *mut c_void,
    data: *const u8,
    len: usize,
    start: usize,
    end: usize,
    position: usize,
) -> bool {
    emit_graph(context, data, len, start, end, position, 1)
}

extern "C" fn emit_graph(
    context: *mut c_void,
    data: *const u8,
    len: usize,
    start: usize,
    end: usize,
    position: usize,
    position_length: usize,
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
        position,
        position_length,
        start,
        end,
    });
    true
}

fn run(name: &str, input: &str, purpose: TokenizePurpose) -> Result<Vec<Token>, String> {
    let plugin = PLUGINS.named[name].as_ref().map_err(Clone::clone)?;
    let mut output = Output::default();
    let context = std::ptr::from_mut(&mut output).cast();
    let status = unsafe {
        match plugin.analyze {
            EntryPoint::Graph(f) => f(
                purpose as u32,
                input.as_ptr(),
                input.len(),
                context,
                emit_graph,
                diagnostic,
            ),
            EntryPoint::Positioned(f) => f(
                purpose as u32,
                input.as_ptr(),
                input.len(),
                context,
                emit_position,
            ),
            EntryPoint::WithPurpose(f) => {
                f(purpose as u32, input.as_ptr(), input.len(), context, emit)
            }
            EntryPoint::Legacy(f) => f(input.as_ptr(), input.len(), context, emit),
        }
    };
    output.check(name, status)?;
    Ok(output.tokens)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn skips_empty_plugin_path_elements() {
        let paths = std::env::join_paths([
            std::path::Path::new(""),
            std::path::Path::new("first.so"),
            std::path::Path::new(""),
            std::path::Path::new("second.so"),
            std::path::Path::new(""),
        ])
        .unwrap();
        let collected = plugin_paths(&paths);
        assert_eq!(
            collected,
            vec![
                std::path::PathBuf::from("first.so"),
                std::path::PathBuf::from("second.so")
            ]
        );
    }

    #[test]
    fn bounds_diagnostics_at_a_utf8_boundary_and_marks_truncation() {
        let message = format!("{}終", "a".repeat(1022));
        let bounded = bounded_diagnostic(message.as_bytes()).unwrap();
        assert!(bounded.len() <= MAX_DIAGNOSTIC_BYTES);
        assert!(bounded.is_char_boundary(bounded.len()));
        assert!(bounded.ends_with("[truncated]"));
    }

    #[test]
    fn preserves_short_diagnostic_and_rejects_invalid_utf8() {
        assert_eq!(
            bounded_diagnostic("辞書なし".as_bytes()).as_deref(),
            Some("辞書なし")
        );
        assert_eq!(bounded_diagnostic(&[0xff]), None);
    }
}
