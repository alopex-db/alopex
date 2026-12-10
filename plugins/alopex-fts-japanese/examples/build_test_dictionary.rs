use lindera::dictionary::{resolve_builder, DictionaryKind};
use std::path::PathBuf;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let paths: Vec<PathBuf> = std::env::args_os().skip(1).map(PathBuf::from).collect();
    let [input, output] = paths.as_slice() else {
        return Err("usage: build_test_dictionary INPUT_DIR OUTPUT_DIR".into());
    };
    resolve_builder(DictionaryKind::IPADIC)?.build_dictionary(input, output)?;
    Ok(())
}
