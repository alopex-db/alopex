#[cfg(not(target_arch = "wasm32"))]
fn main() -> std::process::ExitCode {
    let mut failed = false;
    for (case, run) in alopex_functional::CASES {
        let result = run();
        eprintln!("{case}: {result:?}");
        failed |= !matches!(result, Ok(true));
    }
    std::process::ExitCode::from(u8::from(failed))
}

#[cfg(target_arch = "wasm32")]
fn main() -> std::process::ExitCode {
    std::process::ExitCode::from(2)
}
