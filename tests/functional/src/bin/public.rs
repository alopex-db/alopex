use std::process::ExitCode;

#[cfg(not(target_arch = "wasm32"))]
fn main() -> ExitCode {
    let mut args = std::env::args().skip(1);
    let Some(name) = args.next() else {
        return ExitCode::from(2);
    };
    if name == "--check-cases" {
        let expected = alopex_functional::CASES.iter().map(|(id, _)| *id);
        return ExitCode::from(u8::from(!args.eq(expected)));
    }
    if args.next().is_some() {
        return ExitCode::from(2);
    }
    let Some((_, run)) = alopex_functional::CASES.iter().find(|(id, _)| *id == name) else {
        return ExitCode::from(2);
    };
    if matches!(run(), Ok(true)) {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    }
}

#[cfg(target_arch = "wasm32")]
fn main() -> ExitCode {
    ExitCode::from(2)
}
