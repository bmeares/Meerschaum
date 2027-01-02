use crate::build_dir;
use std::process::Command;

pub fn compile(candidate: &meerschaum_plugin::discovery::Candidate) {
    let generated = candidate
        .build
        .as_ref()
        .unwrap()
        .manifest_path
        .parent()
        .unwrap();
    if !generated.join("lib.rs").is_file() {
        let source = meerschaum_plugin::source::packaged_single_file(&candidate.directory)
            .unwrap_or_else(|| candidate.directory.clone());
        meerschaum_plugin::source::prepare_single_file(&source, &candidate.name, generated)
            .unwrap();
    }
    // Compile the generated runtime against the serialization crates already built by Cargo.
    // Legacy fixtures still link the full SDK to exercise the original Arrow ABI.
    // The real Cargo build and shared dependency cache are covered in single_file.rs.
    let dependencies = build_dir::dependency_dirs(&build_dir::profile_dir());
    let lightweight = std::fs::read_to_string(generated.join("lib.rs"))
        .unwrap()
        .contains("extern crate self");
    let dependency = if lightweight {
        "serde_json"
    } else {
        "meerschaum_plugin"
    };
    // Several builds may leave rlibs of the same crate (other features, other serde_core
    // versions) in the shared target directory: try the newest pairs until one links.
    let rlibs = |name| build_dir::rlibs(&dependencies, name);
    std::fs::create_dir_all(candidate.library.parent().unwrap()).unwrap();
    let mut first_error = None;
    for sdk in rlibs(dependency).iter().take(4) {
        for serde in rlibs("serde").iter().take(4) {
            let output = Command::new("rustc")
                .args([
                    "--edition=2024",
                    "--crate-type=cdylib",
                    "--crate-name=fixture",
                ])
                .arg(generated.join("lib.rs"))
                .arg("--extern")
                .arg(format!("{dependency}={}", sdk.display()))
                .arg("--extern")
                .arg(format!("serde={}", serde.display()))
                .args(
                    dependencies
                        .iter()
                        .map(|directory| format!("-Ldependency={}", directory.display())),
                )
                .arg("-o")
                .arg(&candidate.library)
                .output()
                .unwrap();
            if output.status.success() {
                return;
            }
            first_error.get_or_insert(String::from_utf8_lossy(&output.stderr).into_owned());
        }
    }
    panic!("{}", first_error.unwrap_or_default());
}
