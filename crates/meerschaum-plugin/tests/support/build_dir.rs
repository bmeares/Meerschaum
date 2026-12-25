//! Where Cargo put this test's libraries, in both layouts of a profile directory: `deps/`, and since
//! Cargo 1.100 one `build/<package>/<hash>/out/` per compiled unit.

use std::path::PathBuf;

/// The profile directory (`target/debug`) of this test executable, including custom profiles: the
/// ancestor that holds Cargo's lock file.
pub fn profile_dir() -> PathBuf {
    let executable = std::env::current_exe().unwrap();
    executable
        .ancestors()
        .find(|directory| directory.join(".cargo-lock").is_file())
        .unwrap_or_else(|| panic!("{} is not in a Cargo profile", executable.display()))
        .to_path_buf()
}

/// Every directory of compiled dependencies of a profile, for `rustc -L dependency=`.
pub fn dependency_dirs(profile: &std::path::Path) -> Vec<PathBuf> {
    let children = |directory: PathBuf| {
        std::fs::read_dir(directory)
            .into_iter()
            .flatten()
            .flatten()
            .map(|entry| entry.path())
    };
    children(profile.join("build"))
        .flat_map(children)
        .map(|unit| unit.join("out"))
        .chain([profile.join("deps")])
        .filter(|directory| directory.is_dir())
        .collect()
}

/// The rlibs of `name` in `directories`, newest first. Several builds may leave some of the same crate
/// (other features, other versions).
pub fn rlibs(directories: &[PathBuf], name: &str) -> Vec<PathBuf> {
    let (exact, hashed) = (format!("lib{name}.rlib"), format!("lib{name}-"));
    let mut found: Vec<PathBuf> = directories
        .iter()
        .flat_map(|directory| std::fs::read_dir(directory).unwrap().flatten())
        .map(|entry| entry.path())
        .filter(|path| {
            let file = path.file_name().unwrap().to_string_lossy();
            file == exact || (file.starts_with(&hashed) && file.ends_with(".rlib"))
        })
        .collect();
    found.sort_by_key(|path| std::cmp::Reverse(path.metadata().unwrap().modified().unwrap()));
    found
}
