//! Shared PEP 440 version comparison for plugin registries and CLI upgrade checks.

/// Compare valid PEP 440 versions, including epochs, pre/dev/post releases and local versions.
/// Invalid versions compare false; callers needing an error can use [`parse_version`].
pub fn version_ge(a: &str, b: &str) -> bool {
    match (parse_version(a), parse_version(b)) {
        (Ok(a), Ok(b)) => a >= b,
        _ => false,
    }
}

/// Parse a version using the same ordering rules as Python's `packaging.version.Version`.
pub fn parse_version(value: &str) -> Result<pep440_rs::Version, pep440_rs::VersionParseError> {
    value.parse()
}

/// Whether `version` satisfies a PEP 440 specifier set such as `>=2.0.0` or `>=1.2,<2`.
/// Returns `None` when either side does not parse, so callers can tell "unknown" from "no".
pub fn version_satisfies(version: &str, specifiers: &str) -> Option<bool> {
    let version = parse_version(version).ok()?;
    let specifiers: pep440_rs::VersionSpecifiers = specifiers.trim().parse().ok()?;
    Some(specifiers.contains(&version))
}

/// A plugin's `__version__` from its source, as v4's `Plugin._install` reads it (and so
/// `register plugins`, an install and a team terminal's publish): the first line containing
/// `__version__` followed by `=` gives `literal_eval(line.split('=')[1])`, the `str()` of the
/// value (`None` declares nothing). `Err` is the exception `literal_eval` would raise.
pub fn declared_version(source: &str) -> Result<Option<String>, String> {
    static ASSIGNMENT: std::sync::LazyLock<regex::Regex> =
        std::sync::LazyLock::new(|| regex::Regex::new(r"__version__(\s?)=").expect("pattern"));
    let Some(line) = source
        .lines()
        .find(|line| line.contains("__version__") && ASSIGNMENT.is_match(line.trim()))
    else {
        return Ok(None);
    };
    let value = line.split('=').nth(1).unwrap_or_default().trim();
    match crate::pyfmt::literal_eval(value) {
        Ok(crate::Value::Null) => Ok(None),
        Ok(value) => Ok(Some(crate::pyfmt::py_str(&value))),
        Err(_) => Err("malformed node or string".to_string()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn declared_versions_follow_plugin_install() {
        let declared = |text: &str| declared_version(text);
        assert_eq!(
            declared("import os\n__version__ = '1.2.3'\n"),
            Ok(Some("1.2.3".into()))
        );
        assert_eq!(declared("__version__='2.0'\n"), Ok(Some("2.0".into())));
        // A trailing comment, as `ast.literal_eval` reads it.
        assert_eq!(
            declared("__version__ = '1.0'  # bump on release\n"),
            Ok(Some("1.0".into()))
        );
        // A line mentioning the name without `=` does not count.
        assert_eq!(declared("# __version__ is below\nx = 1\n"), Ok(None));
        assert_eq!(declared("x = 1\n"), Ok(None));
        // v4 splits the line on every `=`: a value holding one does not evaluate.
        assert!(declared("__version__ = 'a=b'\n").is_err());
        assert!(declared("__version__ = oops\n").is_err());
        // Not a string: its `str()`; `None` declares nothing.
        assert_eq!(declared("__version__ = 2\n"), Ok(Some("2".into())));
        assert_eq!(declared("__version__ = None\n"), Ok(None));
    }

    #[test]
    fn specifier_matching() {
        assert_eq!(version_satisfies("3.0.2", ">=3.0.2"), Some(true));
        assert_eq!(version_satisfies("3.0.1", ">=3.0.2"), Some(false));
        assert_eq!(version_satisfies("1.5", ">=1.2,<2"), Some(true));
        assert_eq!(version_satisfies("2.0.0rc1", ">=2.0.0rc1"), Some(true));
        assert_eq!(version_satisfies("2.0.0-rc1", ">=2.0.0"), Some(false));
        assert_eq!(version_satisfies("invalid", ">=1.0"), None);
        assert_eq!(version_satisfies("1.0", "not a specifier"), None);
    }

    #[test]
    fn pep440_ordering() {
        for (a, b) in [
            ("1.0", "1.0.0"),
            ("1!0", "9999"),
            ("1.0.post1", "1.0"),
            ("1.0rc1", "1.0b9"),
            ("1.0a1", "1.0.dev9"),
            ("1.0+1", "1.0+abc"),
            ("1.0.post1", "1.0.post1.dev1"),
            ("1.0a1", "1.0a1.dev1"),
            ("v1.0", "1.0"),
        ] {
            assert!(version_ge(a, b), "{a} >= {b}");
        }
        assert!(!version_ge("1.0rc1", "1.0"));
        assert!(!version_ge("invalid", "1.0"));
    }
}
