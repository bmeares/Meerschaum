//! Keep secret storage and publication out of implicit grants, including interpreter paths
//! supplied at enforcement time. Only an admitted Team runtime receives its exact directory.
use super::*;

pub(super) fn credential_rules(spec: &Spec, rules: Vec<Rule>, api: bool) -> (Vec<Rule>, Vec<Rule>) {
    let Some(root) = spec
        .canary
        .parent()
        .filter(|p| p.ends_with(super::SCOPES_DIR))
        .and_then(Path::parent)
    else {
        return (rules, Vec::new());
    };
    let root = std::fs::canonicalize(root).unwrap_or_else(|_| lexical(root));
    let store = root.join("api/team-secrets");
    let mount = root.join("api/team-secret-runtime");
    let admitted = spec
        .runtime
        .as_ref()
        .filter(|rt| !api && !rt.api_only && spec.mode == Mode::RequireSockets)
        .and_then(|rt| {
            rt.environment
                .iter()
                .find(|(key, _)| key == "MRSM_TEAM_SECRET_DIR")
        })
        .and_then(|(_, path)| std::fs::canonicalize(path).ok())
        .filter(|dir| {
            dir.parent() == Some(mount.as_path())
                && dir
                    .file_name()
                    .and_then(|s| s.to_str())
                    .and_then(|s| uuid::Uuid::parse_str(s).ok())
                    .is_some_and(|id| !id.is_nil())
        });
    rules.into_iter().partition(|rule| {
        let path = std::fs::canonicalize(&rule.path).unwrap_or_else(|_| lexical(&rule.path));
        if rule.access == Access::Read && admitted.as_ref() == Some(&path) {
            return true;
        }
        ![&store, &mount]
            .iter()
            .any(|dir| path.starts_with(dir) || dir.starts_with(&path))
    })
}
