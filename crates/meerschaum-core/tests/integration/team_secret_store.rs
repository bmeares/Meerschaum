//! Encrypted team credentials are bound to the registered team's stable identity.
use meerschaum_core::team_secrets::Store;
use std::fs;
use uuid::Uuid;

#[test]
fn rotate_restore_and_refuse_a_different_identity_or_key() {
    let root = tempfile::tempdir().unwrap();
    let key = root.path().join("master-key");
    let records = root.path().join("records");
    let team = Uuid::new_v4();
    let other = Uuid::new_v4();
    let store = Store::new(&records, &key);
    let name = "earth_engine";
    let value = b"{\n  \"unit\": \"synthetic_marker\"\n}\n";
    assert!(store.put(team, name, value).is_err());
    meerschaum_core::team_scope::write_private(&key, &"x".repeat(32)).unwrap();
    store.put(team, name, value).unwrap();
    store.put(other, name, b"other-team").unwrap();
    assert_eq!(store.names(team).unwrap(), [name]);
    assert_eq!(store.values(team).unwrap()[name], value);
    let saved = fs::read(records.join(team.to_string())).unwrap();
    assert!(!saved.windows(16).any(|part| part == b"synthetic_marker"));
    store.put(team, name, b"rotated").unwrap();
    assert_eq!(store.values(team).unwrap()[name], b"rotated");
    assert_eq!(store.values(other).unwrap()[name], b"other-team");
    fs::write(records.join(other.to_string()), &saved).unwrap();
    assert!(store.values(other).is_err());
    fs::remove_file(&key).unwrap();
    assert!(store.values(team).is_err());
    meerschaum_core::team_scope::write_private(&key, &"y".repeat(32)).unwrap();
    assert!(store.put(team, name, b"do-not-overwrite").is_err());
    meerschaum_core::team_scope::write_private(&key, &"x".repeat(32)).unwrap();
    fs::write(records.join(team.to_string()), saved).unwrap();
    assert_eq!(store.values(team).unwrap()[name], value);
    store.remove(team, name).unwrap();
    assert!(store.names(team).unwrap().is_empty());
}

#[test]
fn invalid_names_and_oversize_values_fail_before_persisting() {
    let root = tempfile::tempdir().unwrap();
    let key = root.path().join("master-key");
    meerschaum_core::team_scope::write_private(&key, &"x".repeat(32)).unwrap();
    let store = Store::new(&root.path().join("records"), &key);
    let id = Uuid::new_v4();
    for name in ["", ".", "../source", "2first", "a/b", "x\n"] {
        assert!(store.put(id, name, b"value").is_err(), "{name:?}");
    }
    assert!(store.put(id, "name", &[0; 65537]).is_err());
    assert!(store.put(Uuid::nil(), "name", b"value").is_err());
    assert!(store.names(id).unwrap().is_empty());
}
