//! Parity: recorded passlib-format password hashes, `valid_username`, and token API
//! keys (`fixtures/users.json`).

use crate::common;

use meerschaum_core::Value;
use meerschaum_core::users::{
    Expiration, Token, ab64_decode, hash_password, valid_username, verify_password,
};

#[test]
fn python_hashes_verify_in_rust() {
    let fixture = common::load_fixture("users.json");
    let hashes = fixture.get("hashes").and_then(Value::as_list).unwrap();
    for h in hashes {
        let password = h.get("password").and_then(Value::as_str).unwrap();
        let hash = h.get("hash").and_then(Value::as_str).unwrap();
        assert!(
            verify_password(password, hash).unwrap(),
            "{password:?} should verify against {hash}"
        );
        let parts: Vec<&str> = hash.split('$').collect();
        let rounds: u32 = parts[2].parse().unwrap();
        if rounds > 100_000 {
            continue;
        }
        assert!(!verify_password(&format!("{password}x"), hash).unwrap());

        // With the same salt and rounds, Rust produces the identical string.
        let salt = ab64_decode(parts[3]).unwrap();
        assert_eq!(
            hash_password(password, Some(&salt), Some(rounds)).unwrap(),
            hash
        );
    }
}

#[test]
fn edge_cases_match_python() {
    let fixture = common::load_fixture("users.json");
    for (name, case) in fixture.get("edge_cases").and_then(Value::as_map).unwrap() {
        let hash = case.get("hash").and_then(Value::as_str).unwrap();
        let result = verify_password("pw", hash);
        match (result, case.get("ok")) {
            (Ok(v), Some(expected)) => assert_eq!(Some(v), expected.as_bool(), "{name}"),
            (Err(_), None) => {}
            (r, e) => panic!("{name}: {r:?} vs {e:?}"),
        }
    }
    for (name, ok) in fixture
        .get("valid_username")
        .and_then(Value::as_map)
        .unwrap()
    {
        assert_eq!(
            valid_username(name).success,
            ok.as_bool().unwrap(),
            "{name:?}"
        );
    }
    let api = fixture.get("api_key").unwrap();
    let mut token = Token::new(
        Some("device"),
        Expiration::Default,
        None,
        366,
        chrono::Utc::now(),
    );
    token.id = Some(uuid::Uuid::parse_str(api.get("id").and_then(Value::as_str).unwrap()).unwrap());
    token.secret = api.get("secret").and_then(Value::as_str).map(String::from);
    assert_eq!(
        Some(token.get_api_key().as_str()),
        api.get("key").and_then(Value::as_str)
    );
}

#[test]
fn an_explicit_empty_scope_list_grants_no_permissions() {
    let now = chrono::Utc::now();
    let defaults = Token::new(None, Expiration::Never, None, 366, now);
    assert!(!defaults.scopes.is_empty());
    let empty = Token::new(None, Expiration::Never, Some(vec![]), 366, now);
    assert!(empty.scopes.is_empty());
    assert!(meerschaum_core::access::scopes_to_permissions(&empty.scopes).is_empty());
}
