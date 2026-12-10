//! Host-owned, encrypted credentials for a registered isolated team. Each authenticated
//! record holds one team's names and byte strings together. A caller must separately prove
//! its right to manage the team or to prepare a confined Team process.
use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io::{self, Read};
use std::path::{Path, PathBuf};

use aws_lc_rs::aead::{AES_256_GCM, Aad, LessSafeKey, Nonce, UnboundKey};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use uuid::Uuid;

mod runtime;
pub use runtime::Publisher;

const MAX_NAMES: usize = 64;
/// Maximum bytes accepted for one credential.
pub const MAX_VALUE_BYTES: usize = 64 * 1024;
const RECORD_VERSION: u8 = 1;
type Values = BTreeMap<String, Vec<u8>>;

/// The same bounded name is used in the management API and runtime file interface.
pub fn valid_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 64
        && name.as_bytes()[0].is_ascii_alphabetic()
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
}

/// Persistent host storage. The key is provisioned separately and is never regenerated here.
#[derive(Clone)]
pub struct Store {
    records: PathBuf,
    mount: Option<PathBuf>,
    key_file: PathBuf,
}

impl Store {
    /// The persistent store and separately provisioned key under the trusted API root.
    pub fn for_root(root: &Path) -> Self {
        let dir = root.join("api/team-secrets");
        Self {
            records: dir.join("records"),
            key_file: dir.join("master.key"),
            mount: Some(root.join("api/team-secret-runtime")),
        }
    }

    /// Construct a store from trusted host paths.
    pub fn new(records: &Path, key_file: &Path) -> Self {
        Self {
            records: records.into(),
            mount: None,
            key_file: key_file.into(),
        }
    }

    /// Host placement and sandbox policy for both management and periodic publication.
    pub fn host_eligible(team: &crate::access::Team, config: &crate::config::Config) -> bool {
        use crate::team_scope::{
            TeamScope,
            sandbox::{Mode, cached_probe},
        };
        team.is_isolated()
            && team.may_write_plugins()
            && team
                .execution()
                .is_ok_and(|settings| !settings.mode.is_remote())
            && TeamScope::of(team, &Default::default())
                .check_host_execution(config)
                .is_ok()
            && Mode::from_config(config) != Mode::Off
            && cached_probe(Mode::RequireSockets, &config.paths().root_dir)
                .require_sockets_verdict()
                .is_ok()
    }

    /// Read the enrollment identity backed up alongside the encrypted records.
    pub fn catalog_id(&self) -> io::Result<Option<Uuid>> {
        let path = self.records.with_file_name("catalog.id");
        match fs::read_to_string(path) {
            Ok(value) => Uuid::parse_str(&value).map(Some).map_err(io::Error::other),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(e),
        }
    }

    /// Bind a previously empty store after verifying its new enrollment in the catalog.
    pub fn bind_catalog(&self, id: Uuid) -> io::Result<()> {
        let path = self.records.with_file_name("catalog.id");
        crate::team_scope::create_private_dir(path.parent().expect("store directory"))?;
        crate::team_scope::write_private(&path, &id.to_string())
    }

    fn key(&self) -> io::Result<LessSafeKey> {
        let mut options = File::options();
        options.read(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.custom_flags(rustix::fs::OFlags::NOFOLLOW.bits() as i32);
        }
        let mut file = options.open(&self.key_file)?;
        let metadata = file.metadata()?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            if metadata.mode() & 0o077 != 0 || metadata.uid() != rustix::process::geteuid().as_raw()
            {
                return Err(io::Error::other("The team secrets key must be owner-only."));
            }
        }
        if !metadata.is_file() || metadata.len() != 32 {
            return Err(io::Error::other(
                "The team secrets key must contain exactly 32 bytes.",
            ));
        }
        let mut bytes = [0; 32];
        file.read_exact(&mut bytes)?;
        Ok(LessSafeKey::new(
            UnboundKey::new(&AES_256_GCM, &bytes)
                .map_err(|_| io::Error::other("Invalid team secrets key."))?,
        ))
    }

    fn record(&self, team: Uuid) -> io::Result<PathBuf> {
        if team.is_nil() {
            return Err(io::Error::other(
                "Team secrets require a registered team ID.",
            ));
        }
        Ok(self.records.join(team.to_string()))
    }

    fn read(&self, team: Uuid, path: &Path, key: &LessSafeKey) -> io::Result<Values> {
        let encoded = match fs::read_to_string(path) {
            Ok(encoded) => encoded,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(Values::new()),
            Err(e) => return Err(e),
        };
        let invalid = || io::Error::other("Could not authenticate the team secrets record.");
        let mut bytes = STANDARD.decode(encoded).map_err(|_| invalid())?;
        if bytes.first() != Some(&RECORD_VERSION) || bytes.len() < 13 + AES_256_GCM.tag_len() {
            return Err(invalid());
        }
        let nonce = Nonce::try_assume_unique_for_key(&bytes[1..13]).map_err(|_| invalid())?;
        let plain = key
            .open_in_place(nonce, Aad::from(team.as_bytes()), &mut bytes[13..])
            .map_err(|_| invalid())?;
        serde_json::from_slice(plain).map_err(|_| invalid())
    }

    fn update(
        &self,
        team: Uuid,
        publish: bool,
        edit: impl FnOnce(&mut Values) -> io::Result<()>,
    ) -> io::Result<()> {
        let path = self.record(team)?;
        let key = self.key()?;
        let _lock = self.team_lock(&path)?;
        if publish && let Some(mount) = &self.mount {
            runtime::verify_mount(mount)?;
            self.generation(mount)?;
        }
        if !publish {
            self.withdraw_team(team)?;
        }
        let mut values = self.read(team, &path, &key)?;
        edit(&mut values)?;
        let mut nonce = [0; 12];
        getrandom::fill(&mut nonce)
            .map_err(|_| io::Error::other("System randomness unavailable."))?;
        let mut bytes = serde_json::to_vec(&values).map_err(io::Error::other)?;
        key.seal_in_place_append_tag(
            Nonce::assume_unique_for_key(nonce),
            Aad::from(team.as_bytes()),
            &mut bytes,
        )
        .map_err(|_| io::Error::other("Could not encrypt team credentials."))?;
        let mut record = vec![RECORD_VERSION];
        record.extend_from_slice(&nonce);
        record.extend_from_slice(&bytes);
        if values.is_empty() {
            runtime::absent_ok(fs::remove_file(&path))?;
        } else {
            crate::team_scope::write_private(&path, &STANDARD.encode(record))?;
        }
        if publish {
            self.publish(team, &path, &values)?;
        }
        Ok(())
    }

    /// Read the authenticated bytes for delivery by the trusted host launcher.
    pub fn values(&self, team: Uuid) -> io::Result<BTreeMap<String, Vec<u8>>> {
        self.read(team, &self.record(team)?, &self.key()?)
    }

    /// The saved names, sorted. Management has no value-read operation.
    pub fn names(&self, team: Uuid) -> io::Result<Vec<String>> {
        Ok(self.values(team)?.into_keys().collect())
    }

    /// Atomically insert or replace this team's credential.
    pub fn put(&self, team: Uuid, name: &str, value: &[u8]) -> io::Result<()> {
        if !valid_name(name) || value.len() > MAX_VALUE_BYTES {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "Invalid credential name or size.",
            ));
        }
        self.update(team, true, |values| {
            if values.len() >= MAX_NAMES && !values.contains_key(name) {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "Team credential limit reached.",
                ));
            }
            values.insert(name.to_owned(), value.to_vec());
            Ok(())
        })
    }

    /// Remove a named value. Repeated removal succeeds.
    pub fn remove(&self, team: Uuid, name: &str) -> io::Result<()> {
        self.remove_name(team, name, true)
    }

    /// Remove ciphertext while keeping an ineligible team's running projections withdrawn.
    pub fn remove_withdrawn(&self, team: Uuid, name: &str) -> io::Result<()> {
        self.remove_name(team, name, false)
    }

    fn remove_name(&self, team: Uuid, name: &str, publish: bool) -> io::Result<()> {
        if !valid_name(name) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "Invalid credential name.",
            ));
        }
        self.update(team, publish, |values| {
            values.remove(name);
            Ok(())
        })
    }
}
