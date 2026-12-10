# 0016. Isolated teams own named credential files

Status: proposed for 5.2.5. Sources: `meerschaum_core::team_secrets`, `meerschaum_server::routes::teams`, and [the feature specification](https://github.com/bmeares/Meerschaum/issues/317).

## Context

A pipe may need a credential file to authenticate to its source. An isolated team's manager needs to supply and rotate that credential from the console or a local CLI connected to the API. An ordinary member can run arbitrary team code when the team has permission to run code.

## Decision

The main API checks current manager membership and credential scopes on each management request. It lists names and accepts replacement bytes. Console uploads go from the browser to the authenticated Rust route. The API encrypts records under the stable team ID using a separately provisioned host key.

The trusted main API service decrypts and publishes read-only files for an eligible Team process on a dedicated, private tmpfs. The team opts in when its manager saves the first secret. A host job, worker or terminal receives only its own team's directory after the host verifies the execution profile and required sandbox support. API-only, metadata and remote executor contexts receive no credential files. Persistent jobs require the same admission on restart. Pipe parameters retain their original meanings.

## Consequences

Anyone who can run code in a team's sandbox can read or copy that team's keys. Managers control the stored values. The operator holds the master key and can decrypt the store. Rotation changes what the next file open reads. A consumer may retain an open file or an earlier copy, and revocation at the issuing service remains necessary when a credential has been disclosed.

The operator backs up the encrypted store and the key separately. The encrypted store and its owning instance share a random enrollment ID. Switching the API root to a different catalog withdraws runtime files and preserves the encrypted records. An unavailable key, runtime mount or required sandbox prevents credential delivery. Team deletion removes the record and transient files. Team rename preserves the stable ID.
