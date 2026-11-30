//! Per-run-id admission lease for [`crate::Engine`].
//!
//! Serializes caller-supplied run IDs across processes and keeps a renewal heartbeat alive while
//! the run executes. Calling [`RunAdmission::release`] before returning stops the heartbeat task
//! and explicitly releases/disarms the lease so [`LeaseHold::drop`] does not spawn a detached
//! release task during teardown.

use std::collections::HashSet;
use std::sync::{Arc, LazyLock, Mutex};
use std::time::Duration;

use crate::executor::{LeaseHold, LeaseSource};
use crate::instance_state::InstanceState;
use crate::leases::InstanceLeases;
use crate::node::PipeRef;
use crate::reconcile::{ADMISSION_LEASE_METRIC, admission_lease_holder};

/// Run IDs currently admitted inside this process, preserving intra-process mutual exclusion
/// while allowing the persisted lease holder to remain deterministic per `(process_holder, run_id)`.
static ACTIVE_RUN_IDS: LazyLock<Mutex<HashSet<(String, String)>>> =
    LazyLock::new(|| Mutex::new(HashSet::new()));

/// Own a run-id admission lease until the run finishes or is cancelled.
pub(super) struct RunAdmission {
    leases: Arc<InstanceLeases>,
    home_instance: String,
    run_id: String,
    key: PipeRef,
    holder: String,
    lease: LeaseHold<InstanceLeases>,
    heartbeat: Option<tokio::task::JoinHandle<()>>,
}

impl RunAdmission {
    /// Validate and acquire an admission lease for `run_id`, verifying it is not already recorded
    /// in persisted history.
    pub(super) async fn acquire(
        leases: Arc<InstanceLeases>,
        state: &InstanceState,
        plan_authority: Option<&Arc<dyn crate::PlanAuthority>>,
        home_instance: &str,
        process_holder: &str,
        run_id: &str,
    ) -> Result<Self, String> {
        if run_id.is_empty()
            || run_id.len() > 200
            || !run_id
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"_.:-".contains(&b))
        {
            return Err("Invalid run id.".into());
        }
        let local_key = (home_instance.to_string(), run_id.to_string());
        {
            let mut active = ACTIVE_RUN_IDS.lock().unwrap_or_else(|e| e.into_inner());
            if !active.insert(local_key.clone()) {
                return Err(format!("Run id '{run_id}' is already in use."));
            }
        }
        let release_local = || {
            ACTIVE_RUN_IDS
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .remove(&local_key);
        };
        let key = PipeRef::new(home_instance, "mrsm", ADMISSION_LEASE_METRIC, Some(run_id));
        let holder = admission_lease_holder(process_holder, run_id);
        let ttl = Duration::from_secs(300);
        let lease = match LeaseHold::acquire(leases.clone(), key.clone(), holder.clone(), ttl).await
        {
            Ok(Some(lease)) => lease,
            Ok(None) => {
                release_local();
                return Err(format!("Run id '{run_id}' is already in use."));
            }
            Err(e) => {
                release_local();
                return Err(format!("Cannot reserve run id '{run_id}': {e}"));
            }
        };
        let confirmed = match plan_authority {
            Some(authority) => {
                authority
                    .confirms_unused_run_id(home_instance, run_id)
                    .await
            }
            None => Ok(false),
        };
        let occupied = match confirmed {
            Ok(true) => Ok(false),
            Ok(false) => state
                .load_run(run_id)
                .await
                .map(|record| record.is_some())
                .map_err(|error| error.to_string()),
            Err(error) => Err(error),
        };
        match occupied {
            Ok(false) => {}
            Ok(true) => {
                let mut lease = lease;
                let _ = leases.release(&key, &holder).await;
                lease.disarm();
                release_local();
                return Err(format!(
                    "Run id '{run_id}' already exists; choose a new run id."
                ));
            }
            Err(e) => {
                let mut lease = lease;
                let _ = leases.release(&key, &holder).await;
                lease.disarm();
                release_local();
                return Err(format!("Cannot check run id '{run_id}': {e}"));
            }
        }
        let renew_leases = leases.clone();
        let renew_key = key.clone();
        let renew_holder = holder.clone();
        let heartbeat = tokio::spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_secs(30)).await;
                if !renew_leases
                    .renew(&renew_key, &renew_holder, ttl)
                    .await
                    .unwrap_or(false)
                {
                    break;
                }
            }
        });
        Ok(RunAdmission {
            leases,
            home_instance: home_instance.to_string(),
            run_id: run_id.to_string(),
            key,
            holder,
            lease,
            heartbeat: Some(heartbeat),
        })
    }

    /// Explicitly stop the heartbeat task and release the admission lease before returning so
    /// [`LeaseHold::drop`] does not spawn a detached release task at teardown.
    pub(super) async fn release(mut self) {
        if let Some(heartbeat) = self.heartbeat.take() {
            heartbeat.abort();
            let _ = heartbeat.await;
        }
        let _ = self.leases.release(&self.key, &self.holder).await;
        self.lease.disarm();
    }
}

impl Drop for RunAdmission {
    fn drop(&mut self) {
        if let Some(heartbeat) = self.heartbeat.take() {
            heartbeat.abort();
        }
        ACTIVE_RUN_IDS
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&(self.home_instance.clone(), self.run_id.clone()));
    }
}
