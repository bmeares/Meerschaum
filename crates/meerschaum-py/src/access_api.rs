//! The access model for the Python façade: `meerschaum.core.access` calls
//! these, so the console and the Python API apply exactly the rules the API server applies
//! ([`meerschaum_core::access`]).
//!
//! Two kinds of bindings:
//!
//! - **Rules** (pure, no I/O): permissions, roles, pipe access, locks, `can_see` / `can_edit` /
//!   `can_manage_access` / `can_lock` / `can_see_email`. Principals, accesses and teams cross the
//!   boundary as plain values: a principal is a dict (or object) with `username`, `is_admin`,
//!   `permissions` and `teams` (`[(name, role), ...]`), an access a dict with `owner`, `team`,
//!   `visibility` and `edit`.
//! - **Stores** over an instance (the `pipe` / `context` arguments of the other `_core.pipe_*`
//!   bindings, as `status_api` takes them): teams, a pipe's locks and access, a user's
//!   permissions. They call the instance connector's trait methods, so an `api:` instance asks
//!   its server, SQL and Valkey instances write directly, and custom instances go through the
//!   worker.

use meerschaum_connector::InstanceConnector;
use meerschaum_core::access::{
    self, EditMode, LockOp, Locks, PipeAccess, Principal, Role, Team, TeamGrants, TeamRole,
    Visibility,
};
use meerschaum_core::users::User;
use meerschaum_core::{Map, Value};
use pyo3::exceptions::{PyRuntimeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{PyDict, PyList, PyTuple};

use crate::convert::{core_to_py, py_to_core};
use crate::facade;
use crate::pipe_bridge::{ParamsView, core_pipe};
use crate::status_api::instance_of;
use crate::sync_api::DebugGuard;

// ---------------------------------------------------------------------------------------------
// Conversions
// ---------------------------------------------------------------------------------------------

/// `obj[name]` for a mapping, else `getattr(obj, name)`; `None` when missing or `None`.
fn field<'py>(obj: &Bound<'py, PyAny>, name: &str) -> PyResult<Option<Bound<'py, PyAny>>> {
    let value = if let Ok(d) = obj.cast::<PyDict>() {
        d.get_item(name)?
    } else if obj.hasattr(name)? {
        Some(obj.getattr(name)?)
    } else {
        None
    };
    Ok(value.filter(|v| !v.is_none()))
}

fn strings(obj: Option<&Bound<'_, PyAny>>) -> PyResult<Vec<String>> {
    let Some(obj) = obj else {
        return Ok(Vec::new());
    };
    if let Ok(s) = obj.extract::<String>() {
        return Ok(s
            .split(',')
            .map(|p| p.trim().to_string())
            .filter(|p| !p.is_empty())
            .collect());
    }
    let mut out = Vec::new();
    for item in obj.try_iter()? {
        out.push(item?.str()?.to_string());
    }
    Ok(out)
}

fn team_role(obj: &Bound<'_, PyAny>) -> PyResult<TeamRole> {
    let text = obj.str()?.to_string();
    TeamRole::parse(&text).ok_or_else(|| {
        PyValueError::new_err(format!(
            "Invalid team role '{text}': use 'member' or 'manager'."
        ))
    })
}

/// A principal's teams: `[(name, role), ...]`, `[{"name", "role"}, ...]` or `{name: role}`.
fn teams_of(obj: Option<&Bound<'_, PyAny>>) -> PyResult<Vec<(String, TeamRole)>> {
    let Some(obj) = obj else {
        return Ok(Vec::new());
    };
    let mut out = Vec::new();
    if let Ok(d) = obj.cast::<PyDict>() {
        for (k, v) in d.iter() {
            out.push((k.str()?.to_string(), team_role(&v)?));
        }
        return Ok(out);
    }
    for item in obj.try_iter()? {
        let item = item?;
        if let Some(name) = field(&item, "name")?.filter(|_| item.cast::<PyDict>().is_ok()) {
            let role = match field(&item, "role")? {
                Some(r) => team_role(&r)?,
                None => TeamRole::Member,
            };
            out.push((name.str()?.to_string(), role));
            continue;
        }
        let (name, role): (Bound<'_, PyAny>, Bound<'_, PyAny>) = item.extract()?;
        out.push((name.str()?.to_string(), team_role(&role)?));
    }
    Ok(out)
}

/// A principal from a dict or an object with `username`, `is_admin`, `permissions`, `teams`.
fn principal_of(obj: &Bound<'_, PyAny>) -> PyResult<Principal> {
    let username = field(obj, "username")?
        .map(|u| u.str().map(|s| s.to_string()))
        .transpose()?
        .unwrap_or_default();
    let is_admin = field(obj, "is_admin")?
        .map(|v| v.is_truthy())
        .transpose()?
        .unwrap_or(false);
    let permissions = strings(field(obj, "permissions")?.as_ref())?
        .into_iter()
        .collect();
    let teams = teams_of(field(obj, "teams")?.as_ref())?;
    let grants = match field(obj, "grants")?.filter(|g| !g.is_none()) {
        Some(grants) => grants_of(&grants)?,
        None => TeamGrants::default(),
    };
    Ok(Principal::new(&username, is_admin, permissions, teams).with_grants(grants))
}

/// A principal's team grants: `{"isolated", "connectors", "plugins", "plugins_write",
/// "instance"}` (a dict or an object; every key is optional).
fn grants_of(obj: &Bound<'_, PyAny>) -> PyResult<TeamGrants> {
    let flag = |name: &str| -> PyResult<bool> {
        Ok(match field(obj, name)? {
            Some(v) => v.is_truthy()?,
            None => false,
        })
    };
    Ok(TeamGrants {
        isolated: flag("isolated")?,
        connectors: strings(field(obj, "connectors")?.filter(|v| !v.is_none()).as_ref())?
            .into_iter()
            .collect(),
        plugins: strings(field(obj, "plugins")?.filter(|v| !v.is_none()).as_ref())?
            .into_iter()
            .collect(),
        plugins_write: flag("plugins_write")?,
        instance: field(obj, "instance")?
            .filter(|v| !v.is_none())
            .map(|v| v.str().map(|s| s.to_string()))
            .transpose()?
            .filter(|s| !s.trim().is_empty()),
        runs_code: flag("runs_code")?,
    })
}

fn grants_to_py<'py>(py: Python<'py>, grants: &TeamGrants) -> PyResult<Bound<'py, PyDict>> {
    let out = PyDict::new(py);
    out.set_item("isolated", grants.isolated)?;
    out.set_item("connectors", grants.connectors.iter().collect::<Vec<_>>())?;
    out.set_item("plugins", grants.plugins.iter().collect::<Vec<_>>())?;
    out.set_item("plugins_write", grants.plugins_write)?;
    out.set_item("instance", grants.instance.clone())?;
    out.set_item("runs_code", grants.runs_code)?;
    Ok(out)
}

fn access_of(obj: Option<&Bound<'_, PyAny>>) -> PyResult<PipeAccess> {
    match obj {
        None => Ok(PipeAccess::default()),
        Some(o) if o.is_none() => Ok(PipeAccess::default()),
        Some(o) => Ok(PipeAccess::from_value(Some(&py_to_core(o)?))),
    }
}

fn access_to_py<'py>(py: Python<'py>, access: &PipeAccess) -> PyResult<Bound<'py, PyAny>> {
    core_to_py(py, &access.to_value())
}

fn locks_of(obj: Option<&Bound<'_, PyAny>>) -> PyResult<Locks> {
    match obj {
        None => Ok(Locks::new()),
        Some(o) if o.is_none() => Ok(Locks::new()),
        Some(o) => Ok(Locks::from_value(Some(&py_to_core(o)?))),
    }
}

fn op_of(text: &str) -> PyResult<LockOp> {
    LockOp::parse(text).ok_or_else(|| {
        PyValueError::new_err(format!(
            "Unknown write '{text}': use edit, sync, replace, deduplicate, clear, drop, flush, \
             schema, delete, delete_and_drop (or rebuild)."
        ))
    })
}

fn role_of(text: Option<&str>) -> PyResult<Role> {
    match text {
        None => Ok(access::DEFAULT_ROLE),
        Some(t) => Role::parse(t).ok_or_else(|| {
            PyValueError::new_err(format!(
                "Invalid role '{t}': use viewer, editor, operator or admin."
            ))
        }),
    }
}

fn map_of(obj: Option<&Bound<'_, PyAny>>) -> PyResult<Option<Map>> {
    match obj {
        None => Ok(None),
        Some(o) if o.is_none() => Ok(None),
        Some(o) => match py_to_core(o)? {
            Value::Map(m) => Ok(Some(m)),
            Value::Null => Ok(None),
            other => Err(PyValueError::new_err(format!(
                "Expected a dictionary, not {}.",
                other.type_name()
            ))),
        },
    }
}

fn team_of(obj: &Bound<'_, PyAny>) -> PyResult<Team> {
    let mut value = py_to_core(obj)?;
    if !value.is_map() {
        // An object with `name`, `id`, `members` and `attributes` (`mrsm.Team`).
        let dict = PyDict::new(obj.py());
        for key in ["id", "name", "members", "attributes"] {
            if let Some(v) = field(obj, key)? {
                dict.set_item(key, v)?;
            }
        }
        value = py_to_core(dict.as_any())?;
    }
    Team::from_value(&value).ok_or_else(|| PyValueError::new_err("A team needs a name."))
}

fn team_to_py<'py>(py: Python<'py>, team: &Team) -> PyResult<Bound<'py, PyAny>> {
    core_to_py(py, &team.to_value())
}

fn names(permissions: &access::Permissions) -> Vec<String> {
    access::ordered_permissions(permissions)
}

fn user_teams_to_py<'py>(
    py: Python<'py>,
    teams: &[(String, TeamRole)],
) -> PyResult<Bound<'py, PyList>> {
    let out = PyList::empty(py);
    for (name, role) in teams {
        out.append(PyTuple::new(py, [name.as_str(), role.name()])?)?;
    }
    Ok(out)
}

fn tuple_of(res: meerschaum_core::SuccessTuple) -> (bool, String) {
    (res.success, res.message)
}

// ---------------------------------------------------------------------------------------------
// Rules
// ---------------------------------------------------------------------------------------------

/// `_core.access_all_permissions()`: every permission, in order.
#[pyfunction]
pub fn access_all_permissions() -> Vec<String> {
    access::ALL_PERMISSIONS
        .iter()
        .map(|p| p.to_string())
        .collect()
}

/// `_core.access_permission_descriptions()`: `{permission: description}`.
#[pyfunction]
pub fn access_permission_descriptions(py: Python<'_>) -> PyResult<Bound<'_, PyDict>> {
    let out = PyDict::new(py);
    for p in access::ALL_PERMISSIONS {
        out.set_item(p, access::permission_description(p).unwrap_or_default())?;
    }
    Ok(out)
}

/// `_core.access_role_permissions(role)`: a role preset's permissions.
#[pyfunction]
pub fn access_role_permissions(role: &str) -> PyResult<Vec<String>> {
    Ok(names(&role_of(Some(role))?.permissions()))
}

/// `_core.access_resolve_default_role(configured, legacy_actions_non_admin)`.
#[pyfunction]
#[pyo3(signature = (configured=None, legacy_actions_non_admin=None))]
pub fn access_resolve_default_role(
    configured: Option<&str>,
    legacy_actions_non_admin: Option<bool>,
) -> String {
    access::resolve_default_role(configured, legacy_actions_non_admin)
        .name()
        .to_string()
}

/// `_core.access_effective_permissions(user_type, scopes, default_role)`.
#[pyfunction]
#[pyo3(signature = (user_type=None, scopes=None, default_role=None))]
pub fn access_effective_permissions(
    user_type: Option<&str>,
    scopes: Option<&Bound<'_, PyAny>>,
    default_role: Option<&str>,
) -> PyResult<Vec<String>> {
    let scopes = match scopes.filter(|s| !s.is_none()) {
        Some(s) => Some(strings(Some(s))?),
        None => None,
    };
    Ok(names(&access::effective_permissions(
        user_type,
        scopes.as_deref(),
        role_of(default_role)?,
    )))
}

/// `_core.access_user_permissions(user_type, attributes, default_role)`.
#[pyfunction]
#[pyo3(signature = (user_type=None, attributes=None, default_role=None))]
pub fn access_user_permissions(
    user_type: Option<&str>,
    attributes: Option<&Bound<'_, PyAny>>,
    default_role: Option<&str>,
) -> PyResult<Vec<String>> {
    let attributes = map_of(attributes)?;
    Ok(names(&access::user_permissions(
        user_type,
        attributes.as_ref(),
        role_of(default_role)?,
    )))
}

/// `_core.access_user_role(user_type, attributes, default_role)`.
#[pyfunction]
#[pyo3(signature = (user_type=None, attributes=None, default_role=None))]
pub fn access_user_role(
    user_type: Option<&str>,
    attributes: Option<&Bound<'_, PyAny>>,
    default_role: Option<&str>,
) -> PyResult<String> {
    let attributes = map_of(attributes)?;
    Ok(
        access::user_role(user_type, attributes.as_ref(), role_of(default_role)?)
            .name()
            .to_string(),
    )
}

/// `_core.access_attributes_with_role(attributes, role)`.
#[pyfunction]
#[pyo3(signature = (attributes, role))]
pub fn access_attributes_with_role<'py>(
    py: Python<'py>,
    attributes: Option<&Bound<'py, PyAny>>,
    role: &str,
) -> PyResult<Bound<'py, PyAny>> {
    let attributes = map_of(attributes)?.unwrap_or_default();
    core_to_py(
        py,
        &Value::Map(access::attributes_with_role(
            &attributes,
            role_of(Some(role))?,
        )),
    )
}

/// `_core.access_attributes_with_permissions(attributes, permissions)`.
#[pyfunction]
#[pyo3(signature = (attributes, permissions))]
pub fn access_attributes_with_permissions<'py>(
    py: Python<'py>,
    attributes: Option<&Bound<'py, PyAny>>,
    permissions: &Bound<'py, PyAny>,
) -> PyResult<Bound<'py, PyAny>> {
    let attributes = map_of(attributes)?.unwrap_or_default();
    let permissions = strings(Some(permissions))?;
    core_to_py(
        py,
        &Value::Map(access::attributes_with_permissions(
            &attributes,
            &permissions,
        )),
    )
}

/// `_core.access_token_permissions(token_scopes, user_permissions)`.
#[pyfunction]
pub fn access_token_permissions(
    token_scopes: &Bound<'_, PyAny>,
    user_permissions: &Bound<'_, PyAny>,
) -> PyResult<Vec<String>> {
    let scopes = strings(Some(token_scopes))?;
    let user: access::Permissions = strings(Some(user_permissions))?.into_iter().collect();
    Ok(names(&access::token_permissions(&scopes, &user)))
}

/// `_core.access_credential_permissions(user_type, attributes, default_role, granted)`: what a
/// credential granting `granted` may do for its owner (`access::credential_permissions` over
/// `access::credential_owner_permissions`), the rule the Rust server applies.
#[pyfunction]
#[pyo3(signature = (user_type, attributes, default_role, granted))]
pub fn access_credential_permissions(
    user_type: Option<&str>,
    attributes: Option<&Bound<'_, PyAny>>,
    default_role: Option<&str>,
    granted: &Bound<'_, PyAny>,
) -> PyResult<Vec<String>> {
    let attributes = map_of(attributes)?;
    let owner = access::credential_owner_permissions(
        user_type,
        attributes.as_ref(),
        role_of(default_role)?,
    );
    let granted = strings(Some(granted))?;
    Ok(names(&access::credential_permissions(&owner, &granted)))
}

/// `_core.access_narrow_to_token_scopes(claimed, token_scopes)`: a token JWT's scopes narrowed
/// to its token's current scopes.
#[pyfunction]
pub fn access_narrow_to_token_scopes(
    claimed: &Bound<'_, PyAny>,
    token_scopes: &Bound<'_, PyAny>,
) -> PyResult<Vec<String>> {
    let claimed = strings(Some(claimed))?;
    let token = strings(Some(token_scopes))?;
    Ok(access::narrow_to_token_scopes(&claimed, &token))
}

/// `_core.access_pipe_access(parameters)`: the access in a pipe's parameters (normalized).
#[pyfunction]
pub fn access_pipe_access<'py>(
    py: Python<'py>,
    parameters: &Bound<'py, PyAny>,
) -> PyResult<Bound<'py, PyAny>> {
    let parameters = map_of(Some(parameters))?.unwrap_or_default();
    access_to_py(py, &PipeAccess::from_parameters(&parameters))
}

/// `_core.access_parse_access(value)`: a strict parse of an `access` value (raises `ValueError`
/// on unknown keys, visibilities or edit modes); the normalized dict.
#[pyfunction]
pub fn access_parse_access<'py>(
    py: Python<'py>,
    value: &Bound<'py, PyAny>,
) -> PyResult<Bound<'py, PyAny>> {
    let access = PipeAccess::parse(&py_to_core(value)?).map_err(PyValueError::new_err)?;
    access_to_py(py, &access)
}

/// `_core.access_visibilities()` and `_core.access_edit_modes()`.
#[pyfunction]
pub fn access_visibilities() -> Vec<&'static str> {
    Visibility::ALL.iter().map(Visibility::name).collect()
}

/// See [`access_visibilities`].
#[pyfunction]
pub fn access_edit_modes() -> Vec<&'static str> {
    EditMode::ALL.iter().map(EditMode::name).collect()
}

/// `_core.access_locks(value)`: lock names from a `locks` value (or a pipe's parameters, when
/// `value` is a dict), unknown names left out.
#[pyfunction]
pub fn access_locks(value: &Bound<'_, PyAny>) -> PyResult<Vec<String>> {
    let core = py_to_core(value)?;
    let locks = match &core {
        Value::Map(m) => Locks::from_parameters(m),
        other => Locks::from_value(Some(other)),
    };
    Ok(locks.names())
}

/// `_core.access_parse_locks(value)`: a strict parse of locks a person gave (names or a
/// comma-separated text; empty is `all`); raises `ValueError` on an unknown name.
#[pyfunction]
pub fn access_parse_locks(value: &Bound<'_, PyAny>) -> PyResult<Vec<String>> {
    let text = strings(Some(value))?.join(",");
    Locks::parse_list(&text)
        .map(|l| l.names())
        .map_err(PyValueError::new_err)
}

/// `_core.access_locks_with(current, added)` / `_core.access_locks_without(current, removed)`.
#[pyfunction]
#[pyo3(signature = (current, added))]
pub fn access_locks_with(
    current: Option<&Bound<'_, PyAny>>,
    added: Option<&Bound<'_, PyAny>>,
) -> PyResult<Vec<String>> {
    Ok(locks_of(current)?.with(&locks_of(added)?).names())
}

/// See [`access_locks_with`].
#[pyfunction]
#[pyo3(signature = (current, removed))]
pub fn access_locks_without(
    current: Option<&Bound<'_, PyAny>>,
    removed: Option<&Bound<'_, PyAny>>,
) -> PyResult<Vec<String>> {
    Ok(locks_of(current)?.without(&locks_of(removed)?).names())
}

/// `_core.access_check_lock(locks, op)`: `None` when `locks` allow the write `op`, else the
/// reason (`it is locked (sync)`).
#[pyfunction]
pub fn access_check_lock(locks: Option<&Bound<'_, PyAny>>, op: &str) -> PyResult<Option<String>> {
    Ok(access::check_lock(&locks_of(locks)?, op_of(op)?).err())
}

/// `_core.access_lock_refusal(pipe, locks, op)`: the refusal message of the write `op` on
/// `pipe` under `locks` (`None` when allowed).
#[pyfunction]
pub fn access_lock_refusal(
    pipe: &Bound<'_, PyAny>,
    locks: Option<&Bound<'_, PyAny>>,
    op: &str,
) -> PyResult<Option<String>> {
    let core = core_pipe(pipe, ParamsView::Keys)?;
    Ok(access::lock_refusal(&core, &locks_of(locks)?, op_of(op)?))
}

/// `_core.access_is_lock_refusal(message)`.
#[pyfunction]
pub fn access_is_lock_refusal(message: &str) -> bool {
    access::is_lock_refusal(message)
}

/// `_core.access_edit_refusal(pipe, registered, new)`: the refusal of replacing the registered
/// parameters with `new` under a `parameters` lock (`None` when allowed).
#[pyfunction]
pub fn access_edit_refusal(
    pipe: &Bound<'_, PyAny>,
    registered: &Bound<'_, PyAny>,
    new: &Bound<'_, PyAny>,
) -> PyResult<Option<String>> {
    let core = core_pipe(pipe, ParamsView::Keys)?;
    let registered = map_of(Some(registered))?.unwrap_or_default();
    let new = map_of(Some(new))?.unwrap_or_default();
    let locks = Locks::from_parameters(&registered);
    if access::parameters_edit_allowed(&registered, &new, &locks, false) {
        return Ok(None);
    }
    Ok(access::lock_refusal(&core, &locks, LockOp::EditParameters))
}

/// Apply a pipe rule to parsed access or directly to stored parameters.
#[pyfunction]
#[pyo3(signature = (rule, principal, access, reservation, *, stored_parameters=false))]
pub fn access_can(
    rule: &str,
    principal: &Bound<'_, PyAny>,
    access: Option<&Bound<'_, PyAny>>,
    reservation: Option<&Bound<'_, PyAny>>,
    stored_parameters: bool,
) -> PyResult<bool> {
    let p = principal_of(principal)?;
    let reservation = strings(reservation)?;
    let a = if stored_parameters {
        let parameters = map_of(access)?.unwrap_or_default();
        let Some(a) = PipeAccess::for_authorization(&parameters, &reservation, &p) else {
            return Ok(false);
        };
        a
    } else {
        access_of(access)?
    };
    Ok(match rule {
        "see" => access::can_see(&p, &a, &reservation),
        "edit" => access::can_edit(&p, &a, &reservation),
        "manage_access" => access::can_manage_access(&p, &a, &reservation),
        "lock" => access::can_lock(&p, &a, &reservation),
        "assign_owner" => access::can_assign_pipe_owner(&p, a.team.as_deref(), &reservation),
        other => {
            return Err(PyValueError::new_err(format!(
                "Unknown rule '{other}': use see, edit, manage_access, lock or assign_owner."
            )));
        }
    })
}

/// Read the names in a connector's `teams` setting for pipe access.
#[pyfunction]
pub fn access_pipe_reservation(teams: &Bound<'_, PyAny>) -> PyResult<Vec<String>> {
    Ok(access::pipe_reservation(&py_to_core(teams)?)
        .unwrap_or_default()
        .into_iter()
        .filter(|team| !access::is_everyone(Some(team)))
        .collect())
}

/// `_core.access_can_see_email(viewer, target_user_teams, target_username=None)`.
#[pyfunction]
#[pyo3(signature = (viewer, target_user_teams, target_username=None))]
pub fn access_can_see_email(
    viewer: &Bound<'_, PyAny>,
    target_user_teams: Option<&Bound<'_, PyAny>>,
    target_username: Option<&str>,
) -> PyResult<bool> {
    let viewer = principal_of(viewer)?;
    let teams = teams_of(target_user_teams.filter(|t| !t.is_none()))?;
    Ok(match target_username {
        Some(name) => access::can_see_email_of(&viewer, name, &teams),
        None => access::can_see_email(&viewer, &teams),
    })
}

/// `_core.access_can_manage_team(principal, team)` / `_core.access_can_administer_teams(principal)`.
#[pyfunction]
pub fn access_can_manage_team(principal: &Bound<'_, PyAny>, team: &str) -> PyResult<bool> {
    Ok(access::can_manage_team(&principal_of(principal)?, team))
}

/// See [`access_can_manage_team`].
#[pyfunction]
pub fn access_can_administer_teams(principal: &Bound<'_, PyAny>) -> PyResult<bool> {
    Ok(access::can_administer_teams(&principal_of(principal)?))
}

/// Shared connector-team restriction for trusted console callers (`keys`: the connector's keys,
/// for the grants of the principal's teams).
#[pyfunction]
#[pyo3(signature = (principal, teams=None, keys=None))]
pub fn access_can_use_connector(
    principal: &Bound<'_, PyAny>,
    teams: Option<&Bound<'_, PyAny>>,
    keys: Option<&str>,
) -> PyResult<bool> {
    let teams = teams
        .filter(|teams| !teams.is_none())
        .map(|teams| strings(Some(teams)))
        .transpose()?;
    let principal = principal_of(principal)?;
    Ok(match keys {
        Some(keys) => access::can_use_connector_keys(&principal, keys, teams.as_deref()),
        None => access::can_use_connector(&principal, teams.as_deref()),
    })
}

/// `_core.access_team_grants(user_teams, teams, primary=None)`: what the teams of a user grant
/// and withhold (`teams`: the instance's team records).
#[pyfunction]
#[pyo3(signature = (user_teams, teams, primary=None))]
pub fn access_team_grants<'py>(
    py: Python<'py>,
    user_teams: &Bound<'py, PyAny>,
    teams: &Bound<'py, PyAny>,
    primary: Option<&str>,
) -> PyResult<Bound<'py, PyDict>> {
    let user_teams = teams_of(Some(user_teams).filter(|t| !t.is_none()))?;
    let mut records = Vec::new();
    for item in teams.try_iter()? {
        records.push(team_of(&item?)?);
    }
    grants_to_py(py, &TeamGrants::of(&user_teams, &records, primary))
}

/// `_core.access_team_process_env(root, team, connectors, env, plugins=None, sandbox=False)`
/// (5.1): the environment the API server gives a worker of the isolated team `team` whose
/// connectors are `connectors` (`type:label`), built from the configuration under `root` and the
/// launching environment `env` (a dict): the team's files are written under `<root>/team_scopes/`
/// as the server writes them. With `sandbox`, also the team's filesystem sandbox (its spec,
/// temporary and cache directories), for the team's `plugins`, as the server prepares it (unless
/// `system.engine.python_team_sandbox` is `off`). For tests of the Python package's side of
/// team-scoped workers.
#[pyfunction]
#[pyo3(signature = (root, team, connectors, env, plugins=None, sandbox=false))]
pub fn access_team_process_env(
    root: &str,
    team: &str,
    connectors: Vec<String>,
    env: std::collections::HashMap<String, String>,
    plugins: Option<Vec<String>>,
    sandbox: bool,
) -> PyResult<std::collections::BTreeMap<String, String>> {
    use meerschaum_core::team_scope as ts;
    let mut launching: Vec<(String, String)> = env
        .into_iter()
        .filter(|(k, _)| k != "MRSM_ROOT_DIR")
        .collect();
    launching.push(("MRSM_ROOT_DIR".into(), root.to_string()));
    let mut options = meerschaum_core::config::ConfigOptions::with_env(launching.clone());
    options.allow_writes = false;
    let config = meerschaum_core::Config::new(options)
        .map_err(|e| PyRuntimeError::new_err(e.to_string()))?;
    let scope = ts::TeamScope {
        team: team.to_string(),
        team_id: Some(format!("id-{team}")),
        connectors: connectors.into_iter().collect(),
        plugins: plugins.unwrap_or_default().into_iter().collect(),
        ..ts::TeamScope::default()
    };
    let map = ts::team_config(&config, &scope);
    let fingerprint = ts::fingerprint(&scope, &map);
    let scope_dir = ts::scope_dir(std::path::Path::new(root), &scope.key());
    let files = ts::write_scope_files(&scope_dir, &map)
        .map_err(|e| PyRuntimeError::new_err(e.to_string()))?;
    let passthrough = ts::Passthrough::from_config(&config);
    let mut env = ts::team_env(&launching, &[], &files, &scope, &fingerprint, &passthrough);
    if sandbox
        && let Some(prepared) = ts::sandbox::prepare(
            &config,
            &scope,
            &files,
            None,
            &scope_dir.join(ts::sandbox::SPEC_FILE),
        )
        .map_err(|e| PyRuntimeError::new_err(e.to_string()))?
    {
        ts::sandbox::apply_env(&mut env, &prepared);
    }
    Ok(env.into_iter().collect())
}

/// `_core.team_sandbox_enforce(paths, socket=None)` (5.1): in a process started for an isolated
/// team (`MRSM_TEAM_SANDBOX` names its rules), restrict this process and everything it starts to
/// those rules plus `paths` (the interpreter's prefixes and import path, read and execute) and,
/// with `socket`, connecting to that Unix socket (the worker's host); then try the canary.
/// Irreversible. Returns the report as JSON text (`None` outside a sandboxed team process).
/// Called by the worker's start-up (`meerschaum/_internal/team_sandbox.py`) before any plugin or
/// user code is imported.
#[pyfunction]
#[pyo3(signature = (paths, socket=None))]
pub fn team_sandbox_enforce(
    py: Python<'_>,
    paths: Vec<String>,
    socket: Option<String>,
) -> PyResult<Option<String>> {
    use meerschaum_core::team_scope::sandbox::{Access, Rule, enforce_from_env};
    let mut extra: Vec<Rule> = paths
        .into_iter()
        .filter(|p| !p.is_empty())
        .map(|p| Rule::new(p, Access::ReadExec, "the interpreter"))
        .collect();
    // 5.1: a worker on Unix inherits its channel (`fd:<n>`) and connects to nothing.
    if let Some(socket) = socket.filter(|s| !s.is_empty() && !s.starts_with("fd:")) {
        extra.push(Rule::new(socket, Access::Connect, "the worker's host"));
    }
    let report = py.detach(|| enforce_from_env(&extra));
    Ok(report.map(|r| serde_json::to_string(&r).unwrap_or_default()))
}

/// The read-only file for a credential published to this process's admitted Team sandbox.
#[pyfunction]
pub fn get_team_secret_path(name: &str) -> PyResult<std::path::PathBuf> {
    meerschaum_core::team_scope::sandbox::team_secret_path(name).map_err(PyRuntimeError::new_err)
}

/// `_core.team_sandbox_status()` (5.1): this system's support for isolated teams' filesystem
/// sandbox and this process's own report, as JSON text: `{"support": ..., "describe": ...,
/// "current": ...}`.
#[pyfunction]
pub fn team_sandbox_status() -> String {
    use meerschaum_core::team_scope::sandbox::{current, kernel_support};
    let support = kernel_support();
    serde_json::json!({
        "support": support,
        "abi": support.abi(),
        "describe": support.describe(),
        "current": current(),
    })
    .to_string()
}

/// Native Team bootstrap only: retain the exact source namespace before site hooks.
/// The descriptor supplies no API credentials or new authorization.
#[pyfunction]
pub fn team_sources_capture(path: String, expected_sha256: String) -> PyResult<()> {
    meerschaum_core::team_scope::source_namespace::capture_sdk(
        std::path::Path::new(&path),
        &expected_sha256,
    )
    .map_err(pyo3::exceptions::PyPermissionError::new_err)
}

/// The already captured nonsecret package/cache projection; later env/config cannot change it.
#[pyfunction]
pub fn team_sources_namespace() -> PyResult<Option<String>> {
    meerschaum_core::team_scope::source_namespace::launch()
        .map_err(pyo3::exceptions::PyPermissionError::new_err)?
        .map(|launch| {
            serde_json::to_string(&launch.namespace).map_err(|_| {
                pyo3::exceptions::PyRuntimeError::new_err("Invalid captured Team source namespace.")
            })
        })
        .transpose()
}

/// `_core.access_team_scope(user_teams, teams, primary=None, connectors=None, object_team=None,
/// is_admin=False)` (5.1): the isolated team a user acts for when server-side Python code runs on
/// their behalf (`meerschaum_core::team_scope::acting_team`), as `{team, team_id, connectors,
/// plugins, instance}`, or `None` for the open view. `connectors` is the server's
/// `meerschaum:connectors` section (the connectors reserved for the team).
#[pyfunction]
#[pyo3(signature = (user_teams, teams, primary=None, connectors=None, object_team=None, is_admin=false))]
pub fn access_team_scope<'py>(
    py: Python<'py>,
    user_teams: &Bound<'py, PyAny>,
    teams: &Bound<'py, PyAny>,
    primary: Option<&str>,
    connectors: Option<&Bound<'py, PyAny>>,
    object_team: Option<&str>,
    is_admin: bool,
) -> PyResult<Option<Bound<'py, PyAny>>> {
    let user_teams = teams_of(Some(user_teams).filter(|t| !t.is_none()))?;
    let mut records = Vec::new();
    for item in teams.try_iter()? {
        records.push(team_of(&item?)?);
    }
    let Some(team) = meerschaum_core::team_scope::acting_team(
        is_admin,
        &user_teams,
        &records,
        primary,
        object_team,
    ) else {
        return Ok(None);
    };
    let connectors = match connectors.filter(|c| !c.is_none()) {
        Some(c) => py_to_core(c)?.to_map(),
        None => Map::new(),
    };
    let scope = meerschaum_core::team_scope::TeamScope::of(&team, &connectors);
    Ok(Some(core_to_py(py, &scope.to_value())?))
}

/// `_core.access_isolated_withheld()`: the permissions a walled-off principal never holds.
#[pyfunction]
pub fn access_isolated_withheld() -> Vec<&'static str> {
    access::ISOLATED_WITHHELD.to_vec()
}

/// `_core.access_withheld_permissions(grants)`: the permissions a principal with `grants` does
/// not hold (5.1: a walled-off member of a team that runs code keeps `actions:execute` and
/// `webterm:use`, which the API server honours only as the team's sandboxed processes).
#[pyfunction]
pub fn access_withheld_permissions(grants: &Bound<'_, PyAny>) -> PyResult<Vec<&'static str>> {
    let grants = if grants.is_none() {
        TeamGrants::default()
    } else {
        grants_of(grants)?
    };
    Ok(access::withheld_permissions(&grants))
}

/// `_core.access_can_name_connector(principal, keys, teams=None, configured=True)`: whether the
/// principal may give a pipe the source connector `keys`.
#[pyfunction]
#[pyo3(signature = (principal, keys, teams=None, configured=true))]
pub fn access_can_name_connector(
    principal: &Bound<'_, PyAny>,
    keys: &str,
    teams: Option<&Bound<'_, PyAny>>,
    configured: bool,
) -> PyResult<bool> {
    let teams = teams
        .filter(|teams| !teams.is_none())
        .map(|teams| strings(Some(teams)))
        .transpose()?;
    Ok(access::can_name_connector(
        &principal_of(principal)?,
        keys,
        teams.as_deref(),
        configured,
    ))
}

/// `_core.access_can_use_plugin(principal, name)`.
#[pyfunction]
pub fn access_can_use_plugin(principal: &Bound<'_, PyAny>, name: &str) -> PyResult<bool> {
    Ok(access::can_use_plugin(&principal_of(principal)?, name))
}

/// `_core.access_can_write_plugins(principal)`.
#[pyfunction]
pub fn access_can_write_plugins(principal: &Bound<'_, PyAny>) -> PyResult<bool> {
    Ok(access::can_write_plugins(&principal_of(principal)?))
}

/// `_core.access_can_see_team(principal, team)`.
#[pyfunction]
pub fn access_can_see_team(principal: &Bound<'_, PyAny>, team: &str) -> PyResult<bool> {
    Ok(access::can_see_team(&principal_of(principal)?, team))
}

/// `_core.access_can_see_user(viewer, target_username, target_user_teams)`.
#[pyfunction]
#[pyo3(signature = (viewer, target_username, target_user_teams=None))]
pub fn access_can_see_user(
    viewer: &Bound<'_, PyAny>,
    target_username: &str,
    target_user_teams: Option<&Bound<'_, PyAny>>,
) -> PyResult<bool> {
    let teams = teams_of(target_user_teams.filter(|t| !t.is_none()))?;
    Ok(access::can_see_user(
        &principal_of(viewer)?,
        target_username,
        &teams,
    ))
}

/// `_core.access_is_member(principal, team=None)`: whether the principal is in `team` (`None`:
/// Everyone, which a walled-off principal is not in).
#[pyfunction]
#[pyo3(signature = (principal, team=None))]
pub fn access_is_member(principal: &Bound<'_, PyAny>, team: Option<&str>) -> PyResult<bool> {
    Ok(principal_of(principal)?.is_member(team))
}

/// `_core.access_check_access_change(principal, old, new, reservation)`: `None` when allowed, else why not.
#[pyfunction]
#[pyo3(signature = (principal, old, new, reservation))]
pub fn access_check_access_change(
    principal: &Bound<'_, PyAny>,
    old: Option<&Bound<'_, PyAny>>,
    new: Option<&Bound<'_, PyAny>>,
    reservation: Option<&Bound<'_, PyAny>>,
) -> PyResult<Option<String>> {
    Ok(access::check_access_change(
        &principal_of(principal)?,
        &access_of(old)?,
        &access_of(new)?,
        &strings(reservation)?,
    )
    .err())
}

/// `_core.access_for_new_pipe(principal, requested, primary_team)`.
#[pyfunction]
#[pyo3(signature = (principal, requested=None, primary_team="Everyone"))]
pub fn access_for_new_pipe<'py>(
    py: Python<'py>,
    principal: &Bound<'py, PyAny>,
    requested: Option<&Bound<'py, PyAny>>,
    primary_team: &str,
) -> PyResult<Bound<'py, PyAny>> {
    let requested = match requested.filter(|r| !r.is_none()) {
        Some(r) => Some(access_of(Some(r))?),
        None => None,
    };
    access_to_py(
        py,
        &access::access_for_new_pipe(&principal_of(principal)?, requested.as_ref(), primary_team),
    )
}

/// `_core.access_primary_team(attributes, user_teams)`.
#[pyfunction]
#[pyo3(signature = (attributes=None, user_teams=None))]
pub fn access_primary_team(
    attributes: Option<&Bound<'_, PyAny>>,
    user_teams: Option<&Bound<'_, PyAny>>,
) -> PyResult<String> {
    let attributes = map_of(attributes)?;
    let teams = teams_of(user_teams.filter(|t| !t.is_none()))?;
    Ok(access::primary_team(attributes.as_ref(), &teams))
}

/// `_core.access_valid_team_name(name)`: `(success, message)`.
#[pyfunction]
pub fn access_valid_team_name(name: &str) -> (bool, String) {
    tuple_of(access::valid_team_name(name))
}

/// `_core.access_same_team(a, b)`.
#[pyfunction]
#[pyo3(signature = (a=None, b=None))]
pub fn access_same_team(a: Option<&str>, b: Option<&str>) -> bool {
    access::same_team(a, b)
}

/// `_core.access_sql_definition_changed(connector_keys, old, new)`.
#[pyfunction]
pub fn access_sql_definition_changed(
    connector_keys: &str,
    old: &Bound<'_, PyAny>,
    new: &Bound<'_, PyAny>,
) -> PyResult<bool> {
    let old = map_of(Some(old))?.unwrap_or_default();
    let new = map_of(Some(new))?.unwrap_or_default();
    Ok(access::sql_definition_changed(connector_keys, &old, &new))
}

/// `_core.access_target_refusal(parameters)`: why the pipe's target may not be used by anyone but
/// an administrator (`None` when it may).
#[pyfunction]
pub fn access_target_refusal(parameters: &Bound<'_, PyAny>) -> PyResult<Option<String>> {
    let parameters = map_of(Some(parameters))?.unwrap_or_default();
    let schema = parameters.get("schema").filter(|v| v.truthy());
    let refusal = access::target_sources(&parameters).refusal;
    Ok(refusal.map(String::from).or_else(|| {
        schema.and_then(|v| meerschaum_server::sql_guard::check_schema(&v.py_str()).err())
    }))
}

// ---------------------------------------------------------------------------------------------
// Stores over an instance
// ---------------------------------------------------------------------------------------------

fn conn_of(
    py: Python<'_>,
    pipe: &Bound<'_, PyAny>,
    context: &Bound<'_, PyDict>,
) -> PyResult<(std::sync::Arc<dyn InstanceConnector>, meerschaum_core::Pipe)> {
    let core = core_pipe(pipe, ParamsView::Keys)?;
    let conn = instance_of(py, &core, context)?;
    Ok((conn, core))
}

fn runtime_err(e: impl std::fmt::Display) -> PyErr {
    PyRuntimeError::new_err(e.to_string())
}

/// `_core.access_pipe_targets(pipe, context)`: configured, legacy and physical table aliases,
/// with the backend's identifier clipping rule. Only templates read the instance.
#[pyfunction]
pub fn access_pipe_targets<'py>(
    py: Python<'py>,
    pipe: &Bound<'py, PyAny>,
    context: &Bound<'py, PyDict>,
) -> PyResult<Bound<'py, PyDict>> {
    let mut core = core_pipe(pipe, ParamsView::Unresolved)?;
    let conn = instance_of(py, &core, context)?;
    // The table may be that of another pipe.
    if meerschaum_connector::template::needs_instance_resolution(&core) {
        let (conn, pipe) = (conn.clone(), core.clone());
        let defaults = crate::core_api::py_defaults(py)?;
        (core, _) = facade::spawn_block_on(py, async move {
            meerschaum_connector::template::resolve_templates(&pipe, conn.as_ref(), &defaults, "")
                .await
        });
    }
    let out = PyDict::new(py);
    out.set_item(
        "targets",
        meerschaum_server::access::pipe_targets_on(conn.as_ref(), &core),
    )?;
    out.set_item("identifier_byte_limit", conn.sql_identifier_byte_limit())?;
    out.set_item("flavor", conn.sql_flavor())?;
    out.set_item(
        "definition_instance_keys",
        meerschaum_server::access::guard::definition_instance_keys(&core),
    )?;
    Ok(out)
}

type RegisteredRow<'py> = (String, String, Option<String>, Bound<'py, PyAny>, bool);

/// `_core.access_hidden_tables(pipe, context, rows)`: the tables of the pipes that a viewer may
/// not see on the instance of `pipe`, as `(names, identifier_byte_limit, flavor)`, and the keys
/// (`connector|metric|location`) of the pipes that have one. `rows` are all of the instance's
/// pipes: `(connector_keys, metric_key, location_key, parameters, visible)`.
#[pyfunction]
pub fn access_hidden_tables(
    py: Python<'_>,
    pipe: &Bound<'_, PyAny>,
    context: &Bound<'_, PyDict>,
    rows: Vec<RegisteredRow<'_>>,
) -> PyResult<(SavedTables, Vec<String>)> {
    use meerschaum_server::access::{IndexedPipe, PipeIndex};
    let (conn, _) = conn_of(py, pipe, context)?;
    let instance_keys = conn.connector_keys();
    let defaults = crate::core_api::py_defaults(py)?;
    let mut pipes = Vec::with_capacity(rows.len());
    let mut hidden = std::collections::HashSet::new();
    for (connector_keys, metric_key, location_key, parameters, visible) in rows {
        let pipe = meerschaum_core::Pipe::builder(&connector_keys, &metric_key)
            .location(location_key.as_deref())
            .instance(&instance_keys)
            .defaults(defaults.clone())
            .parameters(map_of(Some(&parameters))?.unwrap_or_default())
            .build()
            .map_err(|e| PyValueError::new_err(e.to_string()))?;
        let pipe = IndexedPipe::new(conn.as_ref(), &pipe);
        if !visible {
            hidden.insert(pipe.keys_ref());
        }
        pipes.push(pipe);
    }
    let (limit, flavor) = (conn.sql_identifier_byte_limit(), conn.sql_flavor());
    let index = PipeIndex {
        instance_keys,
        pipes,
        identifier_byte_limit: limit,
        flavor: flavor.map(Into::into),
    };
    let tables = index.hidden_targets_where(|pipe| hidden.contains(&pipe.keys_ref()));
    let names = tables.names().to_vec();
    let saved = (names, limit, index.flavor.clone());
    Ok((saved, index.pipes_with(tables)))
}

type SavedTables = (Vec<String>, Option<usize>, Option<String>);

/// `_core.access_check_saved(pipe, context, hidden, definition_hidden=None, old=None)`: why
/// someone other than an administrator may not save the target and, with the hidden tables of its
/// source, the SQL definition in the pipe's parameters in place of `old` (`None` when they may).
/// Each `hidden` is `(names, identifier_byte_limit, flavor)`.
#[pyfunction]
#[pyo3(signature = (pipe, context, hidden, definition_hidden=None, old=None))]
pub fn access_check_saved(
    py: Python<'_>,
    pipe: &Bound<'_, PyAny>,
    context: &Bound<'_, PyDict>,
    hidden: SavedTables,
    definition_hidden: Option<SavedTables>,
    old: Option<&Bound<'_, PyDict>>,
) -> PyResult<Option<String>> {
    let core = core_pipe(pipe, ParamsView::Raw)?;
    let old = map_of(old.map(|old| old.as_any()))?;
    let conn = instance_of(py, &core, context)?;
    let tables = |(names, limit, flavor): SavedTables| {
        meerschaum_server::sql_guard::HiddenTables::new(names)
            .with_identifier_byte_limit(limit)
            .with_flavor(flavor.as_deref())
    };
    let (hidden, definition_hidden) = (tables(hidden), definition_hidden.map(tables));
    let defaults = crate::core_api::py_defaults(py)?;
    let checked = facade::spawn_block_on(py, async move {
        let new = core.raw_parameters();
        let definition_hidden = definition_hidden.as_ref();
        meerschaum_server::access::guard::check_saved(
            conn.as_ref(),
            &core,
            old.as_ref(),
            new,
            &hidden,
            definition_hidden,
            &defaults,
        )
        .await
        .map_err(|e| e.detail_text())
    });
    Ok(checked.err())
}

/// `_core.access_sql_guard(text, hidden, identifier_byte_limit=None, target=False, flavor=None)`: the
/// server's SQL guard refusal (`None` when allowed), shared by console Preview and writes.
#[pyfunction]
#[pyo3(signature = (text, hidden, identifier_byte_limit=None, target=false, flavor=None))]
pub fn access_sql_guard(
    text: &str,
    hidden: Vec<String>,
    identifier_byte_limit: Option<usize>,
    target: bool,
    flavor: Option<&str>,
) -> Option<String> {
    let hidden = meerschaum_server::sql_guard::HiddenTables::new(hidden)
        .with_identifier_byte_limit(identifier_byte_limit)
        .with_flavor(flavor);
    if target {
        meerschaum_server::sql_guard::check_target(text, &hidden).err()
    } else {
        meerschaum_server::sql_guard::check_sql(
            text,
            &meerschaum_server::sql_guard::SqlPolicy::PipeDefinition { hidden: &hidden },
        )
        .err()
        .map(meerschaum_server::sql_guard::SqlError::into_message)
    }
}

/// `_core.get_teams(pipe, context)`: every team on the instance of `pipe` (any pipe of that
/// instance; only its instance is read), Everyone first.
#[pyfunction]
#[pyo3(signature = (pipe, context, debug=false))]
pub fn get_teams<'py>(
    py: Python<'py>,
    pipe: &Bound<'py, PyAny>,
    context: &Bound<'py, PyDict>,
    debug: bool,
) -> PyResult<Bound<'py, PyList>> {
    let _debug = DebugGuard::new(debug);
    let (conn, _) = conn_of(py, pipe, context)?;
    let teams =
        facade::spawn_block_on(py, async move { conn.get_teams().await }).map_err(runtime_err)?;
    let out = PyList::empty(py);
    for team in &teams {
        out.append(team_to_py(py, team)?)?;
    }
    Ok(out)
}

/// `_core.get_team(pipe, context, name)`: the team (`None` if it does not exist).
#[pyfunction]
#[pyo3(signature = (pipe, context, name, debug=false))]
pub fn get_team<'py>(
    py: Python<'py>,
    pipe: &Bound<'py, PyAny>,
    context: &Bound<'py, PyDict>,
    name: &str,
    debug: bool,
) -> PyResult<Bound<'py, PyAny>> {
    let _debug = DebugGuard::new(debug);
    let (conn, _) = conn_of(py, pipe, context)?;
    let name = name.to_string();
    let found = facade::spawn_block_on(py, async move { conn.get_team(&name).await })
        .map_err(runtime_err)?;
    match found {
        Some(team) => team_to_py(py, &team),
        None => Ok(py.None().into_bound(py)),
    }
}

/// `_core.register_team(pipe, context, team)`: `(success, message, team)` (the team with its
/// new id).
#[pyfunction]
#[pyo3(signature = (pipe, context, team, debug=false))]
pub fn register_team<'py>(
    py: Python<'py>,
    pipe: &Bound<'py, PyAny>,
    context: &Bound<'py, PyDict>,
    team: &Bound<'py, PyAny>,
    debug: bool,
) -> PyResult<(bool, String, Bound<'py, PyAny>)> {
    let _debug = DebugGuard::new(debug);
    let (conn, _) = conn_of(py, pipe, context)?;
    let team = team_of(team)?;
    let (res, team) = facade::spawn_block_on(py, async move {
        let mut team = team;
        let res = conn.register_team(&mut team).await;
        (res, team)
    });
    Ok((res.success, res.message, team_to_py(py, &team)?))
}

/// `_core.edit_team(pipe, context, team)`: `(success, message)`.
#[pyfunction]
#[pyo3(signature = (pipe, context, team, debug=false, *, expected_record=None))]
pub fn edit_team(
    py: Python<'_>,
    pipe: &Bound<'_, PyAny>,
    context: &Bound<'_, PyDict>,
    team: &Bound<'_, PyAny>,
    debug: bool,
    expected_record: Option<&Bound<'_, PyAny>>,
) -> PyResult<(bool, String)> {
    let _debug = DebugGuard::new(debug);
    let (conn, _) = conn_of(py, pipe, context)?;
    let team = team_of(team)?;
    let expected_record = expected_record.map(team_of).transpose()?;
    Ok(tuple_of(facade::spawn_block_on(py, async move {
        if let Some(expected) = expected_record {
            conn.edit_existing_team(&expected, &team).await
        } else {
            conn.edit_team(&team).await
        }
    })))
}

/// `_core.delete_team(pipe, context, name)`: `(success, message)`.
#[pyfunction]
#[pyo3(signature = (pipe, context, name, debug=false))]
pub fn delete_team(
    py: Python<'_>,
    pipe: &Bound<'_, PyAny>,
    context: &Bound<'_, PyDict>,
    name: &str,
    debug: bool,
) -> PyResult<(bool, String)> {
    let _debug = DebugGuard::new(debug);
    let (conn, _) = conn_of(py, pipe, context)?;
    let name = name.to_string();
    Ok(tuple_of(facade::spawn_block_on(py, async move {
        conn.delete_team(&name).await
    })))
}

/// `_core.rename_team(pipe, context, old_name, new_name)`: `(success, message)`.
#[pyfunction]
#[pyo3(signature = (pipe, context, old_name, new_name, debug=false))]
pub fn rename_team(
    py: Python<'_>,
    pipe: &Bound<'_, PyAny>,
    context: &Bound<'_, PyDict>,
    old_name: &str,
    new_name: &str,
    debug: bool,
) -> PyResult<(bool, String)> {
    let _debug = DebugGuard::new(debug);
    let (conn, _) = conn_of(py, pipe, context)?;
    let (old_name, new_name) = (old_name.to_string(), new_name.to_string());
    Ok(tuple_of(facade::spawn_block_on(py, async move {
        conn.rename_team(&old_name, &new_name).await
    })))
}

/// `_core.get_user_teams(pipe, context, username)`: `[(team, role), ...]`, Everyone first.
#[pyfunction]
#[pyo3(signature = (pipe, context, username, debug=false))]
pub fn get_user_teams<'py>(
    py: Python<'py>,
    pipe: &Bound<'py, PyAny>,
    context: &Bound<'py, PyDict>,
    username: &str,
    debug: bool,
) -> PyResult<Bound<'py, PyList>> {
    let _debug = DebugGuard::new(debug);
    let (conn, _) = conn_of(py, pipe, context)?;
    let username = username.to_string();
    let teams = facade::spawn_block_on(py, async move { conn.get_user_teams(&username).await })
        .map_err(runtime_err)?;
    user_teams_to_py(py, &teams)
}

/// `_core.team_pipes_count(pipe, context, name)`: how many pipes (and saved Pipelines) of the
/// instance name the team (what renaming or deleting it changes).
#[pyfunction]
#[pyo3(signature = (pipe, context, name, debug=false))]
pub fn team_pipes_count(
    py: Python<'_>,
    pipe: &Bound<'_, PyAny>,
    context: &Bound<'_, PyDict>,
    name: &str,
    debug: bool,
) -> PyResult<usize> {
    let _debug = DebugGuard::new(debug);
    let (conn, _) = conn_of(py, pipe, context)?;
    let name = name.to_string();
    facade::spawn_block_on(py, async move {
        meerschaum_connector::teams::team_pipes(conn.as_ref(), &name).await
    })
    .map(|p| p.len())
    .map_err(runtime_err)
}

/// `_core.pipe_lock(pipe, context, locks)`: add locks to the registered pipe.
#[pyfunction]
#[pyo3(signature = (pipe, context, locks, debug=false))]
pub fn pipe_lock(
    py: Python<'_>,
    pipe: &Bound<'_, PyAny>,
    context: &Bound<'_, PyDict>,
    locks: &Bound<'_, PyAny>,
    debug: bool,
) -> PyResult<(bool, String)> {
    let _debug = DebugGuard::new(debug);
    let locks = locks_of(Some(locks))?;
    let (conn, core) = conn_of(py, pipe, context)?;
    Ok(tuple_of(facade::spawn_block_on(py, async move {
        conn.lock_pipe(&core, &locks).await
    })))
}

/// `_core.pipe_unlock(pipe, context, locks)`: remove locks from the registered pipe.
#[pyfunction]
#[pyo3(signature = (pipe, context, locks, debug=false))]
pub fn pipe_unlock(
    py: Python<'_>,
    pipe: &Bound<'_, PyAny>,
    context: &Bound<'_, PyDict>,
    locks: &Bound<'_, PyAny>,
    debug: bool,
) -> PyResult<(bool, String)> {
    let _debug = DebugGuard::new(debug);
    let locks = locks_of(Some(locks))?;
    let (conn, core) = conn_of(py, pipe, context)?;
    Ok(tuple_of(facade::spawn_block_on(py, async move {
        conn.unlock_pipe(&core, &locks).await
    })))
}

/// `_core.pipe_set_access(pipe, context, access)`: store the registered pipe's access (a
/// strict parse first: `ValueError` on unknown keys or names).
#[pyfunction]
#[pyo3(signature = (pipe, context, access, debug=false))]
pub fn pipe_set_access(
    py: Python<'_>,
    pipe: &Bound<'_, PyAny>,
    context: &Bound<'_, PyDict>,
    access: &Bound<'_, PyAny>,
    debug: bool,
) -> PyResult<(bool, String)> {
    let _debug = DebugGuard::new(debug);
    let access = PipeAccess::parse(&py_to_core(access)?).map_err(PyValueError::new_err)?;
    let (conn, core) = conn_of(py, pipe, context)?;
    Ok(tuple_of(facade::spawn_block_on(py, async move {
        conn.set_pipe_access(&core, &access).await
    })))
}

/// `_core.pipe_lock_refusal(pipe, context, op)`: the refusal of the write `op` under the
/// pipe's registered locks (read now; `None` when allowed).
#[pyfunction]
#[pyo3(signature = (pipe, context, op, debug=false))]
pub fn pipe_lock_refusal(
    py: Python<'_>,
    pipe: &Bound<'_, PyAny>,
    context: &Bound<'_, PyDict>,
    op: &str,
    debug: bool,
) -> PyResult<Option<String>> {
    let _debug = DebugGuard::new(debug);
    let op = op_of(op)?;
    let core = core_pipe(pipe, ParamsView::Raw)?;
    let conn = instance_of(py, &core, context)?;
    Ok(facade::spawn_block_on(py, async move {
        meerschaum_connector::lock_refusal(conn.as_ref(), &core, op).await
    })
    .map(|r| r.message))
}

fn user_arg(username: &str) -> User {
    User::new(username, None)
}

/// `_core.get_user_permissions(pipe, context, username)`: the user's effective permissions on
/// the instance of `pipe` (an `api:` instance answers with its server's).
#[pyfunction]
#[pyo3(signature = (pipe, context, username, debug=false))]
pub fn get_user_permissions(
    py: Python<'_>,
    pipe: &Bound<'_, PyAny>,
    context: &Bound<'_, PyDict>,
    username: &str,
    debug: bool,
) -> PyResult<Vec<String>> {
    let _debug = DebugGuard::new(debug);
    let (conn, _) = conn_of(py, pipe, context)?;
    let user = user_arg(username);
    facade::spawn_block_on(py, async move { conn.get_user_permissions(&user).await })
        .map_err(runtime_err)
}

/// `_core.get_user_role(pipe, context, username)`: the user's role name.
#[pyfunction]
#[pyo3(signature = (pipe, context, username, debug=false))]
pub fn get_user_role(
    py: Python<'_>,
    pipe: &Bound<'_, PyAny>,
    context: &Bound<'_, PyDict>,
    username: &str,
    debug: bool,
) -> PyResult<String> {
    let _debug = DebugGuard::new(debug);
    let (conn, _) = conn_of(py, pipe, context)?;
    let user = user_arg(username);
    facade::spawn_block_on(py, async move { conn.get_user_role(&user).await })
        .map(|r| r.name().to_string())
        .map_err(runtime_err)
}

/// `_core.set_user_attributes(pipe, context, username, attributes)`: `(success, message)`.
#[pyfunction]
#[pyo3(signature = (pipe, context, username, attributes, debug=false))]
pub fn set_user_attributes(
    py: Python<'_>,
    pipe: &Bound<'_, PyAny>,
    context: &Bound<'_, PyDict>,
    username: &str,
    attributes: &Bound<'_, PyAny>,
    debug: bool,
) -> PyResult<(bool, String)> {
    let _debug = DebugGuard::new(debug);
    let attributes = map_of(Some(attributes))?.unwrap_or_default();
    let (conn, _) = conn_of(py, pipe, context)?;
    let user = user_arg(username);
    Ok(tuple_of(facade::spawn_block_on(py, async move {
        conn.set_user_attributes(&user, &attributes).await
    })))
}

/// `_core.forget_user_access(pipe, context, username)`: after a user was deleted, remove them
/// from every team and clear their ownership of pipes (`(success, message)`).
#[pyfunction]
#[pyo3(signature = (pipe, context, username, debug=false))]
pub fn forget_user_access(
    py: Python<'_>,
    pipe: &Bound<'_, PyAny>,
    context: &Bound<'_, PyDict>,
    username: &str,
    debug: bool,
) -> PyResult<(bool, String)> {
    let _debug = DebugGuard::new(debug);
    let (conn, _) = conn_of(py, pipe, context)?;
    let username = username.to_string();
    Ok(tuple_of(facade::spawn_block_on(py, async move {
        meerschaum_connector::teams::forget_user(conn.as_ref(), &username).await
    })))
}

/// Register the bindings.
pub fn register(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_function(wrap_pyfunction!(access_all_permissions, m)?)?;
    m.add_function(wrap_pyfunction!(access_permission_descriptions, m)?)?;
    m.add_function(wrap_pyfunction!(access_role_permissions, m)?)?;
    m.add_function(wrap_pyfunction!(access_resolve_default_role, m)?)?;
    m.add_function(wrap_pyfunction!(access_effective_permissions, m)?)?;
    m.add_function(wrap_pyfunction!(access_user_permissions, m)?)?;
    m.add_function(wrap_pyfunction!(access_user_role, m)?)?;
    m.add_function(wrap_pyfunction!(access_attributes_with_role, m)?)?;
    m.add_function(wrap_pyfunction!(access_attributes_with_permissions, m)?)?;
    m.add_function(wrap_pyfunction!(access_token_permissions, m)?)?;
    m.add_function(wrap_pyfunction!(access_credential_permissions, m)?)?;
    m.add_function(wrap_pyfunction!(access_narrow_to_token_scopes, m)?)?;
    m.add_function(wrap_pyfunction!(access_pipe_access, m)?)?;
    m.add_function(wrap_pyfunction!(access_parse_access, m)?)?;
    m.add_function(wrap_pyfunction!(access_visibilities, m)?)?;
    m.add_function(wrap_pyfunction!(access_edit_modes, m)?)?;
    m.add_function(wrap_pyfunction!(access_locks, m)?)?;
    m.add_function(wrap_pyfunction!(access_parse_locks, m)?)?;
    m.add_function(wrap_pyfunction!(access_locks_with, m)?)?;
    m.add_function(wrap_pyfunction!(access_locks_without, m)?)?;
    m.add_function(wrap_pyfunction!(access_check_lock, m)?)?;
    m.add_function(wrap_pyfunction!(access_lock_refusal, m)?)?;
    m.add_function(wrap_pyfunction!(access_is_lock_refusal, m)?)?;
    m.add_function(wrap_pyfunction!(access_edit_refusal, m)?)?;
    m.add_function(wrap_pyfunction!(access_can, m)?)?;
    m.add_function(wrap_pyfunction!(access_pipe_reservation, m)?)?;
    m.add_function(wrap_pyfunction!(access_can_see_email, m)?)?;
    m.add_function(wrap_pyfunction!(access_can_manage_team, m)?)?;
    m.add_function(wrap_pyfunction!(access_can_administer_teams, m)?)?;
    m.add_function(wrap_pyfunction!(access_can_use_connector, m)?)?;
    m.add_function(wrap_pyfunction!(access_team_grants, m)?)?;
    m.add_function(wrap_pyfunction!(access_can_name_connector, m)?)?;
    m.add_function(wrap_pyfunction!(access_isolated_withheld, m)?)?;
    m.add_function(wrap_pyfunction!(access_withheld_permissions, m)?)?;
    m.add_function(wrap_pyfunction!(access_team_scope, m)?)?;
    m.add_function(wrap_pyfunction!(access_team_process_env, m)?)?;
    m.add_function(wrap_pyfunction!(team_sandbox_enforce, m)?)?;
    m.add_function(wrap_pyfunction!(team_sandbox_status, m)?)?;
    m.add_function(wrap_pyfunction!(get_team_secret_path, m)?)?;
    m.add_function(wrap_pyfunction!(team_sources_capture, m)?)?;
    m.add_function(wrap_pyfunction!(team_sources_namespace, m)?)?;
    m.add_function(wrap_pyfunction!(access_can_use_plugin, m)?)?;
    m.add_function(wrap_pyfunction!(access_can_write_plugins, m)?)?;
    m.add_function(wrap_pyfunction!(access_can_see_team, m)?)?;
    m.add_function(wrap_pyfunction!(access_can_see_user, m)?)?;
    m.add_function(wrap_pyfunction!(access_is_member, m)?)?;
    m.add_function(wrap_pyfunction!(access_check_access_change, m)?)?;
    m.add_function(wrap_pyfunction!(access_for_new_pipe, m)?)?;
    m.add_function(wrap_pyfunction!(access_primary_team, m)?)?;
    m.add_function(wrap_pyfunction!(access_valid_team_name, m)?)?;
    m.add_function(wrap_pyfunction!(access_same_team, m)?)?;
    m.add_function(wrap_pyfunction!(access_sql_definition_changed, m)?)?;
    m.add_function(wrap_pyfunction!(access_check_saved, m)?)?;
    m.add_function(wrap_pyfunction!(access_target_refusal, m)?)?;
    m.add_function(wrap_pyfunction!(access_hidden_tables, m)?)?;
    m.add_function(wrap_pyfunction!(access_pipe_targets, m)?)?;
    m.add_function(wrap_pyfunction!(access_sql_guard, m)?)?;
    m.add_function(wrap_pyfunction!(get_teams, m)?)?;
    m.add_function(wrap_pyfunction!(get_team, m)?)?;
    m.add_function(wrap_pyfunction!(register_team, m)?)?;
    m.add_function(wrap_pyfunction!(edit_team, m)?)?;
    m.add_function(wrap_pyfunction!(delete_team, m)?)?;
    m.add_function(wrap_pyfunction!(rename_team, m)?)?;
    m.add_function(wrap_pyfunction!(get_user_teams, m)?)?;
    m.add_function(wrap_pyfunction!(team_pipes_count, m)?)?;
    m.add_function(wrap_pyfunction!(pipe_lock, m)?)?;
    m.add_function(wrap_pyfunction!(pipe_unlock, m)?)?;
    m.add_function(wrap_pyfunction!(pipe_set_access, m)?)?;
    m.add_function(wrap_pyfunction!(pipe_lock_refusal, m)?)?;
    m.add_function(wrap_pyfunction!(get_user_permissions, m)?)?;
    m.add_function(wrap_pyfunction!(get_user_role, m)?)?;
    m.add_function(wrap_pyfunction!(set_user_attributes, m)?)?;
    m.add_function(wrap_pyfunction!(forget_user_access, m)?)?;
    Ok(())
}
