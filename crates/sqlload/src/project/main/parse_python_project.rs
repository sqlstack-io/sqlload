//! Parse project text together with the sources declared in Python and the connections its caller attaches.

use std::collections::BTreeMap;

use crate::adapters::session::models::SessionConnection;
use crate::clickhouse_dsn::main::with_clickhouse_dsn::with_clickhouse_dsn;
use crate::config::main::interpolate_toml::interpolate_toml;
use crate::project::_helpers::libpq_files::with_libpq_files;
use crate::project::_helpers::python_checks::{checked_python_sources, with_python_sources};
use crate::project::_helpers::references::reference_problems;
use crate::project::_helpers::serde_values::typed_constants;
use crate::project::_helpers::sessions::attach_sessions;
use crate::project::_helpers::tombstones::with_tombstone_tables;
use crate::project::errors::ProjectError;

use crate::project::models::ProjectConfig;
use crate::python_sources::main::connection_settings::connection_settings;
use crate::python_sources::models::PythonSource;

/// Parse and validate a project's TOML text (resolving `${ENV:NAME}` through `lookup`) with `python` sources added, checked by the same rules as `[sources]` entries (how each table's options combine included, as `plan` checks them), each `deletes_from`'s tombstone table, and `sessions` attached by name before its targets are checked: warehouse connections its caller owns ([`SessionConnection`]), which targets load into as into any other connection of their kind; Python settings are not interpolated.
pub fn parse_python_project(
    text: &str,
    lookup: &dyn Fn(&str) -> Option<String>,
    (python, sessions): (&[PythonSource], BTreeMap<String, SessionConnection>),
) -> Result<ProjectConfig, ProjectError> {
    let value: toml::Value =
        toml::from_str(text).map_err(|error| ProjectError::Syntax(error.to_string()))?;
    let modules: BTreeMap<String, String> = python
        .iter()
        .map(|source| (source.name.clone(), source.module.clone()))
        .collect();
    let declared =
        checked_python_sources(&value, python, &modules).map_err(ProjectError::Invalid)?;
    let variables = connection_variables(&value);
    let value = resolved(value, lookup)?;
    let settings = connection_settings(&value);
    let mut project: ProjectConfig = with_python_sources(value, &declared)
        .try_into()
        .map_err(|error: toml::de::Error| ProjectError::Syntax(error.to_string()))?;
    project.connection_settings = settings;
    project.python_modules = modules;
    project.python_http_paths = python
        .iter()
        .map(|source| (source.name.clone(), source.http_paths.clone()))
        .collect();
    project.python_hosts = python
        .iter()
        .filter_map(|source| Some((source.name.clone(), source.host.clone()?)))
        .collect();
    project.connection_variables = variables;
    let project = attach_sessions(project, sessions).map_err(ProjectError::Invalid)?;
    let problems = reference_problems(&project);
    match problems.is_empty() {
        true => Ok(with_tombstone_tables(project)),
        false => Err(ProjectError::Invalid(problems)),
    }
}

/// `value` with its `${ENV:NAME}` references resolved through `lookup`, its constant dates typed, its Postgres connections completed from libpq's service and password files, and its ClickHouse connections from their `dsn`. libpq's variables (`HOME`, `PGSERVICEFILE`, `PGSYSCONFDIR`, `PGPASSFILE`) come from `lookup`, else the process environment, as libpq reads them, so a caller that resolves `${ENV:}` itself and passes an empty `lookup` still gets libpq's files.
fn resolved(
    value: toml::Value,
    lookup: &dyn Fn(&str) -> Option<String>,
) -> Result<toml::Value, ProjectError> {
    let value =
        typed_constants(interpolate_toml(value, lookup).map_err(ProjectError::Interpolation)?);
    let libpq_variable = |name: &str| {
        lookup(name)
            .or_else(|| std::env::var_os(name).map(|value| value.to_string_lossy().into_owned()))
    };
    with_libpq_files(value, &libpq_variable)
        .and_then(with_clickhouse_dsn)
        .map_err(ProjectError::Invalid)
}

/// The `${ENV:NAME}` variables each connection's settings read, by connection name, found by the parser that resolves them.
fn connection_variables(value: &toml::Value) -> BTreeMap<String, Vec<String>> {
    let Some(connections) = value.get("connections").and_then(toml::Value::as_table) else {
        return BTreeMap::new();
    };
    let mut variables: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for (name, settings) in connections {
        let read = std::cell::RefCell::new(Vec::<String>::new());
        let _ = interpolate_toml(settings.clone(), &|variable| {
            let mut read = read.borrow_mut();
            if !read.contains(&variable.to_owned()) {
                read.push(variable.to_owned());
            }
            Some(String::new())
        });
        variables.insert(name.clone(), read.into_inner());
    }
    variables
}
