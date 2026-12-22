/// A PgBouncer image whose entrypoint writes its configuration and user list from its environment.
pub const IMAGE: &str = "edoburu/pgbouncer";
/// The image's tag, pinned to its digest so every run pulls the same image.
pub const TAG: &str =
    "v1.24.1-p1@sha256:3db3d7223e93af52b4116f642951a1a5fa44702a88c2a59cf7562cac19320c9e";

/// How long pulling and starting PgBouncer may take before the test fails, naming it.
pub const START_LIMIT: std::time::Duration = std::time::Duration::from_secs(240);

/// The port PgBouncer listens on inside the container.
pub const POOLER_PORT: u16 = 5432;

/// The name the Postgres server has on PgBouncer's network.
pub const SERVER_ALIAS: &str = "db";

/// The startup parameters PgBouncer drops rather than refusing the client: those tokio-postgres and SQLLoad's sessions send.
pub const IGNORED_PARAMETERS: &str = "extra_float_digits,options";
