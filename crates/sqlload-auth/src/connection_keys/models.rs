/// Which tool reads a connection key.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KeyOwner {
    /// How to reach and sign in to the warehouse; both tools read it, and SQLBuild hands it to SQLLoad.
    Connection,
    /// Steers SQLBuild only, such as the secondary roles it applies to its sessions; SQLBuild keeps it, and SQLLoad refuses it.
    SqlBuild,
    /// A driver's connection key SQLBuild's models use but SQLLoad can't use yet; SQLBuild refuses a load through the connection, and SQLLoad refuses it, naming it.
    NotYetInSqlLoad,
    /// A connection key SQLLoad uses but SQLBuild's models can't use yet, such as a Postgres bastion; SQLBuild refuses it on a connection its models use.
    NotYetInSqlBuild,
}

/// One key a warehouse connection takes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ConnectionKey {
    /// The connection's kind, such as `snowflake`.
    pub kind: &'static str,
    pub key: &'static str,
    pub owner: KeyOwner,
}
