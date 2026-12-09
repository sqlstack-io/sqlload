/// A ClickHouse connection's user settings, and who it signs in as.
pub(crate) struct ClickHouseUserTestCase {
    pub(crate) description: &'static str,
    pub(crate) settings: &'static str,
    pub(crate) expected_user: &'static str,
}
