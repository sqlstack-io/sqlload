use crate::project::tests::helpers::libpq_files_outcome;
use crate::project::tests::test_types::LibpqFilesTestCase;

const SERVICES: &str = "# shared services\n[reporting]\nhost=db.internal\nport=6543\ndbname=reports\nuser=svc\n\n[kerberos]\nhost=db.internal\nkrbsrvname=pg\n\n[badport]\nhost=db.internal\nport=high\n";
const PASSWORDS: &str = "# host:port:database:user:password\nother:5432:*:loader:wrong\ndb.internal:*:reports:loader:s3cr\\:et\n*:*:*:*:fallback\n";

#[test]
fn given_libpq_service_and_password_files_when_reading_a_postgres_connection_then_they_fill_in_what_it_leaves_out()
 {
    let test_cases = [
        LibpqFilesTestCase {
            description: "a service fills in the keys the connection leaves out, and its own user wins",
            connection: "[connections.app]\nkind = \"postgres\"\nservice = \"reporting\"\nuser = \"loader\"\npassword = \"p\"\n",
            service_file: SERVICES,
            passfile: "",
            passfile_mode: 0o600,
            target_database: None,
            expected_outcome: "db.internal 6543 loader reports p",
        },
        LibpqFilesTestCase {
            description: "the first password file line matching host, port, database and user gives the password, with \\: unescaped",
            connection: "[connections.app]\nkind = \"postgres\"\nservice = \"reporting\"\nuser = \"loader\"\n",
            service_file: SERVICES,
            passfile: PASSWORDS,
            passfile_mode: 0o600,
            target_database: None,
            expected_outcome: "db.internal 6543 loader reports s3cr:et",
        },
        LibpqFilesTestCase {
            description: "an escaped \\* matches only a literal asterisk, so a later line gives the password",
            connection: "[connections.app]\nkind = \"postgres\"\nhost = \"db.internal\"\nuser = \"loader\"\ndbname = \"reports\"\n",
            service_file: "",
            passfile: "db.internal:5432:reports:\\*:star\n*:*:*:*:fallback\n",
            passfile_mode: 0o600,
            target_database: None,
            expected_outcome: "db.internal 5432 loader reports fallback",
        },
        LibpqFilesTestCase {
            description: "a password ends at its first unescaped colon, as libpq reads it, rather than skipping the line",
            connection: "[connections.app]\nkind = \"postgres\"\nhost = \"db.internal\"\nuser = \"loader\"\ndbname = \"reports\"\n",
            service_file: "",
            passfile: "db.internal:5432:reports:loader:first:rest\n*:*:*:*:fallback\n",
            passfile_mode: 0o600,
            target_database: None,
            expected_outcome: "db.internal 5432 loader reports first",
        },
        LibpqFilesTestCase {
            description: "a target on another database gets that database's password, as libpq matches the database it connects to",
            connection: "[connections.app]\nkind = \"postgres\"\nhost = \"db.internal\"\nuser = \"loader\"\ndbname = \"reports\"\n",
            service_file: "",
            passfile: "db.internal:5432:reports:loader:for-reports\ndb.internal:5432:archive:loader:for-archive\n",
            passfile_mode: 0o600,
            target_database: Some("archive"),
            expected_outcome: "db.internal 5432 loader archive for-archive",
        },
        LibpqFilesTestCase {
            description: "a password the connection sets wins over the password file",
            connection: "[connections.app]\nkind = \"postgres\"\nhost = \"db.internal\"\nuser = \"loader\"\ndbname = \"reports\"\npassword = \"own\"\n",
            service_file: "",
            passfile: PASSWORDS,
            passfile_mode: 0o600,
            target_database: None,
            expected_outcome: "db.internal 5432 loader reports own",
        },
        LibpqFilesTestCase {
            description: "a password file others can read is ignored, as libpq ignores it",
            connection: "[connections.app]\nkind = \"postgres\"\nhost = \"db.internal\"\nuser = \"loader\"\ndbname = \"reports\"\n",
            service_file: "",
            passfile: PASSWORDS,
            passfile_mode: 0o644,
            target_database: None,
            expected_outcome: "db.internal 5432 loader reports -",
        },
        LibpqFilesTestCase {
            description: "a password file the connection names that doesn't exist is skipped, as libpq skips it, without falling back to ~/.pgpass",
            connection: "[connections.app]\nkind = \"postgres\"\nhost = \"db\"\nuser = \"loader\"\ndbname = \"reports\"\npassfile = \"{folder}/missing\"\n",
            service_file: "",
            passfile: PASSWORDS,
            passfile_mode: 0o600,
            target_database: None,
            expected_outcome: "db 5432 loader reports -",
        },
        LibpqFilesTestCase {
            description: "an empty passfile is unset, as in libpq, so ~/.pgpass gives the password",
            connection: "[connections.app]\nkind = \"postgres\"\nhost = \"db\"\nuser = \"loader\"\ndbname = \"reports\"\npassfile = \"\"\n",
            service_file: "",
            passfile: PASSWORDS,
            passfile_mode: 0o600,
            target_database: None,
            expected_outcome: "db 5432 loader reports fallback",
        },
        LibpqFilesTestCase {
            description: "a passfile that isn't text is refused as a mistyped key, not skipped",
            connection: "[connections.app]\nkind = \"postgres\"\nhost = \"db\"\nuser = \"loader\"\ndbname = \"reports\"\npassfile = 5\n",
            service_file: "",
            passfile: "",
            passfile_mode: 0o600,
            target_database: None,
            expected_outcome: "expected path string",
        },
        LibpqFilesTestCase {
            description: "a password file the connection names that is a folder is skipped with a warning, as libpq skips it",
            connection: "[connections.app]\nkind = \"postgres\"\nhost = \"db\"\nuser = \"loader\"\ndbname = \"reports\"\npassfile = \"{folder}\"\n",
            service_file: "",
            passfile: PASSWORDS,
            passfile_mode: 0o600,
            target_database: None,
            expected_outcome: "db 5432 loader reports -",
        },
        LibpqFilesTestCase {
            description: "a password file the connection names that exists but can't be read is refused, naming it",
            connection: "[connections.app]\nkind = \"postgres\"\nhost = \"db\"\nuser = \"loader\"\ndbname = \"reports\"\npassfile = \"{folder}/.pgpass\"\n",
            service_file: "",
            passfile: PASSWORDS,
            passfile_mode: 0o000,
            target_database: None,
            expected_outcome: "[connections.app]: passfile ",
        },
        LibpqFilesTestCase {
            description: "a default password file that can't be read is skipped, as before",
            connection: "[connections.app]\nkind = \"postgres\"\nhost = \"db\"\nuser = \"loader\"\ndbname = \"reports\"\n",
            service_file: "",
            passfile: PASSWORDS,
            passfile_mode: 0o000,
            target_database: None,
            expected_outcome: "db 5432 loader reports -",
        },
        LibpqFilesTestCase {
            description: "a service no file defines is refused, naming the files read",
            connection: "[connections.app]\nkind = \"postgres\"\nservice = \"nowhere\"\nhost = \"db\"\nuser = \"loader\"\n",
            service_file: SERVICES,
            passfile: "",
            passfile_mode: 0o600,
            target_database: None,
            expected_outcome: "[connections.app]: service \"nowhere\" is defined in none of the service files libpq reads",
        },
        LibpqFilesTestCase {
            description: "a service setting a key SQLLoad can't use yet is refused by name",
            connection: "[connections.app]\nkind = \"postgres\"\nservice = \"kerberos\"\nuser = \"loader\"\n",
            service_file: SERVICES,
            passfile: "",
            passfile_mode: 0o600,
            target_database: None,
            expected_outcome: "sets krbsrvname, a postgres connection key SQLLoad can't use yet",
        },
        LibpqFilesTestCase {
            description: "a service's port must be a number",
            connection: "[connections.app]\nkind = \"postgres\"\nservice = \"badport\"\nuser = \"loader\"\n",
            service_file: SERVICES,
            passfile: "",
            passfile_mode: 0o600,
            target_database: None,
            expected_outcome: "sets port: \"high\" is not a whole number",
        },
    ];
    for test_case in &test_cases {
        let outcome = libpq_files_outcome(test_case);
        assert!(
            outcome.contains(test_case.expected_outcome),
            "{}: {outcome}",
            test_case.description
        );
    }
}
