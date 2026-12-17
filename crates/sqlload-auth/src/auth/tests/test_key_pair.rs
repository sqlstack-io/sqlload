use crate::auth::tests::helpers::{key_pair_outcome, key_sources_outcome};
use crate::auth::tests::test_types::{KeyPairTestCase, KeySourcesTestCase};

/// The passphrase the encrypted fixtures were made with.
const PASSPHRASE: &str = "test-passphrase";

#[test]
fn given_a_private_key_in_each_form_the_snowflake_connector_takes_when_loading_it_then_it_signs_as_the_same_key()
 {
    let test_cases = [
        KeyPairTestCase {
            description: "an unencrypted PKCS#8 file",
            file: Some("plain.p8"),
            inline: None,
            passphrase: None,
            expected_outcome: "fingerprint matches: true, JWT verifies: true",
        },
        KeyPairTestCase {
            description: "an encrypted PKCS#8 file with its passphrase",
            file: Some("encrypted.p8"),
            inline: None,
            passphrase: Some(PASSPHRASE),
            expected_outcome: "fingerprint matches: true, JWT verifies: true",
        },
        KeyPairTestCase {
            description: "a PKCS#8 file encrypted with 3DES, as Snowflake's key-pair guide makes it",
            file: Some("encrypted-des3.p8"),
            inline: None,
            passphrase: Some(PASSPHRASE),
            expected_outcome: "fingerprint matches: true, JWT verifies: true",
        },
        KeyPairTestCase {
            description: "a PKCS#8 file whose key derivation uses SHA-1, as older OpenSSL makes it",
            file: Some("encrypted-sha1.p8"),
            inline: None,
            passphrase: Some(PASSPHRASE),
            expected_outcome: "fingerprint matches: true, JWT verifies: true",
        },
        KeyPairTestCase {
            description: "an inline unencrypted key, base64-encoded DER",
            file: None,
            inline: Some("plain.der.b64"),
            passphrase: None,
            expected_outcome: "fingerprint matches: true, JWT verifies: true",
        },
        KeyPairTestCase {
            description: "an inline encrypted key with its passphrase",
            file: None,
            inline: Some("encrypted.der.b64"),
            passphrase: Some(PASSPHRASE),
            expected_outcome: "fingerprint matches: true, JWT verifies: true",
        },
        KeyPairTestCase {
            description: "an encrypted file without its passphrase says it needs one",
            file: Some("encrypted.p8"),
            inline: None,
            passphrase: None,
            expected_outcome: "it is encrypted; give its passphrase",
        },
        KeyPairTestCase {
            description: "a wrong passphrase is refused",
            file: Some("encrypted.p8"),
            inline: None,
            passphrase: Some("wrong"),
            expected_outcome: "cannot decrypt it; check its passphrase",
        },
        KeyPairTestCase {
            description: "a passphrase for an unencrypted key is refused, as the connector refuses it",
            file: Some("plain.p8"),
            inline: None,
            passphrase: Some(PASSPHRASE),
            expected_outcome: "the key is not encrypted; remove the passphrase",
        },
        KeyPairTestCase {
            description: "OpenSSL's old encrypted format names the conversion",
            file: Some("legacy-encrypted.pem"),
            inline: None,
            passphrase: Some(PASSPHRASE),
            expected_outcome: "openssl pkcs8 -topk8",
        },
        KeyPairTestCase {
            description: "a wrong passphrase on an inline key is refused",
            file: None,
            inline: Some("encrypted.der.b64"),
            passphrase: Some("wrong"),
            expected_outcome: "the inline private key: cannot decrypt it",
        },
    ];
    for test_case in &test_cases {
        let outcome = key_pair_outcome(test_case);
        assert!(
            outcome.contains(test_case.expected_outcome),
            "{}: {outcome}",
            test_case.description
        );
    }
}

#[test]
fn given_a_key_pair_with_both_or_neither_key_source_when_building_the_authenticator_then_it_is_refused()
 {
    let test_cases = [
        KeySourcesTestCase {
            description: "a key file alone",
            file: Some("plain.p8"),
            inline: None,
            expected_outcome: "built",
        },
        KeySourcesTestCase {
            description: "both a key file and an inline key",
            file: Some("plain.p8"),
            inline: Some("plain.der.b64"),
            expected_outcome: "exactly one of private_key_file and private_key",
        },
        KeySourcesTestCase {
            description: "neither a key file nor an inline key",
            file: None,
            inline: None,
            expected_outcome: "exactly one of private_key_file and private_key",
        },
    ];
    for test_case in &test_cases {
        let outcome = key_sources_outcome(test_case);
        assert!(
            outcome.contains(test_case.expected_outcome),
            "{}: {outcome}",
            test_case.description
        );
    }
}
