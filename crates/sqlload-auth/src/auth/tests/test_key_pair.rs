use std::path::PathBuf;

use jsonwebtoken::{Algorithm, DecodingKey, Validation};

use crate::auth::_helpers::jwt::{KeySource, read_key_pair, sign_jwt};
use crate::auth::tests::test_types::KeyPairTestCase;

/// The passphrase the encrypted fixtures were made with.
const PASSPHRASE: &str = "test-passphrase";

fn fixture(name: &str) -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("src/auth/tests/fixtures")
        .join(name)
}

fn fixture_text(name: &str) -> String {
    std::fs::read_to_string(fixture(name)).unwrap_or_else(|error| panic!("{name}: {error}"))
}

#[test]
fn given_a_private_key_in_each_form_the_snowflake_connector_takes_when_loading_it_then_it_signs_as_the_same_key()
 {
    let test_cases = [
        KeyPairTestCase {
            description: "an unencrypted PKCS#8 file",
            file: Some("plain.p8"),
            inline: None,
            passphrase: None,
            expected: Ok(()),
        },
        KeyPairTestCase {
            description: "an encrypted PKCS#8 file with its passphrase",
            file: Some("encrypted.p8"),
            inline: None,
            passphrase: Some(PASSPHRASE),
            expected: Ok(()),
        },
        KeyPairTestCase {
            description: "a PKCS#8 file encrypted with 3DES, as Snowflake's key-pair guide makes it",
            file: Some("encrypted-des3.p8"),
            inline: None,
            passphrase: Some(PASSPHRASE),
            expected: Ok(()),
        },
        KeyPairTestCase {
            description: "a PKCS#8 file whose key derivation uses SHA-1, as older OpenSSL makes it",
            file: Some("encrypted-sha1.p8"),
            inline: None,
            passphrase: Some(PASSPHRASE),
            expected: Ok(()),
        },
        KeyPairTestCase {
            description: "an inline unencrypted key, base64-encoded DER",
            file: None,
            inline: Some("plain.der.b64"),
            passphrase: None,
            expected: Ok(()),
        },
        KeyPairTestCase {
            description: "an inline encrypted key with its passphrase",
            file: None,
            inline: Some("encrypted.der.b64"),
            passphrase: Some(PASSPHRASE),
            expected: Ok(()),
        },
        KeyPairTestCase {
            description: "an encrypted file without its passphrase says it needs one",
            file: Some("encrypted.p8"),
            inline: None,
            passphrase: None,
            expected: Err("it is encrypted; give its passphrase"),
        },
        KeyPairTestCase {
            description: "a wrong passphrase is refused",
            file: Some("encrypted.p8"),
            inline: None,
            passphrase: Some("wrong"),
            expected: Err("cannot decrypt it; check its passphrase"),
        },
        KeyPairTestCase {
            description: "a passphrase for an unencrypted key is refused, as the connector refuses it",
            file: Some("plain.p8"),
            inline: None,
            passphrase: Some(PASSPHRASE),
            expected: Err("the key is not encrypted; remove the passphrase"),
        },
        KeyPairTestCase {
            description: "OpenSSL's old encrypted format names the conversion",
            file: Some("legacy-encrypted.pem"),
            inline: None,
            passphrase: Some(PASSPHRASE),
            expected: Err("openssl pkcs8 -topk8"),
        },
        KeyPairTestCase {
            description: "a wrong passphrase on an inline key is refused",
            file: None,
            inline: Some("encrypted.der.b64"),
            passphrase: Some("wrong"),
            expected: Err("the inline private key: cannot decrypt it"),
        },
    ];
    let fingerprint = fixture_text("fingerprint.txt").trim().to_owned();
    let public =
        DecodingKey::from_rsa_pem(fixture_text("public.pem").as_bytes()).expect("public fixture");
    for test_case in test_cases {
        let path = test_case.file.map(fixture);
        let text = test_case.inline.map(fixture_text);
        let source = match (&path, &text) {
            (Some(path), _) => KeySource::File(path),
            (None, Some(text)) => KeySource::Inline(text),
            (None, None) => panic!("{}: no key", test_case.description),
        };
        let loaded = read_key_pair(&source, test_case.passphrase);
        match (test_case.expected, loaded) {
            (Ok(()), Ok(key)) => {
                assert_eq!(key.fingerprint, fingerprint, "{}", test_case.description);
                let jwt = sign_jwt(&key, "ACCT.LOADER", 1_700_000_000, 60)
                    .unwrap_or_else(|error| panic!("{}: {error}", test_case.description));
                let mut validation = Validation::new(Algorithm::RS256);
                validation.validate_exp = false;
                validation.required_spec_claims.clear();
                assert!(
                    jsonwebtoken::decode::<serde_json::Value>(&jwt, &public, &validation).is_ok(),
                    "{}: the JWT verifies with the public key",
                    test_case.description
                );
            }
            (Err(text), Err(error)) => {
                assert!(error.contains(text), "{}: {error}", test_case.description)
            }
            (expected, found) => panic!(
                "{}: expected {expected:?}, found {:?}",
                test_case.description,
                found.map(|key| key.fingerprint)
            ),
        }
    }
}

#[test]
fn given_a_key_pair_with_both_or_neither_key_source_when_building_the_authenticator_then_it_is_refused()
 {
    let inline = Some(crate::auth::models::Secret(fixture_text("plain.der.b64")));
    for (description, private_key_file, private_key) in [
        ("both", Some(fixture("plain.p8")), inline),
        ("neither", None, None),
    ] {
        let config = crate::auth::models::SnowflakeConfig {
            account: "acct".to_owned(),
            user: "loader".to_owned(),
            auth: crate::auth::models::AuthConfig::KeyPair {
                private_key_file,
                private_key,
                passphrase: None,
            },
            role: None,
            warehouse: None,
            database: "RAW".to_owned(),
            schema: "PUBLIC".to_owned(),
            base_url: None,
        };
        let error = crate::auth::models::Authenticator::from_config(&config)
            .err()
            .map(|error| error.to_string())
            .unwrap_or_default();
        assert!(
            error.contains("exactly one of private_key_file and private_key"),
            "{description}: {error}"
        );
    }
}
