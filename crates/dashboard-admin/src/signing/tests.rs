use std::collections::BTreeMap;
use std::sync::Mutex;

use ed25519_dalek::pkcs8::DecodePublicKey;
use ed25519_dalek::{Signature, Verifier, VerifyingKey};
use meridian_first_run::cluster::{Cluster, ClusterError, Grant, Workload};

use super::*;

const T0: i64 = 1_790_380_800_000_000_000;

fn grant(binding: &str) -> Grant {
    Grant {
        binding: binding.into(),
        revision: "3".into(),
        former: "old".into(),
    }
}

/// A cluster that keeps what it is told, in order, and can refuse one call.
#[derive(Default)]
struct Kept {
    done: Mutex<Vec<String>>,
    secret: Mutex<BTreeMap<String, Vec<u8>>>,
    config: Mutex<BTreeMap<String, String>>,
    refuse_secret: bool,
}

#[async_trait::async_trait]
impl Cluster for Kept {
    async fn put_secret(
        &self,
        name: &str,
        values: &BTreeMap<String, Vec<u8>>,
    ) -> Result<(), ClusterError> {
        if self.refuse_secret {
            return Err(ClusterError("forbidden".into()));
        }
        self.done.lock().unwrap().push(format!("secret {name}"));
        self.secret.lock().unwrap().extend(values.clone());
        Ok(())
    }
    async fn put_config_map(
        &self,
        name: &str,
        values: &BTreeMap<String, String>,
    ) -> Result<(), ClusterError> {
        self.done.lock().unwrap().push(format!("config-map {name}"));
        self.config.lock().unwrap().extend(values.clone());
        Ok(())
    }
    async fn scale(&self, _: Workload, _: &str, _: u32) -> Result<(), ClusterError> {
        unreachable!("the key Job scales nothing")
    }
    async fn restart(&self, _: &str) -> Result<(), ClusterError> {
        unreachable!("the key Job restarts nothing")
    }
    async fn drop_own_rights(&self, grant: &Grant) -> Result<(), ClusterError> {
        self.done
            .lock()
            .unwrap()
            .push(format!("dropped {}", grant.binding));
        Ok(())
    }
    async fn secret_has_key(&self, _: &str, key: &str) -> Result<bool, ClusterError> {
        Ok(self.secret.lock().unwrap().contains_key(key))
    }
}

fn claims() -> CallerClaims {
    CallerClaims {
        subject: "local|ada".into(),
        display_name: "Ada".into(),
        audience_instance_id: "reference-1".into(),
        read_account_ids: vec![],
        write_account_ids: vec![],
        issued_at_ns: T0,
        expires_at_ns: T0 + 60_000_000_000,
        assertion_id: "a-1".into(),
        deployment_admin: true,
        level: meridian_pb::v1::AccessLevel::Admin as i32,
        ..CallerClaims::default()
    }
}

#[tokio::test]
async fn a_key_is_made_public_half_first_and_the_rights_given_up() {
    let cluster = Kept::default();
    let made = provision(&cluster, "d-signing", "d-keys", &grant("d-key-job"), T0)
        .await
        .unwrap();
    let Provisioned::Made(key_id) = made else {
        panic!("{made:?}")
    };
    assert!(key_id.starts_with("dashboard-2026-09-"), "{key_id}");
    assert_eq!(
        *cluster.done.lock().unwrap(),
        ["config-map d-keys", "secret d-signing", "dropped d-key-job"],
        "no moment when the dashboard signs with a key no sidecar holds"
    );
    assert!(cluster
        .config
        .lock()
        .unwrap()
        .contains_key(&format!("{key_id}.pem")));
    assert_eq!(cluster.secret.lock().unwrap()[KEY_ID], key_id.as_bytes());
}

#[tokio::test]
async fn a_key_already_made_is_kept_and_the_rights_still_given_up() {
    let cluster = Kept::default();
    provision(&cluster, "s", "c", &grant("b"), T0)
        .await
        .unwrap();
    let before = cluster.secret.lock().unwrap().clone();
    assert_eq!(
        provision(&cluster, "s", "c", &grant("b"), T0)
            .await
            .unwrap(),
        Provisioned::Kept
    );
    assert_eq!(*cluster.secret.lock().unwrap(), before, "untouched");
    assert_eq!(cluster.done.lock().unwrap().last().unwrap(), "dropped b");
}

#[tokio::test]
async fn a_failed_write_still_gives_the_rights_up() {
    let cluster = Kept {
        refuse_secret: true,
        ..Default::default()
    };
    assert!(provision(&cluster, "s", "c", &grant("b"), T0)
        .await
        .is_err());
    assert_eq!(cluster.done.lock().unwrap().last().unwrap(), "dropped b");
}

#[test]
fn what_is_signed_verifies_with_the_public_half_and_nothing_else() {
    let pair = generate(T0).unwrap();
    let key = SigningKey::from_pkcs8_pem(&pair.private_pem).unwrap();
    let assertion = Signer::holding(&pair.key_id, key).sign(&claims()).unwrap();
    assert_eq!(assertion.key_id, pair.key_id);
    assert_eq!(
        CallerClaims::decode(assertion.claims.as_slice()).unwrap(),
        claims()
    );

    let public = VerifyingKey::from_public_key_pem(&pair.public_pem).unwrap();
    let signature = Signature::from_slice(&assertion.signature).unwrap();
    assert!(public.verify(&assertion.claims, &signature).is_ok());

    let mut altered = assertion.claims.clone();
    altered[3] ^= 1;
    assert!(
        public.verify(&altered, &signature).is_err(),
        "a changed claim does not verify"
    );
    let other = VerifyingKey::from_public_key_pem(&generate(T0).unwrap().public_pem).unwrap();
    assert!(
        other.verify(&assertion.claims, &signature).is_err(),
        "nor another key"
    );
}

#[test]
fn the_key_is_read_once_it_is_there_and_not_before() {
    let dir = std::env::temp_dir().join(format!("meridian-signing-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let signer = Signer::at(&dir);
    assert!(signer
        .sign(&claims())
        .unwrap_err()
        .contains("no signing key yet"));

    let pair = generate(T0).unwrap();
    std::fs::write(dir.join(KEY_ID), format!("{}\n", pair.key_id)).unwrap();
    std::fs::write(dir.join(PRIVATE_KEY), &pair.private_pem).unwrap();
    assert_eq!(signer.sign(&claims()).unwrap().key_id, pair.key_id);
}

// Recorded from main (429700f7, ed25519-dalek 2.2.0) before the move to
// ed25519-dalek 3 for RUSTSEC-2026-0620: a sidecar holding today's public half
// must still verify what the dashboard signs, byte for byte.
const FIXED_SEED: [u8; 32] = [7; 32];
const FIXED_ASSERTION_SIGNATURE: &str = "dc6e74db719539dbcde7d5da9ff2c13864c9c537c12cb6058531a783d1438d08d482e4a799c3f0f9e7e2a81fdb425d0fe5555eb85983fb32d27767dd941b2b0a";
const FIXED_PRIVATE_PEM: &str = "-----BEGIN PRIVATE KEY-----\nMFECAQEwBQYDK2VwBCIEIAcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcH\ngSEA6kpsY+KcUgq+9VB7Ey7F+ZVHdq6+vnuSQh7qaRRG0iw=\n-----END PRIVATE KEY-----\n";
const FIXED_PUBLIC_PEM: &str =
    "-----BEGIN PUBLIC KEY-----\nMCowBQYDK2VwAyEA6kpsY+KcUgq+9VB7Ey7F+ZVHdq6+vnuSQh7qaRRG0iw=\n-----END PUBLIC KEY-----\n";

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

#[test]
fn a_fixed_key_writes_the_same_pems_and_signs_the_same_bytes() {
    let key = SigningKey::from_bytes(&FIXED_SEED);
    let (private_pem, public_pem) = pems(&key).unwrap();
    assert_eq!(private_pem, FIXED_PRIVATE_PEM);
    assert_eq!(public_pem, FIXED_PUBLIC_PEM);

    let read = SigningKey::from_pkcs8_pem(FIXED_PRIVATE_PEM).unwrap();
    assert_eq!(read.to_bytes(), FIXED_SEED);
    let assertion = Signer::holding("k", read).sign(&claims()).unwrap();
    assert_eq!(hex(&assertion.signature), FIXED_ASSERTION_SIGNATURE);

    let public = VerifyingKey::from_public_key_pem(FIXED_PUBLIC_PEM).unwrap();
    let signature = Signature::from_slice(&assertion.signature).unwrap();
    assert!(public.verify(&assertion.claims, &signature).is_ok());
}
