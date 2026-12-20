use anyhow::{Context, Result};
use rand::Rng;
use rcgen::{CertificateParams, KeyPair, PKCS_ED25519};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::RwLock;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

/// Persistent Ed25519 device identity backed by self-signed X.509 certificate.
#[derive(Clone)]
pub struct DeviceIdentity {
    pub device_id: String,
    pub device_name: String,
    pub platform: String,
    pub cert_der: Vec<u8>,
    pub key_der: Vec<u8>,
}

impl DeviceIdentity {
    pub fn load_or_create(data_dir: &Path, device_name: String) -> Result<Self> {
        fs::create_dir_all(data_dir)
            .with_context(|| format!("failed to create data dir {}", data_dir.display()))?;

        let cert_path = data_dir.join("identity_cert.der");
        let key_path = data_dir.join("identity_key.der");

        let (cert_der, key_der) = if cert_path.exists() && key_path.exists() {
            (fs::read(&cert_path)?, fs::read(&key_path)?)
        } else {
            let key_pair = KeyPair::generate_for(&PKCS_ED25519)
                .context("failed to generate Ed25519 identity key")?;
            let params = CertificateParams::new(vec!["localmesh.local".to_string()])
                .context("failed to build certificate params")?;
            let cert = params
                .self_signed(&key_pair)
                .context("failed to self-sign identity certificate")?;
            let cert_der = cert.der().to_vec();
            let key_der = key_pair.serialize_der();

            fs::write(&cert_path, &cert_der)?;
            fs::write(&key_path, &key_der)?;
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                let _ = fs::set_permissions(&key_path, fs::Permissions::from_mode(0o600));
            }
            (cert_der, key_der)
        };

        let device_id = fingerprint_cert(&cert_der);
        let platform = std::env::consts::OS.to_string();

        Ok(Self {
            device_id,
            device_name,
            platform,
            cert_der,
            key_der,
        })
    }

    pub fn short_id(&self) -> &str {
        &self.device_id[..12.min(self.device_id.len())]
    }

    pub fn rustls_cert(&self) -> CertificateDer<'static> {
        CertificateDer::from(self.cert_der.clone())
    }

    pub fn rustls_key(&self) -> PrivateKeyDer<'static> {
        PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(self.key_der.clone()))
    }
}

pub fn fingerprint_cert(cert_der: &[u8]) -> String {
    blake3::hash(cert_der).to_hex().to_string()
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TrustedPeer {
    pub device_id: String,
    pub device_name: String,
    pub platform: String,
    pub paired_at_ms: u64,
    pub last_addr: Option<String>,
}

/// Persistent trust circle stored in `<data_dir>/peers.json`.
pub struct TrustStore {
    path: PathBuf,
    peers: RwLock<HashMap<String, TrustedPeer>>,
}

impl TrustStore {
    pub fn load(data_dir: &Path) -> Result<Self> {
        fs::create_dir_all(data_dir)?;
        let path = data_dir.join("peers.json");
        let peers = if path.exists() {
            let content = fs::read_to_string(&path)?;
            let list: Vec<TrustedPeer> = serde_json::from_str(&content).unwrap_or_default();
            list.into_iter().map(|p| (p.device_id.clone(), p)).collect()
        } else {
            HashMap::new()
        };
        Ok(Self {
            path,
            peers: RwLock::new(peers),
        })
    }

    pub fn is_trusted(&self, device_id: &str) -> bool {
        self.peers
            .read()
            .map(|guard| guard.contains_key(device_id))
            .unwrap_or(false)
    }

    pub fn add_or_update(&self, peer: TrustedPeer) -> Result<()> {
        let mut guard = self.peers.write().unwrap();
        guard.insert(peer.device_id.clone(), peer);
        self.persist_locked(&guard)
    }

    pub fn remove(&self, device_id: &str) -> Result<bool> {
        let mut guard = self.peers.write().unwrap();
        let removed = guard.remove(device_id).is_some();
        if removed {
            self.persist_locked(&guard)?;
        }
        Ok(removed)
    }

    pub fn list(&self) -> Vec<TrustedPeer> {
        let guard = self.peers.read().unwrap();
        let mut list: Vec<TrustedPeer> = guard.values().cloned().collect();
        list.sort_by(|a, b| a.device_name.cmp(&b.device_name));
        list
    }

    fn persist_locked(&self, map: &HashMap<String, TrustedPeer>) -> Result<()> {
        let mut list: Vec<&TrustedPeer> = map.values().collect();
        list.sort_by(|a, b| a.device_id.cmp(&b.device_id));
        let json = serde_json::to_string_pretty(&list)?;
        let tmp = self.path.with_extension("json.tmp");
        fs::write(&tmp, json)?;
        fs::rename(&tmp, &self.path)?;
        Ok(())
    }
}

/// Manages a rotating 6-digit pairing code for joining the trust circle.
pub struct PairingState {
    inner: RwLock<PairingCodeEntry>,
}

struct PairingCodeEntry {
    code: String,
    expires_at: SystemTime,
}

impl PairingState {
    pub fn new_active(ttl: Duration) -> Self {
        let code = generate_six_digit_code();
        Self {
            inner: RwLock::new(PairingCodeEntry {
                code,
                expires_at: SystemTime::now() + ttl,
            }),
        }
    }

    pub fn current_code(&self) -> (String, u64) {
        let mut guard = self.inner.write().unwrap();
        let now = SystemTime::now();
        if now >= guard.expires_at {
            guard.code = generate_six_digit_code();
            guard.expires_at = now + Duration::from_secs(300);
        }
        let remaining = guard
            .expires_at
            .duration_since(now)
            .unwrap_or_default()
            .as_secs();
        (guard.code.clone(), remaining)
    }

    pub fn rotate(&self, ttl: Duration) -> String {
        let mut guard = self.inner.write().unwrap();
        guard.code = generate_six_digit_code();
        guard.expires_at = SystemTime::now() + ttl;
        guard.code.clone()
    }

    pub fn verify(&self, candidate: &str) -> bool {
        let guard = self.inner.read().unwrap();
        SystemTime::now() < guard.expires_at && guard.code == candidate.trim()
    }
}

fn generate_six_digit_code() -> String {
    let n: u32 = rand::thread_rng().gen_range(0..1_000_000);
    format!("{n:06}")
}

pub fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}
