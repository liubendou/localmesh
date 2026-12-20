use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::path::{Component, Path, PathBuf};
use thiserror::Error;

#[derive(Debug, Error, PartialEq, Eq)]
pub enum NetGuardError {
    #[error("address {0} is not an allowed local/LAN IP; LocalMesh refuses all internet routes")]
    NonLocalIp(IpAddr),
    #[error("unsafe relative path rejected: {0}")]
    UnsafePath(String),
}

/// Returns true ONLY for strictly local/private/link-local addresses.
/// Public internet IPs, unspecified (0.0.0.0 / ::), broadcast, and multicast are rejected.
pub fn is_allowed_local_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => is_allowed_local_v4(v4),
        IpAddr::V6(v6) => is_allowed_local_v6(v6),
    }
}

fn is_allowed_local_v4(v4: Ipv4Addr) -> bool {
    if v4.is_unspecified() || v4.is_broadcast() || v4.is_multicast() {
        return false;
    }
    v4.is_loopback() || v4.is_private() || v4.is_link_local()
}

fn is_allowed_local_v6(v6: Ipv6Addr) -> bool {
    if v6.is_unspecified() || v6.is_multicast() {
        return false;
    }
    // Check IPv4-mapped IPv6 addresses (::ffff:a.b.c.d) against IPv4 local rules.
    if let Some(mapped_v4) = v6.to_ipv4_mapped() {
        return is_allowed_local_v4(mapped_v4);
    }
    if v6.is_loopback() {
        return true;
    }
    let segments = v6.segments();
    // Unique Local Address (ULA): fc00::/7
    let is_ula = (segments[0] & 0xfe00) == 0xfc00;
    // Link-Local Unicast: fe80::/10
    let is_link_local = (segments[0] & 0xffc0) == 0xfe80;
    is_ula || is_link_local
}

pub fn ensure_local_addr(addr: SocketAddr) -> Result<SocketAddr, NetGuardError> {
    if is_allowed_local_ip(addr.ip()) {
        Ok(addr)
    } else {
        Err(NetGuardError::NonLocalIp(addr.ip()))
    }
}

/// Sanitizes a relative file path received from a peer so it cannot escape the target directory.
pub fn sanitize_relative_path(raw: &str) -> Result<PathBuf, NetGuardError> {
    if raw.is_empty() || raw.contains('\0') {
        return Err(NetGuardError::UnsafePath(raw.to_string()));
    }
    // Normalize Windows separators so cross-platform Linux<->Windows paths stay consistent.
    let normalized = raw.replace('\\', "/");
    if normalized.starts_with('/') {
        return Err(NetGuardError::UnsafePath(raw.to_string()));
    }
    let path = Path::new(&normalized);
    let mut clean = PathBuf::new();
    for comp in path.components() {
        match comp {
            Component::Normal(part) => {
                let s = part.to_string_lossy();
                if s.is_empty() || s.contains(':') {
                    return Err(NetGuardError::UnsafePath(raw.to_string()));
                }
                clean.push(part);
            }
            Component::CurDir => {}
            Component::ParentDir | Component::RootDir | Component::Prefix(_) => {
                return Err(NetGuardError::UnsafePath(raw.to_string()));
            }
        }
    }
    if clean.as_os_str().is_empty() {
        return Err(NetGuardError::UnsafePath(raw.to_string()));
    }
    Ok(clean)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::str::FromStr;

    #[test]
    fn allows_private_and_local_ips() {
        let allowed = [
            "127.0.0.1",
            "10.0.0.5",
            "172.16.0.1",
            "172.31.255.254",
            "192.168.1.42",
            "192.168.49.1", // Android Wi-Fi Direct group owner
            "169.254.10.20",
            "::1",
            "fe80::1",
            "fd12:3456:789a::1",
            "::ffff:192.168.1.10",
        ];
        for s in allowed {
            let ip = IpAddr::from_str(s).unwrap();
            assert!(is_allowed_local_ip(ip), "expected local IP allowed: {s}");
        }
    }

    #[test]
    fn rejects_public_and_invalid_ips() {
        let rejected = [
            "0.0.0.0",
            "1.1.1.1",
            "8.8.8.8",
            "172.15.255.255",
            "172.32.0.1",
            "100.64.0.1", // CGNAT / carrier internet
            "224.0.0.1",
            "255.255.255.255",
            "::",
            "2606:4700:4700::1111",
            "::ffff:8.8.8.8",
        ];
        for s in rejected {
            let ip = IpAddr::from_str(s).unwrap();
            assert!(!is_allowed_local_ip(ip), "expected non-local IP rejected: {s}");
        }
    }

    #[test]
    fn sanitizes_paths_strictly() {
        assert_eq!(
            sanitize_relative_path("photos/2026/a.jpg").unwrap(),
            PathBuf::from("photos/2026/a.jpg")
        );
        assert_eq!(
            sanitize_relative_path(r"win\sub\file.bin").unwrap(),
            PathBuf::from("win/sub/file.bin")
        );
        for bad in [
            "",
            "../etc/passwd",
            "a/../../b",
            "/etc/shadow",
            "C:\\Windows\\win.ini",
            "foo\0bar",
            ".",
        ] {
            assert!(sanitize_relative_path(bad).is_err(), "expected rejected: {bad}");
        }
    }
}
