//! The services' settings from the agent's environment and files: the
//! machine's certificate, the module's machine client and the core.

use std::path::Path;

use crate::{HttpCore, MachineClient};

/// An HTTP client that presents the machine's certificate (`machine.pem`:
/// certificate then key) and trusts the installation's CA (`ca.crt`), both
/// in the node agent's directory.
pub fn machine_client(dir: &Path) -> Result<reqwest::Client, String> {
    let read = |f: &str| std::fs::read(dir.join(f)).map_err(|e| format!("{f}: {e}"));
    let identity = reqwest::Identity::from_pem(&read("machine.pem")?)
        .map_err(|_| "machine.pem: not a certificate and key".to_string())?;
    let ca = reqwest::Certificate::from_pem(&read("ca.crt")?)
        .map_err(|_| "ca.crt: not a certificate".to_string())?;
    reqwest::Client::builder()
        .use_rustls_tls()
        .identity(identity)
        .add_root_certificate(ca)
        .timeout(std::time::Duration::from_secs(30))
        .build()
        .map_err(|e| e.to_string())
}

/// A setting from the environment, or why the service cannot start.
pub fn setting(name: &str) -> Result<String, String> {
    std::env::var(name).map_err(|_| format!("{name} is not set"))
}

/// A setting, or its default.
#[must_use]
pub fn setting_or(name: &str, default: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| default.to_string())
}

/// The module's machine client from the agent's environment and secret
/// file (`QD_OIDC_MACHINE_CLIENT_ID`, `/run/secrets/oidc-machine-secret`).
pub fn machine_client_credentials() -> Result<MachineClient, String> {
    let file = setting_or(
        "QD_OIDC_MACHINE_SECRET_FILE",
        "/run/secrets/oidc-machine-secret",
    );
    let secret = std::fs::read_to_string(&file).map_err(|e| format!("{file}: {e}"))?;
    Ok(MachineClient {
        id: setting("QD_OIDC_MACHINE_CLIENT_ID")?,
        secret: secret.trim().to_string(),
    })
}

/// The quality module's job routes from the environment (core decision
/// 0107: quality left the core): `QUALITY_URL`, or the quality module's
/// prefix on the core's host (`CORE_URL` with `/modules/quality` for its
/// `/api`); `QD_OIDC_ISSUER` and the machine client, over `http`.
pub fn core_from_env(http: reqwest::Client) -> Result<HttpCore, String> {
    let base = match setting("QUALITY_URL") {
        Ok(url) => url,
        Err(_) => quality_url(&setting("CORE_URL")?),
    };
    Ok(HttpCore::new(
        http,
        &base,
        &setting("QD_OIDC_ISSUER")?,
        machine_client_credentials()?,
    ))
}

/// The quality module's prefix on the internal entry point of the core at
/// `core` (`https://<master>/api`): `https://<master>/modules/quality`.
#[must_use]
pub fn quality_url(core: &str) -> String {
    let core = core.trim_end_matches('/');
    let host = core.strip_suffix("/api").unwrap_or(core);
    format!("{host}/modules/quality")
}
