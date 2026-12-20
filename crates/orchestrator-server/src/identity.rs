//! Who calls the engine port, as Traefik tells it: the module's route on
//! the `internal` entry point requires a client certificate of the
//! installation's CA and passes its subject in
//! `X-Forwarded-Tls-Client-Cert-Info` (`passTLSClientCert`), URL-encoded,
//! `Subject="O=qd,OU=<role>,CN=<name>";SerialNumber="<decimal>"`, the
//! verified certificate first (decision 0011, verification V8). Traefik
//! replaces a header of that name a client sends.
//!
//! The header proves who calls only because the server is reachable through
//! Traefik alone: it publishes no port, and its network is the module's.

use async_trait::async_trait;
use axum::http::HeaderMap;

use crate::{Authenticate, Machine};

/// The header Traefik writes the client certificate's subject in.
pub const CLIENT_CERT_INFO: &str = "x-forwarded-tls-client-cert-info";

/// The organisation every machine certificate of an installation names.
pub(crate) const ORGANISATION: &str = "qd";

/// Reads the calling machine from Traefik's header.
#[derive(Debug, Clone, Copy, Default)]
pub struct TraefikMachine;

#[async_trait]
impl Authenticate for TraefikMachine {
    async fn machine(&self, headers: &HeaderMap) -> Option<Machine> {
        named_machine(headers).map(|m| Machine(m.name))
    }
}

/// The role (`OU`) of the core's own machine, the application machine
/// whose certificate the core calls modules with.
pub const CORE_ROLE: &str = "app";

/// Reads the calling machine from Traefik's header, only when it is the
/// core's ([`CORE_ROLE`]): what only the core may ask, as starting a chain.
#[derive(Debug, Clone, Copy, Default)]
pub struct CoreMachine;

#[async_trait]
impl Authenticate for CoreMachine {
    async fn machine(&self, headers: &HeaderMap) -> Option<Machine> {
        let m = named_machine(headers)?;
        (m.role.as_deref() == Some(CORE_ROLE)).then_some(Machine(m.name))
    }
}

/// A machine certificate's subject, as Traefik passes it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NamedMachine {
    pub role: Option<String>,
    pub name: String,
}

/// The machine named by the first (verified) certificate in `headers`;
/// `None` without exactly one such header, or with anything else than an
/// installation's machine subject.
///
/// Traefik encodes the whole line at once, so a separator inside a name
/// reads as the line's own: the subject must be `O`, then an optional `OU`,
/// then `CN`, each once and plain, in the order Traefik writes them, and
/// its serial must follow it as `;SerialNumber="<digits>"` and then the end
/// or the next certificate. A `,…=` or a `"` inside a name thus never makes
/// a part of its own. (A subject crafted to imitate a whole later entry is
/// beyond what the line can tell: the installation's CA issues only plain
/// names.)
#[must_use]
pub fn named_machine(headers: &HeaderMap) -> Option<NamedMachine> {
    let mut values = headers.get_all(CLIENT_CERT_INFO).iter();
    let (Some(value), None) = (values.next(), values.next()) else {
        return None;
    };
    let decoded = percent_decode(value.to_str().ok()?.trim())?;
    let rest = decoded.strip_prefix("Subject=\"")?;
    let (subject, rest) = rest.split_once('"')?;
    let rest = rest.strip_prefix(";SerialNumber=\"")?;
    let (serial, rest) = rest.split_once('"')?;
    let serial_ok = (1..=60).contains(&serial.len()) && serial.bytes().all(|b| b.is_ascii_digit());
    if !serial_ok || !(rest.is_empty() || rest.starts_with(",Subject=\"")) {
        return None;
    }
    let mut parts = subject.split(',').map(|p| p.split_once('='));
    let mut next = parts.next();
    let mut take = |key: &str| -> Option<Option<String>> {
        match next {
            Some(Some((k, v))) if k == key => {
                if v.is_empty() || !v.bytes().all(is_plain) {
                    return None;
                }
                next = parts.next();
                Some(Some(v.to_string()))
            }
            _ => Some(None),
        }
    };
    let org = take("O")?;
    let role = take("OU")?;
    let name = take("CN")?;
    // Nothing else, nothing twice, nothing out of order.
    if next.is_some() || org.as_deref() != Some(ORGANISATION) {
        return None;
    }
    Some(NamedMachine { role, name: name? })
}

fn is_plain(b: u8) -> bool {
    b.is_ascii_alphanumeric() || matches!(b, b'-' | b'.' | b'_')
}

/// `raw` with each `%` and the two hex digits after it as that byte; `None`
/// if a `%` is not followed by two hex digits or the bytes are not UTF-8.
fn percent_decode(raw: &str) -> Option<String> {
    let bytes = raw.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' {
            let hi = hex_digit(*bytes.get(i + 1)?)?;
            let lo = hex_digit(*bytes.get(i + 2)?)?;
            out.push(hi << 4 | lo);
            i += 3;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8(out).ok()
}

/// A hex digit's value (`u8::from_str_radix` would also take a sign).
fn hex_digit(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::HeaderValue;

    /// What V8 saw Traefik 3.6.23 write for a worker's certificate.
    const SEEN: &str = "Subject%3D%22O%3Dqd%2COU%3Dworker%2CCN%3Dcluster-1%22%3BSerialNumber%3D%22671339952135252498188578807256094516038729581486%22%2CSubject%3D%22O%3Dqd%2CCN%3Dca%22%3BSerialNumber%3D%22354064348813046406487911612557262388711970302739%22";

    fn headers(values: &[&str]) -> HeaderMap {
        let mut h = HeaderMap::new();
        for v in values {
            h.append(CLIENT_CERT_INFO, HeaderValue::from_str(v).unwrap());
        }
        h
    }

    #[test]
    fn reads_the_verified_certificate_traefik_passes() {
        assert_eq!(
            named_machine(&headers(&[SEEN])),
            Some(NamedMachine {
                role: Some("worker".into()),
                name: "cluster-1".into()
            })
        );
    }

    #[tokio::test]
    async fn refuses_what_is_not_one_machine_of_the_installation() {
        let other_org = "Subject%3D%22O%3Dacme%2CCN%3Dx%22%3BSerialNumber%3D%221%22";
        let no_name = "Subject%3D%22O%3Dqd%2COU%3Dworker%22%3BSerialNumber%3D%221%22";
        let odd = "Subject%3D%22O%3Dqd%2CCN%3Da%2Fb%22%3BSerialNumber%3D%221%22";
        let twice = "Subject%3D%22O%3Dqd%2CCN%3Da%2CCN%3Db%22";
        for case in [other_org, no_name, odd, twice, "garbage", "%zz"] {
            assert_eq!(named_machine(&headers(&[case])), None, "{case}");
        }
        assert_eq!(named_machine(&headers(&[SEEN, SEEN])), None, "two headers");
        assert_eq!(TraefikMachine.machine(&HeaderMap::new()).await, None);
        let m = TraefikMachine.machine(&headers(&[SEEN])).await;
        assert_eq!(m, Some(Machine("cluster-1".into())));
    }

    #[tokio::test]
    async fn only_the_cores_machine_is_the_core() {
        assert_eq!(
            CoreMachine.machine(&headers(&[SEEN])).await,
            None,
            "a worker"
        );
        let app = "Subject%3D%22O%3Dqd%2COU%3Dapp%2CCN%3Dmaster%22%3BSerialNumber%3D%221%22";
        let m = CoreMachine.machine(&headers(&[app])).await;
        assert_eq!(m, Some(Machine("master".into())));
        let no_role = "Subject%3D%22O%3Dqd%2CCN%3Dmaster%22%3BSerialNumber%3D%221%22";
        assert_eq!(CoreMachine.machine(&headers(&[no_role])).await, None);
    }

    mod properties {
        use super::*;
        use proptest::prelude::*;

        /// Percent-encodes every byte but unreserved ones, as Go's
        /// `url.QueryEscape` does for what Traefik passes (no spaces here).
        fn encode(s: &str) -> String {
            s.bytes()
                .map(|b| {
                    if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'.' | b'_' | b'~') {
                        (b as char).to_string()
                    } else {
                        format!("%{b:02X}")
                    }
                })
                .collect()
        }

        /// The header Traefik writes for a leaf certificate (O, OU, CN in
        /// that order) and the CA after it.
        fn header(org: &str, role: Option<&str>, name: &str) -> String {
            let mut subject = format!("O={org}");
            if let Some(r) = role {
                subject.push_str(&format!(",OU={r}"));
            }
            subject.push_str(&format!(",CN={name}"));
            encode(&format!(
                "Subject=\"{subject}\";SerialNumber=\"1\",Subject=\"O=qd,CN=ca\";SerialNumber=\"2\""
            ))
        }

        fn read(value: &str) -> Option<NamedMachine> {
            let value = HeaderValue::from_str(value).ok()?;
            let mut h = HeaderMap::new();
            h.append(CLIENT_CERT_INFO, value);
            named_machine(&h)
        }

        /// A value of a subject: mostly plain, with the separators a
        /// certificate's names could smuggle.
        fn value() -> impl Strategy<Value = String> {
            proptest::string::string_regex(
                "[a-z0-9._=,%-]{1,16}|[a-z]{1,4}(,OU=app|,CN=master|,O=qd)[a-z,=]{0,6}",
            )
            .unwrap()
        }

        proptest! {
            #[test]
            fn decoding_takes_exactly_two_hex_digits(raw in "[ -~]{0,8}|[%+ 0-9a-fA-Fgz,\"=-]{0,16}") {
                // Never panics, and agrees with a strict decoder.
                let strict = {
                    let b = raw.as_bytes();
                    let mut out = Vec::new();
                    let mut i = 0;
                    let mut ok = true;
                    while i < b.len() {
                        if b[i] == b'%' {
                            match (b.get(i + 1), b.get(i + 2)) {
                                (Some(h), Some(l)) if h.is_ascii_hexdigit() && l.is_ascii_hexdigit() => {
                                    let hex = std::str::from_utf8(&b[i + 1..i + 3]).unwrap();
                                    out.push(u8::from_str_radix(hex, 16).unwrap());
                                    i += 3;
                                }
                                _ => { ok = false; break; }
                            }
                        } else {
                            out.push(b[i]);
                            i += 1;
                        }
                    }
                    if ok { String::from_utf8(out).ok() } else { None }
                };
                prop_assert_eq!(percent_decode(&raw), strict);
            }

            #[test]
            fn decoding_undoes_encoding(s in "\\PC{0,24}") {
                prop_assert_eq!(percent_decode(&encode(&s)), Some(s));
            }

            /// A certificate's names are read back as they are or not at
            /// all: an encoded `,` or `=` inside one never makes a role or
            /// a name of its own.
            #[test]
            fn no_name_smuggles_a_role(
                role in proptest::option::of(value()),
                name in value(),
            ) {
                let got = read(&header("qd", role.as_deref(), &name));
                if let Some(m) = got {
                    prop_assert_eq!(m.role, role);
                    prop_assert_eq!(m.name, name);
                }
            }

            /// A `"` inside a name ends nothing early: what follows it must
            /// still be the header's own structure.
            #[test]
            fn a_quote_in_a_name_is_refused(
                role in proptest::option::of("[a-z]{1,6}"),
                head in "[a-z]{1,6}",
                tail in "[a-z,=\"]{0,8}",
            ) {
                let name = format!("{head}\"{tail}");
                prop_assert_eq!(read(&header("qd", role.as_deref(), &name)), None);
            }
        }

        #[test]
        fn a_non_canonical_escape_is_refused() {
            for raw in ["%+1", "%-1", "%+F", "a%+2b", "%1", "%"] {
                assert_eq!(percent_decode(raw), None, "{raw}");
            }
        }
    }
}
