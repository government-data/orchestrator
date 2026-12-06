//! The job runner's DNS (core decision 0097): a stub resolver over UDP to
//! the machine's recursive resolvers (`/etc/resolv.conf`'s `nameserver`
//! lines; in a container, Docker's), asking MX, then A, then AAAA, as
//! `email_validator` does. Only the answer's header and record types are
//! read: an MX whose exchange is not the root resolves (only a null MX,
//! RFC 7505, does not), else an A or AAAA record; NXDOMAIN, or no such
//! record, does not; a timeout, SERVFAIL, a refusal or no resolver at all
//! is unknown. Nothing it asks or hears goes to a log.

use std::net::{IpAddr, SocketAddr};
use std::sync::atomic::{AtomicU16, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use tokio::net::UdpSocket;
use trino_runner::{Lookup, Resolver};

/// How long one question waits for its answer from one resolver.
const TIMEOUT: Duration = Duration::from_secs(2);

const MX: u16 = 15;
const A: u16 = 1;
const AAAA: u16 = 28;

/// The resolvers of `resolv_conf`'s `nameserver` lines, on port 53.
#[must_use]
pub fn nameservers(resolv_conf: &str) -> Vec<SocketAddr> {
    resolv_conf
        .lines()
        .filter_map(|l| l.trim().strip_prefix("nameserver"))
        .filter_map(|ip| ip.trim().parse::<IpAddr>().ok())
        .map(|ip| SocketAddr::new(ip, 53))
        .collect()
}

/// A question for `name`'s records of `qtype`, recursion desired; `None`
/// for a label longer than 63 bytes.
#[must_use]
pub fn question(id: u16, name: &str, qtype: u16) -> Option<Vec<u8>> {
    let mut q = Vec::with_capacity(18 + name.len());
    q.extend_from_slice(&id.to_be_bytes());
    q.extend_from_slice(&[0x01, 0x00, 0, 1, 0, 0, 0, 0, 0, 0]);
    for label in name.split('.') {
        let len = u8::try_from(label.len())
            .ok()
            .filter(|l| (1..=63).contains(l))?;
        q.push(len);
        q.extend_from_slice(label.as_bytes());
    }
    q.push(0);
    q.extend_from_slice(&qtype.to_be_bytes());
    q.extend_from_slice(&[0, 1]);
    Some(q)
}

/// What one answer said about a question's records.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Heard {
    /// NOERROR with records of the type: for MX, whether one is not null.
    Found {
        usable: bool,
    },
    /// NOERROR without records of the type.
    Empty,
    NxDomain,
    /// Any other response code (SERVFAIL, REFUSED…): unknown.
    Failed(&'static str),
}

fn skip_name(m: &[u8], mut at: usize) -> Option<usize> {
    loop {
        let len = *m.get(at)?;
        match len {
            0 => return Some(at + 1),
            l if l & 0xC0 == 0xC0 => return Some(at + 2),
            l => at += 1 + usize::from(l),
        }
    }
}

fn u16_at(m: &[u8], at: usize) -> Option<u16> {
    Some(u16::from_be_bytes([*m.get(at)?, *m.get(at + 1)?]))
}

/// An answer to question `id` of `qtype`, read; `None` if it is not one (a
/// stray or truncated packet).
#[must_use]
pub fn heard(m: &[u8], id: u16, qtype: u16) -> Option<Heard> {
    if m.len() < 12 || u16_at(m, 0)? != id || m[2] & 0x80 == 0 {
        return None;
    }
    match m[3] & 0x0F {
        0 => {}
        3 => return Some(Heard::NxDomain),
        2 => return Some(Heard::Failed("servfail")),
        5 => return Some(Heard::Failed("refused")),
        _ => return Some(Heard::Failed("dns_error")),
    }
    let questions = u16_at(m, 4)?;
    let answers = u16_at(m, 6)?;
    let mut at = 12;
    for _ in 0..questions {
        at = skip_name(m, at)? + 4;
    }
    let (mut found, mut usable) = (false, false);
    for _ in 0..answers {
        at = skip_name(m, at)?;
        let rtype = u16_at(m, at)?;
        let length = usize::from(u16_at(m, at + 8)?);
        let data = at + 10;
        if data + length > m.len() {
            return None;
        }
        if rtype == qtype {
            found = true;
            // An MX's exchange after its preference: the root alone is a
            // null MX, which accepts no mail.
            usable |= qtype != MX || *m.get(data + 2)? != 0;
        }
        at = data + length;
    }
    Some(if found {
        Heard::Found { usable }
    } else {
        Heard::Empty
    })
}

/// The resolver over UDP to `servers`, each asked in turn.
#[derive(Debug)]
pub struct UdpResolver {
    servers: Vec<SocketAddr>,
    next_id: AtomicU16,
}

impl UdpResolver {
    #[must_use]
    pub fn new(servers: Vec<SocketAddr>) -> Self {
        let seed = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(1, |d| d.subsec_nanos());
        Self {
            servers,
            next_id: AtomicU16::new(u16::try_from(seed & 0xFFFF).unwrap_or(1)),
        }
    }

    /// The machine's resolvers, from `/etc/resolv.conf` (none if it cannot
    /// be read: every domain unknown).
    #[must_use]
    pub fn from_system() -> Self {
        let conf = std::fs::read_to_string("/etc/resolv.conf").unwrap_or_default();
        Self::new(nameservers(&conf))
    }

    /// One question to one server.
    async fn ask_one(&self, server: SocketAddr, name: &str, qtype: u16) -> Option<Heard> {
        let id = self.next_id.fetch_add(0x9E37, Ordering::Relaxed);
        let q = question(id, name, qtype)?;
        let bind: SocketAddr = if server.is_ipv4() {
            ([0, 0, 0, 0], 0).into()
        } else {
            ([0u16; 8], 0).into()
        };
        let socket = UdpSocket::bind(bind).await.ok()?;
        socket.connect(server).await.ok()?;
        socket.send(&q).await.ok()?;
        let mut buf = vec![0u8; 4096];
        let wait = async {
            loop {
                let n = socket.recv(&mut buf).await.ok()?;
                if let Some(h) = heard(&buf[..n], id, qtype) {
                    return Some(h);
                }
            }
        };
        tokio::time::timeout(TIMEOUT, wait).await.ok().flatten()
    }

    /// One question, each server in turn until one answers.
    async fn ask(&self, name: &str, qtype: u16) -> Heard {
        for server in &self.servers {
            if let Some(h) = self.ask_one(*server, name, qtype).await {
                return h;
            }
        }
        Heard::Failed(if self.servers.is_empty() {
            "no_resolver"
        } else {
            "timeout"
        })
    }
}

#[async_trait]
impl Resolver for UdpResolver {
    async fn lookup(&self, domain: &str) -> Lookup {
        match self.ask(domain, MX).await {
            Heard::Found { usable: true } => return Lookup::Resolves("mx"),
            Heard::Found { usable: false } => return Lookup::DoesNot("null_mx"),
            Heard::NxDomain => return Lookup::DoesNot("nxdomain"),
            Heard::Failed(why) => return Lookup::Unknown(why),
            Heard::Empty => {}
        }
        for (qtype, reason) in [(A, "a"), (AAAA, "aaaa")] {
            match self.ask(domain, qtype).await {
                Heard::Found { .. } => return Lookup::Resolves(reason),
                Heard::NxDomain => return Lookup::DoesNot("nxdomain"),
                Heard::Failed(why) => return Lookup::Unknown(why),
                Heard::Empty => {}
            }
        }
        Lookup::DoesNot("no_records")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// An answer to `q` with these response code and records (each its
    /// type and data), names compressed to the question's.
    fn answer(q: &[u8], rcode: u8, records: &[(u16, &[u8])]) -> Vec<u8> {
        let mut m = q.to_vec();
        m[2] |= 0x80;
        m[3] = 0x80 | rcode;
        m[6..8].copy_from_slice(&u16::try_from(records.len()).unwrap().to_be_bytes());
        for (rtype, data) in records {
            m.extend_from_slice(&[0xC0, 12]);
            m.extend_from_slice(&rtype.to_be_bytes());
            m.extend_from_slice(&[0, 1, 0, 0, 1, 0]);
            m.extend_from_slice(&u16::try_from(data.len()).unwrap().to_be_bytes());
            m.extend_from_slice(data);
        }
        m
    }

    #[test]
    fn a_question_names_its_labels_and_type() {
        let q = question(0x1234, "example.org", MX).unwrap();
        assert_eq!(&q[..4], &[0x12, 0x34, 0x01, 0x00]);
        assert_eq!(&q[12..], b"\x07example\x03org\x00\x00\x0f\x00\x01");
        assert!(question(1, &"a".repeat(64), A).is_none());
    }

    #[test]
    fn an_answer_is_read_by_its_code_and_record_types() {
        let q = question(7, "example.org", MX).unwrap();
        let mail = answer(&q, 0, &[(MX, b"\x00\x0a\x04mail\xc0\x0c")]);
        assert_eq!(heard(&mail, 7, MX), Some(Heard::Found { usable: true }));
        let null = answer(&q, 0, &[(MX, b"\x00\x00\x00")]);
        assert_eq!(heard(&null, 7, MX), Some(Heard::Found { usable: false }));
        let cname_only = answer(&q, 0, &[(5, b"\x01x\xc0\x0c")]);
        assert_eq!(heard(&cname_only, 7, MX), Some(Heard::Empty));
        assert_eq!(heard(&answer(&q, 3, &[]), 7, MX), Some(Heard::NxDomain));
        assert_eq!(
            heard(&answer(&q, 2, &[]), 7, MX),
            Some(Heard::Failed("servfail"))
        );
        assert_eq!(
            heard(&answer(&q, 5, &[]), 7, MX),
            Some(Heard::Failed("refused"))
        );
        // Another question's id, the question itself, or a cut packet.
        assert_eq!(heard(&mail, 8, MX), None);
        assert_eq!(heard(&q, 7, MX), None);
        assert_eq!(heard(&mail[..mail.len() - 3], 7, MX), None);
        let a = question(9, "example.org", A).unwrap();
        let addr = answer(&a, 0, &[(A, &[192, 0, 2, 1])]);
        assert_eq!(heard(&addr, 9, A), Some(Heard::Found { usable: true }));
    }

    #[test]
    fn the_resolvers_come_from_resolv_conf() {
        let conf =
            "# generated\nsearch lan\nnameserver 127.0.0.11\nnameserver ::1\nnameserver bad\n";
        assert_eq!(
            nameservers(conf),
            [
                "127.0.0.11:53".parse::<SocketAddr>().unwrap(),
                "[::1]:53".parse().unwrap()
            ]
        );
    }

    #[tokio::test]
    async fn no_resolver_leaves_every_domain_unknown() {
        let r = UdpResolver::new(vec![]);
        assert_eq!(
            r.lookup("example.org").await,
            Lookup::Unknown("no_resolver")
        );
    }
}
