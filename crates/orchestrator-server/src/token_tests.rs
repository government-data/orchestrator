use super::*;
use ring::rand::SystemRandom;
use ring::signature::{Ed25519KeyPair, KeyPair};
use serde_json::json;

fn pair() -> Ed25519KeyPair {
    let pkcs8 = Ed25519KeyPair::generate_pkcs8(&SystemRandom::new()).unwrap();
    Ed25519KeyPair::from_pkcs8(pkcs8.as_ref()).unwrap()
}

fn sign(pair: &Ed25519KeyPair, header: &Value, claims: &Value) -> String {
    let input = format!(
        "{}.{}",
        URL_SAFE_NO_PAD.encode(header.to_string()),
        URL_SAFE_NO_PAD.encode(claims.to_string())
    );
    let sig = URL_SAFE_NO_PAD.encode(pair.sign(input.as_bytes()).as_ref());
    format!("{input}.{sig}")
}

fn at(s: &str) -> DateTime<Utc> {
    DateTime::parse_from_rfc3339(s).unwrap().with_timezone(&Utc)
}

fn expected() -> Expected {
    Expected {
        issuer: "https://core.test".into(),
        audience: "orchestrator".into(),
    }
}

fn claims(client: &str) -> Value {
    json!({"iss": "https://core.test", "aud": ["orchestrator"], "client_id": client,
           "exp": at("2026-11-25T11:00:00Z").timestamp()})
}

#[test]
fn a_machine_token_names_its_module() {
    let p = pair();
    let keys = vec![("k1".to_string(), p.public_key().as_ref().to_vec())];
    let header = json!({"alg": "EdDSA", "typ": "at+jwt", "kid": "k1"});
    let now = at("2026-11-25T10:00:00Z");
    let token = sign(&p, &header, &claims("engine-a-machine"));
    assert_eq!(
        module_of(&token, &keys, &expected(), now).as_deref(),
        Some("engine-a")
    );
    let jwks = json!({"keys": [{"kty": "OKP", "crv": "Ed25519", "kid": "k1",
        "x": URL_SAFE_NO_PAD.encode(p.public_key().as_ref())}, {"kty": "EC"}]});
    assert_eq!(ed25519_keys(&jwks), keys);
}

#[test]
fn what_a_machine_token_is_not() {
    let p = pair();
    let other = pair();
    let keys = vec![("k1".to_string(), p.public_key().as_ref().to_vec())];
    let header = json!({"alg": "EdDSA", "typ": "at+jwt", "kid": "k1"});
    let now = at("2026-11-25T10:00:00Z");
    let check = |token: &str| module_of(token, &keys, &expected(), now);
    assert_eq!(
        check(&sign(&other, &header, &claims("engine-a-machine"))),
        None,
        "other key"
    );
    assert_eq!(
        check(&sign(&p, &header, &claims("engine-a"))),
        None,
        "a people client"
    );
    let mut c = claims("engine-a-machine");
    c["aud"] = json!("another-service");
    assert_eq!(check(&sign(&p, &header, &c)), None, "another audience");
    let mut c = claims("engine-a-machine");
    c["iss"] = json!("https://elsewhere");
    assert_eq!(check(&sign(&p, &header, &c)), None, "another issuer");
    let late = module_of(
        &sign(&p, &header, &claims("engine-a-machine")),
        &keys,
        &expected(),
        at("2026-11-25T12:00:00Z"),
    );
    assert_eq!(late, None, "expired");
    let id = json!({"alg": "EdDSA", "typ": "JWT", "kid": "k1"});
    assert_eq!(
        check(&sign(&p, &id, &claims("engine-a-machine"))),
        None,
        "an id token"
    );
    assert_eq!(check("a.b"), None);
}

struct StaticKeys(KeyList);

#[async_trait]
impl Keys for StaticKeys {
    async fn keys(&self) -> KeyList {
        self.0.clone()
    }
}

/// A runner's certificate, as Traefik passes it (verification V8).
const RUNNER_CERT: &str =
    "Subject%3D%22O%3Dqd%2COU%3Dworker%2CCN%3Dcluster-1%22%3BSerialNumber%3D%221%22";

fn call(cert: Option<&str>, token: Option<&str>) -> HeaderMap {
    let mut h = HeaderMap::new();
    if let Some(cert) = cert {
        h.insert(crate::CLIENT_CERT_INFO, cert.parse().unwrap());
    }
    if let Some(token) = token {
        h.insert("authorization", format!("Bearer {token}").parse().unwrap());
    }
    h
}

#[tokio::test]
async fn the_engine_port_takes_the_certificate_alone_and_the_module_from_a_token() {
    let p = pair();
    let keys = vec![("k1".to_string(), p.public_key().as_ref().to_vec())];
    let header = json!({"alg": "EdDSA", "typ": "at+jwt", "kid": "k1"});
    let token = sign(&p, &header, &claims("engine-a-machine"));
    let clock = crate::FixedClock::at(at("2026-11-25T10:00:00Z"));
    let caller = InternalCaller::new(StaticKeys(keys), expected(), clock);
    let runner = Some(Machine("cluster-1".into()));

    let alone = call(Some(RUNNER_CERT), None);
    assert_eq!(caller.machine(&alone).await, runner, "certificate alone");
    assert_eq!(Authenticate::module(&caller, &alone).await, None);

    let both = call(Some(RUNNER_CERT), Some(&token));
    assert_eq!(caller.machine(&both).await, runner);
    let module = Authenticate::module(&caller, &both).await;
    assert_eq!(module.as_deref(), Some("engine-a"), "module from the token");

    let bad = call(Some(RUNNER_CERT), Some("a.b.c"));
    assert_eq!(
        caller.machine(&bad).await,
        runner,
        "an invalid token names no module"
    );
    assert_eq!(Authenticate::module(&caller, &bad).await, None);

    let no_cert = call(None, Some(&token));
    assert_eq!(
        caller.machine(&no_cert).await,
        None,
        "a token is no machine"
    );
    let other_org = "Subject%3D%22O%3Dacme%2CCN%3Dx%22%3BSerialNumber%3D%221%22";
    let foreign = call(Some(other_org), Some(&token));
    assert_eq!(
        caller.machine(&foreign).await,
        None,
        "not this installation"
    );
}
