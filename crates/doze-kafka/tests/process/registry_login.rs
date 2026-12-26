//! The schema registry's sign-in in the binary: whoever can log in to the broker with a password can use the registry with
//! it, whichever mechanisms are offered, and nobody else can.

use super::users::make_user;
use super::*;
use kafka_auth::crypto::base64;
use kafka_protocol::messages::{
    AlterUserScramCredentialsResponse, SaslAuthenticateRequest, SaslAuthenticateResponse,
    SaslHandshakeRequest, SaslHandshakeResponse,
};

/// Where the registry listens, from the log.
fn registry_addr(broker: &Broker) -> String {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let log = broker.log.lock().unwrap().clone();
        let line = log
            .lines()
            .find(|l| l.contains("the schema registry is listening"));
        if let Some(at) = line.and_then(|l| l.split("http://").nth(1)) {
            return at.split_whitespace().next().unwrap().to_owned();
        }
        assert!(Instant::now() < deadline, "no registry: {log}");
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// The status of `GET /subjects` as `user`.
fn status(addr: &str, user: &str, password: &str) -> u16 {
    let credentials = base64::encode(format!("{user}:{password}").as_bytes());
    let mut s = TcpStream::connect(addr).unwrap();
    s.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
    write!(
        s,
        "GET /subjects HTTP/1.1\r\nHost: {addr}\r\nAuthorization: Basic {credentials}\r\nConnection: close\r\n\r\n"
    )
    .unwrap();
    let mut answer = String::new();
    s.read_to_string(&mut answer).unwrap();
    answer.split(' ').nth(1).unwrap().parse().unwrap()
}

/// Logs in to the broker with PLAIN.
fn plain(s: &mut TcpStream, user: &str, password: &str) {
    let mut hs = SaslHandshakeRequest::default();
    hs.mechanism = StrBytes::from_static_str("PLAIN");
    let said: SaslHandshakeResponse = call(s, ApiKey::SaslHandshake, 1, &hs);
    assert_eq!(said.error_code, 0);
    let mut auth = SaslAuthenticateRequest::default();
    auth.auth_bytes = Bytes::from(format!("\0{user}\0{password}").into_bytes());
    let done: SaslAuthenticateResponse = call(s, ApiKey::SaslAuthenticate, 2, &auth);
    assert_eq!(done.error_code, 0);
}

/// A broker that offers `mechanisms` to one configured user, asked by that user, by strangers and with wrong passwords.
/// `log_in` logs a connection in as the configured user; with it, a user made over the API is tried too.
fn registry_follows_the_broker(mechanisms: &str, log_in: Option<fn(&mut TcpStream, &str, &str)>) {
    let data = scratch(&format!("registry-login-{}", mechanisms.replace(',', "-")));
    let broker = start_with(
        &data,
        &[
            "--sasl-mechanisms",
            mechanisms,
            "--sasl-user",
            "admin:admin-planted",
            "--schema-registry-addr",
            "127.0.0.1:0",
            "--log-level",
            "trace",
        ],
    );
    let addr = registry_addr(&broker);
    for (user, password, wants) in [
        ("admin", "admin-planted", 200),
        ("admin", "wrong-planted", 401),
        ("nobody", "admin-planted", 401),
        ("carol", "carol-planted", 401),
        // Again, now that the first may have been remembered.
        ("admin", "admin-planted", 200),
        ("admin", "wrong-planted", 401),
    ] {
        assert_eq!(status(&addr, user, password), wants, "{mechanisms} {user}");
    }
    if let Some(log_in) = log_in {
        let mut admin = broker.connect();
        log_in(&mut admin, "admin", "admin-planted");
        // A user made over the API is let in at once, and out as soon as the password is another.
        for (now, before) in [("carol-planted", "x"), ("changed-planted", "carol-planted")] {
            let made: AlterUserScramCredentialsResponse = call(
                &mut admin,
                ApiKey::AlterUserScramCredentials,
                0,
                &make_user("carol", now),
            );
            assert_eq!(made.results[0].error_code, 0);
            assert_eq!(status(&addr, "carol", now), 200, "{mechanisms}");
            assert_eq!(status(&addr, "carol", before), 401, "{mechanisms}");
        }
    }
    let log = broker.log.lock().unwrap().clone();
    assert!(!log.contains("planted"), "a password is in the log:\n{log}");
    drop(broker);
    std::fs::remove_dir_all(&data).ok();
}

#[test]
fn with_scram_alone_the_registry_lets_in_the_brokers_users() {
    registry_follows_the_broker(
        "SCRAM-SHA-256",
        Some(|s, user, password| assert_eq!(super::users::log_in(s, user, password), (0, 0))),
    );
    registry_follows_the_broker("SCRAM-SHA-512", None);
}

#[test]
fn with_plain_alone_or_beside_scram_the_registry_lets_in_the_brokers_users() {
    registry_follows_the_broker("PLAIN", None);
    registry_follows_the_broker("PLAIN,SCRAM-SHA-256", Some(plain));
}
