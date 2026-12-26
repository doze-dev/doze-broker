use super::*;

fn at(listen: &str, advertised: Option<&str>) -> Config {
    Config {
        listen: listen.parse().unwrap(),
        advertised_host: advertised.map(str::to_owned),
        ..Config::default()
    }
}

/// Whether this machine has `::1` at all (a container often has not).
async fn has_ipv6() -> bool {
    TcpListener::bind("[::1]:0").await.is_ok()
}

#[test]
fn only_loopback_that_clients_are_sent_back_to_gets_a_second_door() {
    for (listen, advertised, wants) in [
        ("127.0.0.1:9092", None, true),
        ("127.0.0.1:0", None, true),
        ("127.0.0.1:9092", Some("localhost"), true),
        ("127.0.0.1:9092", Some("127.0.0.1"), true),
        // As doze starts it.
        ("127.0.0.1:21001", Some("events.shop.doze"), false),
        ("0.0.0.0:9092", None, false),
        ("127.0.0.2:9092", None, false),
        ("192.168.1.20:9092", None, false),
        ("[::1]:9092", None, false),
        ("[::]:9092", None, false),
    ] {
        assert_eq!(
            wants_second(&at(listen, advertised)),
            wants,
            "{listen} {advertised:?}"
        );
    }
}

#[tokio::test]
async fn a_client_gets_in_by_either_address_and_is_seen_as_the_same_host() {
    if !has_ipv6().await {
        return;
    }
    let (addr, doors) = bind(&at("127.0.0.1:0", None)).await.unwrap();
    assert_eq!(doors.len(), 2);
    assert!(addr.is_ipv4() && addr.port() != 0);
    for (door, ip) in doors.iter().zip(["127.0.0.1", "[::1]"]) {
        let bound = door.listener.local_addr().unwrap();
        assert!(bound.ip().is_loopback() && bound.port() == addr.port());
        let _client = TcpStream::connect(format!("{ip}:{}", addr.port()))
            .await
            .unwrap();
        let (_, peer) = door.accept().await.unwrap();
        assert_eq!(peer.ip().to_string(), "127.0.0.1", "{ip}");
    }
}

#[tokio::test]
async fn a_port_another_program_has_on_ipv6_does_not_stop_the_start() {
    let Ok(other) = TcpListener::bind("[::1]:0").await else {
        return;
    };
    let port = other.local_addr().unwrap().port();
    // The same number may be in use on 127.0.0.1 by chance: then there is nothing to see here.
    let Ok((addr, doors)) = bind(&at(&format!("127.0.0.1:{port}"), None)).await else {
        return;
    };
    assert_eq!((addr.port(), doors.len()), (port, 1));
}

#[tokio::test]
async fn an_address_that_was_asked_for_and_is_taken_is_an_error() {
    let other = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let taken = other.local_addr().unwrap().to_string();
    assert!(bind(&at(&taken, None)).await.is_err());
}
