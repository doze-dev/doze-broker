//! Where the server listens: the address it was given and, when that is 127.0.0.1, the same port on `[::1]`.
//!
//! `localhost` is both addresses, and some clients (librdkafka, so kcat) pick one of the two and give up when it refuses:
//! a broker on 127.0.0.1 alone failed about every other `kcat -b localhost:9092 -P`. The second address is this
//! machine's loopback too, so nobody new can reach the broker by it, and never a wider one is added.

use std::io;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};

use tokio::net::{TcpListener, TcpStream};

use crate::Config;

/// How often a port the system chose is given back for another, because `[::1]` has it taken.
const TRIES: usize = 8;

/// One address the server accepts connections on.
#[derive(Debug)]
pub(crate) struct Door {
    listener: TcpListener,
    /// Whether this is the `[::1]` beside 127.0.0.1.
    second: bool,
}

impl Door {
    /// The next connection. One through `[::1]` counts as one from 127.0.0.1: it is another way to spell the same place,
    /// and an ACL for the host 127.0.0.1 must hold whichever of the two a client happened to pick.
    pub(crate) async fn accept(&self) -> io::Result<(TcpStream, SocketAddr)> {
        let (socket, mut peer) = self.listener.accept().await?;
        if self.second {
            peer.set_ip(IpAddr::V4(Ipv4Addr::LOCALHOST));
        }
        Ok((socket, peer))
    }
}

/// Binds the address of `config`, and `[::1]` beside it where [`wants_second`] says so. The first door is the address
/// that was asked for.
///
/// # Errors
/// The address that was asked for cannot be bound. `[::1]` that cannot is only said in the log.
pub(crate) async fn bind(config: &Config) -> io::Result<(SocketAddr, Vec<Door>)> {
    let mut tries = if config.listen.port() == 0 { TRIES } else { 1 };
    loop {
        tries -= 1;
        let listener = TcpListener::bind(config.listen).await?;
        let addr = listener.local_addr()?;
        let mut doors = vec![Door {
            listener,
            second: false,
        }];
        if !wants_second(config) {
            return Ok((addr, doors));
        }
        let beside = SocketAddr::from((Ipv6Addr::LOCALHOST, addr.port()));
        match TcpListener::bind(beside).await {
            Ok(listener) => doors.push(Door {
                listener,
                second: true,
            }),
            // Another number may be free on both. The listener is dropped, and its port with it.
            Err(e) if e.kind() == io::ErrorKind::AddrInUse && tries > 0 => continue,
            Err(e) => tracing::info!(
                error = %e,
                "not listening on {beside} too: a client given localhost may try that first and fail, so give it {addr}"
            ),
        }
        return Ok((addr, doors));
    }
}

/// Whether to listen on `[::1]` as well: only beside 127.0.0.1, and only where clients are not sent to a name of their own
/// (`--advertised-host`). Whoever set such a name, as doze does, has decided how the broker is reached.
fn wants_second(config: &Config) -> bool {
    config.listen.ip() == IpAddr::V4(Ipv4Addr::LOCALHOST)
        && config
            .advertised_host
            .as_deref()
            .is_none_or(|h| h.eq_ignore_ascii_case("localhost") || h == "127.0.0.1")
}

#[cfg(test)]
mod tests;
