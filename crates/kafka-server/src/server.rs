//! The server handle: start it, ask where it is, stop it.

use std::io;
use std::net::SocketAddr;
use std::sync::Arc;

use kafka_broker::Broker;
use kafka_storage::fs::Fs;
use kafka_wire::messages::ApiKey;
use kafka_wire::profile::Features;
use tokio::sync::Semaphore;
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;

use crate::Config;
use crate::accept;
use crate::connection::Context;
use crate::listening;

/// Starts servers.
#[derive(Debug)]
pub struct Server;

impl Server {
    /// Binds `config.listen` (and `[::1]` beside 127.0.0.1, see `listening`) and starts accepting connections for `broker`.
    /// The same call serves the binary and the tests.
    ///
    /// # Errors
    /// The address cannot be bound.
    pub async fn bind<F: Fs>(config: Config, broker: Arc<Broker<F>>) -> io::Result<Running> {
        let (addr, doors) = listening::bind(&config).await?;
        let ctx = Arc::new(Context {
            listener: config.advertise(addr),
            profile: config.profile,
            features: features(&config, &broker),
            broker,
            timeouts: config.timeouts,
            auth: config.sasl,
            observer: config.observer,
            fault: config.fault,
            numbers: crate::connections::Numbers::default(),
        });
        #[cfg(feature = "tls")]
        let tls = config.tls.as_ref().map(crate::TlsConfig::acceptor);
        #[cfg(not(feature = "tls"))]
        let tls = ();
        // Shared by the connection tasks (a build without TLS shares a `()`).
        let tls: Arc<accept::Tls> = Arc::new(tls);
        let limit = Arc::new(Semaphore::new(config.max_connections));
        let (stop, tasks) = (CancellationToken::new(), TaskTracker::new());
        for door in doors {
            tasks.spawn(accept::run(
                door,
                Arc::clone(&ctx),
                Arc::clone(&limit),
                stop.clone(),
                tasks.clone(),
                Arc::clone(&tls),
            ));
        }
        tasks.spawn(
            kafka_storage::pool::POOL
                .trim_when_quiet(kafka_storage::pool::QUIET, stop.clone().cancelled_owned()),
        );
        Ok(Running { addr, stop, tasks })
    }
}

/// What ApiVersions may list: the broker's APIs, and the two SASL ones only if the server has an authenticator to
/// answer them with.
fn features<F: Fs>(config: &Config, broker: &Broker<F>) -> Features {
    let sasl = config.sasl.is_some();
    let served = broker.served();
    Features {
        sasl,
        telemetry: broker.client_telemetry(),
        unstable: broker.unstable_api_versions(),
        served: if sasl {
            served
                .with(ApiKey::SaslHandshake)
                .with(ApiKey::SaslAuthenticate)
        } else {
            served
        },
    }
}

/// A server that is accepting connections.
#[derive(Debug)]
pub struct Running {
    addr: SocketAddr,
    stop: CancellationToken,
    tasks: TaskTracker,
}

impl Running {
    /// The address it was asked to listen on (the port that was chosen, if the configured one was 0).
    #[must_use]
    pub fn local_addr(&self) -> SocketAddr {
        self.addr
    }

    /// Stops accepting, ends every connection (a request being handled is dropped, not waited for) and waits
    /// until they are gone.
    pub async fn shutdown(self) {
        self.stop.cancel();
        self.tasks.close();
        self.tasks.wait().await;
    }
}
