//! Starting the broker, and stopping it when asked.

use std::sync::Arc;

use anyhow::{Context, Result};
use kafka_broker::Broker;
use kafka_server::Server;
use kafka_storage::fs::RealFs;

use crate::cli::Settings;

/// The console's listener as `main` had it bound before anything was created.
#[cfg(feature = "console")]
pub(crate) type ConsoleBound = Option<crate::web::Bound>;
/// A build without the console has none to bind.
#[cfg(not(feature = "console"))]
pub(crate) type ConsoleBound = ();

/// The schema registry's listener as `main` had it bound before anything was created.
#[cfg(feature = "registry")]
pub(crate) type RegistryBound = Result<crate::registry::Bound, crate::registry::Off>;
/// A build without the registry has none to bind.
#[cfg(not(feature = "registry"))]
pub(crate) type RegistryBound = ();

#[cfg(feature = "registry")]
use crate::registry::{start as start_registry, stop as stop_registry};

/// A build without the registry starts none.
#[cfg(not(feature = "registry"))]
#[allow(clippy::unnecessary_wraps)]
fn start_registry(
    (): RegistryBound,
    _: &kafka_server::Config,
    _: &Arc<Broker<RealFs>>,
) -> Result<(Option<()>, ())> {
    Ok((None, ()))
}

/// What the console is told of the registry: in a build without one, that it is not in this build.
#[cfg(all(feature = "console", feature = "registry"))]
fn console_schemas(s: &crate::registry::Status) -> kafka_console::schemas::Schemas {
    s.console()
}
#[cfg(all(feature = "console", not(feature = "registry")))]
fn console_schemas((): &()) -> kafka_console::schemas::Schemas {
    kafka_console::schemas::Schemas::default()
}

/// A build without the registry has none to stop.
#[cfg(not(feature = "registry"))]
async fn stop_registry(_: Option<()>) {}

/// The table of flags the console shows (Settings), made from the command line before anything else is done with it.
#[cfg(feature = "console")]
pub(crate) type Flags = Vec<kafka_console::model::SettingsFlag>;
/// A build without the console has no table to show.
#[cfg(not(feature = "console"))]
pub(crate) type Flags = ();

/// The server with the console's recorder and the Lab's fault table on it, where there are.
#[cfg(feature = "console")]
fn observed(
    mut server: kafka_server::Config,
    recorder: Option<&Arc<kafka_console::Recorder>>,
    lab: Option<&Arc<kafka_server::fault::FaultTable>>,
) -> kafka_server::Config {
    if let Some(r) = recorder {
        server.observer = Some(r.clone());
    }
    if let Some(t) = lab {
        server.fault = Some(t.clone());
        tracing::info!(
            "the Lab is on (--lab): rules that delay, fail or drop requests can be made from the console, are kept in memory only, and none exists now"
        );
    }
    server
}

/// The recorder names topic ids from the metadata store, which owns them. Called once the broker is open and before the server
/// takes a request.
#[cfg(feature = "console")]
fn name_ids(recorder: Option<&kafka_console::Recorder>, broker: &Broker<RealFs>) {
    if let Some(r) = recorder {
        r.read_names_from(Arc::clone(broker.meta()));
    }
}

/// Opens the broker, serves until told to stop, then stops cleanly: the server first, so nothing new arrives, then
/// the broker, which flushes every partition and records that it did.
pub(crate) async fn serve(
    settings: Settings,
    (console_listener, registry_listener): (ConsoleBound, RegistryBound),
    flags: Flags,
) -> Result<()> {
    #[cfg(not(feature = "console"))]
    let () = flags;
    let Settings {
        broker,
        server,
        console,
        ..
    } = settings;
    // The request recorder is installed only when there is a console to read it: with `--console=false` the server carries no
    // observer and a request costs one `Option` test.
    #[cfg(feature = "console")]
    let recorder = console_listener
        .as_ref()
        .map(|_| kafka_console::Recorder::new());
    // The Lab: the fault table the server consults and the console makes rules in. Not installed with `--lab=false`: then a request
    // costs one `Option` test and no rule can exist.
    #[cfg(feature = "console")]
    let lab =
        (console.lab && console_listener.is_some()).then(kafka_server::fault::FaultTable::new);
    #[cfg(feature = "console")]
    let server = observed(server, recorder.as_ref(), lab.as_ref());
    #[cfg(not(feature = "console"))]
    let _ = (&console, console_listener);
    let acl_default_allow = broker.acl_default_allow;
    let broker = Arc::new(Broker::open(RealFs, broker).context("opening the broker's data")?);
    // From here the data is open, and opening it took the note of the last clean stop away. Whatever ends the process
    // now, a start that fails (the Kafka address is taken, nobody can log in) as much as a stop that was asked for,
    // the broker is stopped cleanly and the note written again: without it the next start would check every
    // partition it opens as after a crash.
    #[cfg(feature = "console")]
    let tools = (recorder, flags, lab);
    #[cfg(not(feature = "console"))]
    let tools = ();
    let listeners = (console_listener, registry_listener);
    let served = serve_open(
        &broker,
        &server,
        &console,
        acl_default_allow,
        listeners,
        tools,
    )
    .await;
    let stopped = broker.shutdown().await.context("stopping the broker");
    served.and(stopped)?;
    tracing::info!("stopped");
    Ok(())
}

/// The console's recorder, the table of flags it shows and the Lab's fault table, as `serve` made them.
#[cfg(feature = "console")]
type Tools = (
    Option<Arc<kafka_console::Recorder>>,
    Flags,
    Option<Arc<kafka_server::fault::FaultTable>>,
);
/// A build without the console has none.
#[cfg(not(feature = "console"))]
type Tools = ();

/// Serves an open broker until told to stop. Whatever it started is stopped when it returns, by a stop or by a failure
/// to start; the broker itself is the caller's to stop.
async fn serve_open(
    broker: &Arc<Broker<RealFs>>,
    server: &kafka_server::Config,
    console: &crate::cli::Console,
    acl_default_allow: bool,
    (console_listener, registry_listener): (ConsoleBound, RegistryBound),
    tools: Tools,
) -> Result<()> {
    #[cfg(feature = "console")]
    let (recorder, flags, lab) = tools;
    #[cfg(not(feature = "console"))]
    let () = tools;
    #[cfg(feature = "console")]
    name_ids(recorder.as_deref(), broker);
    opened(
        broker,
        server,
        console,
        &console_listener,
        acl_default_allow,
    )?;
    // Asked to stop from now on means a clean stop: the handlers are registered before the broker says it is listening,
    // because a signal that arrives between that line and a late registration would end the process by the default action.
    let stop = stop_signal();
    // A transaction whose decision was stored is carried out before anything new is taken.
    broker.recover_transactions().await;
    let running = Server::bind(server.clone(), Arc::clone(broker))
        .await
        .with_context(|| format!("listening on {}", server.listen))?;
    tracing::info!(addr = %running.local_addr(), "listening");
    // The broker keeps its background tasks, and its shutdown ends them before it closes the partitions.
    broker.start_background();
    let beside = beside(broker);
    // What is started from here stands on the server: whether it ends by a stop or by failing to start, the server
    // is stopped after it, so the broker is never stopped with the server still taking requests.
    let beside_it = async {
        // The registry before the console: the console reads it in this process.
        let (schemas, registry_status) = start_registry(registry_listener, server, broker)?;
        #[cfg(not(feature = "console"))]
        let _ = &registry_status;
        #[cfg(feature = "console")]
        let web = console_listener
            .map(|bound| {
                let with = (recorder, flags, lab, console_schemas(&registry_status));
                bound.serve(console, server, &running, broker, with)
            })
            .transpose()
            .context("starting the console");
        #[cfg(feature = "console")]
        let failed = web.as_ref().err().is_some();
        #[cfg(not(feature = "console"))]
        let failed = false;
        if !failed {
            stop.await;
            tracing::info!("stopping");
        }
        stop_registry(schemas).await;
        // The console first: nothing it shows or does outlives the broker it reads.
        #[cfg(feature = "console")]
        if let Some(web) = web? {
            web.shutdown().await;
        }
        anyhow::Ok(())
    }
    .await;
    running.shutdown().await;
    // The tasks beside it hold the broker too: they go before it stops.
    beside.iter().for_each(tokio::task::JoinHandle::abort);
    beside_it
}

/// What is known only once the data is open, and can refuse the start: ACLs stored there against a console on the
/// network, and whether anybody can log in.
fn opened(
    broker: &Broker<RealFs>,
    server: &kafka_server::Config,
    console: &crate::cli::Console,
    console_listener: &ConsoleBound,
    acl_default_allow: bool,
) -> Result<()> {
    stored_acls(
        console,
        console_listener,
        acl_default_allow,
        broker.acl_count(),
    )?;
    users_ready(server)
}

/// The tasks that hold the broker beside the server: the test control socket, if one is asked for, and the health report
/// to doze, if doze gave this process a channel for it (`notify` in the module's plan).
fn beside(broker: &Arc<Broker<RealFs>>) -> Vec<tokio::task::JoinHandle<()>> {
    #[cfg(feature = "module")]
    let health = crate::health::report(broker);
    #[cfg(not(feature = "module"))]
    let health = None;
    crate::control::serve(broker)
        .into_iter()
        .chain(health)
        .collect()
}

/// Registers for SIGINT and SIGTERM (Ctrl-C and CTRL_BREAK on Windows) now; the future resolves when the process is asked to stop.
fn stop_signal() -> impl std::future::Future<Output = ()> {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let signals = (
            signal(SignalKind::terminate()),
            signal(SignalKind::interrupt()),
        );
        async move {
            let (Ok(mut term), Ok(mut int)) = signals else {
                return std::future::pending().await;
            };
            tokio::select! {
                _ = term.recv() => {}
                _ = int.recv() => {}
            }
        }
    }
    // Windows: Ctrl-C from a console, and CTRL_BREAK, which is how doze stops an engine there (doze-os detach). Without
    // the second, Windows ended the broker on a stop from doze with STATUS_CONTROL_C_EXIT and no clean shutdown.
    #[cfg(windows)]
    {
        use tokio::signal::windows::{ctrl_break, ctrl_c};
        let signals = (ctrl_c(), ctrl_break());
        async move {
            let (Ok(mut c), Ok(mut brk)) = signals else {
                return std::future::pending().await;
            };
            tokio::select! {
                _ = c.recv() => {}
                _ = brk.recv() => {}
            }
        }
    }
    #[cfg(not(any(unix, windows)))]
    {
        async {
            tokio::signal::ctrl_c().await.ok();
        }
    }
}

/// The users stored over the API are loaded once the broker's data is open, so only then is it known whether anybody can log in.
fn users_ready(server: &kafka_server::Config) -> Result<()> {
    if let Some(sasl) = &server.sasl {
        sasl.ensure_users()
            .map_err(|_| anyhow::anyhow!(crate::cli::NO_USERS))?;
        tracing::info!(
            configured = sasl.user_count(),
            stored = sasl.users().stored().user_count(),
            "SASL users"
        );
    }
    Ok(())
}

/// ACLs stored in the data directory are known only once it is open: a console served beyond loopback would get round them,
/// so that start is refused without `--console-unprotected`, and said with it.
#[cfg(feature = "console")]
fn stored_acls(
    console: &crate::cli::Console,
    bound: &ConsoleBound,
    acl_default_allow: bool,
    acls: usize,
) -> Result<()> {
    if bound.is_some()
        && let Some(note) = crate::cli::stored_acls(console, acl_default_allow, acls)?
    {
        tracing::warn!("{note}");
    }
    Ok(())
}

/// A build without the console has none to get round the ACLs.
#[cfg(not(feature = "console"))]
#[allow(clippy::unnecessary_wraps)]
fn stored_acls(_: &crate::cli::Console, (): &ConsoleBound, _: bool, _: usize) -> Result<()> {
    Ok(())
}
