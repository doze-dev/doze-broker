//! The console over HTTP: binding it and the connection loop ([`serve`]), the router ([`app`]) and the layers in front of the
//! API (the host guard, the door to other machines, the same-origin proof, security headers, the body limit), what a request
//! may cost ([`limits`]), the form encoding, and the embedded React bundle (`bundle`).

pub mod app;
pub mod base;
pub(crate) mod bundle;
pub mod door;
pub(crate) mod files;
pub mod form;
pub(crate) mod guard;
pub mod headers;
pub mod limits;
pub mod origin;
pub mod serve;
pub mod state;
