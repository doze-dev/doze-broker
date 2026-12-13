//! Where the console and the schema registry listen when no flag says otherwise, and the ports doze asks for them as
//! the module: each port is written once here.

/// The console's port: the Kafka port plus one.
macro_rules! console_port {
    () => {
        9093
    };
}

/// The schema registry's port: Confluent's.
macro_rules! registry_port {
    () => {
        8081
    };
}

/// The console's port.
#[cfg_attr(not(feature = "module"), allow(dead_code))]
pub(crate) const CONSOLE_PORT: u16 = console_port!();
/// The schema registry's port.
#[cfg_attr(not(feature = "module"), allow(dead_code))]
pub(crate) const REGISTRY_PORT: u16 = registry_port!();
/// Where the console listens when `--console-addr` is not given: on loopback only.
#[cfg_attr(not(feature = "console"), allow(dead_code))]
pub(crate) const CONSOLE_ADDR: &str = concat!("127.0.0.1:", console_port!());
/// Where the schema registry listens beside a broker on a fixed port when `--schema-registry-addr` is not given.
pub(crate) const REGISTRY_ADDR: &str = concat!("127.0.0.1:", registry_port!());

#[cfg(test)]
mod tests {
    #[test]
    fn the_addresses_carry_the_ports() {
        assert_eq!(
            super::CONSOLE_ADDR,
            format!("127.0.0.1:{}", super::CONSOLE_PORT)
        );
        assert_eq!(
            super::REGISTRY_ADDR,
            format!("127.0.0.1:{}", super::REGISTRY_PORT)
        );
    }
}
