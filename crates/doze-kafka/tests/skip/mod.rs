//! A test that cannot run on this machine (no kcat, no network address, a firewall) says so and passes, unless
//! `DOZE_REQUIRE_TOOLS=1` is set: CI sets it where the tool is installed, so a skip there is a failure, not a quiet pass.

/// Says why the test does not run here; with `DOZE_REQUIRE_TOOLS=1`, fails instead.
pub(crate) fn skip(why: &str) {
    assert!(
        std::env::var_os("DOZE_REQUIRE_TOOLS").is_none_or(|v| v != "1"),
        "{why}, and DOZE_REQUIRE_TOOLS=1 makes that a failure"
    );
    eprintln!("skipped: {why}");
}
