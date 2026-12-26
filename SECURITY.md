# Security

## Reporting a vulnerability

Report it privately, through GitHub: open this repository's **Security** tab and choose **Report a vulnerability**. Only
the maintainers see the report. We work out the fix with you there before anything is public, so please do not open an
issue or a pull request for it.

Tell us:

- the version (`doze-broker --version`) or commit, and the operating system;
- the flags the broker was started with, and the steps that show the problem;
- what somebody could do with it.

## What counts

doze-broker runs on a developer's machine, so the reports that matter most are about someone else getting in or getting
something out:

- a request that reads, changes or deletes data past a login or an ACL that should have stopped it;
- a web page in the developer's browser reaching the console or the schema registry;
- a client, logged in or not, that can crash the broker or make it take memory without limit;
- a password, key or token in a log, in the console or in a file others can read.

Its open defaults are not vulnerabilities. With no flags the broker listens on `127.0.0.1` only and asks nobody to log
in, and the console has no login. [docs/kafka/security.md](docs/kafka/security.md) says what is open and how to close
it.

## Supported versions

Fixes go into the latest release. There are no long-term support branches.
