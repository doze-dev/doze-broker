# Contributing

Bug reports are welcome as [issues](https://github.com/doze-dev/doze-broker/issues). The most useful ones have the
broker's version, the client and its version, and the smallest thing that shows the problem. If Kafka answers
differently, say what it answers: that settles most questions. Security problems go through [SECURITY.md](SECURITY.md).

For a larger change, open an issue first, so nobody builds something we would have to turn down.

## Build

You need Rust, which `rustup` fetches at the version in `rust-toolchain.toml`, and a C compiler.

```sh
git clone https://github.com/doze-dev/doze-broker && cd doze-broker
cargo build -p doze-broker
./target/debug/doze-broker
```

The console's pages are already built and committed, so you need JavaScript tools only to change them. For that you want
[bun](https://bun.sh), and [web/README.md](web/README.md). [`just`](https://just.systems) is optional; it lists
shortcuts for the commands here.

[docs/development.md](docs/development.md) says what lives where and how it is tested.

## Check

```sh
cargo xtask gates
```

This runs the formatter's check, clippy, a few checks of our own and all the tests. It takes some minutes; `--quick`
leaves out the tests. If you change behaviour a client can see, add a test, and say in the pull request how real Kafka
behaves.

`just hooks` turns on the git hooks, which refuse a push that has not passed. There is a second check for Macs,
`cargo xtask mac-check`, because CI has none. If you have no Mac, push with `DOZE_SKIP_MAC=1` and say so in the pull
request.

A few rules the checks enforce:

- No `unsafe`, and no `unwrap`, `expect` or indexing outside tests. A broker that panics takes everybody's work with it.
- Functions stay under 70 lines and files under 1,000. Split a file where it holds two ideas, and name each part for its
  idea.
- The program's size and memory have limits ([Weight](docs/development.md#weight)).
- Scripts are TypeScript, run with bun. There is no Python here.

## Send it

Open a pull request against `main`. A maintainer adds the label `ci`, which starts the checks your change can affect.
Once it is approved it goes through a merge queue that runs all of them.

Write the commit's subject as an instruction ("Answer unknown groups as Kafka does") and give the reason in the body.
