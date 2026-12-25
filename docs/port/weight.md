# Weight

Split from doze-dev/doze's docs/port/weight.md at the repository split (2026-12). The sections about kafka continue
here. Sections that also cover aws or the core are copied whole, so some of their paragraphs are about doze-aws or
doze; aws's history is in doze-dev/doze-cloud's docs/port/weight.md and the core's in doze-dev/doze's.

Weight is a feature. Numbers may only rise with a written reason below. They are measured on
darwin/arm64 with `cargo build --release` and compared with the Go build.

| | Go doze-kafka (4081fa6) | Rust (Phase 3, f7fcf18 and after) |
|---|---|---|
| Binary (release, stripped) | 28,415,122 B | 3,386,544 B (3,099,968 B before classic groups) |
| Crates / modules linked | 422 Go modules | 106 unique packages in `cargo tree` (7 ours; many are macro and build-time only; `rlimit` and `getrandom` added since Phase 3) |
| Idle RSS, empty broker | 26.8 MB, 12 threads | 4.4 MB, 3 threads |
| Ready, fresh data directory | 25 ms | 55 ms (the first start makes and flushes the metadata database) |
| Restart with 3,000 partitions | 33 ms, 25 MB | 32 ms, 4.3 MB |
| 300 topics x 10 partitions: create | 4.8 s | 2.7 s (both are flush-bound) |
| ... then ListOffsets for all 3,000 | 174 ms | 58 ms |
| ... resident, descriptors | 33.6 MB, 17 | 7.7 MB, 16 |
| 200k x 1000 B random records, 3 partitions, acks=1, produce / consume | 1.26M / 1.88M records/s | 1.81M / 2.07M records/s |
| same, acks=all (flush per group) | 130k records/s | 176k records/s |
| Resident after that load | 47 MB | 23 MB with the frame pool (200 MB before it; see below) |

Measured 2026-11-08 on an M5 Max, darwin/arm64, release builds, the broker and a franz-go client on loopback (so the
client shares the machine and the rates are a comparison, not a benchmark). Scripts were throwaway; the method is in
the PLAN log. Rust: `--worker-threads 2` (the default), `--max-open-partitions 512` (the default).

**Resident memory after a heavy produce, and the frame pool (2026-11-09).** Before the pool, producing 200 MB in
requests of about 1 MiB left the Rust broker at 200 MB resident on macOS and then it stopped growing. `vmmap` showed
freed memory the allocator keeps ("Malloc Large (empty)"); the live heap was 253 KB. Each request was read into a
buffer of its own and macOS's allocator caches freed large blocks instead of returning them. Linux (glibc) returned them
at once: 43 MB.

What was tried, on the same 200k x 1000 B load:

| | macOS after load | Linux after load | Cost |
|---|---|---|---|
| system allocator, no pool | 200 MB | 43 MB | none |
| jemalloc / mimalloc as `#[global_allocator]` | 43 MB | not needed | a C dependency, a build step |
| **pool of kept frame buffers (kafka-server/src/pool.rs)** | **22 to 24 MB** (acks=1 and acks=all) | 38 MB (peak 48) | 119 lines, no dependency, no unsafe |

Throughput is unchanged (acks=1 1.66M to 1.83M records/s against 1.62M to 1.72M; acks=all 172k either way). The pool
is the `Bytes::from_owner` shape: a frame of 64 KiB to 16 MiB is read straight into a `Vec` taken from a shelf for its
size class (powers of two), travels as `Bytes`, and goes back to the shelf when the last copy is dropped. The shelves
hold at most 16 buffers per class and 64 MiB in all, so the broker's worst resident cost is that plus what is in flight.
Frames over 16 MiB are read in chunks as before, so a peer's claimed length is not allocated before it sends the bytes.
No published crate fit: zeropool's buffer borrows its pool and cannot be `'static` (needed for `from_owner`), and
buffer-pool pulls in a heavy dependency (survey in the PLAN log).

What the numbers are not: a durability comparison. The Rust broker flushes metadata once per commit; the Go broker's
metadata store flushes twice. Both flush partitions per group of acks=all producers.

## Metadata store (redb 4.5.0, measured 2026-11-08 on an M5 Max, darwin/arm64, release)

A spike with 10,000 offset keys and the same workload in Go on bbolt 1.5.0: redb adds 606 KB to a stripped
binary (946 KB against 339 KB for an empty main); idle RSS is 3.6 to 3.9 MB against 6.9 to 7.2 MB for bbolt, and
5.1 MB against 13.5 MB after the workload; no background threads (bbolt's Go process has 5 to 10); the data file is
1.06 MB against 2.1 MB. A durable one-key commit is 3.1 ms at the median against 6.0 ms, because redb syncs once
per commit and bbolt twice (both use `F_FULLFSYNC` on macOS). The disk's flush time drifts between 3 and 12 ms from
run to run, so absolute times are good to about 2x; only the ratio is reliable. These are an input to the Phase 3
baseline, not part of it.

## Partition log (kafka-storage, measured by the Phase 2 audit, 2026-11-08)

An open partition holds about 1.7 KB and 12 allocations, plus about 300 B and 4 allocations per extra segment; nothing
grows with the bytes of data (the index is read from the file, not held). Each segment holds two file descriptors: 5,000
partitions of 10 segments each is about 22 MB of heap and **100,000 descriptors**, which is beyond common limits and so
a Phase 3 design item (lazy open, or a descriptor cache). A fetch allocates the bytes it returns plus up to 16 KiB.

**Phase 3 answer to the descriptor item:** at most `--max-open-partitions` (512) partitions are open; one over the limit closes
the least recently used that nothing holds, after flushing it, and it opens again when asked. A ListOffsets for a
partition that was never written to answers without opening it. A partition with many segments
holds two descriptors for each, so open partitions are also bounded by the files they hold between them (a budget taken from
the limit on descriptors; debt D1, 2026-11-09).

## Phase 6 (transactions), measured 2026-11-09, release, darwin/arm64

Binary 3,776,752 B after the debt pass (3.62 MB at Phase 5: +155 KB for idempotence, the transaction index, the coordinator,
the id expiry and the descriptor budget), 107 packages (none added), idle RSS 4.4 MB. The producer tracker keeps at most five
batches per producer and 50,000 producers per partition, built when a partition is first written to, not at start. The
coordinator keeps an entry for each transactional id in use, forgotten after seven days with nothing open. A log that never
held a transaction is not read for them (a note beside its segments, made before the first, says one may be); one that did is
read once, when it is opened. Open partitions are bounded by the files they hold as well as by their number.

## Phase 7 (config APIs, CreatePartitions, retention, compaction), measured 2026-11-09, release, darwin/arm64
Binary 4,012,832 B (3,776,752 B after the Phase 6 debt pass: +236 KB for three config APIs, CreatePartitions, the retention
and cleaner tasks, and compaction), 107 packages (none added), idle RSS 4.6 to 4.7 MB (4,592 to 4,720 KB measured by the
Phase 7 audit with 3 threads; 4.5 MB on a quieter run). The cleaner holds nothing while idle: a
round builds an offset map of at most 16 MiB of keys (`Config.cleaner_map_bytes`) and drops it when the round ends; a round reads
a segment 1 MiB at a time and writes a segment's replacement only from the first change in it. The live defaults are one small
shared value; dynamic broker configs are five numbers.

**At the close of Phase 7 (2026-11-10, after both audits' fixes, release, darwin/arm64):** binary 4,029,504 B (+16,672 B over the
figure above: removing a segment cleaning has emptied, the install in parts, the Kafka-worded config value check, the producer-state
rule for a marker found at open), 107 packages (none added), idle RSS 4,816 KB with 3 threads. All three under the CI limits
(the CI job runs on Linux x86_64: 5.15 MB, which was measured at 4.90 MB there; 115 packages counted with `sort -u`; 8 MB idle). The
4.2 MB figure that stood here is the darwin/arm64 one and is not what CI gates.

## Phase 8 close (security: SASL, ACLs, TLS, the guard), measured 2026-11-12 on branch p8g, release, darwin/arm64

**The default build** (`cargo build --release -p doze-kafka`, `CARGO_BUILD_JOBS=3`, the slices 8a to 8g in): binary **4,267,504 B** (4,029,504 B at the close of Phase 7: **+238,000 B, +5.9%**),
**123 packages** (`cargo tree -p doze-kafka --prefix none --edges normal | sort -u | wc -l`; 107 at Phase 7: +16 lines, the 15 of 8a (12 distinct packages: `kafka-auth`, `hmac`, `sha2`, `subtle`, `digest`, `crypto-common`, `block-buffer`,
`hybrid-array`, `typenum`, `cmov`, `ctutils`, `cpufeatures`) and the one line by which the darwin count stands above 8a's, as the 8e paragraph records; the Linux CI figure is the CI's to measure), idle RSS **4,960 KB** (3 threads, a fresh data
directory, 3 s after start, `ps -o rss`; 4,816 KB at the close of Phase 7). The `tls` build, not repeated at 8g (the guard and flags are in the default build and the feature adds nothing to them): **5,021,984 B and 134 packages at 8e**, idle 5,456 KB with a certificate
configured and no connection (all measured in the 8e paragraph below). Nothing in the default tree is a C or assembly build: `rustls`, `ring` and `tokio-rustls` are only behind the feature.

The per-slice deltas of the default build, so that the sum is visible (the figure for 8b alone was not taken: the 8c paragraph measured from the close of 8a, so 8b and 8d are one step):

| Slice | What | Binary | Delta | Packages (by the CI method) | Where measured |
|---|---|---|---|---|---|
| (Phase 7 close) | | 4,029,504 B | | 107 | the Phase 7 paragraph |
| 8a | `kafka-auth`, PLAIN, the login session, the SASL flags, hmac/sha2/subtle | 4,064,208 B | +34,704 B | 122 (+15 lines, 12 distinct packages; the CI gate rose from 115 to 126) | the 8a paragraph |
| 8c | SCRAM-SHA-256 and -512 (measured from the close of 8a) | 4,098,432 B | +34,224 B | 122 (none) | the 8c paragraph |
| 8b + 8d | the authorizer and three ACL APIs; the matrix on 45 handlers (one atomic load per check with no ACLs) | 4,166,544 B | +68,112 B | none | the base commit of the 8e paragraph |
| 8e (default build) | the `tls` parameters, the longer refusal text | 4,183,056 B | +16,512 B | 123 on darwin (122 + 1 in the counting) | the 8e paragraph |
| 8f | the credential APIs 50 and 51, the credential table, the users sources | 4,250,384 B | +67,328 B | 123 (none) | the 8f paragraph |
| 8g | the guard (`hostguard.rs`), the console flags, the start-up rule and notes, exit code 2 | 4,267,504 B | +17,120 B | 123 (none) | this paragraph |
| **Sum** | | **4,267,504 B** | **+238,000 B** | **107 to 123** | |
| 8e (`tls` build, optional) | rustls 0.23 + tokio-rustls 0.26 on ring | 5,021,984 B | +838,928 B on top of 4,183,056 B | 134 (+11) | the 8e paragraph |

The two largest steps are the matrix (8b + 8d, about 68 KB for the checks and their texts) and the credential APIs (8f, 67 KB); the 12 packages of 8a are the only step in the package count, and the one the owner chose
(decision D1: RustCrypto, pure Rust, no C compiler). The guard is 107 lines and a few KB; the 8g step is mostly the start-up rule's messages and `clap`'s two flags.

**The CI limits now** (`.github/workflows/ci.yml`; Linux x86_64, the CI measures): the `weight` job, default build: binary **5,150,000 B** (4,899,328 B is the Linux figure measured before Phase 8 started, commit affb6ba, and the limit is that plus 5%; the 8a to 8g steps add 238 KB on darwin, so if they carry over one for one the Linux binary is about
**5,137,000 B, 0.25% under the limit: the first small addition will need a written rise**. The 8f paragraph's estimate of 4.97 MB added only 8c, 8e and 8f to that base and, by the date of the figure, left out 8a, 8b and 8d (about 137 KB), so it was too low. The darwin-to-Linux ratio of the steps is unmeasured and the CI's first run after this merge settles it), packages **126** (123 measured here, 3 spare), idle RSS **8,192 KB**. The `weight-tls` job, `--features tls` with a
certificate configured: binary **6,100,000 B**, packages **137**, idle **8,192 KB**. If the `weight` job fails on size after this merge, the figure to move to is the CI's own measurement plus about 5%, with the reason written here.
Neither job has run on this branch (no CI here); the **Linux weight of the `tls` build has never been measured**, only its limit set from the darwin delta (debt I3).

## Phase 8, slice 8f (users over the API, the users file), measured 2026-11-12, release, darwin/arm64

Binary 4,250,384 B (4,183,056 B at the close of 8e, built the same way: **+67,328 B, +1.6%**, for the credentials table, the two handlers and their rules, the layered user lookup and the users-file and environment parsers), **123 packages, none added** (the same
`cargo tree -p doze-kafka --prefix none --edges normal | sort -u | wc -l` as the CI; the `arc-swap` that `kafka-auth` now names was already in the build through the broker), idle RSS 4,880 KB without SASL (2 worker threads, 3 in all; 4,752 KB at 8e). Inside every limit of
the CI weight job (the Linux size is the CI's to measure; +67 KB is under its 5% margin: 4,899,328 B measured at 8c, plus 34 KB of 8c and 8e's 384 B, plus this, is about 4.97 MB against the 5.15 MB limit). The broker reads the credentials table once when it opens (an empty one costs a read transaction).

## Phase 8, slice 8e (TLS, the `tls` cargo feature), measured 2026-11-12, release, darwin/arm64

**The default build is unchanged.** Binary 4,183,056 B against 4,166,544 B for the base commit built the same way on the same machine (one more 16 KB page of `__TEXT`: `__text` grew by 384 B, the two new
parameters of `serve` and of the accept loop, and the longer refusal message of `--tls-cert`), **123 packages by the CI method on darwin both before and after** (the 122 of the 8c paragraph is the Linux count;
darwin counts one more), idle RSS 4,752 KB (2 worker threads, 3 in all). No `rustls`, `ring` or `tokio-rustls` is in the default tree (`cargo tree -p doze-kafka --prefix none --edges normal | sort -u`).

**The `tls` build** (`cargo build --release -p doze-kafka --features tls`): binary **5,021,984 B (+838,928 B, +20%)**, **134 packages (+11)**, idle RSS 4,848 KB with the feature compiled in and no certificate, **5,456 KB with a certificate
configured and no connection** (5,280 KB with an RSA one), 5,776 KB with one TLS connection open. The reason: rustls 0.23 (`default-features = false`, `std`, `tls12`, `ring`), tokio-rustls 0.26 (`tls12`), and their
dependencies `ring`, `rustls-webpki`, `rustls-pki-types`, `untrusted`, `zeroize`, `once_cell`, `getrandom 0.2` (ring's); PEM is read by `rustls-pki-types`'s own `PemObject` (`rustls-pemfile` is unmaintained and fails
`cargo deny`), and no certificate is generated (`rcgen` would add 9 packages and 68 KB). The spike (`phase8/prior-art-weight.md`) measured +872,608 B and +12 packages on an echo server; the broker, which already
has tokio's pieces, is +838,928 B and +11 here. ring is the first dependency with C and assembly (its build script needs a C compiler; `aws-lc-rs` would be +2.3 MB). `cargo deny check` (licences, bans, sources, advisories)
passes with the feature on: `deny.toml` already checks `all-features`.

**CI.** A second job, `weight-tls`, builds `-p doze-kafka --features tls` with its own gates: size 6,100,000 B (the Linux x86_64 default build is 4,899,328 B, measured; the darwin step is +0.84 MB, taken as +0.9 MB as in the spike because
ring's x86_64 code is not the arm64 code: 4,899,328 + 900,000 = 5,799,328 B; +5% headroom = 6,089,294 B, rounded up to 6,100,000), packages 137 (the Linux default 122 + 11 measured here + 4), idle RSS 8192 KB, measured with a certificate configured. The default job's gates (5.15 MB, 126 packages, 8 MB) stand
and need no exception. The numbers of the Linux job are the CI's to measure; this machine cannot.

**What the feature needs to build:** a C compiler (and, for ring on some targets, an assembler). Nothing in the default build needs one, so the `windows` CI job (`cargo check --workspace --all-targets`) and a developer
without a toolchain are unaffected; a Windows developer who wants TLS needs the MSVC build tools.

## Phase 8, slice 8c (SCRAM), measured 2026-11-12, release, darwin/arm64

Binary 4,098,432 B (4,064,208 B at the close of 8a: +34,224 B for `scram.rs`, its parsers and keys, the second login round and the two derived verifiers),
**122 packages, none added** (the same `cargo tree -p doze-kafka --prefix none --edges normal | sort -u | wc -l` as the CI; `getrandom`, which the server nonce and the
salts use, was already in the build through the broker and the metadata store, and SCRAM uses the three crates 8a added), idle RSS 4,736 KB without SASL and
4,816 KB with all three mechanisms and two users (3 threads). Inside every limit of the CI weight job (the Linux figure for the size is the CI's to measure; +34 KB
is under its 5% margin).

## Phase 8, slice 8a (SASL/PLAIN, the login session), measured 2026-11-12, release, darwin/arm64

Binary 4,064,208 B (4,029,504 B at the close of Phase 7: +34,704 B for the `kafka-auth` crate, the login session and the SASL
flags, and hmac, sha2 and subtle), **122 packages (107 before: +15 lines of `cargo tree --prefix none --edges normal | sort -u`, which
is 12 distinct packages: `kafka-auth`, `hmac`, `sha2`, `subtle`, `digest`, `crypto-common`, `block-buffer`, `hybrid-array`, `typenum`,
`cmov`, `ctutils`, `cpufeatures`)**, idle RSS 4,816 KB without SASL and 4,848 KB with it (3 threads); the login state is one small enum
and an `Arc` per connection, and the users are a map built at start.

**The reason for the larger package count (owner's decision D1, 2026-11-12):** the cryptography for SASL is RustCrypto (`hmac`,
`sha2`, `subtle`: pure Rust, no C compiler, no primitives of our own); PBKDF2 and base64 are written in-tree on top of them
(`kafka-auth/src/crypto/`), which is why the step is 12 packages and not the 14 the spike measured with `pbkdf2` and `base64` as
crates (`pbkdf2` is a dev-dependency only, for a differential test). The CI limit on packages moves from 115 to **126** (the measured 122 plus 4, so the
next small dependency needs no second exception); the binary limit (5.15 MB on Linux) and the idle limit (8 MB) stand. The one
file to change if the backend is ever swapped is `crypto.rs`. SCRAM (slice 8c) adds no package: it uses the same three crates.

**Phase 8, after the audits (2026-11-12, release, darwin/arm64, commit e6d986b):** binary 4,301,200 B (Phase 7 closed at 4,029,504 B: +271,696 B, +6.7%; the 8g
figure above was 4,267,504 B, so the audit fixes cost +33,696 B: the credential APIs' handling of super users, the rights that members carry in the group
machines, the failed-login delay, the lingering close, the private file creation), 123 packages by the CI method (unchanged since 8a), idle RSS 4,928 KB with 3
threads (4,816 KB at the close of Phase 7). On Linux x86_64 the size limit (5.15 MB, measured 4.90 MB at the close of Phase 7) has no real headroom left if the darwin
steps carry over (about 4.90 + 0.27 = 5.17 MB would be over): the first CI run decides, and the limit is to be set from the CI's own measurement plus 5% with the
reason written here (debt.md I4). The default build is still pure Rust (no C compiler); TLS stays the off-by-default `tls` feature.

## Phase 9, slice 9a (the console in the default build), measured 2026-11-12, release

The owner decided (D1, 2026-11-12) that the console is in the default build and that the size gate rises by about 1 MB with headroom. The measured cost is larger
than the estimate in `phase9.md` (0.8 to 0.95 MB on Linux), so the gate rises by more than the owner's 1 MB, and the reason is here.

| Build | darwin arm64 (this Mac) | Linux aarch64 glibc (the `doze-ubuntu` Lima VM, native build) |
|---|---|---|
| lean (`--no-default-features`, what Phase 8 closed on) | 4,301,232 B, 122 packages, idle 5,008 KB | 4,660,632 B, 122 packages, idle 5,236 KB, 3 threads |
| default (the console) | 5,521,456 B, 150 packages, idle 5,936 KB (7,184 KB after two page loads) | 5,971,376 B, 150 packages, idle 6,532 KB, 3 threads |
| the console's step | +1,220,224 B (+28%), +28 packages | +1,310,744 B (+28%), +28 packages |

Where the megabyte goes is only partly measured: the embedded assets (CSS, two fonts, the script) are about 140 KB (the agent's count); the HTTP stack was measured by the research at +309 KB and 25 packages (darwin); the rest, about 0.7 MB, is the pages' markup built in code, the backend, the probe, the stream and `ConsoleView`, and was not split further (a `cargo bloat` pass is a task for the first slice that adds a lot of pages). The estimate had the pages and recorder as 100 to 200 KB and 80 KB; the pages are larger than that, and nine more slices of pages follow.

There is no x86_64 machine here and no CI has run, so the ubuntu x86_64 figure is an **estimate from two measurements that agree**: the darwin figure times the
ratio measured at the close of Phase 7 (4,899,328 B on ubuntu x86_64 over 4,029,504 B on darwin, 1.216) gives 6.71 MB for the default build and 5.23 MB for the lean
one; the Linux VM figure times about 1.12 (x86_64 code against aarch64: the lean build gives 4.66 x 1.12 = 5.22 MB, which agrees with the first) gives 6.69 MB. So the
Phase 8 close, which was thought to be at the edge of the old 5.15 MB gate, was already over it by these numbers (5.23 MB); that gate was never exercised.

**Limits set in `ci.yml`** (the measured estimate plus about 5%; the first CI run replaces the estimate with a measurement and this paragraph is then rewritten):

| Job | Binary | Packages | Idle RSS |
|---|---|---|---|
| `weight` (default, with the console) | **9 MB** (was 5.15; see below) | **154** (was 126) | 8 MB (unchanged; 6.5 MB measured in the VM) |
| `weight-lean` (new; `--no-default-features`, and the console must not appear in its tree) | 5.5 MB | 126 | 8 MB |
| `weight-tls` (default plus `tls`) | 10 MB (was 6.1; see below) | 165 (was 137) | 8 MB |

So the rise is about **+1.55 MB on the default gate** (5.15 to 7.1 MB, of which about 0.08 MB is the old gate having been under the Phase 8 close and 1.3 to 1.5 MB is
the console), not the 1 MB the owner allowed; the owner is told. If that is too much, the levers are: drop the two fonts for a system stack (-100 KB, D12: the pixel
check then differs everywhere), compile the page code smaller (`opt-level = "s"` for `kafka-console` only: not measured), or split a slice. The idle memory limit
holds with room (6.5 MB with the console on Linux, 7.2 MB on macOS after two page loads).

**The owner's decision on the size (2026-11-12, after the numbers above):** 1.55 MB is fine, "even 2 MB is fine", and "anything less than 10 MB is fine". So the limits above were raised before any CI run: the default build to **9 MB** (the estimate of 6.7 MB plus 2 MB, 2.3 MB of room for the eight slices of pages still to come) and the TLS build to **10 MB**, the owner's ceiling. The lean build (5.5 MB), the package limits (154, 126, 165) and the idle memory limit (8 MB) are unchanged: the owner spoke about size, not about packages or memory. The rule stands: a slice that moves a number writes the reason here, and the 9 MB is for the pages, not for a dependency that could be avoided. The first CI run still replaces the estimate with a measurement.

**After A1, the shared kit extracted (2026-11-12, darwin/arm64, release, branch `aws`):** binary 4,030,448 B (+944 B over the Phase 7
close above), 112 lines in the CI count (107 plus `doze-fs`, `doze-store` and `doze-runtime`, and two `(*)` repeat lines for `redb` and
`postcard`, which the `sort -u` count includes; the real new packages are our three), idle RSS 4,816 to 4,880 KB over three runs (4,816 at
Phase 7). Under the CI limits (115, 5.15 MB, 8 MB). Kafka now links `doze-store` and the lock from `doze-runtime`; it does not link
`Lazy` or `Expiring`. `cargo xtask weight` now measures this.

**The model layer (2026-11-12, A2, darwin/arm64, release, thin LTO):** a binary that links all 18 generated models and the JSON decoder and uses each (`cargo build --release -p aws-modelcheck --example everything`) is 1,186,144 B (1.13 MiB); an empty Rust binary of the same settings is 0.33 MiB. The ceiling for the model layer is 1.25 MiB; the whole-binary budget (PLAN.md "Targets") is re-based at A5.

**doze-aws, first measurement (2026-11-12, darwin/arm64, release, thin LTO):** the binary with the gateway, the wire layer, SigV4, the JSON protocol and SQS is 1,713,536 B (1.63 MiB), 104 lines in the CI package count, idle 3,056 KB resident on one thread. The Go edition: about 22 to 24 MB stripped and 31.4 MB idle. S6 predicted idle under 6 MiB. The Linux limits (2.6 MB, 110, 6 MB) are macOS times the 1.45 the Kafka binary shows between the two, plus 5%, and are re-based from the first Linux CI run.

**doze-aws with all of SQS (2026-11-12, darwin/arm64, release, thin LTO):** 1,914,240 B (1.83 MiB), 109 lines in the CI package count, idle 3,072 KB. Over the tracer bullet: +200 KB, mostly `serde_json` for the policy documents, which the IAM evaluator needs too.

**doze-aws with SQS on disk (2026-11-12, darwin/arm64, release, thin LTO): 2,687,088 B (2.56 MiB), 118 packages, idle 3,120 KB.** Before SQS kept its state on disk the binary was 1,914,240 B and 109 packages, so the database costs 0.74 MiB and 9 packages (`redb` is 507 KiB of the text; `serde_derive` and its macro crates are most of the packages and are not in the binary). Every service after SQS shares this cost, which is why it is paid once here and not per service. The Linux limits became 3,700,000 B and 120 packages (macOS size times 1.3 plus 5%, re-based from the first Linux run); the idle limit stays 6 MiB, and the idle figure did not move (3.0 to 3.1 MB). The idle reap (`--idle-secs`, 300 by default) closes the database after five quiet minutes; resident memory did not fall in a short test because the allocator keeps its pages, and 4.7 MB busy is the whole process.

**doze-aws with SQS and SSM Parameter Store (2026-11-12, darwin/arm64, release, thin LTO): 3,086,160 B (2.94 MiB), 139 packages, idle 3,232 KB.** Over SQS alone (2,687,088 B, 118 packages): +399 KB and +21 packages. The packages are AES-GCM and the RustCrypto trait crates under it (`SecureString` is sealed with AES-256-GCM; KMS needs the same set, so it is paid once), `regex-lite` (`AllowedPattern`; the model validation already used it, but only in the generated crates that were linked) and the SSM model's packed tables (SSM has 146 operations; the refused fleet half is in the tables because the gateway needs them to route and to name the operation it refuses). The 399 KB was not split between those three. The Linux limits became 4,250,000 B and 142 packages (macOS size times 1.3 plus 5%); idle stays 6 MiB (3,232 KB measured). The idle limit is unaffected: the parameter store opens nothing until its first request.

**doze-aws with Secrets Manager too (2026-11-12, darwin/arm64, release, thin LTO): 3,320,864 B (3.17 MiB), 143 packages, idle 3,152 KB.** Over SSM: +234 KB and +4 packages (`aws-secrets`, `aws-seal`, the model crate, and the lines `sort -u` counts twice). It adds no dependency of its own: sealing is the AES-GCM already paid for in SSM. The Linux limits became 4,550,000 B and 147 packages (macOS size times 1.3 plus 5%).

**doze-aws with KMS too (2026-11-12, darwin/arm64, release, thin LTO): 3,858,704 B (3.68 MiB), 183 packages, idle about 3.2 MB.** Over Secrets Manager: +538 KB and +40 packages. The packages are the RustCrypto elliptic-curve stack for ECDSA on four curves (`p256`, `p384`, `p521`, `k256`, with `elliptic-curve`, `ecdsa`, `primeorder`, `primefield`, `crypto-bigint`-class crates under them), `ed25519-dalek`, `hmac`, and the KMS model's tables. The 538 KB was not split between those. **Not yet in it: RSA** (`rsa` is a release candidate and big, and RSA key specs are refused by name until it is added and measured). The Linux limits became 5,300,000 B and 188 packages (macOS size times 1.3 plus 5%). The whole of A6 so far (SSM, Secrets Manager, KMS) takes the binary from 2.69 MB (SQS alone) to 3.86 MB.

**KMS grants and data key pairs (2026-11-12): 3,910,144 B (+51 KB), 183 packages (none added).** The Linux byte limit became 5,400,000 B (macOS size times 1.3 plus 5%).

**After merging `aws` into `main` (2026-11-12, darwin/arm64, release):** doze-kafka default build 5,522,560 B, 155 lines in the package count, idle 6,192 KB. The main branch's own limit was 154 (150 for the console build plus 4); the shared kit from A1 (`doze-fs`, `doze-store`, `doze-runtime`, and the lines `sort -u` counts twice for `redb` and `postcard`) is the one line over. The package limit became 159 (the measured 155 plus 4); the byte limit stays the owner's 9 MB ceiling. The lean and TLS CI jobs keep their inline limits and were not re-measured here.

**KMS RSA keys and key import (2026-11-12, darwin/arm64, release, thin LTO): 4,378,880 B (4.18 MiB), 192 packages, idle 3.3 MB.** Over grants and key pairs (3,910,144 B, 183): +469 KB and +9 packages (`rsa` 0.10.0-rc.22 and the `crypto-bigint` stack it uses, `sha1`, `aes-kw`, `getrandom`'s system RNG adapter). Linux limits 6,000,000 B and 197 packages (macOS size times 1.3 plus 5%). All of A6 together: SQS alone was 2.69 MB; SQS, SSM, Secrets Manager and KMS with RSA and import are 4.38 MB.

**doze-aws with the peer bus and KMS-backed sealing (2026-11-12, darwin/arm64, release, thin LTO): 4,447,712 B (4.24 MiB), 194 packages, idle 3.3 MB.** Over RSA and import (4,378,880 B, 192): +69 KB and +2 packages (`aws-peers`, and base64 in `aws-core`); SSM and Secrets Manager lost their own sealing key and took `aws-peers` instead. Linux limits 6,100,000 B and 199 packages. `ring` is a dev-dependency of `aws-kms` only (the cross-check tests) and is not in the binary.
**Phase 9, slice 9i (DescribeCluster and client telemetry, 2026-11-12, darwin/arm64, release, thin LTO):** the default build is 6,127,920 B against 6,111,040 B for the same tree without the slice (measured side by side, `git checkout` of the commit before it): **+16,880 B (+0.28%)**, 155 lines in the package count both ways (`crc32c` was already in the tree through `kafka-wire`; `kafka-broker` now names it), idle RSS 6,112 to 6,144 KB over three runs against 6,112 to 6,176 KB (3 threads both): no change within noise, as the store allocates nothing until a client first asks. The 9b figures quoted in the slice briefs (5,773,712 B and 5,841,520 B) are of the two branches before they were merged; the merged tree at the start of 9i was already 6,111,040 B. The step is the three handlers, the gate, and the bounded-inflation reader that already existed for Produce (`inflates_within` adds a loop over it).
**Phase 9, slice 9h (Settings and Access, 2026-11-12, darwin/arm64, release, thin LTO):** the default build is 6,965,712 B against 6,681,184 B for the tree it was cut from (main at f991059d, built side by side in a second worktree): **+284,528 B (+4.3%)**, 156 lines in the package count both ways (no dependency added), idle RSS 6,256 to 6,448 KB over three runs against 6,080 to 6,192 KB (3 threads both): about +0.2 MB, the pages' own text and tables being touched at start. The step is eight boards (two pages of many sections and three dialogs), their view-models, `ConsoleView::{access, intervals, data_size}`, the flags table made from clap's own list in the binary (38 flags with their groups), the ACL words and a second set of fixtures behind the `examples` feature (not in the release build). Weight on the Settings page itself is read where the platform lets the process read it (Linux for resident memory); the limits it names (9 MB, 8 MB) are the ones above, held by a test.

**Phase 9, integration of 9g and 9h with main (p9x, 2026-11-13, darwin/arm64, release, thin LTO):** the default build is 7,755,392 B (`cargo xtask weight`: 157 packages, idle 6,736 KB), against 6,983,504 B for main at 0b10acdb (before 9f, the UX pages and these two): **+771,888 B (+11%)** for 15 boards (Log, Producers and its transaction pages, Settings, Access), the survey and producers view in `kafka-broker`, the flags table in the binary, the wire dock and the recorder's names under the Log and Producers pages, and the three Settings sentences (9f and the UX pass are in the number too, so the step of this slice alone is smaller; it was not measured apart). No dependency was added (157 lines in the package count, as 9h alone). The owner's rule of 2026-11-13: weight is not a constraint for a couple of MB.

**UX foundation: the client stack (2026-11-12, darwin/arm64, release, thin LTO):** the default build is 7,198,672 B against 6,983,504 B before the pass: **+215,168 B**, 157 lines in the package count (no package added: htmx, idiomorph and Alpine are files of `assets/`, embedded with `include_bytes!`). The step is the asset bytes: the vendored script is 151,125 B (htmx 52,182, idiomorph 11,037, Alpine CSP 72,242, anchor 15,664), our two scripts are about 40 KB (`console.js` 511 lines, `components.js` 355), the stylesheet grew by the components and the drawer geometry; the console's whole served asset set is about 330 KB with the fonts (it was 140 KB), and the rest of the step is the `ui/components`, the region layer and the gallery-free page code. The gate is 9 MB and the owner's ceiling 10 MB; the owner lifted the 150 KB script budget the same day ("let's not cheap out for a couple of MBs"), so nothing here was trimmed for bytes except what had a quality reason (client-stack.md). Idle RSS was not re-measured (the assets are served from the binary's read-only data and not touched until requested).

## Phase 9, weight pass (2026-11-13), release, darwin/arm64 and the Linux aarch64 VM

**Why.** The default build had grown to 8,055,312 B on darwin (4.30 MB at the Phase 8 close, 5.5 then 7.2 MB with the console). By the two ratios used before
that is 9.8 MB (darwin times 1.216) or 9.6 MB (the VM times 1.12) on ubuntu x86_64, over the 9 MB gate and near the owner's ceiling of 10 MB. The pass found the waste
and took the free wins; no feature, font, board or library was dropped, and the security headers are as they were.

**Before and after** (same machine, `cargo build --release -p doze-kafka`, `-j 3`; the VM is `doze-ubuntu`, native aarch64 glibc build from a `git archive` of each tree):

| Build | darwin before | darwin after | VM before | VM after | Packages (VM) | Idle RSS (VM) |
|---|---|---|---|---|---|---|
| default (console) | 8,055,312 B | **5,797,328 B** (-2,257,984, -28%) | 8,592,928 B | **6,626,840 B** (-1,966,088, -23%) | 157 to 158 (the `flate2` line, see below) | 7,712 to 7,104 KB |
| lean (`--no-default-features`) | not taken | 3,917,008 B | 4,726,200 B | 4,398,512 B (-327,688) | 127 both | 5,440 to 5,236 KB |
| `tls` (default plus) | not taken | 6,592,016 B (+794,688 over default; 838,928 at 8e) | not taken | not taken | 169 on darwin (+11) | not taken |

**Estimate for ubuntu x86_64** (no machine here; both ratios as before): default 5,797,328 x 1.216 = **7.05 MB**, and 6,626,840 x 1.12 = **7.42 MB**; before the pass 9.80 and 9.62 MB.
Lean: 3,917,008 x 1.216 = 4.76 MB and 4,398,512 x 1.12 = 4.93 MB. `tls`: the default plus 0.9 MB (ring's x86_64 code, as in 8e) = 8.3 MB.

**Where the bytes were** (`cargo bloat --release --crates`, the build before the pass, `.text` 6.3 MiB of a 9.3 MiB unstripped file): `kafka_console` 1.5 MiB (23%), `std` 1.2 MiB (20%), `kafka_broker` 850 KiB,
`redb` 566 KiB, `axum` 287 KiB, `tokio` 217 KiB, `clap_builder` 192 KiB, `kafka_wire` 189 KiB, `regex_syntax` 122 KiB and `regex_automata` 90 KiB (the log filter), `doze_kafka` 112 KiB, `kafka_meta` 111 KiB,
`kafka_protocol` 103 KiB, `ruzstd` 82 KiB, `tracing_subscriber` 79 KiB, `hyper` 66 KiB. Outside `.text`: `__const` 826 KB, of which the embedded assets were 403 KB (the stylesheet 75, our scripts 86, vendored scripts 151, three fonts 91, the favicon).
After the pass: `kafka_console` 892 KiB, `std` 790 KiB, `kafka_broker` 687 KiB, `redb` 465 KiB, `axum` 189 KiB. The console's functions are about 940 of them, none above 30 KB (`settings_page` is the largest): the cost is spread, not one waste.
Checked and clean: no fixture or larder symbol is in the release binary (`nm`: none; everything under `cfg(any(test, feature = "examples"))` is out); `cargo tree -d` shows only build-time duplicates (`syn` 2 and 3 for the proc macros);
no dependency feature is on without a user (`serde_json` and `tracing-serde` are the `--log-format json` flag, `regex` is `EnvFilter`). `cargo llvm-lines` found no monomorphization hot spot (nothing above 0.3% of the lines).
`--gc-sections` is rustc's default on Linux and `-dead_strip` on macOS; unreferenced functions, derived `Debug` impls included, are removed by LTO, so a `Debug` gate would save nothing measurable and the workspace lint `missing_debug_implementations` asks for them anyway.

**The steps, darwin, each measured on its own** (the VM was built for the base and the final tree only):

| Step | Binary | Delta | Kept |
|---|---|---|---|
| base (main at f14d65ac: thin LTO, opt-level 3 everywhere) | 8,055,312 B | | |
| `lto = "fat"` alone | 7,521,232 B | -534,080 | yes |
| thin LTO plus `kafka-console` at opt-level "z" | 7,831,696 B | -223,616 | (shown for comparison) |
| fat LTO plus `kafka-console` at "z" | 6,241,072 B | -1,280,160 more | yes |
| ... plus the cold crates at "z": axum, axum-core, hyper, hyper-util, http, httparse, tower, matchit, clap, clap_builder, clap_lex, tracing-subscriber, regex-automata, regex-syntax | 6,011,920 B | -229,152 | yes |
| text assets embedded as gzip (`tools/assets-compress.ts`; 311 KB of text is 96 KB) | **5,797,328 B** | -214,592 | yes |

Settings tried and not kept: `kafka-console` at "s" (7,109,904 B under fat LTO, 8,575,344 B under thin: bigger than "z" by 0.9 MB and, under thin, bigger than 3), at 1 (8,998,032 B) and 2 (8,038,912 B); the `doze-kafka` crate itself at "z"
(+1.5 MB: the binary crate is where the generics of everything get instantiated; do not set it); `kafka-registry`, `serde_json`, `regex-lite`, `nu-ansi-term`, `tracing-serde` and `anyhow` at "z" (-16 KB together: not worth the lines).
The hot path stays at opt-level 3: `kafka-broker`, `kafka-wire`, `kafka-storage`, `kafka-meta`, `kafka-server`, `redb`, `tokio`, the codecs. `produce_bench` (one connection, 20,000 one-record Produce requests, in-memory broker, 7 rounds, best of the rounds) before and after:
no observer 28.9 us to 28.4 us per request, recorder installed 33.1 us to 29.1 us, recorder and a page open 29.5 us to 29.1 us (the machine was loaded both times, load 6 to 9; the figures say "no slowdown", not "faster").
`interop/run.sh` (sarama, franz-go, kafka-go, librdkafka, transactions, compaction, churn) passes on the final build.

**The assets.** The stylesheet and the nine scripts are `include_bytes!` of their `.gz` files (`assets/<name>.gz`, made by `bun tools/assets-compress.ts`, which also takes `--check`). gzip, not brotli: a browser offers `br` only over https and the
console is http on loopback (brotli at level 11 would be 11 to 13% smaller again, about 11 KB). The stylesheet is compressed with its `@asset:<font>` placeholders already replaced by the fonts' hashed names (the tool has the same FNV-1a
`fingerprint` as `assets.rs`), so nothing is rewritten or copied to the heap at start (the old code made a `Vec` copy of every asset: about 400 KB of heap, the reason idle fell too). A served file's hashed name is the fingerprint of the embedded bytes.
`static_file` answers `Content-Encoding: gzip` with those bytes to a client whose `Accept-Encoding` lists gzip (or `*`) with a quality above zero, and inflates them (flate2, which the broker links already) for any other, with its own ETag
(`"name.identity"`) and `Vary: Accept-Encoding`. Fonts (woff2) and the favicon are untouched. Tests: every `.gz` must inflate to exactly its source (so a stale one fails `cargo test -p kafka-console`, with the command to run in the message),
the manifest test maps `x.gz` to `x`, and `tests/headers.rs` covers accepted, refused (`gzip;q=0`), absent and `*`. The `shell.html` golden holds the hashed names and was regenerated (`DOZE_UPDATE_DESIGN=1`). After a change to a script or to the stylesheet:
`DOZE_UPDATE_DESIGN=1 cargo test -p kafka-console` (the stylesheet join), then `bun tools/assets-compress.ts`. The vendored scripts are the official minified builds (`dist/htmx.min.js`, `dist/idiomorph-ext.min.js`, `@alpinejs/csp` and `anchor` `dist/cdn.min.js`).
The CSS has 14 class selectors that nothing in `src/` or the scripts names (`tgl chk spark toast toast-wrap dbar d-compute d-observe d-infra svc-card tlmap lane recv address-row`): under gzip that is under 1 KB, and the files are the kit's, shared with boards the pixel gate reads, so they were left.

**The package count.** 158 lines on both darwin and the VM against 157 before: `kafka-console` now names `flate2` itself (it was a dev-dependency), which makes one more `(*)` repeat line in `cargo tree`; no package was added.
The `weight-lean` job's 126 was already one under the real count (127 in the VM, before and after) and is now 130; `weight-tls` was 165 for a default of 150 and is now 173 (158 + 11 + 4).

**The limits chosen** (the larger estimate plus about 5%, in `xtask/weight-limits.txt` and `ci.yml`; the first CI run replaces the estimates with measurements):

| Job | Was | Now | Estimate (x86_64) | Reason |
|---|---|---|---|---|
| `weight` default | 9,000,000 B, 159 packages, 8,192 KB | **7,800,000 B**, 161, 8,192 KB | 7.05 to 7.42 MB | 7.42 x 1.05 = 7.79; the old limit was the 6.7 MB estimate plus the owner's 2 MB, which the build had since spent |
| `weight-lean` | 5,500,000 B, 126 | **5,200,000 B**, 130 | 4.76 to 4.93 MB | 4.93 x 1.05; the package line was one short already |
| `weight-tls` | 10,000,000 B, 165 | **8,750,000 B**, 173 | about 8.3 MB | default estimate plus 0.9 MB, plus 5% |

The owner's ceiling of 10 MB stands: the default estimate is 2.6 MB under it, the tls one 1.7 MB.

**Levers not pulled, and what each costs.** (1) `EnvFilter` to `tracing_subscriber::filter::Targets` (no `env-filter` feature, so no regex): -233,008 B on darwin (5,797,328 to 5,564,320 B) and several packages
(`matchers`, `regex-automata`, `regex-syntax`), at the price of the span and field directives of `RUST_LOG` (`target[span{field=value}]=level`, regexes on values); plain `target=level,...` lists and `--log-level` keep working. Not applied: it narrows a documented input.
**Applied 2026-11-15** (owner's approval): -216,448 B on darwin (8,001,440 to 7,784,992 B on the one build) and 184 to 180 packages; span and field directives are refused at start with exit 2. See "The log filter without regex" below.
(2) `kafka-broker` at "z": -180,288 B (5,617,040 B), but it is the request handlers of the hot path. Not applied. (3) Brotli for the assets: about -11 KB, and only over https. (4) Dropping the two JetBrains Mono weights (-43 KB) or all three fonts for a system stack (-91 KB): a visible change (D12). None is needed to meet 9.0 MB.

**A side effect in the same profile.** `[profile.release]` is the workspace's, so `doze-aws` is also built with fat LTO: 3,897,792 B (4,447,712 B when last recorded), 194 packages, 3,232 KB idle. Its limit (6,100,000 B) is not touched here; it can be lowered by whoever owns that job.

## The React console, slice R0 (2026-11-13, branch `react-r0`)

The console's new page layer (React + shadcn/ui, `web/`) is built into `crates/kafka-console/web-dist/` and embedded in the binary with the
weight pass's own mechanism: text files as their `.gz` (`pack` of `tools/assets-compress.ts`), served by `handlers::plain::packed`, fonts as
they are. The classic console stays embedded (under `/classic/`) until slice R5 removes it with its maud page layer, htmx, Alpine and
idiomorph.

| | Raw | Embedded (gzip) |
|---|---|---|
| main chunk (React, Radix, TanStack Router and Query, the shell, Home, Connect) | 595,914 B | 183,580 B |
| gallery chunk (loaded only on `/gallery`: TanStack Table, react-hook-form, zod; not in the build since 2026-12-26, the dev server's alone) | 271,601 B | 77,483 B |
| stylesheet (Tailwind v4, the kit's tokens) | 78,503 B | 13,289 B |
| fonts (Inter, JetBrains Mono 400 and 500; a second copy of the classic console's until R5) | 91,256 B | 91,256 B |
| index.html, favicon | | 476 B |
| **total** | 1,037,274 B | **366,084 B** |

Binary on darwin (arm64, fat LTO): **6,161,072 B** against the weight pass's **5,797,328 B**: +363,744 B, which is the embedded bundle
(366,084 B) and the API (serde derives on the view-models, the JSON handlers; the merged Lab engine is in the same build). Packages: 160
lines (limit 161): serde, serde_json and tower were already in the tree (tracing-subscriber, axum), so the console naming them adds no
package; `ts-rs` is a dev-dependency only. Under the 7,800,000 B limit; no limit moved.

What R5 takes back: the classic assets (about 105 KB gzipped plus the 91 KB of fonts a second time) and the maud page layer (an estimated
1 MB of code). Levers not pulled: zod in the main chunk was avoided (search params are parsed by hand, `src/lib/search.ts`); brotli
would save about 15% of the JS but browsers ask for it only over https.

## The React console, slice R5: the classic console removed (2026-11-13, branch `react-r5`)

The server-rendered console (maud pages, the route table, htmx, idiomorph, Alpine, the kit's stylesheet, its own copy of the fonts) is gone
from the crate; the React bundle is the only page layer. `maud` and `maud_macros` (and `proc-macro2-diagnostics` under them) left the tree,
and `tower` is no longer a direct dependency of the console (it stays in the tree through axum).

| darwin arm64, fat LTO | main before R5 | R5 |
|---|---|---|
| doze-kafka binary | 6,593,728 B | **5,945,008 B** (-648,720 B) |
| packages (`cargo xtask weight`) | 160 (R4's measurement) | **155** |
| idle | | 6,800 KB |

No limit moved (7,800,000 B, 161 packages): a person lowers them, with the first CI measurement.

**doze-aws with IAM, STS, the Query protocol and policy enforcement (2026-11-12, darwin/arm64, release, thin LTO): 5,097,200 B (4.86 MiB), 198 packages, idle 3,312 KB.** Over the peer bus (4,447,712 B, 194): +649 KB and +4 packages, in two steps. IAM and STS with the Query codec (4,963,664 B) cost +516 KB: the IAM model (180 operations) and the STS model, the form and XML codec, session signing (`hmac` was already in). Then the policy evaluator, the simulator, the authorizer and the per-service request descriptions cost +133 KB and no package (`aws-iam-policy`, `aws-peers` authz, and a small `authz.rs` in each service). The Linux byte limit became 7,000,000 B (macOS size times 1.3 plus 5% is 6,957,678); the package limit stays 203 and the idle limit 6 MiB. Idle did not move because nothing opens the IAM database until a request carries a key IAM could have issued: a caller with `test` or any other key IAM did not issue is the account root and is never looked up.

**Regions kept apart (2026-11-12, darwin/arm64, release): 5,114,720 B, 198 packages, idle unchanged.** +17 KB and no package over policy enforcement (`doze_runtime::Keyed`, the region check in `aws-auth`). The limits do not move.

**doze-aws with SNS (A8) (2026-11-12, darwin/arm64, release, thin LTO): 5,550,688 B (5.29 MiB), 201 packages, idle 3,328 KB.** +436 KB and +2 packages over regions kept apart (5,114,720 B, 198; the package count by `cargo tree` was 199 before SNS, so SNS adds the two, `aws-sns` and `aws-model-sns`). `sha2`, `tracing` and `aws-iam-policy` were already linked. Idle memory did not move: the SNS actor and its tables are made on the first request in a region. The limits stand (7,000,000 B, 203 packages): two packages of room.

**doze-aws with SNS and DynamoDB (2026-11-12, darwin/arm64, release, thin LTO): 6,253,904 B (5.96 MiB), 205 packages, idle 3,488 KB.** Measured alone over regions kept apart (5,114,720 B, 198): SNS +436 KB and +2 packages; DynamoDB +737 KB and +3 packages (`aws-dynamodb`, `aws-expr`, `aws-model-dynamodb`; no new third-party crate). The Linux limits became 8,600,000 B (macOS size times 1.3 plus 5% is 8,536,000) and 209 packages (205 plus 4). This is the first stage that moves the byte limit by more than a few hundred KB: at this rate the owner's 10 MB ceiling (9 MB CI default) is reached within two or three more services, so every later stage is measured against it before it is given room.

**doze-aws with SNS, DynamoDB and S3 (2026-11-12, darwin/arm64, release, thin LTO): 6,974,576 B (6.65 MiB), 209 packages, idle 3,632 KB.** S3 alone, measured by its stage: +722 KB and +4 packages (the REST-XML codec, the streaming path in the gateway, the S3 model tables; `bytes` is the only new dependency). The Linux limits became 8,800,000 B (macOS size times 1.2 plus 5%, the ratio doze-kafka's Linux build showed; the earlier times 1.3 would give 9.5 MB) and 213 packages. **This is 88% of the owner's 10 MB ceiling on the Linux scale, with Logs, Kinesis and CloudWatch (+1.2 MB measured alone), EventBridge, Lambda, Step Functions, API Gateway and CloudFormation still to come.** A size plan is needed before the next merge, not after.

**doze-aws on its own size-optimised profile (2026-11-13, darwin/arm64): 4,660,320 B (4.44 MiB), 209 packages, idle 3,520 KB.** The same code as the SNS, DynamoDB and S3 build (6,974,576 B under `release`) built with a new `[profile.release-aws]` (`opt-level = "s"`, fat LTO), which `cargo xtask weight` now uses for doze-aws; doze-kafka keeps `release`. That is 33% smaller (`opt-level = "z"` was 3,600,768 B, 48% smaller; not chosen, because only S3 transfer and one RSA key generation were timed). Measured speed: the 1 GiB S3 upload and download took 3.3 s and 0.4 s on all three builds, and the server's memory was the same or lower (peak 7.6 MiB against 8.6 MiB); RSA_4096 key generation is dominated by random prime search (0.17 to 0.67 s across runs of the same binary). The Linux limits became 5,900,000 B (macOS size times 1.2 plus 5%) and stay 213 packages and 6,144 KB. Chosen by the owner on 2026-11-13 so that the remaining stages (Logs, Kinesis and CloudWatch measured +1.2 MB under `release`, then EventBridge, Lambda, Step Functions, API Gateway and CloudFormation) fit under the 10 MB ceiling.

**doze-aws with Logs, Kinesis and CloudWatch (2026-11-13, darwin/arm64, release-aws profile): 5,371,872 B (5.12 MiB), 220 packages, idle 3,600 KB.** Over the 4,660,320 B / 209 packages of SNS, DynamoDB and S3 on the same profile: +711 KB and +11 packages (the three models’ tables, the three services, the CBOR codec and `flate2` with its pure-Rust backend: `flate2`, `miniz_oxide`, `adler2`, `crc32fast`, `simd-adler32`). The stage measured +1.2 MB alone under the `release` profile. Nothing runs until a request; the alarm timer is one task per region with a pending deadline. The Linux limits became 6,800,000 B (macOS size times 1.2 plus 5%) and 224 packages. The package count rose from 198 to 220 in one round of four stages: it is now the number that moves fastest, and each new third-party package must be named in its stage note.

**doze-aws after the Go-parity round (2026-11-13, darwin/arm64, release-aws): 5,438,064 B (5.19 MiB), 220 packages, idle 3,632 KB.** Over the 5,371,872 B of Logs, Kinesis and CloudWatch: +66 KB and no package. IAM `GetAccountAuthorizationDetails` and `AssumeRoot`, Kinesis resharding and account settings, and S3 Object Lock and policy status together cost 66 KB. The limits stand (6,800,000 B, 224 packages).

**doze-aws with EventBridge (2026-11-13, darwin/arm64, release-aws): 5,785,936 B (5.52 MiB), 224 packages, idle 3,728 KB.** Over the 5,438,064 B / 220 packages of the Go-parity round: +348 KB and +4 packages, all first party (`aws-eventbridge`, `aws-cron`, `aws-model-eventbridge`; the tool counts one more). Nothing runs until a request; the schedule timer is one task per region with a pending deadline. The Linux limits became 7,300,000 B (macOS size times 1.2 plus 5%) and 232 packages (the old limit of 224 was met exactly). Next come Lambda (with the REST-JSON codec) and Step Functions; every new third-party package must be named in its stage note.

**doze-aws with Lambda (2026-11-13, release-aws): 6,500,256 B (6.20 MiB) on darwin/arm64, 233 packages, idle 3,920 KB; 8,206,736 B on x86_64 Linux (musl).** Over EventBridge (5,785,936 B / 224): +714 KB and +9 packages, all first party (`aws-lambda`, and the REST-JSON codec in `aws-wire`). **The first real Linux measurement:** the same commit cross-built with `cargo build --profile release-aws -p doze-aws --target x86_64-unknown-linux-musl` is 1.26 times the macOS size; the 1.2 used since the first size limits was doze-kafka’s ratio, and a stage agent’s 1.45 was an estimate. The CI job builds glibc (dynamic), which is a little smaller than musl, so the musl figure is the safe side. The Linux limits became 8,600,000 B (the musl size plus 5%) and 240 packages. That is 86% of the owner’s 10 MB ceiling and well past his 9 MB CI default, with Step Functions, API Gateway and CloudFormation still to come. The next lever is `opt-level = "z"` on the `release-aws` profile, which measured 77% of the `"s"` size on 2026-11-13 (3.60 MB against 4.66 MB at that time); it is to be taken before the limit moves again. Candidates to trim after that: the embedded Node and Ruby runtime clients and the model tables of the refused operations.

**doze-aws at `opt-level = "z"` (2026-11-13, release-aws): 4,867,344 B (4.64 MiB) on darwin/arm64, 233 packages, idle 4,400 KB; 7,481,552 B on x86_64 Linux (musl).** The same code at `"s"` was 6,500,256 B, 233 packages and 3,920 KB idle on macOS and 8,206,736 B on Linux. `"z"` took 25% off macOS and only 9% off Linux: of the Linux binary, `.text` is 5.1 MB, `.rodata` 1.0 MB, `.eh_frame` 0.8 MB (plus 0.1 MB of index), `.rela.dyn` 0.17 MB. The Linux limits are 7,900,000 B (the musl size plus 5%) and 240 packages. Cost of `"z"`: server CPU 30 to 60% higher per request (0.2 to 0.7 ms), idle memory +0.4 MB, wall time unchanged; see the PLAN entry for the benchmark. Linux is now 1.54 times the macOS size, which is the ratio to plan with.

**doze-aws with every Go service (2026-11-13, release-aws): 7,444,224 B (7.10 MiB) on darwin/arm64, 258 packages, idle 5,344 KB; 11,764,560 B on x86_64 Linux (musl), 10,561,264 B with JSONata off.** Over the "z" base (4,867,344 B / 233 on macOS, 7,481,552 B on Linux): Step Functions, API Gateway and CloudFormation together add 2.58 MB on macOS and 4.28 MB on Linux (1.66 times). The owner raised doze-aws's ceiling to 20 MB the same day; the CI line is 12,400,000 B (musl plus 5%) and 264 packages. Cross-building now needs a C compiler and an ELF archiver for the target (JSONata's `psm`): a `clang --target=x86_64-unknown-linux-musl` wrapper as `CC_x86_64_unknown_linux_musl` and `llvm-ar` as `AR_x86_64_unknown_linux_musl`.


## Phase 11, the module face in the default build (2026-11-14, branch `p11-module`), release, darwin/arm64

`doze-kafka` gained the doze module face (feature `module`, on by default like the console): the module
SDK (`doze-module`, `doze-module-proto`, `doze-os`, `minicbor`, `sha2`, `hex`, `rustix`) and the client half of the Kafka
messages the module speaks to its own broker with.

| darwin arm64, fat LTO | without `module` | default build |
|---|---|---|
| doze-kafka binary | 6,011,568 B | **6,574,304 B** (+562,736 B, +9.4%) |
| packages (`cargo xtask weight`) | 158 | **171** (+13: the SDK's five crates, `minicbor`, `minicbor-derive`, `hex`, `sha2`, `const-oid`, `rustix`, `errno`, `bitflags`; `kafka-protocol` and `syn` counted again on new edges) |
| idle | | 7,152 KB (the module code does not run in a broker) |

`cargo bloat` puts about 250 KiB of text in the SDK (`doze_module` 120 KiB, `doze_module_proto` 82 KiB, `minicbor` 46 KiB); the rest
is the module code and the request encoders and response decoders it uses. The Linux limits became 8,400,000 B (the macOS size times
1.216, the Phase 7 ratio, plus 5%: 8,394,071) and 175 packages (171 plus 4); idle unchanged. Under the owner's 10 MB ceiling, but a
cost every standalone user pays for a face only doze uses: **owner's decision** (phase11.md, cutover readiness) whether the module
stays in the default build or moves behind a non-default feature that the release of `kafka-plugin` turns on (the lean broker would
then be 6.0 MB again, and the gate's test run would need that feature turned on to keep testing the module).

**Corrected the same day, merging with main:** CI had by then measured the default build before the module on ubuntu x86_64 at 8,174,048 B, so the
macOS-to-Linux ratio is 1.36 (8,174,048 / 6,011,568), not 1.216. With the module that is about 8.94 MB on ubuntu x86_64, about 0.6 MB under
the 10 MB ceiling; the limit is now 9,386,171 B (that plus 5%) and 174 packages until the next CI run measures it (`weight-limits.txt`).
The schema registry (Phase 10) must fit in what is left, or the module face moves behind a feature: the owner decides.
## Limits raised to the measured values (2026-11-14, owner decision)

Main's CI had been red on the weight jobs since the React console and the doze-aws A14 to A16 merges. The owner decided on 2026-11-14 to raise
the budgets to what CI measures on the ubuntu x86_64 runners. Byte and package limits are the measurement exactly (they are the same in every
run of one commit). Idle memory is not: one sample two or three seconds after start moved by up to 870 KB between runs of the same commit
(doze-aws: 8,612 and 9,484 KB). So the method changed with this entry:

- **Idle memory is the median of three fresh starts**, each with an empty data directory, read two (`cargo xtask weight`) or three (the
  `weight-lean` and `weight-tls` jobs) seconds after the server listens. All three samples are printed.
- **An idle limit is that median plus 5%**, rounded up to the KB, for the noise that is left. Byte and package limits get no headroom.

Measured in run 43572452563 (main plus PR #7's build fixes):

| job | measured | old limit | new limit |
|---|---|---|---|
| `weight`, doze-kafka binary | 8,174,048 B | 7,800,000 B | **8,174,048 B** |
| `weight`, doze-kafka idle | 9,428 / 9,296 / 9,280 KB, median 9,296 | 8,192 KB | **9,761 KB** |
| `weight`, doze-aws idle | 8,964 / 8,952 / 9,088 KB, median 8,964 | 6,144 KB | **9,413 KB** |
| `weight-lean` binary | 5,263,296 B | 5,200,000 B | **5,263,296 B** |
| `weight-lean` idle | 6,972 / 6,884 / 6,876 KB, median 6,884 | 8,192 KB | **7,229 KB** (lowered: same rule) |
| `weight-tls` binary | 9,279,000 B | 8,750,000 B | **9,279,000 B** |
| `weight-tls` idle | 10,080 / 10,104 / 10,280 KB, median 10,104 | 8,192 KB | **10,610 KB** |

Packages did not move (doze-kafka 155 of 161, doze-aws 259 of 264, lean 127 of 130, tls 166 of 173), nor did doze-aws bytes (11,641,952 of
12,400,000). The two byte limits the weight pass of 2026-11-13 had lowered (doze-kafka 7.8 MB, tls 8.75 MB) were crossed by later merges and
raised under the same decision; both stay under the owner's hard ceilings (kafka 10 MB, doze-aws 20 MB).

**Why idle grew** (issue #36, from the `weight` job of every main push since 2026-11-12): doze-aws went from about 5.2 MB to about 9 MB in two
steps. 128eab40 (doze-aws at `opt-level = "z"`) cost about 1.4 MB: a deliberate trade for a smaller binary, accepted. The A14 to A16 merges
(`04c500b4..e1ab82d4`: Step Functions, API Gateway, CloudFormation) cost about 1.5 MB more with no request made, which points at something
built at start; it stays open in #36 as a regression to fix. doze-kafka's default and TLS builds rose about 0.3 to 0.5 MB with the React
console merge (bc4db1ac); the lean build stayed flat.

## Phase 10, slice 10a: the schema registry (2026-11-14, branch `p10-registry`), release, darwin/arm64

The registry (Avro, every REST route, storage in `meta.redb`) on by default behind the `registry` feature. The libraries weighed for
it and not taken (apache-avro, protox with prost-reflect, jsonschema, boon) are in `phase10.md`, "Weight first".

| | main (2f1bb66) | 10a |
|---|---|---|
| doze-kafka binary | 6,011,568 B | **6,244,864 B** (+233,296 B; +413,984 B before the crate was built at `opt-level = "z"`) |
| packages (`cargo xtask weight`) | 155 | **156** (a repeated `cargo tree` line; no third-party package added) |
| idle | 6,960 KB | 7,184 KB (the registry listens on 127.0.0.1:8081) |
| with `--features tls` | | 7,039,920 B, 168 `cargo tree` lines |

No limit moved (7,800,000 B, 161 packages, 8,192 KB; TLS job 8,750,000 B and 173 lines). On the Linux estimate (darwin times 1.216)
the default build is about 7.59 MB (97% of its limit) and the TLS build about 8.56 MB (98%): 10b and 10c are to be measured against
that before they merge.

**10a on top of the module face (merged with main at Phase 11, 2026-11-14):** the default build 6,791,104 B on darwin arm64 (+216,800 B over
the module's 6,574,304 B), 171 packages, 7,248 KB idle. With `--features tls`: 7,586,144 B and 183 `cargo tree` lines.

**The ceiling, with CI's measured ratio (2026-11-14).** CI measured ubuntu x86_64 at 1.36 times darwin (8,174,048 B against
6,011,568 B), not the 1.216 used above. On that scale: the default build with the module face and 10a is about 9.24 MB, under main's
line of 9,386,171 B (which does not move) and 0.76 MB under the owner's 10 MB ceiling; 10a itself is about 0.29 MB of it. **The TLS
build does not fit:** 7,586,144 B times 1.36 is about 10.32 MB, over the 10 MB ceiling, and the module face alone already puts it at
about 10.0 MB (main's TLS line, 9,279,000 B and 173, was measured before the module; the module adds 13 packages). No limit was raised;
the CI TLS job will fail on main with or without the registry until the owner decides (leave the module or the registry out of the
`tls` release, or take a size lever such as `opt-level = "z"` on more of the tree).

## The TLS build over 10 MB: the owner raised its ceiling (2026-11-14)

With the module face (Phase 11) and the schema registry's foundation (Phase 10a), `--features tls` is 7,586,144 B on darwin arm64, about
10.32 MB on ubuntu x86_64 at CI's measured ratio of 1.36. Asked whether to make room (module face opt-in, no module or no registry in the
TLS build, or a higher ceiling), the owner chose to raise the ceiling. The `weight-tls` job's limit is now 10,833,014 B (that estimate
plus 5%) and 186 packages, until CI's next run on main measures it; Protobuf (10b) and JSON Schema (10c) will move it again, each with
its numbers. The default build's limit (9,386,171 B, 174 packages) is unchanged.

## One build: TLS in the default (2026-11-14, owner decision)

Asked whether to keep a separate TLS build "for a few MB", the owner chose one build, and raised the ceiling to 15 MB the same day. `tls` is
now a default feature of `doze-kafka`; `--no-default-features` (no console, registry, module or TLS) stays only as an internal check that the
broker core needs none of them. CI: the `weight-tls` size job is gone; its size and packages are the `weight` job's single line
(`xtask/weight-limits.txt`), and a `weight-tls-idle` job keeps the one thing it measured that the default job does not: idle memory with a
certificate loaded (10,610 KB). The single build, with the module face and the registry's Avro and JSON Schema, is 7,669,200 B on darwin
arm64, 183 packages, 7,472 KB idle; about 10.43 MB on ubuntu x86_64 at CI's 1.36. Limit 10,951,617 B, 186 packages, 9,996 KB, estimates
until CI measures them. Building from source needs a C compiler and an assembler (ring); release binaries are unaffected.

## One build: CI's measurements (2026-11-14)

Main's first CI run with the one build (TLS in the default, the registry with Avro, JSON Schema and Protobuf), run 43588988185 on PR #45,
replaces the estimates above, by the rule of "Limits raised to the measured values": bytes and packages exact, idle the median of three
plus 5%. Small, justified rises under the owner's delegation of 2026-11-14.

| job | measured | old limit | new limit |
|---|---|---|---|
| `weight`, doze-kafka binary | 10,634,592 B, 183 packages | 10,951,617 B, 186 (estimates) | **10,634,592 B, 183** |
| `weight`, doze-kafka idle | 10,488 / 10,048 / 10,576 KB, median 10,488 | 9,996 KB (estimate) | **11,013 KB** |
| `weight-lean` binary | 5,274,120 B | 5,263,296 B | **5,274,120 B** (+10,824 B: the module face's and registry's shared code reached the lean build) |
| `weight-tls-idle` | 10,932 / 10,916 / 10,936 KB, median 10,932 | 10,610 KB | **11,479 KB** |

doze-aws held (median 8,728 KB of 9,413) and the lean build's idle held (6,920 KB of 7,229). doze-kafka's idle has risen about 1.2 MB since
2026-11-12 (the console, then the registry on by default); that is in issue #36.

doze-aws, from the same PR's next run (43592223803, main with the aws-tls, aws-gaps and aws-correctness merges): 13,128,520 B and 274
packages, inside the 13,900,000 B / 280 lines its stage set; idle 9,964 / 10,036 / 10,024 KB, median 10,024 KB, so its idle line is
**10,526 KB** (was 9,413). That is +1.06 MB over the median of 8,964 KB measured before those merges; added to issue #36 beside the A14 to
A16 step. In the same run doze-kafka's idle median was 10,648 KB, inside its new 11,013 KB.


## Idle (2026-11-15, branch `fix-idle`), release, darwin/arm64 and the Linux aarch64 VM

What an idle broker does, before (main at 33ed4871) and after this pass, by the method of the idle audit of 2026-11-14 (its
`idle.sh`): the release binary on a fresh data directory, the console and the schema registry on, sampled at the start, half way
and the end. "Filled": a franz-go client made a compacted topic and a plain one (3 partitions each, `segment.bytes` 64 KiB) and wrote
30,000 records of 200 B to each, the broker was stopped and started again (so every partition is closed, as after a restart), and
it runs with `--retention-ms 86400000` (every topic has retention, as when `doze.hcl` sets `retention`) and
`--log-retention-check-interval 30s` (so the retention sweep runs inside the window; the default is 5 minutes). Context switches are
`top`'s CSW on macOS and the sum of the threads' `voluntary_ctxt_switches` on Linux (live threads only, so the "before" figures
with threads that came and went are low).

| | macOS before | macOS after | Linux before | Linux after |
|---|---|---|---|---|
| Empty, 120 s: context switches | 537 (4.5/s) | 28 (0.23/s) | 510 (4.3/s) | 26 (0.22/s) |
| Empty: CPU time over 120 s | 0 | 0 | 30 ms | 0 |
| Empty: threads, descriptors, RSS | 3, 18, 7.6 MB | 3, 18, 7.7 MB | 3, 14, 8.1 MB | 3, 14, 8.6 MB |
| Filled, 180 s: threads at 90 s and 180 s | 6, 6 | 3, 3 | 10, 6 | 3, 3 |
| Filled: descriptors at the end | 38 | 18 | 36 | 14 |
| Filled: RSS at 90 s, at the end | 10.9, 10.9 MB | 11.4, 7.3 MB | 10.0, 10.3 MB | 10.2, 10.2 MB |
| Filled: CPU time, first half and second half | 30 ms, 20 ms | 30 ms, 0 | 50 ms, 40 ms | 20 ms, 0 |
| Filled: context switches in the second half | 722 (8/s) | 23 (0.26/s) | not comparable (threads died) | 23 (0.26/s) |

What made the difference, item by item:
- **The transaction coordinator** looked every 500 ms whatever there was: those were nearly all of an idle broker's wake-ups. It now
  sleeps until the first timeout, idle-id expiry or retry, is woken when a change makes that sooner, and parks with no
  transactional id (`txn/alarm.rs`). The remaining 0.22 wake-ups a second are the cleaner's pass every 15 s (it reads the topic
  list; with no compacted topic it touches nothing) and the runtime's own timer wheel.
- **The cleaner** reopened every non-empty compacted partition every 15 s (replaying up to 16 MiB of producer history, planning,
  closing), which was the 3 to 5 to 3 thread churn and about 2 MB a topic. It now keeps each partition's verdict (not due, and the
  first time it could be: `compact::plan::next_due`) with the count of changes the partition's writer had made, and does not open
  or list a partition whose verdict still holds. After the first pass of a run nothing is opened until a write or that time.
- **The retention sweep** opened closed partitions and left them open until the 512 limit (the "before" descriptors and RSS). It
  now closes what it opened and keeps the same kind of verdict: an age bound takes the oldest segment first, so nothing can go
  before that segment outlives `retention.ms` (`PartitionLog::retention_due`); a size bound moves only with writes.
- **Sweeps and the blocking pool.** A sweep's directory listings and store reads went through `block_in_place`, which hands the
  worker's core to a thread started for it; the thread left behind lingers for the pool's 10 s keep-alive. They now go to
  `spawn_blocking` (`blocking::in_background`), which uses one pool thread for the whole pass and never swaps a worker. With the
  verdicts, an idle pass does no blocking work at all, so the pool stays empty: 3 threads throughout the filled run.
- **Partitions opened by traffic** are closed after five quiet minutes (`Config::partition_idle_close`; a fetch or request holding
  one keeps it), by a task that sleeps until the next is due and parks with none open; **the frame shelf** (up to 64 MiB of request
  buffers) is freed after a quiet minute by a server task parked on a bell while the shelf is empty.
- The RSS that stays after the first pass on Linux (10.2 MB against 8.6 MB empty) is glibc keeping the arena the first pass's history
  replay used; macOS gave it back within the window (7.3 MB). Nothing holds it: a `malloc_trim` after a pass would return it, and was
  not added (a glibc-only call, for 1.6 MB after a restart with compacted data; the CI idle limit is measured on an empty broker and
  is unchanged).

**Not changed, measured: the produce path's `block_in_place`.** Under a franz-go client writing 60,000 records to six partitions
(acks=all) the macOS broker ran 14 threads; twelve seconds after the load it was back to 4 (the keep-alive). That is the partition
writers' flushes handing their worker over; whether a dedicated flush thread or `spawn_blocking` does better under load is a
benchmark for the hot path, not this pass.

**Not changed: the committed-offset expiry sweep** (every 600 s by default: a hundredth of the 7-day retention, capped). Sleeping
to the earliest expiry would mean knowing, for every group, when its offsets begin to expire, which depends on whether the group has
members, when it emptied and its members' sessions, all of which change outside the store; one wake every ten minutes is 0.0017 a
second. It now reads the store on the blocking pool like the other sweeps.

**Not changed: the schema registry loads every schema at start.** Measured (release, in memory): 5,000 Avro schemas of 21 fields,
4.1 MB of records, open in 6.4 ms. Loading on first use would save that at start and the memory of the schemas for a registry never
used, at the cost of a corrupt record failing the first request instead of the start; at a local developer's scale (tens of
schemas) the start cost is under a millisecond, so it stays eager.

**The console recorder's ring** (2,000 rows, 1 MiB at most) keeps its rows however long the broker is idle: they are the history
the Live page shows. The comment that said "an idle ring holds nothing" now says it holds nothing only until the first request
(CON-307).

### A quiet consumer (2026-11-26), release, darwin/arm64

The idle figures above are a broker with no clients. The usual local state is different: an app is connected, its consumer group
waits for records, and now and then it writes some. An audit of that state, measured with kcat (librdkafka) and franz-go on
loopback:

| | Before | After |
|---|---|---|
| No clients, 120 s | 3 threads, 0.01 s CPU, no idle wake-ups | unchanged |
| One quiet consumer group, 60 s | 4 threads for good | 3 |
| An app at 5 records/s (acks=all) and its group, 40 s | 5 to 6 threads, 4,000 to 5,800 switches | 5 to 6 threads, 4,150 to 4,480 switches |
| Three apps at 200 records/s each, 40 s | 10 to 13 threads, 212,000 to 219,000 switches | 10 to 12 threads, 186,000 to 191,000 switches |
| 12 s after that load | 6 threads | 3 threads |

What changed:
- **A fetch with nothing to read runs where it is.** Each fetch round went through `block_in_place`, even when every partition was at
  its end and the round touched no file. A quiet consumer fetches twice a second (Java's `fetch.max.wait.ms` is 500 ms), so a
  blocking thread was woken for nothing every half second, and its 10 s keep-alive never ran out. A round whose partitions are all
  at their end, or refused, now runs on the worker (`handlers/fetch.rs`, now `in_memory`: "Hand-offs on the hot path" below).
- **A small produce batch is checked where it is.** The check is CPU work only (a CRC, a walk of the records, a re-encoding only
  where the codec changes). Batches of 16 KiB or less, the usual size from an app, no longer hand the worker over
  (`handlers/produce.rs`, `CHECKED_HERE`). The partition writer's own hand-off stays: a write into the page cache can stall while
  the kernel throttles dirty pages, and a flush always blocks.
- **An offset committed again unchanged is not written again** for a minute, or a tenth of `--offsets-retention` when that is
  shorter (`MetaStore::commit_offsets_unless_held`). Java's consumer commits every position it holds every five seconds whether it
  moved or not, and each commit was a flush of the metadata database (`F_FULLFSYNC` on macOS). So a quiet Java app cost one full
  flush every five seconds; now it is one a minute. The stored commit time lags by up to that minute, which is how much sooner such
  an offset can expire and how stale the console's "committed" time can be. librdkafka already skips unchanged commits (a quiet kcat
group wrote nothing to the database in 60 s).
- **Console tails stop in a hidden tab.** The Live tail and a topic's Messages tail kept their stream open in a background tab,
  and the broker kept reading for them once a pace; the Messages tail's reads also kept its partitions open past their 5-minute
  idle close. Both now close the stream while the tab is hidden and go on from where they were when it is seen again (the Tail page
  already did).

**Not changed, measured: the cleaner's look every 15 s** with no compacted topic: it reads the topic list in memory and touches
nothing (0.07 wake-ups a second). Parking it would also change the console's "last looked" time.

**Not changed: blocking-thread limits.** The runtime keeps tokio's defaults (at most 512 blocking threads, 10 s keep-alive). The
most measured under load is 13 threads; a cap would only matter in a stall, and the keep-alive is what lets a burst reuse its
threads.

### A flush per produce on macOS (2026-11-26, the owner's call)

std's `sync_data` and `sync_all` are `fcntl(F_FULLFSYNC)` on Apple platforms: the drive empties its write cache before the call
returns. That takes milliseconds and slows every other program's writes meanwhile. doze-kafka flushes once per group of acks=all
produces (Java producers send acks=all by default), once per partition every `--fsync-interval` for acks=1, and once per
metadata commit, so a busy app asked for a full flush many times a second. PLAN.md had chosen `F_FULLFSYNC` to match Go.

doze-kafka now calls `doze_fs::fs::full_flush(false)` at start, and its flushes on macOS are `fsync(2)` (through rustix: no
`unsafe`). What is flushed survives a crash of the broker and of macOS; only a power cut can lose what the drive had not yet
written from its cache. `kill -9`, the usual crash in development, never lost anything either way. Linux is unchanged (its `fsync`
is already the whole flush), and so is every other user of `doze-fs` (doze-aws, doze's own store): the default stays `true`.

Measured (release, darwin/arm64, loopback, franz-go, two runs each):

| | `F_FULLFSYNC` | `fsync(2)` |
|---|---|---|
| 200k × 1000 B, acks=all, one producer | 161k to 173k records/s, broker CPU 0.14 to 0.16 s | 1.68M to 2.14M records/s, 0.08 to 0.09 s |
| An app at 100 records/s (acks=all) and its group, 20 s | broker CPU 0.42 to 0.43 s | 0.38 to 0.39 s |

acks=all is now about as fast as acks=1 (1.25M to 1.68M records/s on the same machine and load), since the flush no longer waits
on the drive's cache.

### Hand-offs on the hot path (2026-11-27)

The owner asked for a deep look at how doze-kafka uses compute: threads, the runtime, pools, system calls. Three reviews
read the kafka crates (runtime and threads; memory and copies; system calls and I/O), and the broker was profiled with
macOS `sample` under an app-like load. The broker's own code was almost never on the CPU: in the samples taken while it
worked, 82% of its time was `pwrite`, `fsync`, `pread` and the socket's reads and writes, and the rest of its threads
waited. What was left to take out was hand-offs, system calls and allocations, not code to speed up.

What was already right, and stays: one runtime with two workers, and no thread started anywhere else. Bounded tasks: one per
connection, one writer per open partition (at most 512, closed after five quiet minutes, no timer while idle). Chores
that park while there is nothing to do. Two copies of a record each way, which is the floor for buffered I/O. Requests
decoded without a copy. Indexes kept on disk. A fetch at the end of the log that does no I/O.

What changed:
- **A partition's writer no longer swaps a worker out.** Every group of appends went through `block_in_place`, which moves
  the worker's other tasks to a new thread and leaves a blocking thread behind for the keep-alive. A small group (at most
  64 KiB, nothing to flush, no roll, no history to read first) is now written on the writer's own task: it is a write into
  the page cache. Everything else (a flush, a roll, a bigger group, the chores, the close) moves the writer's state to the
  blocking pool and back (`blocking::with_moved`), so the pool's threads are reused and no worker is ever swapped.
  256 KiB was tried first: on a busy machine a 1 KB-record bulk load then fell in two rounds of five, which fits two
  writers stalled in the page cache holding both workers; 64 KiB keeps an app's batches inline and sends a bulk
  producer's to the pool.
- **A fetch that reads recent records runs where it is.** A consumer that keeps up asks for where its own last read ended,
  or (caught up, woken by an append) where that append began. Each segment now remembers both (two words, each an offset
  and a position packed together, `SegmentView::hinted`), so such a read finds its place with no index lookup. The index
  search was one small `pread` per step of a binary search, up to 16 a partition a fetch. Such a read is of bytes written
  moments ago, so it is a copy out of the page cache. A round whose reads are all like that, at most 256 KiB in all, runs
  on the worker (`handlers/fetch.rs`, `in_memory`). A hint that does not hold a batch is checked and dropped for the index.
- **Metadata is answered where it is.** It is all in memory, and it was still wrapped in `block_in_place`, left over from
  when Metadata created topics inline.
- **The schema registry answers reads on its worker.** Every request went to `spawn_blocking`. A GET or HEAD with no
  password to check is answered from memory; writes and sign-ins (a password hash is slow on purpose) still go to the pool.
- **acks=all is answered once written**, as Kafka answers it on one broker (the owner's call, 2026-11-27). It is flushed by
  `--fsync-interval` like acks=1; `--fsync-on-ack` brings back the flush before the answer. A crash of the broker loses
  nothing either way. Transaction markers are still flushed before they are answered.
- **The active segment's index is flushed by the roll and the close, not by every flush.** Recovery never trusts it
  after a stop that did not vouch for the log, and a stop that vouches flushed it (storage.md S9, S13).
- **A batch is one write.** Its header and body went out as two `pwrite`s; now it is one `pwritev` through rustix
  (`FsFile::write_all_vectored_at`), the header and the body still held apart and not copied. The lean build on Linux has
  no rustix, and writes the two parts in turn.
- **A fetch's large reads use the buffer pool.** A read of 64 KiB or more took a new zeroed buffer (up to a megabyte a
  partition), freed after the answer went out. The pool that keeps big request frames (`kafka_storage::pool`, moved from
  kafka-server) now keeps these too. A buffer taken back is not zeroed again, and it is cut to what the read filled, so
  nothing it held before is handed on. A read's first ask stays in the size class `max_bytes` needs.
- **The connection's read buffer keeps room.** Frames are split off its front, so its spare room wore down and a request
  could take two reads; room is made again before a read.
- **The runtime's blocking pool is small and quick to shrink:** at most 64 threads (tokio's default is 512) and 5 s of
  keep-alive (10 s), now that the hot path does not use it.

Measured on darwin/arm64, release, franz-go and kcat on loopback, 0.2.4 against this change, two runs each, on a machine
other sessions were building on (load average 11 to 22):

| | 0.2.4 | After |
|---|---|---|
| Three apps at 200 records/s (acks=all) with their groups, 40 s: context switches | 112k, 123k | 55k, 51k |
| the same: broker CPU | 3.63 s, 3.63 s | 2.17 s, 1.86 s |
| the same: threads at most | 14, 9 | 10, 7 |
| An app at 5 records/s and its group, 40 s: context switches | 3,391, 3,744 | 2,457, 2,471 |
| the same: threads at most | 6, 6 | 5, 5 |
| Bulk produce and consume (1.1 GB): resident memory at the peak | 33 to 38 MB | 28 to 31 MB |
| Idle, and a quiet consumer group | 3 threads, no CPU | the same |

Bulk throughput did not settle on that machine: five rounds of each build alternating gave the old one 106k to 1.08M
records/s for 1 KB records and the new one 270k to 1.13M. Total broker CPU per round was the same within noise (0.24 to
0.36 s against 0.31 to 0.37 s). It is to be measured again on a quiet machine.

**Considered and left as they are:**
- **sendfile for fetch**, which would save a copy for plaintext connections. On macOS it needs libc and `unsafe`, it
  cannot work with TLS, and it means a second write path. The owner agreed.
- **Retiring a consumer group's task once it has been empty for a while.** Kafka keeps an empty group's state (its
  generation) until its offsets expire. Rebuilding the group from its record would reset that, which is visible, for a few
  KB a group.
- **Building a fetch's watchers only when it is about to wait.** A produce between the read and the watch would be
  missed, so the read would have to be done twice; that costs what it saves.
- **One flusher thread for every partition.** With acks=all answered once written, flushes are the timer's: at most two a
  second for each partition with something to flush. The blocking pool's reused threads do that.
- **The 1 ms wait loop in partition reconfigure** runs only when a topic's config changes while one of its partitions
  is being opened.
- **The console's recorder allocations, and offset commits sharing one flush**, are separate changes.

## One build: CI's measurements (2026-11-14)

Main's first CI run with the one build (TLS in the default, the registry with Avro, JSON Schema and Protobuf), run 43588988185 on PR #45,
replaces the estimates above, by the rule of "Limits raised to the measured values": bytes and packages exact, idle the median of three
plus 5%. Small, justified rises under the owner's delegation of 2026-11-14.

| job | measured | old limit | new limit |
|---|---|---|---|
| `doze`, darwin/arm64, `release` | 9 MB (ceiling 10) | about 3.8 MB | 4,592,176 B (+0.79 MB) |
| `doze`, Linux aarch64 (Lima VM), `release` | 9 MB | not measured | 4,986,168 B, 185 packages |
| `doze-app`, darwin/arm64, `release-app` | 16 MB | 15,137,792 B | 15,654,752 B (+517 KB) |
| `doze-app` packages (CI's count) | was 640, now 650 | 631 | 640 |

New packages: `doze-doctor`, `tun-rs`, `nix`, `route_manager`, `getifaddrs`, `ipnet`, `memoffset` (the network
daemon), `privesc` (UAC on Windows; on macOS and Linux the system's prompt is `doze-os`'s). The app's package line
moves to 650: the measured 640 plus the room the C1 line had. **The app's byte room is now 345 KB under 16 MB**: the
next core crates that join the CLI (the daemon, the engine, config) will not fit in the app without the lever §6.3 names
(one HTTP and TLS stack for the registry client and the front door; ureq + rustls-native-certs is the obvious
duplicate) or a size profile change; this has to be decided before D1 joins the CLI. CI now holds `doze` to 9 MB and
200 packages (the `weight` job).

**Data control (2026-11-15: the Data page, `doze-kafka data`, Empty and Erase).** Measured on darwin arm64 against main at 3636c3d2 built the same day: the
default build 8,001,424 to 8,167,424 B (+166,000 B), times 1.3747 is 11,227,858 B on ubuntu x86_64, under its 11,549,536 B line; the lean
build 4,099,056 to 4,198,448 B (+99,392 B), so its CI line rises by that times 1.3747, 5,274,120 to **5,410,754 B**, an estimate until CI
measures it. No new package in either build (143 unique names before and after in the default, 125 in the lean on Linux): the default
tree's package line goes 184 to 186 for two repeat entries (`doze-fs (*)`, `rustix (*)`), as in the registry's `kafka-registry (*)`
before. statvfs (rustix) is behind doze-fs's `space` feature, which only kafka-console turns on, so the lean build and doze-aws do not
carry it. Idle 7,952 KB on darwin (nothing new runs: the usage is walked when a page asks).

doze-aws held (median 8,728 KB of 9,413) and the lean build's idle held (6,920 KB of 7,229). doze-kafka's idle has risen about 1.2 MB since
2026-11-12 (the console, then the registry on by default); that is in issue #36.

**`weight-tls-idle` after the efficiency pass (2026-11-15).** Line not moved: main's idle with TLS rose from about 10,820 KB to about
11,300 KB at 3636c3d2, and the 11,479 KB line was measured before that. Bisected on aarch64 Linux: +268 KB, mostly 086e4b28 (`fix-correct`,
+132) and 0ee5cf74 (`fix-idle`, +68). Numbers and runs are in ci-health.md ("ci-flakes-2"); for the kafka session to explain or take back.

doze-aws, from the same PR's next run (43592223803, main with the aws-tls, aws-gaps and aws-correctness merges): 13,128,520 B and 274
packages, inside the 13,900,000 B / 280 lines its stage set; idle 9,964 / 10,036 / 10,024 KB, median 10,024 KB, so its idle line is
**10,526 KB** (was 9,413). That is +1.06 MB over the median of 8,964 KB measured before those merges; added to issue #36 beside the A14 to
A16 step. In the same run doze-kafka's idle median was 10,648 KB, inside its new 11,013 KB.

## The lean line after the efficiency pass (2026-11-15)

Main's runs on 3636c3d2 (43665814939) and 1f182947 (43696911937) measured the lean build (`weight-lean`) at **5,450,072 B**, over the exact
5,274,120 B line: +175,952 B (+3.3%), packages unchanged (125), idle 6,904 and 7,008 KB (inside 7,229). The kafka session's 6985735d moved
the default build's line for the same work and left the lean line where it was.

Bisected by cross-building the lean binary for x86_64 Linux on darwin (zig as the linker; 5,300,368 B where CI has 5,274,120, so the
steps, not the absolute number, are what count) over the first-parent merges of the kafka session:

| commit | what | x86_64 lean | step |
|---|---|---|---|
| 33ed4871 | before the pass (same as 987233f8, the aws side CI measured at 5,274,120) | 5,300,368 B | |
| 086e4b28 | `fix-correct` merged | 5,326,856 B | +26,488 |
| 0ee5cf74 | `fix-idle` merged | 5,407,360 B | +80,504 |
| 07c07a88 | `fix-idiom` merged | 5,476,976 B | +69,616 |
| 3636c3d2 | the rest (interop docs, Metadata v12 by id) | 5,477,440 B | +464 |

Darwin arm64 shows the same rise (3,950,064 to 4,082,544 B, +3.4%). By symbol (unstripped x86_64 builds, `llvm-nm --size-sort`), +156,842 B
of code: `Response::compute_size` and the per-message `compute_size` methods (+37 KB and about +10 KB more; 445920b2 sizes a response's
buffer up front instead of growing it by doubling), the idle chores' own tasks (the partition closer, the log sweeper, the transaction alarm,
the offsets sweep on the blocking pool, the frame shelf's trim: about +35 KB of task and future code, fb8791ad, fea62b9f, 8fbc537c) and
the group registry as a plain table (0d432949: `Groups::put` +12 KB against `Groups::ask` -15 KB). Every item is a deliberate change
with its reason in the kafka docs; no new package and nothing unexpected, so this is a small, explained rise and the line follows it:
**5,450,072 B**, exact, as before.

## Data control reaches main (2026-11-15)

The aws session's data-control merge (78ba6190, pushed to main) moved two lines in run 43703449990:

- **doze-aws idle: 10,548 KB** (samples 10,492, 10,692, 10,548) over the 10,526 KB line; the six runs before had medians of 9,820 to 10,140 KB.
  Bytes rose 511,112 B to 13,669,488 B (inside 13,900,000), packages 274. An A/B on aarch64 Linux (binaries cross-built on darwin with zig,
  run in the Lima VM, 7 interleaved samples each): 8,184 KB before (727d8c3f), 8,596 KB after (dae5512c), 8,384 KB after with the start-time
  size check left out. So about 210 KB is `mention_size` (run.rs, 9346ebbc), which walks the data directory on a one-shot OS thread: glibc keeps
  the thread's arena and cached stack after it ends. The other 200 KB comes with the new code (the binary is 346 KB larger on aarch64). The line
  is the median plus 5%, **11,075 KB**. The thread's share is avoidable (the walk could run before the runtime's threads start, or on a thread
  that already exists) and is listed for the aws session in ci-health.md.
- **weight-lean: 5,450,504 B** (+432 B; +368 B on the x86_64 cross-build). The only lean-tree crates the merge touched are doze-store and
  doze-runtime; `Store` now keeps its file's path (d39dd0cd), and kafka-meta opens a `Store`. Kafka never calls `Db::close`, so the closing
  compaction (58834909) does not run in the broker. The line follows: **5,450,504 B**.

## The log filter without regex, and Fetch records written without a copy (2026-11-15), release, darwin/arm64

Two efficiency changes the owner approved. Each measured on its own tree, `cargo build --release -p doze-kafka`, packages counted as `cargo xtask weight` counts them:

| tree | binary | packages |
|---|---|---|
| main (3636c3d2) | 8,001,408 B | 184 |
| Fetch records written without a copy | 8,001,440 B (+32) | 184 |
| and the log filter without regex | **7,784,992 B** (-216,448) | **180** |

`cargo xtask weight doze-kafka` on the last: 7,784,992 B, 180 packages, idle 7,584 KB (samples 7,584, 7,552, 7,664). The limit moves down
(`xtask/weight-limits.txt`): times CI's 1.3747 is 10,702,029 B, plus 5% = 11,237,130 B; packages 180.

**The log filter** (`crates/doze-kafka/src/logging.rs`). `tracing_subscriber::filter::Targets` instead of `EnvFilter`, so the `env-filter`
feature is off and `regex`, `regex-automata`, `regex-syntax` and `matchers` leave doze-kafka's tree (`cargo tree -p doze-kafka -e normal -i regex`
finds no such package). `RUST_LOG` and `--log-level` take what they took before in practice: a level, or a comma-separated list of levels and
`target=level` pairs (a bare target is every level of it). Span and field directives (`target[span{field=value}]=level`) are refused at start,
exit 2, with one line naming the source and what is supported; a misspelt level is refused too (`EnvFilter` dropped it silently), and an empty
`RUST_LOG` counts as unset. `regex-lite` stays (kafka-broker's own use). doze-aws keeps `EnvFilter` in its own `run.rs`: its setup is not shared.

**Fetch records** (`crates/kafka-wire/src/response/fetch.rs`, `frame.rs`). A Fetch reply was encoded into one buffer, so every record byte read
from the log was copied into it before the write. Now the envelope is written into one buffer and each partition's records (4 KiB and up) stay
in the `Bytes` the log read them into; the server writes the pieces with one vectored write (TCP and rustls both gather) and flushes. Size:
+32 B. Memory: `examples/fetch_frame` (Fetch v12, median of 9, loopback socket drained by a thread):

| response | allocated by the encode, before | after | encode + write, before | after |
|---|---|---|---|---|
| 1 MiB, 1 partition | 1,048,642 B | 234 B | 0.292 ms | 0.269 ms |
| 50 MiB, 1 partition | 52,428,867 B | 235 B | 5.849 ms | 4.932 ms |
| 50 MiB, 16 partitions | 52,429,467 B | 2,627 B | 5.705 ms | 4.906 ms |

End to end (the release binaries of main and of the Fetch change, `/usr/bin/time -l`, kcat producing one or fifty 1 MB messages to one
partition and consuming them with the fetch limits at 64 MiB, three runs each): one message, peak RSS 10.6 MB to 9.5 MB; fifty, peak RSS
108.6 MB to 58.6 MB (peak footprint 104.2 to 54.1 MB) and the consume 184.8 to 188.3 ms to 169.5 to 175.6 ms (kcat's start included).

## Share groups (KIP-932, 2026-11-15), release, darwin/arm64

Measured back to back with `cargo xtask weight doze-kafka`: the tree before share groups (kafka-next with KIP-890, c64f4b76e) and the tree
with them.

| | bytes | packages | idle (median of three) |
|---|---|---|---|
| before | 7,984,176 B | 182 | 7,840 KB (7,856, 7,824, 7,840) |
| with share groups | 8,431,392 B (+447,216 B, +5.6%) | 182 | 7,968 KB (7,968, 7,968, 7,984), +128 KB |

No package is added. The bytes are code: the seven APIs' messages, whose generated codecs are linked now that something uses them; their
handlers; the share-partition (acquisition, acknowledgement, locks, the start), the share sessions, the lock task and the group configs; the
recorder's summaries and the console's share views. The embedded console assets grew 10 KB. At rest a broker holds an empty map, an empty
session cache and one task waiting on an alarm no one has set: nothing wakes until a lock is held (`tests/idle_upkeep.rs`); the idle rise is
presumably the larger binary's pages (not split into file-backed and anonymous in the VM, as the idle line above was). The line (xtask/weight-limits.txt) moves to 8,431,392 B times CI's 1.3747 plus 5%, 12,170,166 B, under the 15 MB
ceiling, and its idle to CI's 11,132 KB times the measured rise plus 5%, 11,880 KB, until CI measures the tree.

## The broker's debt cleared (2026-11-18, branch kafka-debt-broker)
darwin arm64, release, default features: **9,110,048 B** (+16,560 B, +0.18% over streams groups' 9,093,488 B), **182 packages** (none added).
The bytes are SaslHandshake v0 and the raw-token path (SEC-401), the v0 codecs vendor patch 5 restores (ACLs, DescribeLogDirs,
OffsetForLeaderEpoch), the PREFIXED index (SEC-400), the authorizer's three broker configs (SEC-402) and the long CLUSTER_AUTHORIZATION_FAILED
text (SEC-404). The size line moves to 9,110,048 x 1.3747 + 5% = 13,149,762 B until CI measures it (ceiling 15 MB); idle is unchanged (nothing new
runs while idle; three starts read 4,848, 6,912 and 4,768 KB with a 6 s settle). `cargo xtask weight` now looks for the binary under
`CARGO_TARGET_DIR` when it is set.

## Core M3 landed on main (2026-11-21)

Re-applied on main, with the take-over of a Go module's data (`module/godata`, both modules). That adds one package to each
binary: `doze-bolt`, a read-only bbolt reader of about 300 lines with no dependencies. The package lines move to **293** for
doze-aws (280 on main, +12 for the module SDK as CI counted on 2026-11-15, +1) and **183** for doze-kafka (+1). The kafka
face's other new code (the importer, `serde` and `serde_json`, already in its tree) runs only in `kafka-plugin`'s provision.

## The lean idle line and runner noise (2026-11-22)

`weight-lean` failed #110's run 44946494610 at 7,832 KB idle (samples 7,744, 7,900, 7,832) against the 7,749 KB line, with a lean
binary byte for byte the same as green runs that idled at 7,412 KB. Over the 35 CI runs of that binary (7,104,784 B, 121 packages)
the idle medians run from 7,104 to 7,832 KB (median 7,404 KB) and single samples from 7,040 to 7,900 KB: nothing in the code moves,
the runner does (issue #36 saw the same). A line of a measurement plus 5% sits inside that noise and knocks PRs out of the queue.
The line is now the median plus 5% plus the run-to-run spread of the medians: 7,404 x 1.05 + 728 = **8,502 KB**. A real rise still
shows: the next lean idle line moves only with a measured median over several runs, and the spread is added again.

## Offset commits share a flush (2026-11-27)

Each OffsetCommit that changed something used to be its own durable redb commit: one transaction and one flush, one at a
time behind the metadata store's write lock. Now commits that arrive together, from any groups and connections, share one
transaction and one flush (`kafka-meta/src/store/together.rs`): the first caller to find nobody writing writes everything
queued by then, and each caller answers only once that flush is done. A flush that fails fails every commit it held. No
thread is started for it, and a commit that arrives alone is written at once, as before. The OffsetCommit v0 path,
EndTxn's offsets and share-partition states go the same way, and a commit whose offsets are all unchanged still writes
nothing. On the simulated disk, eight groups committing at once make the flushes of one commit
(`together::tests::commits_from_different_groups_that_arrive_together_share_one_flush_*`). Against a release broker on
loopback (darwin/arm64), eight franz-go clients, each in its own group, committed a moving offset (OffsetCommit v8) as fast
as they could for 15 s. Before: 5,758 to 6,115 commits/s over three runs (a first run, cold, made 3,154), and the broker
used about 150 µs of CPU per commit. After: 11,019 to 13,367 commits/s over four runs, about 105 µs of CPU per commit. More
CPU in all (about 20 s against 12 to 14 s in 15 s), because it served twice the commits.

## The recorder's allocations (2026-11-27)

The console's recorder runs on every Kafka request while the console is on, which is the default. `cargo test -p kafka-console
--test recorder_allocations -- --ignored --nocapture` plays 100,000 synthetic requests through it as the server does (produces
and fetches on eight connections, two topics of twelve partitions each, the fetches naming their topics by id, a Metadata
answer every hundred) and counts allocations with a counting allocator in that test binary only. Before: **60.44** allocations
per request (6,044,097, 274 MB allocated). After: **8.92** (892,123, 157 MB). What went: a `String` and a clipped copy of the
topic name for every partition result, including the results past the 16 a row keeps (the cap is now checked first, and a
kept result shares the request's clipped name, an `Arc<str>`); a topic id written out as a `String` for every topic of every
Metadata answer, even when the recorder already knew it (it is now written on the stack and looked up first); and the boxed
facts and the list of timings of a repeat that then folded into an earlier row (the fold key is now computed from the
facts, and a repeat is merged before any row is built). The lists of topics, partitions and results are sized once. What is
left is the request's own facts (its topics, partitions and results, and the `Pending` box the server hands back) and, for a
request that is not a repeat, its row. The recorder still takes its lock twice per request: `begin` needs the connection's
`Who`, and `end` is not given the client id, so one acquisition would cost a copy of the client id per request instead. The
answer is now summarised before `end` takes the lock, so the lock is held only for the topic-name table, the connection and
the ring.

## The repository split: doze-kafka's package line 142 → 143 (2026-12-06, #222)

The DNS-rebinding guard on the consoles' Host header (`kafka_auth::hostguard`, std only) moved to a crate of its own,
`doze-hostguard`, in the module SDK, so the aws console no longer links all of kafka-auth for it. doze-kafka links the same
code as before, now as one more package: CI counts 143 (bytes 13,849,504 B and idle 11,264 KB, both unchanged within noise).
The lean build does not link it (105 packages). The line moves by that one package and nothing else.


## Files named for what they hold (2026-12-13)

The console's shared pieces that lived in `web/src/pages/r4/bits.tsx` moved to files named for what they are
(`components/app/call-box.tsx`, `section-head.tsx`, `fact.tsx`, `path-value.tsx`, `lib/hooks.ts`), so the bundle has a
few more, smaller chunks: the committed `web-dist` grew from 2,380,564 to 2,382,720 bytes across its files (+2,156 B, 162
to 168 files), the price of a chunk's header and import list each. No code was added or removed, no package changed,
and nothing new runs at idle. The weight lines do not move.

## The broker's lifecycle fixes (2026-12-13)

The clean-up's state fixes (topic creation window, partition config rounds, the stop order, the group's commit permit, the
share-partition copy, converge's IncrementalAlterConfigs) measured on darwin arm64 against `main` the same hour:
doze-kafka 9,956,480 → 10,022,640 B (+66,160 B; `__text` 8,181,020 → 8,234,272, +53,252 B), packages 142 → 142, idle
7,312 → 7,328 KB (medians of three; noise). kafka-broker now names `tokio-util` (feature `rt`, for `TaskTracker` and
`CancellationToken`), which the binary already linked through kafka-server, so no package is added. The bytes are the new
code: the background-task handle, the registry's stop and catch-up, the permit, and the config client's two request
shapes. Nothing new runs at idle: the background tasks are the seven that ran before, now stoppable. The weight lines do
not move.

## One owner per fact (2026-12-13)

kafka-registry now depends on kafka-wire, for the one wall-clock reading (`TimestampMs::now()`), and kafka-wire gained
the optional `serde`, `ts` and `client` features and the lag, isolation and murmur2 code that moved into it from the
console and the module. Measured on darwin arm64 against `main` the same hour: doze-kafka 10,022,640 → 10,022,608 B
(−32 B; `__text` 8,234,272 → 8,234,268), packages 142 → 142, idle 7,392 → 7,216 KB (medians of three; noise). The
binary already linked kafka-wire, so the new edge adds no package; the moved code replaces copies rather than adding to
them. The weight lines do not move.

## The console's layout (2026-12-14)

kafka-console's modules moved into folders by concept, the modules nothing outside needs became private (the dead code
that showed was deleted), and the market world the tests answer from moved out of `src/` into `crates/kafka-console/market`
behind the page traits, built only for tests (feature `market`, the old `examples`). The handlers are generic over the
source; `start_on`, the binary's entry, takes a `Live` so that the console is built in kafka-console at `opt-level = "z"`
and not in doze-kafka at 3 (built generically from the binary it was +554,432 B; behind `Box<dyn Source>` +149,760 B).
Measured on darwin arm64 against `main` the same hour: doze-kafka 10,022,608 → 10,022,624 B (+16 B; `__text` 8,234,268 →
8,234,652), packages 142 → 142, idle 7,184 → 7,232 KB (medians of three; noise). The release binary already carried no
fixture code, so it does not shrink. The weight lines do not move.

## The code audit's fixes (2026-12-23, #22)

The fixes from the code audit of 2026-12-22 add behaviour, not only corrections: a group that had members when the broker
stopped comes back from its record, a share-partition's start is stored at the last disconnect and at a clean stop, an idle
share fetch is answered without a round of work, and a prepare that failed part way is finished without a second marker.
Measured by CI on ubuntu x86_64: doze-kafka 14,012,000 → 14,082,936 B (+70,936 B, 0.5%), packages 143 → 143, idle 10,732 KB
(median of three; main the same week read 10,748 to 10,972 KB). In the doze-ubuntu VM (aarch64): 11,412,632 B, 8,812 KB idle.
The old byte line, 14,060,674 B, was 22,262 B short, so it moves to 14,224,000 B (the measurement plus about 1%); the owner's
ceiling for this binary is 15 MB. The package and idle lines do not move.
