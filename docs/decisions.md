# Decisions

Choices in the code that look odd until you know the reason. The measurements were made on an Apple M5 Max, so take the
ratios seriously and the absolute numbers less so.

## `acks=all` is answered before the flush

A single Kafka broker does the same, and Java producers ask for `acks=all` by default, so a flush for every answer would
slow down nearly everybody. With Kafka's own performance tool, one producer wrote two to three times as fast without it.
`--fsync-on-ack` is there for whoever wants the guarantee. Transaction markers are the exception: they are always
flushed first, because a commit must not be half forgotten.

## A flush on macOS is `fsync`, not `F_FULLFSYNC`

On macOS, Rust's `sync_all` makes the drive empty its cache. That takes milliseconds, and every other program's writes
wait for it, so the whole machine would feel slower. The price of plain `fsync` is that a power cut can lose what was in
that cache. On Linux `fsync` is already the full flush.

That is a fair price for the newest records and not for old ones, and a drive writes its cache in any order. So whatever
replaces something or vouches for it is flushed with `F_BARRIERFSYNC`, which has the drive write down what came before
ahead of what comes after: the metadata database, a compacted segment before it takes the old one's place, the note of a
clean stop, the recorded start of a log. A power cut can still lose the last of those writes, but whole. On an M-series
Mac the barrier takes 0.3 ms, where `fsync` takes 0.02 and `F_FULLFSYNC` 4. Producing is as fast as it was; one group
commits its offsets about 2,700 times a second where it managed 6,000.

## Offsets and transactions are in a database

Kafka keeps them in topics so they are replicated like everything else. Here nothing is replicated, and a topic would
need its own compaction, its own loading at start, and a way to change two things at once.
[redb](https://github.com/cberner/redb) does the last in one flush, adds about 600 KB to the program and starts no
threads of its own.

## Commits share a flush

With a flush for each commit, eight consumer groups committing at the same moment wait for eight flushes in a row, and
manage about 6,000 commits a second between them. So commits that arrive while one is being written go together in the
next, and the eight groups manage over 11,000 (on macOS some 3,000 since the barrier above). The same goes for share-group state. An offset that is committed again
without having moved is written at most once a minute, since Java's consumer commits every five seconds whether it moved
or not.

## Small work stays on its thread

The usual advice for an async program is to send every file operation to another thread. That would wake a thread twice
a second for each quiet consumer and keep it alive for good. So a write of up to 64 KiB, or a read of recent records up
to 256 KiB, is done where it is, because it only copies bytes to or from memory the operating system holds. Anything
that can really wait for the disk goes to the blocking pool: a flush, a new segment, an old segment, a large batch. The
write limit is not higher because two busy partitions could then hold up both worker threads.

## Large buffers are kept and used again

On macOS, large blocks a program frees still count as its memory. A broker that had just taken 200 MB in 1 MB requests
stayed at 200 MB. So the broker keeps a few large buffers, uses them again, and lets them go after a quiet minute: about
23 MB in the same test. Another allocator (jemalloc, mimalloc) got to 43 MB and would have added a C dependency.

## No `sendfile`

`sendfile` would save one copy on the way out. It needs `unsafe` on macOS, cannot be used with TLS, and would be a
second path to test. The whole workspace forbids `unsafe`.

## Two builds

The full build has everything, because "which build has TLS?" is a question nobody wants to answer. The download has
only the broker and no HTTP code at all, for people who want a small program or will not run a web server they did not
ask for. A check in CI (`tools/check-kafka-trees.ts`) fails if an HTTP crate finds its way into it.

## Weight has a limit

The program's size, its number of dependencies and its idle memory each have a limit in `xtask/weight-limits.txt`, and
CI fails when one is passed. A limit can be raised, in the same commit as the change that needs it, with the reason
written beside it. Small additions are easy to miss one at a time, and this way somebody has to decide.

## Our own patched `kafka-protocol`

The crate that encodes Kafka's messages is copied into `vendor/`. It trusted lengths sent by a stranger enough to run
out of memory before a login. Every change is listed in [`PATCHES.md`](../vendor/kafka-protocol/PATCHES.md).

## Allowed unless denied

With no ACLs, Kafka's authoriser refuses everyone. On a laptop that would make the first ten minutes about ACLs, so here
the default is to allow. ACLs you create are enforced all the same.
