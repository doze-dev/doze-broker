# Architecture

The whole broker is one process. This page follows a record through it, then says what is kept in memory, what a crash
does, and what was left out.

```mermaid
flowchart LR
  app[Kafka client] <-->|TCP or TLS| server[kafka-server<br>connections, logins]
  browser[Browser] <-->|HTTP| console[kafka-console]
  serde[Serialiser] <-->|HTTP| registry[kafka-registry]
  server --> broker[kafka-broker<br>one handler per API]
  console --> broker
  broker --> storage[kafka-storage<br>partition logs]
  broker --> meta[kafka-meta<br>meta.redb]
  registry --> meta
```

Two crates hold rules and no I/O. `kafka-wire` knows the protocol: how a frame is split, which versions of an API each
Kafka release offers, what a valid record batch is. `kafka-auth` knows passwords, SCRAM and ACL decisions. The program
is `crates/doze-broker`, which reads the flags and starts the rest.

`kafka-broker` has no sockets. It takes a decoded request and returns an answer, or "say nothing", or "close the
connection". So the console can use the same handlers a client does, by calling them directly, and most tests need no
network.

## A record's way in

A producer sends a batch to partition 0 of `orders`.

1. **The connection** (`kafka-server`). Each client connection is one task that handles one request at a time, so
   answers go out in the order the requests came in. It reads a whole frame, checks from the header that this client may
   ask this at all, and decodes the request without copying the records out of the frame.
2. **The handler** (`handlers/produce.rs` in `kafka-broker`). It checks the ACL, finds the topic, and checks the batch:
   the checksum, then every record. A bad batch is refused here and never reaches a file.
3. **The partition's writer.** Each open partition has one task that owns its files, and it alone writes to them. The
   handler puts the batch in its queue. The writer takes whatever has gathered there, up to 64 batches. For each it
   checks the producer's sequence number, so a retry is not written twice, and gives the records their offsets.
4. **The file** (`kafka-storage`). The writer appends the batch to the partition's newest `.log` file and then moves the
   partition's end forward. Only then can a reader see it.
5. **The answer** goes back up the same way. By default that is before the flush. The writer flushes half a second after
   the first write that needs it, and an idle partition has no timer running.

The batch on disk is the batch the producer sent, still compressed, with its offset and a few header fields filled in.
The exception is a topic with a `compression.type` of its own, whose batches are compressed again on the way in.

## And out again

A consumer asks for `orders` from offset 40.

The handler reads the file itself, without asking the writer. The segment's name says which offsets it holds, and its
`.index` file says where to start reading, to within 4 KiB. A consumer that keeps up needs no lookup, because the broker
remembers where the last read stopped. The records go to the socket as they are in the file, still compressed.

If there is nothing new, the request waits. The handler starts watching the partition *before* it looks, so a record
written in between wakes it. It answers when there is enough data or the client's `max.wait.ms` is up. A quiet consumer
therefore costs the broker about two small wake-ups a second and no disk reads.

A `read_committed` consumer is stopped at the first transaction that is still open, and gets a list of the aborted ones
to skip.

## What is not a record

Everything else lives in one database file, `meta.redb`: topics and their settings, committed offsets, groups,
transactions, ACLs, users, quotas, schemas. It is a [redb](https://github.com/cberner/redb) file, which can commit
several changes at once and is whole after a crash. Topics, ACLs and the like are also held in memory, so a produce or a
fetch never waits for the database. A change is in the file before it is answered. Offset commits that arrive together
share one flush, so many consumers committing at once do not queue behind each other.

**Consumer groups.** Each group is a task that owns a state machine. The machine knows nothing of clocks or sockets: it
is told "this member joined" or "this much time has passed", and says what to do. That is why its tests can walk through
every state in milliseconds. There are four kinds (classic, the new consumer protocol, share and streams), and the
broker works out the assignment itself for all but the classic one, where a client does.

**Transactions.** A transaction can touch many partitions, and a crash can come between any two of them. So the decision
is stored first: commit or abort, and which partitions. Then a marker is written to each partition and flushed, then the
offsets that belong to the transaction are applied, and then it is marked complete. After a crash the broker looks for
decisions that were not carried out and finishes them. Each step may be done twice without harm. A transaction open in a log
that has no decision to come (the metadata was lost, or its marker was damaged) is ended when the partition is opened
(`kafka-broker/src/partitions/orphans.rs`), unless a later one of its producer is still going there: one marker ends both.

## What is in memory

- The metadata, except committed offsets, which are read from `meta.redb` when somebody asks.
- For each open partition: its list of segments, the last five batches of each producer, and which transactions are open
  or were aborted. The indexes stay on disk.
- For each connection: a read buffer of 8 KiB, which grows with the requests and is cut back once it passes 64 KiB.
  Large requests and reads borrow bigger buffers from a shared shelf, which is emptied after a quiet minute.
- The console's last 2,000 requests, in 1 MiB at most.

Records are not in this list. The operating system caches the files, and a second cache here would hold the same bytes
twice.

At most 512 partitions are open at once, and one that nobody used for five minutes is closed. That is why a broker with
thousands of partitions starts at once: it opens none of them until somebody asks. The broker works with two threads,
plus a few short-lived ones for flushes and other calls that wait for the disk.

## What a crash does

[Data and durability](kafka/data.md) says what a crash can lose. This is how the broker gets back to a sound log.

A clean stop writes a file that names the partitions it closed, and the next start reads it and removes it. After a
crash there is none. A partition that is not named is checked when it is first opened: the broker reads its last segment
from the beginning, cuts off a last batch that is not whole, and makes the index again. Damage with whole batches after it is
mended instead. The segments before
it were flushed when they were finished, so they are not read. If a read later comes upon a batch header in one that makes no
sense, the partition's task writes the segment anew without the damage (`kafka-storage/src/log/mend.rs`). A read does not work
out checksums, so it passes over damage inside a batch, as Kafka does; compaction finds it. After such a start a task opens each of these partitions
once, flushes what the killed broker had left, and closes it again.

The broker then reads the end of the log, at least 16 MiB of it, to learn again which batches each producer wrote last.
A producer that retries across the crash is recognised, and its batch is not written twice.

If a flush fails, the partition stops taking writes until a restart, which reads what is really in the file. Flushing
again would prove nothing: some systems report the error once and drop the data. The metadata database is copied to a new
file, flushed and opened again instead: it is small, and every partition needs it (`kafka-meta/src/store/mend.rs`).

These rules are tested on a simulated disk (`doze_fs`), which can fail at any file operation or lose power and forget
whatever was not flushed. The tests run random workloads on it, crash it, and compare what is left with what was
promised.

## Why one process

Kafka spreads its work over many machines, so most of its design is about machines that disagree: replicas, leader
elections, a quorum. One developer's laptop has none of that, and running it anyway is where Kafka's start time and
memory go. With one process, "who leads this partition" has one answer, and the coordinator of a group is a task in the
same program.

The console and the schema registry are in the process too. The console can show what the broker knows and no Kafka API
tells, such as why a rebalance started, and there is only one thing to start and stop. The price is that a crash takes
all three down.

## What was left out

- **Replication, and every API between brokers.** Asking for three replicas gives you one.
- **Internal topics.** In Kafka, offsets and transactions are topics, because topics are what it knows how to replicate.
  With nothing to replicate, a database is simpler: one flush commits many changes, and nothing has to be compacted.
- **Fetch sessions** (KIP-227), which let a client name only the partitions that changed. They save bytes when there are
  thousands of partitions on a network. The broker tells clients it keeps none, and they send the full list.
- **Tiered storage.** Its topic settings are accepted and ignored.
- **Group members over a restart.** The group's epoch and offsets are kept, its members are asked to join again.

[Compatibility](kafka/compatibility.md) has the full list, with what a client sees.

## Inside doze

When doze runs the broker, the same program is started as a module: `doze-broker module`, or under the name
`kafka-plugin`. That part (`crates/doze-broker/src/module`) turns the `module kafka` block of a `doze.hcl` into a command
line, which doze runs as a process of its own. Once the broker is up, the module makes the topics match the block, over
the Kafka protocol like any other client: it creates topics, adds partitions and changes settings. It never deletes a
topic or a record.

The broker does not depend on any of this. The Cargo features `module`, `console`, `registry` and `tls` each leave their
part out, and the download is built with none of them.
