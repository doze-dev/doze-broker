# Data and durability

A record the broker has acknowledged survives a crash of the broker, `kill -9` included. If the whole machine goes down,
you can lose the last half second of writes. With `--fsync-on-ack`, a producer that uses `acks=all` hears back only
after a flush, which is slower and loses nothing (macOS has one exception, below).

## When a write is answered

| `acks` | The producer hears back |
|---|---|
| `0` | never. If the write is refused, the connection closes, so the client notices |
| `1` | when the batch is written |
| `all` | when the batch is written, as one Kafka broker does. With `--fsync-on-ack`, when it is flushed |

Written means handed to the operating system, which still has it if the broker dies. Every partition is then flushed to
disk within `--fsync-interval` of a write, 500 ms by default.

On macOS a flush is `fsync`, which leaves the data in the drive's own cache. That survives a crash of macOS, but a power
cut can lose what the drive had not written yet, even with `--fsync-on-ack`. It loses the newest writes only: a compacted
segment, the metadata and the note of a clean stop are flushed so that the drive keeps their order. The stronger flush macOS offers stalls
every program on the machine while it runs.

A flush that fails is not tried again, because the operating system may already have dropped the data. The partition
goes offline and refuses writes until the broker restarts. The console's Home page shows it, and so does doze when it
runs the broker.

`meta.redb` recovers by itself: a change whose flush fails is refused, and the broker writes the database to a new file
and goes on from that. While that fails too (the disk is still full, say), offset commits and changes to topics are
refused, each new one tries again, and doze shows it.

## After a stop

A clean stop leaves a file that vouches for every partition it closed, and the next start trusts them. After a crash the
file is missing, so the broker checks the newest records of each partition, one partition after another once it has
started, or when one is used before its turn, and flushes what it finds there. If it finds one
that is damaged with nothing whole after it, that was a write the crash interrupted, and it is cut off. If whole records
follow, only the damaged part leaves the log: it moves to a file in the partition's folder, named `….log.damaged-…`, and
an empty batch takes its offsets, so a consumer reads past the place without a setting or a restart, and no offset is
used twice. The broker never removes that file, but deleting the topic does. Older segments were flushed when they were
finished and are not checked at a start. The log names every cut, with its topic, partition, offset and size, and doze
shows it.

In the older segments the broker finds only some damage. A read looks at the header of each batch, as in Kafka. If that
makes no sense, the read fails, the damaged part moves to such a file, and the next try gets the records before and after
it. If the damage is in the records themselves, the broker sends them as they are and does not notice: the consumer does,
because it checks the checksum of each batch, unless you turned that off (`check.crcs`). In a compacted topic the
compaction checks whole batches, and what it finds damaged leaves the log the same way.

An idempotent producer sends again what it has no answer for. If a power cut tore one of its last batches and kept a later
one, the broker takes both again, so the later one can be in the log twice.

A transaction that is open in a log stays open over a restart, for its producer to go on with. If the broker has no
record of it any more (`meta.redb` was lost), or the batch that ended it was damaged, nobody would ever end it, and a
`read_committed` consumer would wait there for ever. The broker then ends it when it opens the partition: as it was
decided, if it still knows, else aborted. It knows how a producer's last transaction was decided, not the ones before. So
a committed transaction can end up aborted: its records stay in the log, and `read_committed` consumers skip them. The log
names the topic, the partition and the offsets, and doze shows them until the broker stops.

The reverse can happen too. If the end of a transaction was damaged and the same producer's next one in that partition
follows it, both end as the second does. If that one is committed, records you aborted come back as committed. The log and
doze name these as well.

If `meta.redb` is gone but the partition folders are there, the broker makes the topics again from the folders, with all
their records. What only `meta.redb` knew is lost: the topics' settings, committed offsets, ACLs, users and schemas. The
log says so, and doze shows it. These topics keep every record (`retention.ms=-1`) until you set retention on them. The
file `topics-made-again` lists them, with any partition that had no folder and is now empty; a topic leaves it when you set
its retention or delete it, and doze stops showing it at the next start once the file is gone. Of two names that differ in letter case alone
one can be a topic: the other is tried again at each start.

A folder from the broker's earlier Go version has a `meta.db` instead. doze takes it over when it starts the broker. Run
by hand on such a folder, the broker does not start, and changes nothing.

If `meta.redb` is there and cannot be read, the broker does not start. The records are not touched: do not delete the
file. Put back a copy from a backup if you have one. If you do not, move the file out of the folder, keep it, and start
the broker, which then makes the topics again as above.

A folder of your own can be named like a partition's (`photos-12`). It is taken for one only if it is empty or holds
segments, and the broker removes no file that it did not write, not even when a topic of that name is deleted.

The broker never deletes records it cannot place. A partition folder that belongs to no topic stays where it is. When a new
topic of the same name needs the place, the old folder moves to `+set-aside`, and nothing removes it from there but you.

Consumer groups keep their committed offsets across a restart. Their members have to join again, which clients do by
themselves.

## What is in the folder

```console
$ ls data data/orders-0
data:
clean-shutdown
lock
meta.redb
orders-0

data/orders-0:
00000000000000000000.index
00000000000000000000.log
```

| | |
|---|---|
| `orders-0` | one folder for each partition |
| `….log` | a segment of records, named after its first offset. A new one starts at 128 MiB |
| `….index` | where to find an offset in that segment |
| `meta.redb` | everything else: topics and their settings, committed offsets, groups, transactions, ACLs, users, quotas and schemas |
| `lock` | keeps a second broker out |
| `clean-shutdown` | the last stop was clean |
| `+set-aside` | records that belonged to no topic, kept for you to look at |
| `declared.json` | under doze: the topic settings that came from `doze.hcl` |

A partition folder may also hold `log-start` (records before an offset were deleted), `transactional` (it has held a
transaction) and `cleaner-checkpoint` (how far compaction got). If `log-start` cannot be read, the partition does not
open, since deleted records would come back; the error names the file.

Kafka's internal topics, `__consumer_offsets` and the like, do not exist here. What they hold is in `meta.redb`.

## What is deleted, and when

By default nothing is: a topic keeps its records until you delete them.

- **Retention.** Set `retention.ms` or `retention.bytes` on a topic, or `--retention-ms` and `--retention-bytes` for all
  topics that have none of their own. The broker looks every 5 minutes and deletes whole segments, oldest first. A
  partition may therefore hold up to one segment more than `retention.bytes`. Age is counted from the records' own
  timestamps, so old records you import today can be gone at the next look. Under doze, a setting you take out of
  `doze.hcl` is taken off the topic too. One set elsewhere stays, and the log warns if it deletes records.
- **Compaction.** With `cleanup.policy=compact` a topic keeps the newest record of each key. The broker looks every 15
  seconds, but never at the newest segment, so a small topic keeps its duplicates. To watch it work, set
  `segment.ms=1000` on the topic: a write more than a second later starts a new segment, and the older ones are
  compacted. A record without a key is deleted, as in Kafka. A compacted topic refuses new ones, but those already in a
  topic you change to `compact` go; when `doze.hcl` makes that change, the log warns.
- **Committed offsets** go 7 days after their group lost its last member, as in Kafka (`--offsets-retention`; `0` keeps
  them). Under doze they stay, because a stack may sleep longer than that.

## Freeing the disk

The console's **Data** page shows what uses the disk and can empty topics while the broker runs. From the command line,
with the broker stopped and the full build:

```console
$ doze-broker data
Data directory  ./data
On disk         1 MiB (the volume has 717 GiB free of 1.8 TiB)

KIND             SIZE  WHAT
Topics          191 B  1 topic, 1 partition
Metadata store  1 MiB  committed offsets of 1 group, 0 transactional ids, ACLs, users, 1 schema subject
Other files       0 B  1 file

TOPIC    SIZE  SHARE  PARTITIONS  SEGMENTS
orders  191 B   0.0%           1         1  UNBOUNDED
…
```

The download leaves out the free space and the schemas. While the broker runs you see only the files and their sizes.
The next two commands refuse until it is stopped:

```console
$ doze-broker data empty --topic orders
Emptied orders: 6 records in 1 partition, 189 B freed. It carries on from where it ended.

$ doze-broker data erase --everything
This would delete 1 topic (2 B), the committed offsets of 1 group, 0 transactional ids and 1 schema subjects.
ACLs, users and the broker's settings stay, and so do records that were set aside, in ./data/+set-aside. Run it again with --yes to go ahead.
Error: nothing was erased: --yes was not given
```

`empty` removes the records and keeps the topic, its settings and its offsets. `empty --all-topics` does that for every
topic, and like `erase` it does nothing without `--yes`. All of them take `--data-dir` if your data is not in `./data`.
