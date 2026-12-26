# The console

With the full build running, open [http://127.0.0.1:9093](http://127.0.0.1:9093). The console runs inside the broker, so
it can answer questions a Kafka client cannot ask: why a group rebalanced, which segment holds a record, what your app
sent just before it got an error.

| To find out | Go to |
|---|---|
| whether something needs attention: a transaction close to its timeout, a partition offline, a full disk | **Home** |
| what your app is sending, request by request, and what it was told | **Live** |
| what is being written to a topic right now | **Live tail** |
| what is in a topic. Read from an offset or a time, search by key, write a record | **Topics**, then **Messages** |
| who is behind, and by how much | **Groups**, then **Lag** |
| why a group rebalanced | **Groups**, then **Story** |
| which segments a partition has, and when they will go | a topic's **Log** tab |
| what a setting does, and when a change to it counts | a topic's **Config** tab, or **Settings** |
| versions of a schema and what changed between them | **Schemas** |
| what is using the disk, and how to get it back | **Data** |
| ACLs, users and quotas | **Access** |

⌘K (Ctrl-K elsewhere) jumps to any page, topic or group. It also finds **Connect an app**, which has the settings for
common clients with this broker's address filled in.

You can change things here as well: create and delete topics, add partitions, delete records, reset a group's offsets
(you see where each partition would move before you say yes), and edit ACLs, quotas and settings. A change is made the
way a client's would be, and refused in the same words.

## Live

Live keeps the last 2,000 requests, or the last 1 MiB of them. Heartbeats and polls that found nothing are folded into
one row, or you would see little else. A request that failed always has its own row.

It keeps a summary of each request. Record contents, config values, passwords and login tokens are never kept.

## The Lab

The Lab makes the broker misbehave on purpose, so you can see what your app does about it before production asks the
same question. Start something in the Lab, use your app, and watch Live.

A **rule** changes the answer to some requests:

- **Slow** answers after a delay, from 1 ms to 60 s.
- **Fail** answers with `REQUEST_TIMED_OUT`, `NOT_LEADER_OR_FOLLOWER` or `UNKNOWN_TOPIC_OR_PARTITION`, and does not do
  what was asked.

You choose which requests it hits, by API, topic, partition, client or group, and how many of them: all, one in five, a
random half. Every rule ends by itself, after at most an hour.

There are also things you do once: drop an app's connections, expire a group member's session, force a rebalance, or run
compaction on a partition now. The Lab has ready-made recipes for the usual ones. Each says what it stands for in
production, what a well-behaved client does, and which client settings decide it.

Rules are kept in memory, so a restart clears them, and **Stop all** ends them at once. They never change a record on
disk, and they leave logins and the console alone. `--lab=false` turns the Lab off.

## Who can open it

The console has no login, and it can do anything. That is fine on `127.0.0.1`, where it listens by default. Read
[Security](security.md#the-console-and-the-registry) before you let another machine reach it, and turn it off with
`--console=false` on a machine you share.

Behind a proxy, `--console-prefix /kafka` serves it under a path and `--console-allow-host` names the host people type.
