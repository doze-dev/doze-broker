# doze-broker

A Kafka-compatible broker for development and tests: one program, one node, data on disk.

    ./doze-broker

It listens on `127.0.0.1:9092` and keeps its data in `./data`. Give a Kafka client that address:

    bootstrap.servers=127.0.0.1:9092

Topics are made the first time a client asks for them. Ctrl-C stops the broker, and the data is there at the next start.

`./doze-broker --help` explains every flag. The guide is at
https://github.com/doze-dev/doze-broker/blob/main/docs/README.md

## macOS

The program is signed with an Apple Developer ID and notarised by Apple. If you downloaded the archive with a browser,
macOS asks Apple about it the first time you run it, so be online for that.

## Windows

Run `.\doze-broker.exe`. It is not code-signed, so SmartScreen may stop it the first time: choose **More info**, then **Run
anyway**.

## What is not in this download

The web console, the schema registry and TLS. They come with the full build, which doze runs
(https://github.com/doze-dev/doze) and which you can compile from the source. The console and registry flags are accepted
here and ignored with a warning. The TLS flags stop the broker from starting.

## Checking the archive

`checksums.txt`, beside the archives on the release page, has the SHA-256 of each:

    shasum -a 256 -c checksums.txt --ignore-missing

On Windows, compare `Get-FileHash <archive>` with its line in the file.

## Licence

Apache License 2.0: see `LICENSE` and `NOTICE`. Source: https://github.com/doze-dev/doze-broker

Apache Kafka, Kafka and the Kafka logo are trademarks of the Apache Software Foundation. doze-broker is not affiliated
with, endorsed by or sponsored by the Apache Software Foundation; "Kafka-compatible" means it speaks the Kafka protocol.
