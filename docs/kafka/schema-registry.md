# Schema registry

The full build serves a schema registry on `http://127.0.0.1:8081`. It speaks Confluent's Schema Registry API, so
Confluent's serialisers and console tools work with it as they are.

A Java producer, for example, needs Confluent's `kafka-avro-serializer` on its class path and two settings:

```properties
value.serializer=io.confluent.kafka.serializers.KafkaAvroSerializer
schema.registry.url=http://127.0.0.1:8081
```

It registers the schema by itself when it first writes. To do that by hand:

```console
$ curl -s -X POST http://127.0.0.1:8081/subjects/orders-value/versions \
    -H 'Content-Type: application/vnd.schemaregistry.v1+json' \
    -d '{"schema":"{\"type\":\"record\",\"name\":\"Order\",\"fields\":[{\"name\":\"id\",\"type\":\"string\"}]}"}'
{"id":1}
```

Then ask whether a new version would break anybody. This one adds a field with no default, which old records cannot fill
in:

```console
$ curl -s -X POST http://127.0.0.1:8081/compatibility/subjects/orders-value/versions/latest \
    -H 'Content-Type: application/vnd.schemaregistry.v1+json' \
    -d '{"schema":"{\"type\":\"record\",\"name\":\"Order\",\"fields\":[{\"name\":\"id\",\"type\":\"string\"},{\"name\":\"total\",\"type\":\"double\"}]}"}'
{"is_compatible":false}
```

## What it supports

- Avro, Protobuf and JSON Schema, with references between schemas. A schema with no `schemaType` is Avro.
- Every compatibility level, for one subject or for all. New subjects are `BACKWARD`.
- The modes `READWRITE`, `READONLY`, `READONLY_OVERRIDE` and `IMPORT`.
- These paths, with their Confluent answers and error codes: `/subjects`, `/schemas`, `/compatibility`, `/config`,
  `/mode` and `/contexts`. Only the default context exists.

Anything else answers 404, `/exporters` for example.

## In the console

A record written with a Confluent serialiser starts with a schema id. The console looks it up and shows the decoded
record with its subject and version. When you write a record from the console it can encode the value for you. The
**Schemas** page lists subjects, compares versions and checks compatibility.

## Where schemas are kept

In the broker's own database, not in a `_schemas` topic. They survive a restart, and `doze-broker data erase` removes
them along with the topics.

## Logins and TLS

When the broker asks for a login, so does the registry, over HTTP Basic, with the same users and passwords. A Java
client takes them from two settings:

```properties
basic.auth.credentials.source=USER_INFO
basic.auth.user.info=app:app-secret
```

With a TLS certificate it serves `https` with the same one; `--schema-registry-tls=false` keeps it on `http`.

If port 8081 is taken, pick another with `--schema-registry-addr`. `--schema-registry=false` turns it off.
