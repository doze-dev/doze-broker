# Security

A broker started with no flags listens on `127.0.0.1` and asks nobody to log in. For a broker only you use, that is
enough. This page is for the other cases: your app logs in to production and you want to rehearse that, or several
people share one broker.

## Logging in

Put the users in a file, one `name:password` a line, and start the broker with the mechanisms you want (`PLAIN`,
`SCRAM-SHA-256`, `SCRAM-SHA-512`, separated by commas):

```sh
printf 'admin:admin-secret\napp:app-secret\n' > users.txt
chmod 600 users.txt
doze-broker --sasl-mechanisms SCRAM-SHA-256 --sasl-users-file users.txt \
  --acl-default deny --acl-super-user User:admin
```

In a Java client's configuration, or a file you pass to Kafka's own tools:

```properties
security.protocol=SASL_PLAINTEXT
sasl.mechanism=SCRAM-SHA-256
sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required username="admin" password="admin-secret";
```

`--sasl-user name:password` and the variable `DOZE_BROKER_SASL_USERS` do the same as the file, but a password on the
command line shows in `ps`.

You can also add users while the broker runs, with the scripts in the `bin` folder of a [Kafka
download](https://kafka.apache.org/downloads). They need Java. Save the properties above as `admin.properties`:

```console
$ kafka-configs.sh --bootstrap-server 127.0.0.1:9092 --command-config admin.properties \
    --alter --entity-type users --entity-name dave --add-config 'SCRAM-SHA-256=[password=dave-secret]'
Completed updating config for user dave.
```

The two kinds of user are not the same. Users from the file are read again at every start and cannot be changed over
Kafka. Users you add are stored in the data folder and survive restarts, but they can log in with SCRAM only, because
the broker never learns their password.

A failed login waits 100 ms for its answer, to make guessing slow (`--sasl-failed-login-delay`). Turning logins on with
no user anywhere is an error at start.

## Who may do what

`--acl-default deny` in the command above means nobody may do anything until an ACL allows it, except the super users.
So `app` can log in and is refused:

```console
$ echo hello | kcat -b 127.0.0.1:9092 -X security.protocol=SASL_PLAINTEXT -X sasl.mechanism=SCRAM-SHA-256 \
    -X sasl.username=app -X sasl.password=app-secret -t orders -P
% Delivery failed for message: Broker: Topic authorization failed
```

Allow it to write to and read from `orders`:

```console
$ kafka-acls.sh --bootstrap-server 127.0.0.1:9092 --command-config admin.properties \
    --add --allow-principal User:app --producer --consumer --group warehouse --topic orders
Adding ACLs for resource `ResourcePattern(resourceType=TOPIC, name=orders, patternType=LITERAL)`:
 	(principal=User:app, host=*, operation=DESCRIBE, permissionType=ALLOW)
	(principal=User:app, host=*, operation=READ, permissionType=ALLOW)
	(principal=User:app, host=*, operation=CREATE, permissionType=ALLOW)
	(principal=User:app, host=*, operation=WRITE, permissionType=ALLOW)

Adding ACLs for resource `ResourcePattern(resourceType=GROUP, name=warehouse, patternType=LITERAL)`:
 	(principal=User:app, host=*, operation=READ, permissionType=ALLOW)
```

ACLs follow Kafka's rules: a super user is always allowed, then a deny wins over an allow, then the default applies.
They cover topics, groups, the cluster and transactional ids, by exact name or by prefix. The console's **Access** page
makes and deletes them too, without Kafka's tools or Java. It lists users but cannot add one. A client that has not
logged in is `User:ANONYMOUS`.

**The default differs from Kafka's.** Without `--acl-default deny`, whatever no ACL covers is allowed. With logins on,
that means every user who can log in may do everything, adding users included. Only a super user's own password is out
of their reach.

## TLS

TLS needs the full build. For a certificate this machine can use:

```sh
openssl ecparam -name prime256v1 -genkey -noout -out key.pem
openssl req -x509 -new -key key.pem -sha256 -days 365 -subj /CN=localhost \
  -addext 'subjectAltName=DNS:localhost,IP:127.0.0.1' -out cert.pem
chmod 600 key.pem
doze-broker --tls-cert cert.pem --tls-key key.pem
```

Every Kafka client must now use TLS (1.2 or 1.3) and trust the certificate:

```sh
kcat -b 127.0.0.1:9092 -X security.protocol=SSL -X ssl.ca.location=cert.pem -L
```

For Java and Kafka's tools:

```properties
security.protocol=SSL
ssl.truststore.type=PEM
ssl.truststore.location=cert.pem
```

With logins on as well, the protocol is `SASL_SSL`. The key must not be encrypted. The broker does not ask clients for
certificates, so mutual TLS cannot be rehearsed here.

## The console and the registry

The [console](console.md) has no login and no TLS, and it acts as a super user. Your logins and ACLs do not apply to it.
What protects it is where it listens: `127.0.0.1`, for requests addressed to `localhost`, to an IP address or to a name
you gave with `--console-allow-host`. That last check stops a page on some other site from reaching it through your
browser.

If you move the console off `127.0.0.1` with `--console-addr` while the broker itself is protected, or stays on
`127.0.0.1`, the broker refuses to start, since the console would be the way around the protection.
`--console-unprotected` overrides that. In front of an open broker it may listen anywhere, but it stops answering other
machines as soon as somebody creates an ACL.

On a machine you share with others, use `--console=false`.

The [schema registry](schema-registry.md) does ask for a login once the broker does (HTTP Basic). Anyone who can log in
to the broker with a password can use it, and ACLs do not apply there: a user who may only read one topic can still
change every schema. It uses the broker's certificate when there is one.

## Delegation tokens

They are off until you give a key to sign them with, in `--delegation-token-secret-key` or the variable
`DOZE_BROKER_DELEGATION_TOKEN_SECRET_KEY`. A token lasts 24 hours from its last renewal and 7 days in all. Changing the
key ends every token.

## Secrets on disk

Stored credentials are in `meta.redb`, in the data folder. The broker makes that file readable by you alone. It warns at
start if others can read the users file or the TLS key.
