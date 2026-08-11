# Deployagram Quarkus BookOverflow demo (JUnit 5, HTTP Proxy, Kafka Avro)

A Quarkus version of BookOverflow that publishes its suggestion to Kafka as an Avro message, through Confluent Schema Registry.
It recommends a book for a reader: it calls ClassicBooks over HTTP for a random book, publishes the suggestion, and returns
the book. The test runs the HTTP calls through the [Deployagram](https://deployagram.com) HTTP Proxy, and the Kafka suggestion
is reported to the Collector by a producer interceptor.

The HTTP request and response contract matches the JSON Quarkus demo, [`deployagram-quarkus-bookoverflow-junit5-proxy-demo`](../deployagram-quarkus-bookoverflow-junit5-proxy-demo).
Only the Kafka payload differs: `DontForgetMessage` is generated from `src/main/avro/dont_forget_message.avsc`, and serialized
through Confluent's Avro serializer.

## What it does

`GET /BookOverflow/suggestion?email=...` calls ClassicBooks over HTTP for a random book, publishes the suggestion to
`SuppliedSuggestionsTopic` as an Avro `DontForgetMessage`, and returns the book.

## What it is for

* test an HTTP service that publishes an Avro message to Kafka, with the Deployagram HTTP Proxy recording the HTTP calls;
* check the Avro message through Schema Registry, as the consumer would read it;
* write the tests in **JUnit 5**.

## Tech

* Java 21, Quarkus, Maven (checked-in wrapper)
* Kafka Avro serializer, Confluent Schema Registry, Testcontainers with `confluentinc/cp-kafka:7.6.1` and `confluentinc/cp-schema-registry:7.6.1`
* JUnit 5
* Deployagram: `deployagram-annotations-junit5`, `deployagram-kafka-interceptors`

## Project layout

```
src/main/java/com/deployagram/demo/quarkus/
    BookOverflowResource.java        GET /BookOverflow/suggestion
    BookService.java                 asks ClassicBooks, publishes, returns the book
    ClassicBookClient.java           GET /ClassicBooks/random
    MyRemoteService.java             the remote service client
    MyMessagingApplication.java      the Kafka publisher
    DontForgetAvroMapper.java        builds the Avro message
    BookSuggestion.java              the book, as ClassicBooks and BookOverflow send it
src/main/avro/dont_forget_message.avsc      the message schema
src/main/resources/application.properties   the ClassicBooks URL and the Kafka settings
src/test/java/com/deployagram/demo/quarkus/
    BookOverflowResourceTest.java    the service test, with the Proxy routes
    KafkaSchemaRegistryResource.java Kafka and the Schema Registry, in Testcontainers
```

## Run the tests

You need Java 21, Docker running, and the Deployagram images pulled.

Java 21 is set by the `.sdkmanrc` file in this folder. Run `sdk env` here, or turn on SDKMAN's auto-env, before you build. Shells that don't load SDKMAN, such as IDE run configurations and CI, need `JAVA_HOME` set to a Java 21 JDK instead.

Create two files in this folder. Both are listed in `.gitignore`. **Never commit them.** The variable names are listed in
`.env.example`.

`.env`

```
DEPLOYAGRAM_LICENSE_KEY=<your licence key>
DEPLOYAGRAM_CLOUD_USERNAME=<your Deployagram Cloud username>
DEPLOYAGRAM_CLOUD_PASSWORD=<your Deployagram Cloud password>
DEPLOYAGRAM_CLIENT_ID=<your Deployagram client ID>
```

`.deployagram` contains your licence file (the `-----BEGIN LICENSE FILE-----` block).

From the command line, the `set -a` line exports the variables in `.env` for the Maven run:

```bash
sdk env
set -a; source .env; set +a
./mvnw test
```

From IntelliJ IDEA, the run configuration does not read `.env`. Add the same variables to the run configuration's
environment variables, or use the EnvFile plugin pointed at `.env`. Without `DEPLOYAGRAM_LICENSE_KEY`, the proxy starts with
a placeholder licence key, and the test fails.

The `@Deployagram` annotation starts the Collector and the HTTP Proxy in Docker, if they are not already running. The
Kafka producer interceptor reports to the Collector at the test's `logger.hostname` and `logger.port`.

### What the test checks

`callCForBook` runs BookOverflow through the Proxy, checks the book it returns, and reads the Avro message back from
`SuppliedSuggestionsTopic` through Schema Registry.

## Deployagram instrumentation

* `@Deployagram(startEnvironment = true, proxyPort = ...)` starts the Collector and the Proxy.
* `@DeployagramConfigEntry` declares the Proxy routes. The Proxy records both sides of the call to ClassicBooks, and the call
  from the test to BookOverflow, under `AppA`.
* `SchemaAwareProducerInterceptor` (from `deployagram-kafka-interceptors`) reports each published suggestion to the Collector,
  under `BookOverflow`. The Collector decodes it with Schema Registry.

## History

If you inspect the commits, you will find:

* Creation of a vanilla Quarkus application
* Service test and application functionality
* Deployagram instrumentation for HTTP (both server and client)
* Deployagram instrumentation for Kafka Producer
* Kafka payload serialization using Avro and Confluent Schema Registry

## [License](./LICENSE)
