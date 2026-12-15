# Serverless order pipeline

Takes customer orders over HTTP, reserves their stock in DynamoDB once however many times an event is delivered, and publishes every step of an order's life as a CloudEvent through a transactional outbox.

The same events feed [event-notification-platform](https://github.com/shahriarkhan099/event-notification-platform), which tells the customer about the order. The two services share nothing but the event contract.

```mermaid
flowchart LR
  Client -->|bearer token + Idempotency-Key| ALB[Load balancer]
  ALB --> API[Order API]
  API -->|order + outbox row, one transaction| PG[(Postgres orders + outbox)]
  PG --> Relay[Outbox relay]
  Relay -->|CloudEvent, key = order id| Kafka[(Kafka orders.events)]
  Kafka --> Pipe[EventBridge Pipe: order.placed only]
  Pipe --> SQS[SQS reservation queue]
  SQS --> Lambda[Reservation Lambda]
  Lambda -->|TransactWriteItems| DDB[(DynamoDB stock + reservations)]
  Lambda -->|settlement + outbox row, one transaction| PG
  SQS -.->|after 5 receives| DLQ[Dead-letter queue]
  Kafka -.->|outside AWS| Worker[Inventory worker]
  Worker --> DDB
  Worker --> PG
```

An order is `pending` until its stock is reserved, then settles once:

```mermaid
stateDiagram-v2
  [*] --> pending: order.placed
  pending --> confirmed: stock reserved, order.confirmed
  pending --> rejected: out of stock, order.rejected
```

| Process          | Entry point                     | On AWS                                                    |
| ---------------- | ------------------------------- | --------------------------------------------------------- |
| Order API        | `src/bin/api.ts`                | Fargate service behind an HTTPS load balancer, autoscaled |
| Outbox relay     | `src/bin/outbox-relay.ts`       | Fargate service, one task                                 |
| Reservation      | `src/bin/lambda/reservation.ts` | Lambda                                                    |
| Prune            | `src/bin/prune.ts`              | Fargate task, daily at 03:30 UTC                          |
| Migration        | `prisma migrate deploy`         | Fargate task, once per release                            |
| Inventory worker | `src/bin/inventory-worker.ts`   | not used; it replaces the pipe and Lambda elsewhere       |
| Restock          | `src/bin/restock.ts`            | an operator command                                       |

## Guarantees

- **Every change to an order commits with its event.** The order row and its `order.placed` outbox row are written in one Postgres transaction, and so are a settlement and its `order.confirmed` or `order.rejected` row.
- **Retries are safe.** An idempotency key belongs to one customer. Repeating a request with the same key returns the order with `200` and `Idempotent-Replayed: true`. Reusing the key for a different order is refused with `422`. Concurrent duplicates still end as one order, because a unique index makes the decision, not application code.
- **Publishing is at least once, in commit order per order.** Postgres numbers outbox rows from a sequence as they are inserted, and the relay publishes in that order, so an order's events reach Kafka in the order they were written however the clocks of the writers differ. Relays lock rows with `FOR UPDATE SKIP LOCKED`, so several can run without sending the same row at the same time. A crash after the broker ack and before the commit republishes the same event id.
- **One bad event does not stop the rest.** An event the broker refuses on its own, such as one over the size limit, is parked with the broker's error instead of retried forever. Later events of the same order are parked behind it, so nothing overtakes it, and every other order keeps flowing. Failures that are not about the event, such as an unreachable broker, retry the whole batch with exponential backoff up to `OUTBOX_MAX_RETRY_DELAY_MS`.
- **Stock is reserved at most once per order.** The reservation row and the stock decrement commit in one DynamoDB transaction, conditioned on the order id being new. A redelivery from Kafka, the pipe or SQS gets the outcome recorded the first time and leaves stock alone.
- **An order settles once.** The stored order, not the event, decides what is reserved, and settling is conditioned on the order still being `pending`. Concurrent or repeated deliveries settle it once and publish one outcome event.
- **Stock never goes negative.** The decrement is conditioned on `available >= qty`. An order that cannot be filled is recorded as rejected, so a restock does not quietly fill it on a later redelivery.

## Contracts

The API and the events are specified in [`contracts/`](contracts), and tests hold the code to them:

- [`openapi.yaml`](contracts/openapi.yaml), OpenAPI 3.1. Every route the app serves is documented, and every documented response is produced by the real app and matches its schema, headers included.
- [`asyncapi.yaml`](contracts/asyncapi.yaml), AsyncAPI 3.0. Every event the relay sends matches its schema, and the inventory worker accepts every documented event it receives.

Events are CloudEvents 1.0 in structured JSON mode on `orders.events`, with the header `content-type: application/cloudevents+json`. The Kafka key is the order id, so each order's events stay in order. `order.rejected` adds a `reason` to the data.

```json
{
  "specversion": "1.0",
  "id": "0193c6a2-9b44-7d08-b1e3-2a6c4f8d0e57",
  "source": "/order-pipeline",
  "type": "order.confirmed",
  "subject": "0193c6a2-8e1f-7c4e-9a52-3c1d7f0b5e21",
  "time": "2026-12-15T09:30:01.250Z",
  "datacontenttype": "application/json",
  "data": {
    "orderId": "0193c6a2-8e1f-7c4e-9a52-3c1d7f0b5e21",
    "customerId": "customer-1",
    "sku": "mug",
    "qty": 2
  },
  "traceparent": "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
}
```

`source` and `id` together identify an event, and consumers deduplicate on them. The event id is the outbox row id, a UUIDv7. It is not the publishing order: ids come from application clocks, so the order is the database's sequence instead.

## Design decisions

**Outbox instead of publishing from the request.** Writing to Postgres and Kafka in one request can lose an event or publish one for an order that rolled back. The outbox makes the event part of the order's transaction. The API never waits on the broker, so a Kafka outage delays events and does not fail orders.

**Two ways to consume, one use case.** On AWS, an EventBridge Pipe reads the topic, drops everything that is not `order.placed`, and puts the CloudEvent itself on SQS (`InputTemplate: "<$.value>"`). SQS adds per-message retries, a dead-letter queue and partial batch failures, and `MaximumConcurrency` caps Lambda. Without AWS (locally, or on any container platform), `inventory-worker` consumes the topic directly. Both call the same `stockReservation` use case. Run one of them per environment: running both is safe, because the second attempt finds the order settled, but it does the work twice.

**DynamoDB for stock.** A reservation is two conditional single-item writes, which is exactly what `TransactWriteItems` provides, with no relational query involved. One sku is one item, so a single extremely hot sku is bounded by per-partition write throughput. Spreading that sku across sharded counters is the fix if it is ever needed.

**Idempotent effects on at-least-once delivery.** Every hop (relay, Kafka, pipe, SQS) may deliver twice. The effects are made idempotent where they happen, in the reservation keyed by order id and the settlement conditioned on `pending`, instead of trusting any one transport.

**Identity comes from the token.** The API accepts expiring RS256 or ES256 bearer tokens from one issuer for its own audience, checked against the issuer's published keys, which are fetched again when a token names an unknown key. The subject is the customer, so an order body holds only `sku` and `qty`. Another customer's order is reported as missing, so ids cannot be probed. In production the keys must come over HTTPS.

**Errors are RFC 9457 problem details**, with a JSON Pointer or the header name for each invalid value. Unexpected errors are logged, and the caller gets a `500` without details.

**Prisma 7 with the `pg` driver adapter.** No query-engine binary ships in the image or the Lambda bundle. Every connection sets `statement_timeout` and `idle_in_transaction_session_timeout`, so a stuck query or an abandoned transaction cannot hold locks indefinitely. The relay keeps its transaction open while it waits for the broker, so the configuration refuses a publish timeout that is not shorter than both the relay's transaction timeout and the idle-in-transaction timeout.

**Postgres over verified TLS in production.** Production processes refuse to start unless `DATABASE_URL` has `sslmode=verify-full`. The server certificate is checked against Node's public CAs, or against `DATABASE_CA_FILE` for a private CA such as Amazon RDS's. `sslmode` accepts only `verify-full` or `disable`, since the weaker modes encrypt without proving who answers. The migration task uses the same URL and CA file. On RDS, setting `rds.force_ssl` in the parameter group makes the server refuse plaintext as well.

**Kafka through librdkafka.** Confluent maintains and supports `@confluentinc/kafka-javascript`, while KafkaJS is no longer maintained. Its native binding is the one dependency that is not bundled.

**Published events are pruned, orders are kept.** Published outbox rows are deleted after `OUTBOX_RETENTION_DAYS`, in batches, so no long transaction holds locks. Orders are business records and stay.

**Images are small and locked down.** The runtime image is distroless Node.js with the bundled entry points and the Kafka binding only. It runs as a non-root user and works on a read-only root filesystem. CI scans it for fixable critical and high vulnerabilities.

**The edge is filtered before the API.** A WAF web ACL on the load balancer answers `429` to an IP over `ApiRequestsPerIpPer5Minutes` requests in five minutes, and blocks common exploits with the AWS managed common rule set. Its body size rule only counts, because the API enforces its own body limit and answers it with a problem document.

**The load balancer checks liveness, not readiness.** A database outage makes every task unready at once. If the load balancer checked readiness, it would replace healthy tasks that cannot help and leave no target to answer, so clients would get bare `503`s from the load balancer instead of problem documents. `/health/ready` stays for operators and deployments.

## Telemetry

Container processes export traces and metrics over OTLP/HTTP when `OTEL_EXPORTER_OTLP_ENDPOINT` is set. On ECS that is an AWS Distro for OpenTelemetry collector in the same task, pinned by digest, which forwards traces to X-Ray and metrics to the `OrderPipeline` CloudWatch namespace with `service.name` as a dimension. Metrics are exported as deltas: a gauge then reports only when it was recorded, so a relay that stops looping stops reporting, and its alarm treats missing data as breaching.

**One trace follows an order through both services.** The API continues the caller's `traceparent` in a server span. An outbox row stores the trace context of the transaction that wrote it, and the relay sends it with the event as the CloudEvents distributed tracing extension, in a producer span linked to every event in the batch. Reserving stock continues the trace of `order.placed`, and the settlement's event carries it on to the notification platform. Log lines carry `trace_id` and `span_id`. Setting `AdotLayerArn` to an AWS Distro for OpenTelemetry Node.js layer for arm64 adds the layer and its `AWS_LAMBDA_EXEC_WRAPPER` to the function, which then sends its spans to X-Ray. The layer must register OpenTelemetry API 1.10 or later, the version bundled with the function; until then the function records no spans.

The Lambda function writes its metrics as CloudWatch Embedded Metric Format to stdout, which costs no network call during the invocation. Both implement one `Metrics` port.

| Metric                         | Type           | Attributes                                                                                                        |
| ------------------------------ | -------------- | ----------------------------------------------------------------------------------------------------------------- |
| `http.server.request.duration` | histogram, `s` | `http.request.method`, `http.route`, and `http.response.status_code`, or `error.type: aborted` if the client left |
| `outbox.events.published`      | counter        |                                                                                                                   |
| `outbox.events.parked`         | counter        |                                                                                                                   |
| `outbox.batches.failed`        | counter        |                                                                                                                   |
| `outbox.oldest_pending.age`    | gauge, `s`     |                                                                                                                   |
| `outbox.parked`                | gauge          |                                                                                                                   |
| `inventory.reservations`       | counter        | `result`: `confirmed`, `rejected`, `already_settled`, `unknown_order`, `failed`                                   |

Routes are labelled by pattern (`/orders/:id`), so ids never become metric dimensions. A request is recorded once, when the response finishes or when the client disconnects first.

## Layout

```
contracts/         OpenAPI and AsyncAPI documents
src/
  domain/          order rules, event types and their data
  application/     use cases and the ports they depend on
  infrastructure/  adapters for those ports: config, auth, Prisma, Kafka, DynamoDB, telemetry, logging
  interfaces/      inbound adapters: HTTP API, Kafka consumer, Lambda SQS handler, event parsing
  shared/          trace context helpers used by every layer that crosses a process boundary
  bootstrap/       wiring shared by more than one entry point
  bin/             process entry points, the Lambda handler included
test/
  unit/            no I/O
  integration/     real Postgres, Kafka and DynamoDB Local
  support/         fixtures, fakes, contract checks, test database helpers
scripts/           bundles the entry points for the image
prisma/            schema and migrations
infra/             SAM template: Fargate services, load balancer, pipe, queues, tables, function, schedule, alarms
```

Dependencies point inward, and ESLint fails the build when one does not. `domain` imports nothing from the rest of the app. `application` depends on `domain` and defines the ports it needs, the publisher and token verifier included. Outbound adapters in `infrastructure` implement those ports, inbound adapters in `interfaces` call the use cases, and neither imports the other. Only `bootstrap` and `bin` wire them together.

## API

Every request outside the health checks needs a bearer token. The complete contract is [`contracts/openapi.yaml`](contracts/openapi.yaml).

```bash
TOKEN=$(curl -s localhost:8090/default/token -d grant_type=client_credentials -d client_id=customer-1 \
  -d client_secret=demo -d scope=order-api | jq -r .access_token)

curl -i -X POST localhost:3001/orders -H "authorization: Bearer $TOKEN" \
  -H 'content-type: application/json' -H 'idempotency-key: checkout-1001' -d '{"sku":"mug","qty":2}'
```

| Request                                         | Response                                                              |
| ----------------------------------------------- | --------------------------------------------------------------------- |
| `POST /orders`, new key                         | `201`, `Location: /orders/{id}`, the pending order                    |
| `POST /orders`, same key and body               | `200`, `Idempotent-Replayed: true`, the order as it is now            |
| `POST /orders`, same key, different body        | `422`                                                                 |
| missing or invalid `Idempotency-Key`, bad body  | `400`, with each invalid value in `errors`                            |
| `GET /orders/{id}`                              | `200` with `status`, and `rejectionReason` and `settledAt` once known |
| `GET /orders/{id}` of another customer, or none | `404`                                                                 |
| `GET /health/live`, `GET /health/ready`         | `200`, or `503` from readiness when Postgres is unreachable           |
| too many requests from one IP, on AWS           | `429` from the WAF                                                    |

An error is a problem document:

```json
{
  "type": "about:blank",
  "title": "Bad Request",
  "status": 400,
  "detail": "One or more fields are invalid.",
  "errors": [{ "detail": "is required", "header": "Idempotency-Key" }]
}
```

Every response carries `X-Request-Id`, the caller's if it sent a valid one, otherwise a new one.

## Running locally

Requires Node.js 24 and Docker.

```bash
cp .env.example .env
docker compose up -d           # Postgres, Kafka with its topic, DynamoDB Local with tables, an identity provider
npm ci
npm run db:generate
npm run db:migrate
npm run inventory:restock -- --sku mug --qty 10

npm run dev                    # API on :3001
npm run start:outbox-relay     # outbox -> Kafka
npm run start:inventory-worker # Kafka -> DynamoDB -> order settled
npm run db:prune               # what the daily task runs
```

The identity provider on `8090` issues a token for any client id, and that id becomes the customer id. Postgres is published on `54329`.

| Variable                                       | Used by                 | Default                                               |
| ---------------------------------------------- | ----------------------- | ----------------------------------------------------- |
| `DATABASE_URL`                                 | all but restock         | required                                              |
| `DATABASE_SECRET_ARN`                          | Lambda                  | fills an unset `DATABASE_URL` from the secret's `url` |
| `DATABASE_POOL_MAX`                            | all but restock         | `10`                                                  |
| `DATABASE_CA_FILE`                             | all but restock         | unset, Node's public CAs; a PEM bundle path otherwise |
| `DATABASE_STATEMENT_TIMEOUT_MS`                | all but restock         | `10000`                                               |
| `DATABASE_IDLE_IN_TRANSACTION_TIMEOUT_MS`      | all but restock         | `20000`                                               |
| `PORT`                                         | API                     | `3001`                                                |
| `AUTH_ISSUER`, `AUTH_AUDIENCE`                 | API                     | required                                              |
| `AUTH_JWKS_URL`                                | API                     | required, HTTPS in production                         |
| `KAFKA_BROKERS`                                | relay, worker           | required, comma separated                             |
| `KAFKA_SASL_USERNAME`, `KAFKA_SASL_PASSWORD`   | relay, worker           | unset for plaintext; SASL/SCRAM over TLS when set     |
| `KAFKA_CLIENT_ID`, `KAFKA_GROUP_ID`            | relay, worker           | `order-pipeline`, `inventory-reservation`             |
| `OUTBOX_BATCH_SIZE`, `OUTBOX_POLL_INTERVAL_MS` | relay                   | `100`, `1000`                                         |
| `OUTBOX_MAX_RETRY_DELAY_MS`                    | relay                   | `60000`                                               |
| `OUTBOX_PUBLISH_TIMEOUT_MS`                    | relay                   | `15000`                                               |
| `OUTBOX_TRANSACTION_TIMEOUT_MS`                | relay                   | `30000`                                               |
| `STOCK_TABLE`, `RESERVATIONS_TABLE`            | worker, Lambda, restock | `stock`, `reservations`                               |
| `DYNAMODB_ENDPOINT`                            | worker, Lambda, restock | AWS; set for DynamoDB Local                           |
| `OTEL_EXPORTER_OTLP_ENDPOINT`                  | API, relay, worker      | unset, nothing exported                               |
| `OUTBOX_RETENTION_DAYS`, `PRUNE_BATCH_SIZE`    | prune                   | `7`, `1000`                                           |
| `LOG_LEVEL`, `NODE_ENV`                        | all                     | `info`, `development`                                 |

Configuration is validated at startup, and a process with an invalid environment exits with every problem listed. With `NODE_ENV=production`, `DATABASE_URL` must have `sslmode=verify-full`.

## Testing

```bash
npm run lint && npm run format:check && npm run typecheck
npm run lint:contracts  # both contracts, against Redocly's recommended rules
npm run test:unit       # no services needed
npm test                # unit + integration against docker compose, 100% coverage gate
```

The integration tests use real Postgres, Kafka and DynamoDB Local. They cover:

- an order placed over HTTP, relayed to Kafka, consumed by the real inventory consumer, reserved in DynamoDB and confirmed, in one trace;
- every entry point started as a process: serving, relaying, consuming, draining on `SIGTERM`, and exit codes;
- concurrent duplicate requests ending as one order, and concurrent relays never publishing a row twice;
- concurrent orders for the same sku selling exactly the stock there is;
- the outbox publishing in sequence order, and an event Kafka refuses parked with the events behind it, then published after a requeue;
- the Lambda handler invoked the way the runtime calls it, an OTLP export received by a local collector, and both contracts.

They truncate tables, so `DATABASE_URL` must name a database ending in `_test`, and test files run one at a time. Each DynamoDB suite creates and drops its own tables.

CI runs the same checks against service containers, verifies the registry signatures of the dependencies, and fails if `prisma/schema.prisma` and the migrations disagree. It builds both images on ARM64, loads the Kafka binding and boots the API read-only in the runtime image, and scans it with Trivy. It validates and lints the template with `sam validate --lint` and builds it. Actions are pinned to commit SHAs, and Dependabot proposes updates weekly, once a release is a week old.

## Deploying

`infra/template.yaml` is one SAM stack: the reservation path (pipe, queues, tables, Lambda) and the containers on ECS Fargate behind a load balancer with a WAF. Every task runs on ARM64 and gets its secrets from Secrets Manager, never from the template, through an execution role of its own that reads only the secrets it needs. The API, relay and prune containers run on a read-only root filesystem; the collector sidecars and the migration task keep a writable one.

### Releasing

The `deploy` workflow releases the commit it is started on, one run at a time:

1. Builds both images on an ARM64 runner and pushes them to ECR as `<sha>` and `<sha>-migrate`.
2. Registers a revision of the migration task definition with the new migration image, runs it in the private subnets and fails unless it exits `0`. The migration log is printed either way.
3. Builds and packages the SAM template, and updates the stack with the new `ImageUri` and `MigrationImageUri`. ECS replaces the API tasks behind the load balancer, and stops the old relay before starting the new one, so each order's events stay in order.
4. Waits for both services to be stable, then checks `/health/live` and `/health/ready` through `DomainName`.

It needs these repository variables, and a `production` environment, which can require an approval:

| Variable                  | Value                                                                          |
| ------------------------- | ------------------------------------------------------------------------------ |
| `AWS_REGION`              | the stack's region                                                             |
| `AWS_DEPLOY_ROLE_ARN`     | the role the workflow assumes through GitHub's OIDC provider                   |
| `ECR_REPOSITORY`          | the repository both images are pushed to                                       |
| `STACK_NAME`              | the stack                                                                      |
| `SAM_ARTIFACTS_BUCKET`    | where `sam package` uploads the function code                                  |
| `CLOUDFORMATION_ROLE_ARN` | the role CloudFormation uses to change resources, which the deploy role passes |

The deploy role trusts `token.actions.githubusercontent.com` for audience `sts.amazonaws.com` and subject `repo:<owner>/<repo>:environment:production`. It needs `ecr:GetAuthorizationToken` and push access to the repository; `cloudformation:DescribeStacks` and the change set actions on the stack; `ecs:DescribeTaskDefinition`, `ecs:RegisterTaskDefinition`, `ecs:RunTask`, `ecs:DescribeTasks` and `ecs:DescribeServices`; `logs:FilterLogEvents` on the container log group; `s3:PutObject` and `s3:GetObject` on the artifacts bucket; and `iam:PassRole` for the CloudFormation role and the migration task's execution role. Everything else is done by the CloudFormation role.

By hand, the same release is the commands in [`.github/workflows/deploy.yml`](.github/workflows/deploy.yml), in that order.

The first deployment is `npm ci`, `npm run db:generate`, `sam build --template infra/template.yaml` with `node_modules/.bin` on `PATH`, so SAM bundles with the locked esbuild, and `sam deploy --guided`, which asks for the VPC and its subnets, the domain name and its ACM certificate, the token issuer, audience and key set URL, the brokers, and the Secrets Manager secrets: the database URL under `url`, and SASL/SCRAM credentials for the pipe and the relay. Run the migration task once from the `ClusterName` and `MigrationTaskDefinitionArn` outputs before sending traffic, and point the domain at `LoadBalancerDnsName`. A database with a private CA needs its bundle in the image and the function bundle, and its path in `DatabaseCaFile`.

### Migrations

Migrations run before the new code does, so each one must work with the release that is still running: expand now, contract later. A release adds tables, nullable or defaulted columns and indexes, and backfills them. Dropping or renaming a column, or tightening a constraint, waits for the next release, once no running code reads the old shape. A released migration is never edited; a correction is a new migration.

The migrations after `20261117120000_init` were written before this rule and convert columns in place, so upgrading a database from that first release means scaling the API, relay and reservation function to zero while the migration runs.

### Network and data

The private subnets must reach Postgres and the brokers, and AWS APIs through a NAT gateway or interface endpoints (ECR, CloudWatch Logs, X-Ray, DynamoDB, Secrets Manager, STS and EventBridge Pipes data). A new pipe starts from the oldest retained record, so orders placed before the stack existed still get their reservation. For Amazon MSK, the pipe's source becomes the cluster ARN with `ManagedStreamingKafkaParameters` and IAM or SCRAM authentication. Both tables have point-in-time recovery, deletion protection and a `Retain` policy.

Elsewhere, the runtime image starts the API, and every other process is the same image with its bundle as the command, such as `docker run <image> dist/bin/inventory-worker.mjs`.

### Alarms

Every alarm notifies the KMS-encrypted alarm topic when it fires and when it recovers. `AlarmEmail` subscribes an address to it.

| Alarm                           | Fires when                                                                          |
| ------------------------------- | ----------------------------------------------------------------------------------- |
| `api-5xx`                       | the API answers with server errors in three of five minutes                         |
| `outbox-behind`                 | the oldest unpublished event is over five minutes old, or the relay stops reporting |
| `outbox-parked`                 | any outbox event is parked                                                          |
| `reservation-queue-behind`      | the oldest order event has waited over 15 minutes for a reservation                 |
| `reservations-failing`          | ten or more reservations fail in five minutes                                       |
| `reservation-function-errors`   | the reservation function fails as a whole, such as at startup or by timing out      |
| `reservation-dlq-not-empty`     | an order event reaches the dead-letter queue                                        |
| prune or migration task failure | an EventBridge rule sees the task stop with a non-zero exit code or fail to start   |

### Runbook

**Dead-letter queue.** Read the messages and their errors in the function's logs. Once the cause is fixed, move them back; reservations are idempotent, so a redrive is safe.

```bash
aws sqs start-message-move-task --source-arn <dead-letter queue ARN> --destination-arn <reservation queue ARN>
```

**Parked outbox events.** Each parked row keeps the broker's error.

```sql
SELECT id, aggregate_id, type, parked_at, last_error FROM outbox WHERE parked_at IS NOT NULL ORDER BY seq;
```

Once the cause is fixed, such as the topic's `max.message.bytes`, requeue the order's events. They are published in their original order.

```sql
UPDATE outbox SET parked_at = NULL, last_error = NULL WHERE aggregate_id = '<order id>' AND parked_at IS NOT NULL;
```

## Failure modes

| Failure                                        | What happens                                                                                                                   |
| ---------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------ |
| Client retries after a timeout                 | Same order returned, no second event                                                                                           |
| Kafka unavailable                              | Orders still accepted; events wait in the outbox, and the relay retries with backoff                                           |
| Kafka refuses one event                        | The event and the later events of its order are parked; others flow, and the parked alarm fires                                |
| Postgres unavailable                           | Orders fail with a `500` problem document; readiness fails but liveness passes, so the load balancer keeps the tasks           |
| Client disconnects mid-request                 | Recorded once as aborted; a committed order stays, and a retry with the same key returns it                                    |
| Relay crashes mid-batch                        | Rows stay locked until its transaction aborts, then another relay sends them                                                   |
| Event delivered twice                          | The order is already settled; no reservation, no second outcome event                                                          |
| Not enough stock, or unknown sku               | Reservation recorded as rejected, order `rejected` with reason `out_of_stock`                                                  |
| DynamoDB or Postgres fails mid-reservation     | Retried: SQS redelivers the record, the worker does not commit the offset. The retry finds the reservation made the first time |
| Event for an order this database does not have | Lambda: dead-letter queue after five receives, which raises the alarm. Worker: logged and dropped                              |
| Malformed event                                | Lambda: dead-letter queue after five receives. Worker: logged and dropped                                                      |

## Not covered yet

- Cancelling an order and releasing the stock it reserved.
- A product catalogue: an unknown sku is rejected as out of stock instead of being refused when the order is placed.

## License

[MIT](LICENSE)
