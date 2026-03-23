# Restate Sync/Async RPC Example

Demonstrates how Restate lets you write a workflow as plain sequential code that is
**agnostic to whether downstream calls are synchronous or asynchronous**.

Both the TypeScript (`typescript/`) and Java (`java/`) versions implement the same
transaction-processing workflow:

1. Reserve funds from the source account
2. Post the transaction record

Each step is dispatched in whichever mode the caller requests (`sync` or `async`).
From the workflow's perspective the code looks identical — it just `await`s a result —
regardless of whether that result arrived in milliseconds via HTTP or hours later via Kafka.

---

## How it works

```
                     ┌─────────────────────────────────────────┐
  POST /TxnProcessor │  run(ctx, txn)                          │
  ─────────────────► │                                         │
                     │  runStep(reserveAccount)                │
    sync mode ──────►│    ctx.run(() -> HTTP POST /reserve) ──►│──► accounts-service
                     │    ◄─────────────────────────────────── │
                     │                                         │
   async mode ──────►│    ctx.run(() -> publish to Kafka) ────►│──► accounts-reserve topic
                     │    ctx.promise("accounts-response")     │
                     │         .await()  ← SUSPENDS HERE       │
                     │                                         │
                     │              (later...)                 │
  POST /TxnProcessor │                                         │
  /accountReservation│  accountReservationCallback(result)     │
  Callback ─────────►│    ctx.promiseHandle(...).resolve(result)│
                     │         ─── workflow wakes up ───       │
                     │                                         │
                     │  runStep(postTransaction) ...           │
                     └─────────────────────────────────────────┘
```

The durable promise survives crashes and restarts.  If the service goes down while
waiting, Restate re-delivers the resolved value when it comes back up.

---

## Prerequisites

| Component | Purpose |
|-----------|---------|
| [Restate Server](https://restate.dev/docs/restate-server/overview/) | Orchestration engine, runs locally or on K8s |
| Apache Kafka | Message bus for async mode (any Kafka-compatible broker works) |
| JDK 17+ / Node 20+ | Runtime for the Java / TypeScript service |

---

## Running locally (no Kafka needed — sync mode only)

### TypeScript

```bash
cd typescript
npm install
npm run dev          # starts on port 9080
```

### Java

```bash
cd java
mvn compile exec:java   # starts on port 9080
```

### Register the service with Restate

```bash
# In a separate terminal (Restate server must be running)
restate deployments register http://localhost:9080
```

### Invoke with sync mode

```bash
curl -X POST http://localhost:8080/TxnProcessor/txn-001/run \
  -H "Content-Type: application/json" \
  -d '{
    "id": "txn-001",
    "amount": 250.00,
    "sourceAccount": "acc-A",
    "destinationAccount": "acc-B",
    "mode": "sync"
  }'
```

---

## Wiring up the sync URLs

In sync mode the workflow makes direct HTTP calls.  Replace the placeholder URLs with
your real service endpoints:

### TypeScript — `typescript/src/app.ts`

```typescript
// Line ~27 — account reservation step
syncUrl: "https://accounts/reserve",        // ← replace with real URL

// Line ~36 — transaction recording step
syncUrl: "https://transactions/post",       // ← replace with real URL
```

### Java — `java/src/main/java/my/example/TxnProcessor.java`

```java
// Inside run(), Step 1 (~line 65)
"https://accounts/reserve",      // ← replace with real URL

// Inside run(), Step 2 (~line 78)
"https://transactions/post",     // ← replace with real URL
```

The services at those URLs receive a JSON POST and must respond with the matching
result shape (`AccountReservationResult` / `TransactionRecordingResult`).

---

## Wiring up Kafka (async mode)

### 1 — Configure Kafka in Restate

Add the Kafka cluster to your Restate server configuration (`restate.toml` or
environment):

```toml
[ingress.kafka-clusters.my-cluster]
bootstrap-servers = ["kafka:9092"]
```

Or as an environment variable when starting Restate:

```
RESTATE_INGRESS__KAFKA_CLUSTERS__MY_CLUSTER__BOOTSTRAP_SERVERS=kafka:9092
```

### 2 — Create the Kafka topics

The workflow publishes **outbound** events to two topics (one per step) and expects
**inbound** callback events on two other topics:

| Direction | Topic name | Used for |
|-----------|-----------|---------|
| Outbound (service → Kafka) | `accounts-reserve` | Tells the accounts service to reserve funds |
| Outbound (service → Kafka) | `transactions-post` | Tells the transactions service to post the ledger entry |
| Inbound (Kafka → Restate) | `accounts-response` | Carries the accounts-service reply back to Restate |
| Inbound (Kafka → Restate) | `transactions-response` | Carries the transactions-service reply back to Restate |

Create them (example using `kafka-topics.sh`):

```bash
kafka-topics.sh --bootstrap-server kafka:9092 --create --topic accounts-reserve      --partitions 12
kafka-topics.sh --bootstrap-server kafka:9092 --create --topic transactions-post      --partitions 12
kafka-topics.sh --bootstrap-server kafka:9092 --create --topic accounts-response      --partitions 12
kafka-topics.sh --bootstrap-server kafka:9092 --create --topic transactions-response  --partitions 12
```

### 3 — Register Kafka subscriptions in Restate

Restate acts as a Kafka consumer for the inbound topics and routes each message to
the appropriate handler.  Register the subscriptions via the Restate Admin API:

```bash
# accounts-response → accountReservationCallback
curl -X POST http://localhost:9070/subscriptions \
  -H "Content-Type: application/json" \
  -d '{
    "source":  "kafka://my-cluster/accounts-response",
    "sink":    "service://TxnProcessor/accountReservationCallback",
    "options": {}
  }'

# transactions-response → transactionRecordingCallback
curl -X POST http://localhost:9070/subscriptions \
  -H "Content-Type: application/json" \
  -d '{
    "source":  "kafka://my-cluster/transactions-response",
    "sink":    "service://TxnProcessor/transactionRecordingCallback",
    "options": {}
  }'
```

`my-cluster` must match the cluster name configured in step 1.

### 4 — Implement the outbound publish

The `ctx.run("Send event to …")` blocks in both implementations currently print to
stdout as a stub.  Replace them with your real Kafka producer call, e.g. using the
Kafka clients for Java or TypeScript:

```java
// Java — inside TxnProcessor.runStep, ASYNC branch
ctx.run("Send event to " + step.asyncSendTopic(), () -> {
    producer.send(new ProducerRecord<>(
        step.asyncSendTopic(),
        ctx.key(),                              // message key = workflow / transaction ID
        MAPPER.writeValueAsString(step.input())
    ));
});
```

```typescript
// TypeScript — inside runStep, async branch
await ctx.run("Send event to topic " + asyncSendTopic, async () => {
    await producer.send({
        topic: asyncSendTopic,
        messages: [{ key: ctx.key(), value: JSON.stringify(input) }],
    });
});
```

---

## Critical: Kafka message key = workflow ID

Restate uses the **Kafka message key** as the workflow key (the transaction ID) to
route inbound callback messages to the correct running workflow instance.

**The messages that arrive on `accounts-response` and `transactions-response` must be
keyed by the transaction ID** (`txn.id` / `ctx.key()`).  If the key is absent or
wrong, Restate will attempt to route the message to a nonexistent (or the wrong)
workflow instance and the promise will never be resolved.

When your accounts / transactions service produces its reply message it must set the
Kafka message key to the transaction ID it received in the request payload.

---

## When you cannot key Kafka messages by workflow ID

Some messaging systems or third-party services do not let you control the Kafka
message key (e.g. the key is set by the producing service, or the broker uses a
different partitioning scheme).

In that case, introduce a small **delegating Restate service** that sits between Kafka
and the workflow.  Restate routes the Kafka message to this service (key-free or
keyed differently), and the service extracts the workflow ID from the payload and
forwards the callback to the correct workflow instance:

```java
/**
 * Receives account-reservation results from Kafka (any key), extracts the
 * transaction ID from the payload, and forwards the callback to the right
 * workflow instance.
 *
 * Register a Kafka subscription pointing at this handler instead of directly
 * at TxnProcessor/accountReservationCallback.
 */
@Service
public class AccountsResponseRouter {

    @Handler
    public void route(Context ctx, AccountsResponseEnvelope envelope) {
        // The transaction ID is embedded in the payload by the accounts service.
        String transactionId = envelope.transactionId();

        // Use the generated typed client to call the workflow callback.
        // Restate ensures exactly-once delivery even if this handler retries.
        TxnProcessorClient.fromContext(ctx)
                .accountReservationCallback(transactionId, envelope.result())
                .send();
    }
}
```

Register an `accounts-response` subscription pointing at
`service://AccountsResponseRouter/route` instead of directly at the workflow callback.
The router is a plain `@Service` (stateless), so it has no key constraints.  It does
the key translation and hands off to the keyed workflow — giving you the same
end-to-end exactly-once guarantee without requiring the Kafka producer to set the key.

The same pattern applies to `TransactionRecordingResult`; add a `TransactionsResponseRouter`
with the same structure.
