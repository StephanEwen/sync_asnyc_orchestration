package my.example;

import com.fasterxml.jackson.databind.ObjectMapper;
import dev.restate.sdk.SharedWorkflowContext;
import dev.restate.sdk.WorkflowContext;
import dev.restate.sdk.annotation.Shared;
import dev.restate.sdk.annotation.Workflow;
import dev.restate.sdk.common.DurablePromiseKey;
import my.example.types.*;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;

/**
 * Transaction processor workflow.
 *
 * <p>Executes two sequential steps — account reservation and transaction recording — each of which
 * can run in either <em>sync</em> or <em>async</em> mode depending on the {@link Mode} field of
 * the incoming {@link Transaction}.  From the {@code run} handler's perspective the two modes look
 * identical: both are a plain {@code await}.  The divergence is hidden inside {@link #runStep}.
 *
 * <p><strong>Sync mode</strong>: makes a direct HTTP POST to the downstream service and returns
 * the response.
 *
 * <p><strong>Async mode</strong>: publishes an event to a topic (stub: logs to stdout) and then
 * suspends on a {@link DurablePromiseKey durable promise}.  The downstream service calls one of
 * the {@code @Shared} callback handlers when it is done, which resolves the promise and wakes the
 * workflow back up.
 */
@Workflow
public class TxnProcessor {

    // -------------------------------------------------------------------------
    // Promise keys — named identifiers for the durable promises this workflow
    // can wait on.  They survive crashes and replays; the values are stored by
    // the Restate server until the corresponding callback resolves them.
    // -------------------------------------------------------------------------

    private static final DurablePromiseKey<AccountReservationResult> ACCOUNTS_RESPONSE =
            DurablePromiseKey.of("accounts-response", AccountReservationResult.class);

    private static final DurablePromiseKey<TransactionRecordingResult> TRANSACTIONS_RESPONSE =
            DurablePromiseKey.of("transactions-response", TransactionRecordingResult.class);

    // -------------------------------------------------------------------------
    // Shared HTTP client and JSON mapper — created once per JVM, safe to reuse
    // -------------------------------------------------------------------------

    private static final HttpClient HTTP_CLIENT = HttpClient.newHttpClient();
    private static final ObjectMapper MAPPER = new ObjectMapper();

    // =========================================================================
    // Main workflow handler — runs once per transaction ID (workflow key)
    // =========================================================================

    @Workflow
    public TransactionResult run(WorkflowContext ctx, Transaction txn) {

        // Step 1: Reserve the amount from the source account.
        //
        // Sync URL  → replace with the real accounts-service endpoint.
        // Async topic → name of the Kafka topic the accounts service reads from.
        // Response promise → resolved by accountReservationCallback once the
        //                    accounts service posts its result back.
        AccountReservationResult accountsResult = runStep(
                ctx,
                new Step<>(
                        new AccountReservationRequest(txn.sourceAccount(), txn.amount()),
                        AccountReservationResult.class,
                        "https://accounts/reserve",      // ← sync: point at your accounts service
                        "accounts-reserve",              // ← async: Kafka topic consumed by accounts service
                        ACCOUNTS_RESPONSE
                ),
                txn.mode()
        );

        // Step 2: Post the transaction record to the ledger service.
        TransactionRecordingResult transactionsResult = runStep(
                ctx,
                new Step<>(
                        txn,
                        TransactionRecordingResult.class,
                        "https://transactions/post",     // ← sync: point at your transactions service
                        "transactions-post",             // ← async: Kafka topic consumed by transactions service
                        TRANSACTIONS_RESPONSE
                ),
                txn.mode()
        );

        return new TransactionResult(true, null);
    }

    // =========================================================================
    // Shared callback handlers — invoked by downstream services (or by Restate
    // on behalf of a Kafka consumer) to deliver async results back into a
    // running workflow instance.
    //
    // @Shared means these may run concurrently with the main run() handler.
    // They do NOT advance the workflow execution journal themselves; they only
    // resolve the durable promise that the suspended run() is waiting on.
    // =========================================================================

    /** Called by the accounts service (or a Kafka→Restate subscription) when the
     *  account reservation has completed. */
    @Shared
    public void accountReservationCallback(SharedWorkflowContext ctx, AccountReservationResult result) {
        ctx.promiseHandle(ACCOUNTS_RESPONSE).resolve(result);
    }

    /** Called by the transactions service (or a Kafka→Restate subscription) when the
     *  transaction has been recorded. */
    @Shared
    public void transactionRecordingCallback(SharedWorkflowContext ctx, TransactionRecordingResult result) {
        ctx.promiseHandle(TRANSACTIONS_RESPONSE).resolve(result);
    }

    // =========================================================================
    // runStep — abstracts the sync / async communication pattern
    // =========================================================================

    /**
     * Executes a single workflow step either synchronously (HTTP request/response)
     * or asynchronously (publish event, then suspend on a durable promise).
     *
     * <p>Both branches are wrapped inside {@code ctx.run()} or represent
     * durable-promise awaits, so the workflow journal records exactly what
     * happened.  On replay after a crash, completed steps are skipped and
     * suspended promises are resumed with their stored values.
     *
     * @param <I> type of the request payload sent to the downstream service
     * @param <O> type of the result returned by the downstream service
     */
    private <I, O> O runStep(WorkflowContext ctx, Step<I, O> step, Mode mode) {
        return switch (mode) {

            case SYNC ->
                // ctx.run journals the HTTP call.  If the workflow crashes after
                // the HTTP response arrives but before the next journal entry is
                // written, Restate replays this entry from the journal rather than
                // issuing a second HTTP request.
                ctx.run(
                        "Call " + step.syncUrl(),
                        step.outputClass(),
                        () -> {
                            String body = MAPPER.writeValueAsString(step.input());
                            HttpRequest request = HttpRequest.newBuilder()
                                    .uri(URI.create(step.syncUrl()))
                                    .POST(HttpRequest.BodyPublishers.ofString(body))
                                    .header("Content-Type", "application/json")
                                    .build();
                            HttpResponse<String> response =
                                    HTTP_CLIENT.send(request, HttpResponse.BodyHandlers.ofString());
                            return MAPPER.readValue(response.body(), step.outputClass());
                        }
                );

            case ASYNC -> {
                // Publish the event (journaled so it is sent exactly once).
                ctx.run("Send event to " + step.asyncSendTopic(), () ->
                        // TODO: replace with real Kafka / messaging publish call
                        System.out.println("Sending event to topic "
                                + step.asyncSendTopic() + ": "
                                + MAPPER.writeValueAsString(step.input()))
                );

                // Suspend until the downstream service calls back via one of
                // the @Shared handlers above, which resolves this promise.
                yield ctx.promise(step.asyncResponseKey()).future().await();
            }
        };
    }

    // =========================================================================
    // Step — configuration bundle for a single workflow step
    // =========================================================================

    /**
     * Bundles the configuration for one step so that {@link #runStep} can be
     * generic over both the input type {@code I} and the output type {@code O}.
     *
     * @param input            request payload to send downstream
     * @param outputClass      {@code Class<O>} used by the Restate SDK / Jackson
     *                         to deserialize the response in sync mode
     * @param syncUrl          HTTP endpoint to POST to in sync mode
     * @param asyncSendTopic   Kafka topic to publish to in async mode
     * @param asyncResponseKey durable promise key this step waits on in async mode
     */
    private record Step<I, O>(
            I input,
            Class<O> outputClass,
            String syncUrl,
            String asyncSendTopic,
            DurablePromiseKey<O> asyncResponseKey
    ) {}
}
