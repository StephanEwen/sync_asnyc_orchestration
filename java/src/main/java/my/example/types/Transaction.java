package my.example.types;

/**
 * Incoming request to the transaction processor workflow.
 * The {@code id} field doubles as the Restate workflow key, which is used to
 * route asynchronous callback messages back to the correct workflow instance.
 */
public record Transaction(
        String id,
        double amount,
        String sourceAccount,
        String destinationAccount,
        Mode mode
) {}
