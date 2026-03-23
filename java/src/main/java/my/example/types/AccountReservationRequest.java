package my.example.types;

/** Payload sent to the accounts service (sync) or to the accounts-reserve topic (async). */
public record AccountReservationRequest(
        String accountId,
        double amount
) {}
