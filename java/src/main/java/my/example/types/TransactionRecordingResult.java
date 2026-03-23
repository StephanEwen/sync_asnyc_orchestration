package my.example.types;

import com.fasterxml.jackson.annotation.JsonInclude;

/** Result received back from the transactions service, either as a sync HTTP response
 *  or via the {@code transactions-response} Kafka topic / callback handler. */
@JsonInclude(JsonInclude.Include.NON_NULL)
public record TransactionRecordingResult(
        boolean success,
        String error   // null when success == true
) {}
