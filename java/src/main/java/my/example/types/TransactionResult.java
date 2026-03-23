package my.example.types;

import com.fasterxml.jackson.annotation.JsonInclude;

@JsonInclude(JsonInclude.Include.NON_NULL)
public record TransactionResult(
        boolean success,
        String error   // null when success == true
) {}
