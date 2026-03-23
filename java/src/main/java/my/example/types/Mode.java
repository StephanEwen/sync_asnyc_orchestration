package my.example.types;

import com.fasterxml.jackson.annotation.JsonProperty;

public enum Mode {
    @JsonProperty("sync")
    SYNC,

    @JsonProperty("async")
    ASYNC
}
