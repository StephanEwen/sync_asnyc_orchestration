package my.example;

import dev.restate.sdk.endpoint.Endpoint;
import dev.restate.sdk.http.vertx.RestateHttpServer;

public class AppMain {

    public static void main(String[] args) {
        RestateHttpServer.listen(
                Endpoint.bind(new TxnProcessor()),
                9080
        );
    }
}
