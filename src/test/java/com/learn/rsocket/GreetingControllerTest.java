package com.learn.rsocket;

import com.learn.rsocket.model.Message;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.reactive.AutoConfigureWebTestClient;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.messaging.rsocket.RSocketRequester;
import reactor.test.StepVerifier;

import java.net.URI;

/**
 * Boots a real server on a random port and drives it through a real RSocket
 * client over WebSocket. StepVerifier is the canonical way to assert on
 * reactive streams — it consumes the publisher and lets you check each emission.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@AutoConfigureWebTestClient
class GreetingControllerTest {

    @Autowired
    RSocketRequester.Builder builder;

    @org.springframework.beans.factory.annotation.Value("${local.server.port}")
    int port;

    private RSocketRequester requester() {
        return builder.websocket(URI.create("ws://localhost:" + port + "/rsocket"));
    }

    @Test
    void requestResponse() {
        StepVerifier.create(requester().route("greet")
                        .data(new Message("test", "world"))
                        .retrieveMono(Message.class))
                .assertNext(m -> {
                    assert m.origin().equals("server");
                    assert m.text().contains("world");
                })
                .verifyComplete();
    }

    @Test
    void requestStream() {
        StepVerifier.create(requester().route("stream")
                        .data(new Message("test", "x"))
                        .retrieveFlux(Message.class)
                        .take(3))
                .expectNextCount(3)
                .verifyComplete();
    }

    @Test
    void requestChannel() {
        var outbound = reactor.core.publisher.Flux.just(
                new Message("test", "a"),
                new Message("test", "b"));

        StepVerifier.create(requester().route("channel")
                        .data(outbound)
                        .retrieveFlux(Message.class)
                        .take(2))
                .expectNextCount(2)
                .verifyComplete();
    }
}
