package com.learn.rsocket.client;

import com.learn.rsocket.model.Message;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.CommandLineRunner;
import org.springframework.context.annotation.Profile;
import org.springframework.messaging.rsocket.RSocketRequester;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.net.URI;
import java.time.Duration;

/**
 * Runs against a server already started on port 8080.
 *
 *   mvn spring-boot:run                              # starts the server
 *   mvn spring-boot:run -Dspring-boot.run.profiles=client   # runs this client
 *
 * The @Profile("client") gate keeps this from auto-running on the server JVM.
 */
@Component
@Profile("client")
public class DemoClient implements CommandLineRunner {

    private final RSocketRequester.Builder builder;

    @Value("${demo.server-url:ws://localhost:8080/rsocket}")
    private String serverUrl;

    public DemoClient(RSocketRequester.Builder builder) {
        this.builder = builder;
    }

    @Override
    public void run(String... args) {
        RSocketRequester requester = builder.websocket(URI.create(serverUrl));

        System.out.println("\n=== 1. Request-Response ===");
        Mono<Message> reply = requester.route("greet")
                .data(new Message("client", "world"))
                .retrieveMono(Message.class);
        // .block() turns the reactive Mono into a synchronous call — fine for a demo,
        // but in real reactive code you would chain operators instead.
        System.out.println("reply: " + reply.block());

        System.out.println("\n=== 2. Fire-and-Forget ===");
        requester.route("log")
                .data(new Message("client", "just logging this"))
                .send()
                .block();
        System.out.println("(no reply expected)");

        System.out.println("\n=== 3. Request-Stream (taking 5 ticks) ===");
        Flux<Message> stream = requester.route("stream")
                .data(new Message("client", "stream-demo"))
                .retrieveFlux(Message.class)
                .take(5);
        stream.doOnNext(m -> System.out.println("got: " + m)).blockLast();

        System.out.println("\n=== 4. Request-Channel (3 in, 3 out) ===");
        Flux<Message> outbound = Flux.interval(Duration.ofMillis(500))
                .take(3)
                .map(i -> new Message("client", "msg-" + i));
        requester.route("channel")
                .data(outbound)
                .retrieveFlux(Message.class)
                .doOnNext(m -> System.out.println("got: " + m))
                .blockLast();

        System.out.println("\nDone. Client exits now — nothing keeps the JVM alive once run() returns.");
    }
}
