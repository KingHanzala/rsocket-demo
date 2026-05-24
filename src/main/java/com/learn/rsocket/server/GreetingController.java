package com.learn.rsocket.server;

import com.learn.rsocket.model.Message;
import org.springframework.messaging.handler.annotation.MessageMapping;
import org.springframework.stereotype.Controller;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.time.Duration;

// .log("name") on any publisher prints the reactive lifecycle:
//   onSubscribe → request(N) → onNext(...) → onComplete | onError | cancel
// That is exactly the Reactive Streams contract you are learning.

/**
 * Demonstrates the four RSocket interaction models.
 *
 * Each @MessageMapping value is a "route" — clients address one of these by name.
 * Think of routes like URLs, but the response shape (Mono vs Flux) determines
 * which interaction model is used. There is no need to declare it explicitly.
 */
@Controller
public class GreetingController {

    // 1) Request-Response: one Message in, one Message out (like HTTP).
    @MessageMapping("greet")
    public Mono<Message> greet(Message request) {
        return Mono.just(new Message("server",
                        "Hello, " + request.text() + "! (you said it at " + request.timestamp() + ")"))
                .log("server.request-response");
    }

    // 2) Fire-and-Forget: client sends, server processes, no reply.
    //    Returning Mono<Void> tells Spring this is fire-and-forget.
    @MessageMapping("log")
    public Mono<Void> log(Message request) {
        return Mono.<Void>fromRunnable(() ->
                        System.out.println("[server] fire-and-forget received: "
                                + request.origin() + " -> " + request.text()))
                .log("server.fire-and-forget");
    }

    // 3) Request-Stream: one request in, many responses out.
    //    Server emits a Message every second. Client controls how many it
    //    consumes (backpressure) via .limitRate / .take on the Flux.
    //    Watch the server log for request(N) signals — that is the client
    //    asking for more, and proves backpressure is end-to-end.
    @MessageMapping("stream")
    public Flux<Message> stream(Message request) {
        return Flux.interval(Duration.ofSeconds(1))
                .map(tick -> new Message("server",
                        "Tick #" + tick + " for '" + request.text() + "'"))
                .log("server.stream");
    }

    // 4) Request-Channel: many requests in, many responses out (bidirectional).
    //    For each Message the client sends, the server emits an acknowledgement.
    //    Both directions are logged so you can see them interleave.
    @MessageMapping("channel")
    public Flux<Message> channel(Flux<Message> incoming) {
        return incoming
                .log("server.channel.inbound")
                .map(msg -> new Message("server",
                        "ack '" + msg.text() + "' from " + msg.origin()))
                .log("server.channel.outbound");
    }
}
