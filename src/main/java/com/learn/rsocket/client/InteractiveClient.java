package com.learn.rsocket.client;

import com.learn.rsocket.model.Message;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.CommandLineRunner;
import org.springframework.context.annotation.Profile;
import org.springframework.messaging.rsocket.RSocketRequester;
import org.springframework.stereotype.Component;
import reactor.core.Disposable;
import reactor.core.publisher.Sinks;

import java.net.URI;
import java.util.Scanner;

/**
 * Interactive REPL for exercising all four RSocket interaction models.
 *
 *   mvn spring-boot:run                                       # server (terminal 1)
 *   mvn spring-boot:run -D"spring-boot.run.profiles=repl"     # this client (terminal 2)
 *
 * Every publisher in this file (and in GreetingController) is wrapped with
 * .log("category") so you can read the Reactive Streams lifecycle as text:
 *   onSubscribe → request(N) → onNext → onComplete / onError / cancel
 *
 * In parallel, io.rsocket.FrameLogger prints every frame on the wire
 * (SETUP, REQUEST_*, PAYLOAD, REQUEST_N, CANCEL). Reading those two streams
 * side-by-side is the whole point: you see the reactive contract AND the
 * protocol that implements it.
 */
@Component
@Profile("repl")
public class InteractiveClient implements CommandLineRunner {

    private final RSocketRequester.Builder builder;

    @Value("${demo.server-url:ws://localhost:8080/rsocket}")
    private String serverUrl;

    public InteractiveClient(RSocketRequester.Builder builder) {
        this.builder = builder;
    }

    @Override
    public void run(String... args) {
        RSocketRequester requester = builder.websocket(URI.create(serverUrl));
        Scanner in = new Scanner(System.in);

        banner();

        while (true) {
            printMenu();
            String choice = in.hasNextLine() ? in.nextLine().trim() : "q";
            try {
                switch (choice) {
                    case "1" -> requestResponse(requester, in);
                    case "2" -> fireAndForget(requester, in);
                    case "3" -> requestStream(requester, in);
                    case "4" -> requestChannel(requester, in);
                    case "q", "Q", "" -> { System.out.println("bye."); return; }
                    default -> System.out.println("unknown choice: " + choice);
                }
            } catch (Exception e) {
                System.out.println("error: " + e.getMessage());
            }
        }
    }

    private void banner() {
        System.out.println("""

                ================================================================
                  RSocket Reactive Streams Playground
                  Server: %s
                ----------------------------------------------------------------
                  Reactor lifecycle logs are prefixed with [client.*] / [server.*]
                  RSocket frame logs are prefixed with [io.rsocket.FrameLogger]
                  Watch both streams interleave — that is the learning material.
                ================================================================
                """.formatted(serverUrl));
    }

    private void printMenu() {
        System.out.print("""

                Pick a model:
                  1) Request-Response   (Mono in,  Mono out)
                  2) Fire-and-Forget    (Mono in,  no reply)
                  3) Request-Stream     (Mono in,  Flux out)   <- best for backpressure
                  4) Request-Channel    (Flux in,  Flux out)   <- bidirectional
                  q) Quit
                > """);
    }

    // ----------------------------------------------------------------------
    // 1) Request-Response
    // ----------------------------------------------------------------------
    private void requestResponse(RSocketRequester req, Scanner in) {
        System.out.print("Your name: ");
        String name = in.nextLine();

        Message reply = req.route("greet")
                .data(new Message("client", name))
                .retrieveMono(Message.class)
                .log("client.request-response")
                .block();

        System.out.println("\n  reply -> " + reply);
        System.out.println("\n  What you should see in the logs:");
        System.out.println("    [io.rsocket.FrameLogger]  REQUEST_RESPONSE  stream=N");
        System.out.println("    [io.rsocket.FrameLogger]  PAYLOAD           stream=N  flags=Complete|Next");
        System.out.println("    [client.request-response] onSubscribe / request(unbounded) / onNext / onComplete");
    }

    // ----------------------------------------------------------------------
    // 2) Fire-and-Forget
    // ----------------------------------------------------------------------
    private void fireAndForget(RSocketRequester req, Scanner in) {
        System.out.print("Message to log on the server: ");
        String text = in.nextLine();

        req.route("log")
                .data(new Message("client", text))
                .send()
                .log("client.fire-and-forget")
                .block();

        System.out.println("\n  sent. No reply will arrive. (Look at the server console for the print.)");
        System.out.println("\n  What you should see in the logs:");
        System.out.println("    [io.rsocket.FrameLogger]  REQUEST_FNF  stream=N");
        System.out.println("    (no PAYLOAD frame comes back — that is what 'fire and forget' means)");
    }

    // ----------------------------------------------------------------------
    // 3) Request-Stream — with explicit backpressure
    // ----------------------------------------------------------------------
    private void requestStream(RSocketRequester req, Scanner in) {
        int take = readInt(in, "How many ticks to take", 5);
        int prefetch = readInt(in, "limitRate / prefetch (try 4 to see REQUEST_N clearly)", 4);

        System.out.println("\n  Subscribing. Watch for one REQUEST_N frame per ~" + prefetch
                + " PAYLOADs, then a CANCEL when .take(" + take + ") completes.\n");

        req.route("stream")
                .data(new Message("client", "stream-demo"))
                .retrieveFlux(Message.class)
                .limitRate(prefetch)
                .take(take)
                .log("client.stream")
                .doOnNext(m -> System.out.println("  recv -> " + m))
                .blockLast();

        System.out.println("\n  Stream finished. Recap:");
        System.out.println("    REQUEST_STREAM frame opened the stream with initialN=" + prefetch);
        System.out.println("    Server emitted PAYLOAD frames; client sent REQUEST_N as it consumed");
        System.out.println("    .take(" + take + ") triggered a CANCEL frame to stop the server early");
    }

    // ----------------------------------------------------------------------
    // 4) Request-Channel — bridge stdin to a reactive Flux
    // ----------------------------------------------------------------------
    private void requestChannel(RSocketRequester req, Scanner in) {
        // Sinks is the canonical way to push imperative input (stdin) into a
        // reactive Publisher. unicast() = exactly one subscriber will consume
        // the Flux — perfect for this 1:1 bridge to RSocket.
        Sinks.Many<Message> outbound = Sinks.many().unicast().onBackpressureBuffer();

        System.out.println("\n  Channel open. Type a message and press enter to send.");
        System.out.println("  Type '/end' to close the outbound side (server will finish too).\n");

        Disposable subscription = req.route("channel")
                .data(outbound.asFlux().log("client.channel.outbound"))
                .retrieveFlux(Message.class)
                .log("client.channel.inbound")
                .doOnNext(m -> System.out.println("  recv <- " + m))
                .subscribe();

        while (true) {
            System.out.print("  send> ");
            String line = in.hasNextLine() ? in.nextLine() : "/end";
            if ("/end".equals(line)) {
                outbound.tryEmitComplete();
                break;
            }
            // tryEmitNext returns an EmitResult; in real code you'd check it
            // and react to FAILURE codes (e.g. overflow). For learning, fine.
            outbound.tryEmitNext(new Message("client", line));
        }

        // Give the server a moment to flush any in-flight replies before tearing down.
        try { Thread.sleep(300); } catch (InterruptedException ignored) {}
        subscription.dispose();

        System.out.println("\n  Channel closed. What you should have noticed:");
        System.out.println("    A single REQUEST_CHANNEL frame opened the conversation");
        System.out.println("    PAYLOAD frames flowed in BOTH directions on the same stream ID");
        System.out.println("    onComplete fired on the outbound side first, then inbound");
    }

    private int readInt(Scanner in, String prompt, int defaultValue) {
        System.out.print(prompt + " [" + defaultValue + "]: ");
        String s = in.nextLine().trim();
        if (s.isEmpty()) return defaultValue;
        try { return Integer.parseInt(s); }
        catch (NumberFormatException e) {
            System.out.println("  not a number, using " + defaultValue);
            return defaultValue;
        }
    }
}
