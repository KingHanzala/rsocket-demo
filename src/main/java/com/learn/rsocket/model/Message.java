package com.learn.rsocket.model;

import java.time.Instant;

public record Message(String origin, String text, Instant timestamp) {
    public Message(String origin, String text) {
        this(origin, text, Instant.now());
    }
}
