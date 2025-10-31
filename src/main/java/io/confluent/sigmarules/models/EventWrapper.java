package io.confluent.sigmarules.models;

import java.util.LinkedHashMap;

public class EventWrapper {

    private final LinkedHashMap<?, ?> event;

    public EventWrapper(LinkedHashMap<?, ?> event) {
        this.event = event;
    }

    public LinkedHashMap<?, ?> getEvent() {
        return this.event;
    }

}
