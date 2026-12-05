package org.mifos.connector.mojaloop.config;

/**
 * The {@code dfspids} list, as a {@code @Value} expression. It was split on "," only, so the shipped default
 * "greenbank, bluebank" opened workers for " bluebank" (with the space), and bluebank's jobs were never picked up
 * (PHEE-508). Each entry is trimmed now.
 */
public final class DfspIds {

    public static final String VALUE = "#{'${dfspids}'.trim().split('\\s*,\\s*')}";

    private DfspIds() {}
}
