package com.poc.sanction.orchestrator.util;

import java.time.DayOfWeek;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;

/** Business-day arithmetic for the RFI window. Weekends are skipped; bank holidays are not modelled in the POC. */
public final class BusinessDays {

    private BusinessDays() {
    }

    public static Instant add(Instant from, int days) {
        ZonedDateTime t = from.atZone(ZoneOffset.UTC);
        int remaining = days;
        while (remaining > 0) {
            t = t.plusDays(1);
            if (t.getDayOfWeek() != DayOfWeek.SATURDAY && t.getDayOfWeek() != DayOfWeek.SUNDAY) {
                remaining--;
            }
        }
        return t.toInstant();
    }
}
