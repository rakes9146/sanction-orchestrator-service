package com.poc.sanction.orchestrator.parser;

import com.poc.sanction.orchestrator.domain.CanonicalPayment;
import com.poc.sanction.orchestrator.domain.CanonicalPayment.Address;
import com.poc.sanction.orchestrator.domain.CanonicalPayment.Amount;
import com.poc.sanction.orchestrator.domain.CanonicalPayment.Identifier;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

/**
 * SWIFT MT103 (legacy since November 2025, kept as a demo format). Blocks 1-4 are read by regex;
 * block 4 tags :20: :23B: :23E: :32A: :50A/F/K: :52A/D: :53A: :54A: :56A: :57A/D: :59: :59F: :70: :72: are used.
 */
@Component
public class Mt103Parser implements MessageParser {

    private static final Pattern BLOCK1 = Pattern.compile("\\{1:[A-Z]\\d{2}([A-Z0-9]{12})");
    private static final Pattern BLOCK2 = Pattern.compile("\\{2:[IO]\\d{3}([A-Z0-9]{12})");
    private static final Pattern BLOCK4 = Pattern.compile("\\{4:\\s*(.*?)\\s*-\\}", Pattern.DOTALL);
    private static final Pattern TAG = Pattern.compile("^:(\\d{2}[A-Z]?):(.*)$");
    private static final Pattern VALUE_DATE_AMOUNT = Pattern.compile("^(\\d{6})([A-Z]{3})([\\d,]+)$");
    private static final Pattern COUNTRY = Pattern.compile("^[A-Z]{2}$");
    private static final Pattern CITY_POSTAL = Pattern.compile("^(.*?)\\s+(\\d{3,})$");
    private static final Pattern NUMBERED = Pattern.compile("^(\\d)/(.*)$");

    @Override
    public String format() {
        return "MT103";
    }

    @Override
    public Mono<CanonicalPayment> parse(InboundPayment p) {
        return Mono.fromCallable(() -> parseText(p));
    }

    private CanonicalPayment parseText(InboundPayment p) {
        if (p.rawMessage() == null || !p.rawMessage().isString()) {
            throw new ParseFailure("MALFORMED_MESSAGE", "MT103 raw_message must be a string");
        }
        String text = p.rawMessage().asString();
        Matcher b4 = BLOCK4.matcher(text);
        if (!b4.find()) {
            throw new ParseFailure("MALFORMED_MESSAGE", "MT103 block 4 not found");
        }
        Map<String, String> tags = readTags(b4.group(1));
        Matcher date = tags.containsKey("32A") ? VALUE_DATE_AMOUNT.matcher(tags.get("32A").trim()) : null;
        if (date == null || !date.matches()) {
            throw new ParseFailure("MALFORMED_MESSAGE", "MT103 :32A: missing or malformed");
        }
        String valueDate = "20" + date.group(1).substring(0, 2) + "-" + date.group(1).substring(2, 4) + "-"
                + date.group(1).substring(4, 6);
        String amount = new BigDecimal(date.group(3).replace(',', '.')).setScale(2).toPlainString();

        CanonicalBuilder b = new CanonicalBuilder();
        addParty(b, tags, "DEBTOR", List.of("50K", "50F", "50A"));
        addParty(b, tags, "CREDITOR", List.of("59", "59F", "59A"));
        addAgentFromTag(b, tags, "DEBTOR_AGENT", List.of("52A", "52D"));
        addAgentFromTag(b, tags, "CREDITOR_AGENT", List.of("57A", "57D"));
        int n = 1;
        for (String tag : List.of("53A", "54A", "56A")) {
            if (tags.containsKey(tag)) {
                addAgent(b, "INTERMEDIARY_" + n++, tag, tag, tags.get(tag));
            }
        }
        Matcher m1 = BLOCK1.matcher(text);
        if (m1.find()) {
            b.addAgent("INSTRUCTING_AGENT", "block1", "BIC", bic11(m1.group(1)), country(m1.group(1)));
        }
        Matcher m2 = BLOCK2.matcher(text);
        if (m2.find()) {
            b.addAgent("INSTRUCTED_AGENT", "block2", "BIC", bic11(m2.group(1)), country(m2.group(1)));
        }
        b.addFreeText("70", "REMITTANCE", tags.get("70"));
        b.addFreeText("72", "BANK_TO_BANK", tags.get("72"));
        b.addFreeText("23E", "BANK_TO_BANK", tags.get("23E"));
        return b.build("MT103", tags.get("20") == null ? null : tags.get("20").trim(), valueDate,
                new Amount(amount, date.group(2)), p.channel(), p.direction());
    }

    /** Splits block 4 into tag -> value, joining continuation lines with a newline (the builder collapses spaces). */
    private static Map<String, String> readTags(String block4) {
        Map<String, String> tags = new LinkedHashMap<>();
        String current = null;
        StringBuilder value = new StringBuilder();
        for (String line : block4.split("\\r?\\n")) {
            Matcher m = TAG.matcher(line);
            if (m.matches()) {
                if (current != null) {
                    tags.putIfAbsent(current, value.toString());
                }
                current = m.group(1);
                value = new StringBuilder(m.group(2));
            } else if (current != null) {
                value.append('\n').append(line);
            }
        }
        if (current != null) {
            tags.putIfAbsent(current, value.toString());
        }
        return tags;
    }

    private static void addParty(CanonicalBuilder b, Map<String, String> tags, String role, List<String> options) {
        for (String tag : options) {
            String value = tags.get(tag);
            if (value == null) {
                continue;
            }
            List<String> lines = new ArrayList<>(List.of(value.split("\\n")));
            String account = null;
            if (!lines.isEmpty() && lines.getFirst().startsWith("/")) {
                account = lines.removeFirst().substring(1).trim();
            }
            if (lines.isEmpty()) {
                return;
            }
            boolean numbered = NUMBERED.matcher(lines.getFirst()).matches();
            ParsedParty party = numbered ? numberedParty(lines) : plainParty(lines);
            String addressText = party.address == null ? null : addressText(party.address);
            b.addParty(role, tag + ".name", party.name, tag + ".address", addressText, party.address,
                    tag + ".account", account, party.identifiers);
            return;
        }
    }

    private record ParsedParty(String name, Address address, List<Identifier> identifiers) {
    }

    /** 50K / 59: name on the first line, then address lines; last line may be a country, the one before city + code. */
    private static ParsedParty plainParty(List<String> lines) {
        String name = lines.getFirst().trim();
        List<String> rest = new ArrayList<>(lines.subList(1, lines.size()));
        String country = null;
        if (!rest.isEmpty() && COUNTRY.matcher(rest.getLast().trim()).matches()) {
            country = rest.removeLast().trim();
        }
        String city = null;
        String postal = null;
        if (!rest.isEmpty()) {
            Matcher m = CITY_POSTAL.matcher(rest.getLast().trim());
            if (m.matches()) {
                rest.removeLast();
                city = m.group(1);
                postal = m.group(2);
            }
        }
        Address address = rest.isEmpty() && city == null && country == null ? null
                : new Address(rest.stream().map(String::trim).toList(), city, null, postal, country);
        return new ParsedParty(name, address, List.of());
    }

    /** 50F / 59F: "1/name", "2/address", "3/CC/town", then 4-8 carry DOB, place of birth, ids (parsing map). */
    private static ParsedParty numberedParty(List<String> lines) {
        String name = null;
        List<String> street = new ArrayList<>();
        String country = null;
        String city = null;
        List<Identifier> ids = new ArrayList<>();
        for (String line : lines) {
            Matcher m = NUMBERED.matcher(line);
            if (!m.matches()) {
                continue;
            }
            String v = m.group(2).trim();
            switch (m.group(1)) {
                case "1" -> name = name == null ? v : name;
                case "2" -> street.add(v);
                case "3" -> {
                    String[] cc = v.split("/", 2);
                    country = cc[0];
                    city = cc.length > 1 ? cc[1] : null;
                }
                case "4" -> ids.add(new Identifier("DOB", v));
                case "5" -> ids.add(new Identifier("PLACE_OF_BIRTH", v));
                case "6" -> ids.add(new Identifier("CUSTOMER_ID", v));
                case "7" -> ids.add(new Identifier("NATIONAL_ID", v));
                default -> ids.add(new Identifier("ADDITIONAL", v));
            }
        }
        Address address = street.isEmpty() && city == null && country == null ? null
                : new Address(street, city, null, null, country);
        return new ParsedParty(name, address, ids);
    }

    private static String addressText(Address a) {
        List<String> parts = new ArrayList<>(a.lines());
        if (a.city() != null) {
            parts.add(a.postalCode() == null ? a.city() : a.city() + " " + a.postalCode());
        }
        if (a.country() != null) {
            parts.add(a.country());
        }
        return String.join(", ", parts);
    }

    private static void addAgentFromTag(CanonicalBuilder b, Map<String, String> tags, String role, List<String> opts) {
        for (String tag : opts) {
            if (tags.containsKey(tag)) {
                addAgent(b, role, tag, tag, tags.get(tag));
                return;
            }
        }
    }

    /** Option A carries a BIC (optionally after a "/account" line); option D carries name and address lines. */
    private static void addAgent(CanonicalBuilder b, String role, String path, String tag, String value) {
        List<String> lines = new ArrayList<>(List.of(value.split("\\n")));
        if (!lines.isEmpty() && lines.getFirst().startsWith("/")) {
            lines.removeFirst();
        }
        if (lines.isEmpty()) {
            return;
        }
        if (tag.endsWith("D")) {
            b.addAgent(role, path, "NAME", String.join(" ", lines), null);
        } else {
            String bic = lines.getLast().trim();
            b.addAgent(role, path, "BIC", bic, country(bic));
        }
    }

    private static String bic11(String logicalTerminal) {
        return logicalTerminal.substring(0, 8) + logicalTerminal.substring(9);
    }

    private static String country(String bic) {
        return bic.length() >= 6 ? bic.substring(4, 6) : null;
    }
}
