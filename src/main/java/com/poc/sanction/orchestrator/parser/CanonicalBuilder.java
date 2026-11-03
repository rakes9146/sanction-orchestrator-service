package com.poc.sanction.orchestrator.parser;

import com.poc.sanction.orchestrator.domain.CanonicalPayment;
import com.poc.sanction.orchestrator.domain.CanonicalPayment.Address;
import com.poc.sanction.orchestrator.domain.CanonicalPayment.Agent;
import com.poc.sanction.orchestrator.domain.CanonicalPayment.Amount;
import com.poc.sanction.orchestrator.domain.CanonicalPayment.FreeText;
import com.poc.sanction.orchestrator.domain.CanonicalPayment.Identifier;
import com.poc.sanction.orchestrator.domain.CanonicalPayment.Party;
import com.poc.sanction.orchestrator.domain.CanonicalPayment.ScreenableField;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Collects parties, agents and text while a parser walks a message, and assigns the f1..fn field ids in the order the
 * parser adds values. Each parser calls the add* methods; {@link #build} returns the immutable canonical payment.
 */
public class CanonicalBuilder {

    /** Roles that must appear in {@code absent_roles} when the message does not carry them (catalogue section 1). */
    private static final List<String> PARTY_ROLES =
            List.of("DEBTOR", "CREDITOR", "ULTIMATE_DEBTOR", "ULTIMATE_CREDITOR", "INITIATING_PARTY");
    private static final List<String> AGENT_ROLES = List.of("DEBTOR_AGENT", "CREDITOR_AGENT", "INTERMEDIARY_1");

    private static final Pattern REGION_POSTAL = Pattern.compile("^(.*?)\\s*(\\d{3,6})$");
    private static final Pattern COUNTRY = Pattern.compile("^[A-Z]{2}$");

    private final List<Party> parties = new ArrayList<>();
    private final List<Agent> agents = new ArrayList<>();
    private final List<FreeText> freeText = new ArrayList<>();
    private final List<ScreenableField> fields = new ArrayList<>();
    private final Set<String> extraAbsent = new LinkedHashSet<>();

    private String nextId() {
        return "f" + (fields.size() + 1);
    }

    /** Adds a party and its screenable name / address / account values. {@code path} is the origin prefix. */
    public void addParty(String role, String namePath, String name, String addressPath, String addressText,
                         Address address, String accountPath, String account, List<Identifier> identifiers) {
        if (name == null || name.isBlank()) {
            return;
        }
        parties.add(new Party(role, name.trim(), account, address, identifiers == null ? List.of() : identifiers));
        fields.add(new ScreenableField(nextId(), namePath, "NAME", role, name.trim()));
        if (addressText != null && !addressText.isBlank()) {
            fields.add(new ScreenableField(nextId(), addressPath, "ADDRESS", role, addressText.trim()));
        }
        if (account != null && !account.isBlank()) {
            fields.add(new ScreenableField(nextId(), accountPath, "ACCOUNT", role, account.trim()));
        }
    }

    /** Adds an agent (bank) and its screenable value; kind is IFSC for scheme IFSC, otherwise BIC / NAME. */
    public void addAgent(String role, String path, String scheme, String id, String country) {
        if (id == null || id.isBlank()) {
            return;
        }
        agents.add(new Agent(role, scheme, id.trim(), country));
        String kind = "IFSC".equals(scheme) ? "IFSC" : "NAME".equals(scheme) ? "NAME" : "BIC";
        fields.add(new ScreenableField(nextId(), path, kind, role, id.trim()));
    }

    public void addFreeText(String path, String role, String text) {
        if (text == null || text.isBlank()) {
            return;
        }
        String id = nextId();
        String joined = text.trim().replaceAll("\\s+", " ");
        freeText.add(new FreeText(id, path, joined));
        fields.add(new ScreenableField(id, path, "FREE_TEXT", role, joined));
    }

    public void markAbsent(String role) {
        extraAbsent.add(role);
    }

    public CanonicalPayment build(String format, String messageId, String valueDate, Amount amount, String channel,
                                  String direction) {
        Set<String> absent = new LinkedHashSet<>();
        for (String role : PARTY_ROLES) {
            if (parties.stream().noneMatch(p -> p.role().equals(role))) {
                absent.add(role);
            }
        }
        for (String role : AGENT_ROLES) {
            if (agents.stream().noneMatch(a -> a.role().equals(role))) {
                absent.add(role);
            }
        }
        absent.addAll(extraAbsent);
        String dir = direction != null ? direction : deriveDirection();
        return new CanonicalPayment(format, messageId, valueDate, amount, channel, dir, List.copyOf(parties),
                List.copyOf(agents), List.copyOf(freeText), List.copyOf(absent), List.copyOf(fields));
    }

    /** OUTWARD when the debtor country is IN, otherwise INWARD (parsing map). */
    private String deriveDirection() {
        return parties.stream().filter(p -> p.role().equals("DEBTOR")).findFirst()
                .map(p -> p.address() != null && "IN".equals(p.address().country()) ? "OUTWARD" : "INWARD")
                .orElse("OUTWARD");
    }

    /**
     * Splits "14 Hill Road, Bandra West, Mumbai, Maharashtra 400050, IN" into lines / city / region / postal code /
     * country. Anything that does not fit the pattern stays in {@code lines}.
     */
    public static Address parseCommaAddress(String text) {
        if (text == null || text.isBlank()) {
            return null;
        }
        List<String> parts = new ArrayList<>(List.of(text.split("\\s*,\\s*")));
        String country = null;
        if (!parts.isEmpty() && COUNTRY.matcher(parts.getLast()).matches()) {
            country = parts.removeLast();
        }
        String region = null;
        String postal = null;
        if (!parts.isEmpty()) {
            Matcher m = REGION_POSTAL.matcher(parts.getLast());
            if (m.matches()) {
                parts.removeLast();
                region = m.group(1).isBlank() ? null : m.group(1);
                postal = m.group(2);
            }
        }
        String city = parts.size() >= 2 ? parts.removeLast() : null;
        return new Address(List.of(String.join(", ", parts)), city, region, postal, country);
    }
}
