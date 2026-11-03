package com.poc.sanction.orchestrator.domain;

import java.util.List;

/**
 * The format-independent payment (catalogue section 1). Field names serialise as snake_case and match
 * references/event-samples/02_screening.request.v1_initial.json.
 *
 * @param format            NEFT, RTGS, MT103 or PACS008
 * @param messageId         the message's own reference (UTR, field 20, MsgId)
 * @param valueDate         ISO date of the value / transaction date
 * @param amount            decimal string plus currency, never a float
 * @param channel           DOMESTIC or CROSS_BORDER
 * @param direction         OUTWARD or INWARD
 * @param parties           every party role present in the message
 * @param agents            every bank role present in the message
 * @param freeText          remittance and bank-to-bank text, joined to single lines
 * @param absentRoles       canonical roles that are not in the message (S1-R05 needs these)
 * @param screenableFields  every value the screening service must look at, with a stable field id
 */
public record CanonicalPayment(
        String format,
        String messageId,
        String valueDate,
        Amount amount,
        String channel,
        String direction,
        List<Party> parties,
        List<Agent> agents,
        List<FreeText> freeText,
        List<String> absentRoles,
        List<ScreenableField> screenableFields) {

    /** @param value decimal string such as "13200.00" */
    public record Amount(String value, String currency) {
    }

    /**
     * @param lines      street lines, without city / region / postal code / country
     * @param region     state or province (null when unknown)
     * @param postalCode PIN or ZIP (null when unknown)
     * @param country    ISO 3166 alpha-2 (null when unknown)
     */
    public record Address(List<String> lines, String city, String region, String postalCode, String country) {
    }

    /** @param type identifier kind, for example DOB, PLACE_OF_BIRTH, NATIONAL_ID, LEI */
    public record Identifier(String type, String value) {
    }

    /** @param role DEBTOR, CREDITOR, ULTIMATE_DEBTOR, ULTIMATE_CREDITOR or INITIATING_PARTY */
    public record Party(String role, String name, String account, Address address, List<Identifier> identifiers) {
    }

    /**
     * @param role   DEBTOR_AGENT, CREDITOR_AGENT, INTERMEDIARY_n, INSTRUCTING_AGENT or INSTRUCTED_AGENT
     * @param scheme BIC, IFSC or NAME (when the message carries only a name and address, MT103 52D / 57D)
     */
    public record Agent(String role, String scheme, String id, String country) {
    }

    /** @param fieldId f-number of the matching screenable field */
    public record FreeText(String fieldId, String path, String value) {
    }

    /**
     * @param fieldId stable f1..fn id
     * @param path    where the value sits in the ORIGINAL message (for example sender.name, 59.name, Cdtr/Nm)
     * @param kind    NAME, ADDRESS, ACCOUNT, IFSC, BIC, FREE_TEXT
     */
    public record ScreenableField(String fieldId, String path, String kind, String role, String value) {
    }
}
