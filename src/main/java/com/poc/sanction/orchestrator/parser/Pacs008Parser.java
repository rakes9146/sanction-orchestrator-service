package com.poc.sanction.orchestrator.parser;

import com.poc.sanction.orchestrator.domain.CanonicalPayment;
import com.poc.sanction.orchestrator.domain.CanonicalPayment.Address;
import com.poc.sanction.orchestrator.domain.CanonicalPayment.Amount;
import com.poc.sanction.orchestrator.domain.CanonicalPayment.Identifier;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

/** ISO 20022 pacs.008.001.08 (first credit transfer in the message). Paths in screenable fields are XML paths. */
@Component
public class Pacs008Parser implements MessageParser {

    @Override
    public String format() {
        return "PACS008";
    }

    @Override
    public Mono<CanonicalPayment> parse(InboundPayment p) {
        return Mono.fromCallable(() -> parseXml(p));
    }

    private CanonicalPayment parseXml(InboundPayment p) {
        if (p.rawMessage() == null || !p.rawMessage().isString()) {
            throw new ParseFailure("MALFORMED_MESSAGE", "pacs.008 raw_message must be an XML string");
        }
        XmlNode doc = XmlNode.parse(p.rawMessage().asString());
        XmlNode root = doc.child("FIToFICstmrCdtTrf");
        XmlNode header = root == null ? null : root.child("GrpHdr");
        XmlNode tx = root == null ? null : root.child("CdtTrfTxInf");
        if (header == null || tx == null) {
            throw new ParseFailure("MALFORMED_MESSAGE", "GrpHdr or CdtTrfTxInf missing");
        }
        XmlNode amountNode = tx.child("IntrBkSttlmAmt");
        if (amountNode == null || amountNode.text() == null || amountNode.attribute("Ccy") == null) {
            throw new ParseFailure("MALFORMED_MESSAGE", "IntrBkSttlmAmt with Ccy is mandatory");
        }
        String amount = new BigDecimal(amountNode.text()).setScale(2).toPlainString();

        CanonicalBuilder b = new CanonicalBuilder();
        addParty(b, "DEBTOR", tx.child("Dbtr"), "Dbtr", tx.path("DbtrAcct"), "DbtrAcct");
        addParty(b, "CREDITOR", tx.child("Cdtr"), "Cdtr", tx.path("CdtrAcct"), "CdtrAcct");
        addParty(b, "ULTIMATE_DEBTOR", tx.child("UltmtDbtr"), "UltmtDbtr", null, null);
        addParty(b, "ULTIMATE_CREDITOR", tx.child("UltmtCdtr"), "UltmtCdtr", null, null);
        addParty(b, "INITIATING_PARTY", header.child("InitgPty"), "InitgPty", null, null);

        addAgent(b, "DEBTOR_AGENT", tx.child("DbtrAgt"), "DbtrAgt");
        addAgent(b, "CREDITOR_AGENT", tx.child("CdtrAgt"), "CdtrAgt");
        addAgent(b, "INSTRUCTING_AGENT", tx.child("InstgAgt"), "InstgAgt");
        addAgent(b, "INSTRUCTED_AGENT", tx.child("InstdAgt"), "InstdAgt");
        int n = 1;
        for (String tag : List.of("IntrmyAgt1", "IntrmyAgt2", "IntrmyAgt3", "PrvsInstgAgt1", "PrvsInstgAgt2",
                "PrvsInstgAgt3")) {
            if (tx.child(tag) != null && hasAgentId(tx.child(tag))) {
                addAgent(b, "INTERMEDIARY_" + n++, tx.child(tag), tag);
            }
        }

        XmlNode rmt = tx.child("RmtInf");
        if (rmt != null) {
            b.addFreeText("RmtInf/Ustrd", "REMITTANCE",
                    String.join(" ", rmt.children("Ustrd").stream().map(XmlNode::text).filter(t -> t != null).toList()));
            for (XmlNode strd : rmt.children("Strd")) {
                b.addFreeText("RmtInf/Strd/AddtlRmtInf", "REMITTANCE", strd.textAt("AddtlRmtInf"));
            }
        }
        b.addFreeText("InstrForCdtrAgt/InstrInf", "BANK_TO_BANK", tx.textAt("InstrForCdtrAgt", "InstrInf"));
        b.addFreeText("InstrForNxtAgt/InstrInf", "BANK_TO_BANK", tx.textAt("InstrForNxtAgt", "InstrInf"));
        String purpose = tx.textAt("Purp", "Cd") != null ? tx.textAt("Purp", "Cd") : tx.textAt("Purp", "Prtry");
        b.addFreeText("Purp", "BANK_TO_BANK", purpose);

        return b.build("PACS008", header.textAt("MsgId"), tx.textAt("IntrBkSttlmDt"),
                new Amount(amount, amountNode.attribute("Ccy")), p.channel(), p.direction());
    }

    private static void addParty(CanonicalBuilder b, String role, XmlNode party, String path, XmlNode acct,
                                 String acctPath) {
        if (party == null || party.textAt("Nm") == null) {
            return;
        }
        XmlNode adr = party.child("PstlAdr");
        Address address = adr == null ? null : address(adr);
        String addressText = address == null ? null : addressText(address, adr);
        String account = acct == null ? null
                : acct.textAt("Id", "IBAN") != null ? acct.textAt("Id", "IBAN") : acct.textAt("Id", "Othr", "Id");
        String accountPath = acctPath == null ? null
                : acct.textAt("Id", "IBAN") != null ? acctPath + "/Id/IBAN" : acctPath + "/Id/Othr/Id";
        b.addParty(role, path + "/Nm", party.textAt("Nm"), path + "/PstlAdr", addressText, address,
                accountPath, account, identifiers(party.child("Id")));
    }

    private static Address address(XmlNode adr) {
        List<String> lines = new ArrayList<>();
        for (String tag : List.of("StrtNm", "BldgNb")) {
            if (adr.textAt(tag) != null) {
                lines.add(adr.textAt(tag));
            }
        }
        adr.children("AdrLine").forEach(l -> {
            if (l.text() != null) {
                lines.add(l.text());
            }
        });
        return new Address(List.of(String.join(" ", lines)), adr.textAt("TwnNm"), adr.textAt("CtrySubDvsn"),
                adr.textAt("PstCd"), adr.textAt("Ctry"));
    }

    private static String addressText(Address a, XmlNode adr) {
        List<String> parts = new ArrayList<>(a.lines());
        for (String v : new String[] {a.postalCode(), a.city(), a.region(), a.country()}) {
            if (v != null) {
                parts.add(v);
            }
        }
        return String.join(", ", parts.stream().filter(s -> !s.isBlank()).toList());
    }

    private static List<Identifier> identifiers(XmlNode id) {
        List<Identifier> out = new ArrayList<>();
        if (id == null) {
            return out;
        }
        XmlNode priv = id.child("PrvtId");
        if (priv != null) {
            add(out, "DOB", priv.textAt("DtAndPlcOfBirth", "BirthDt"));
            add(out, "PLACE_OF_BIRTH", priv.textAt("DtAndPlcOfBirth", "CityOfBirth"));
            add(out, "COUNTRY_OF_BIRTH", priv.textAt("DtAndPlcOfBirth", "CtryOfBirth"));
            add(out, "NATIONAL_ID", priv.textAt("Othr", "Id"));
        }
        XmlNode org = id.child("OrgId");
        if (org != null) {
            add(out, "LEI", org.textAt("LEI"));
            add(out, "BIC", org.textAt("AnyBIC"));
            add(out, "ORG_ID", org.textAt("Othr", "Id"));
        }
        return out;
    }

    private static void add(List<Identifier> out, String type, String value) {
        if (value != null) {
            out.add(new Identifier(type, value));
        }
    }

    private static boolean hasAgentId(XmlNode agent) {
        XmlNode f = agent.child("FinInstnId");
        return f != null && (f.textAt("BICFI") != null || f.textAt("BIC") != null
                || f.textAt("ClrSysMmbId", "MmbId") != null || f.textAt("Nm") != null);
    }

    /** BICFI / BIC -> scheme BIC; clearing-system member id -> scheme IFSC; otherwise a name. */
    private static void addAgent(CanonicalBuilder b, String role, XmlNode agent, String path) {
        if (agent == null || !hasAgentId(agent)) {
            return;
        }
        XmlNode f = agent.child("FinInstnId");
        String bic = f.textAt("BICFI") != null ? f.textAt("BICFI") : f.textAt("BIC");
        if (bic != null) {
            b.addAgent(role, path + "/FinInstnId/BICFI", "BIC", bic, bic.length() >= 6 ? bic.substring(4, 6) : null);
        } else if (f.textAt("ClrSysMmbId", "MmbId") != null) {
            b.addAgent(role, path + "/FinInstnId/ClrSysMmbId/MmbId", "IFSC", f.textAt("ClrSysMmbId", "MmbId"), "IN");
        } else {
            b.addAgent(role, path + "/FinInstnId/Nm", "NAME", f.textAt("Nm"), null);
        }
    }
}
