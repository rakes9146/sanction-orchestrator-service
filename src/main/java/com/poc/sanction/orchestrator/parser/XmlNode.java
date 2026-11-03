package com.poc.sanction.orchestrator.parser;

import java.io.StringReader;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import javax.xml.stream.XMLInputFactory;
import javax.xml.stream.XMLStreamConstants;
import javax.xml.stream.XMLStreamException;
import javax.xml.stream.XMLStreamReader;

/**
 * Tiny namespace-blind XML tree built with the JDK StAX parser. DTDs and external entities are switched off (XXE);
 * a document that carries a DOCTYPE is rejected. Element content is only ever read as text, never evaluated.
 */
final class XmlNode {

    private final String name;
    private final Map<String, String> attributes = new ConcurrentHashMap<>();
    private final List<XmlNode> children = new ArrayList<>();
    private final StringBuilder text = new StringBuilder();

    private XmlNode(String name) {
        this.name = name;
    }

    static XmlNode parse(String xml) {
        try {
            XMLInputFactory f = XMLInputFactory.newFactory();
            f.setProperty(XMLInputFactory.SUPPORT_DTD, false);
            f.setProperty(XMLInputFactory.IS_SUPPORTING_EXTERNAL_ENTITIES, false);
            f.setProperty(XMLInputFactory.IS_REPLACING_ENTITY_REFERENCES, false);
            XMLStreamReader r = f.createXMLStreamReader(new StringReader(xml));
            List<XmlNode> stack = new ArrayList<>();
            XmlNode root = null;
            while (r.hasNext()) {
                switch (r.next()) {
                    case XMLStreamConstants.DTD ->
                            throw new ParseFailure("MALFORMED_MESSAGE", "DOCTYPE is not allowed");
                    case XMLStreamConstants.ENTITY_REFERENCE ->
                            throw new ParseFailure("MALFORMED_MESSAGE", "entity references are not allowed");
                    case XMLStreamConstants.START_ELEMENT -> {
                        XmlNode n = new XmlNode(r.getLocalName());
                        for (int i = 0; i < r.getAttributeCount(); i++) {
                            n.attributes.put(r.getAttributeLocalName(i), r.getAttributeValue(i));
                        }
                        if (stack.isEmpty()) {
                            root = n;
                        } else {
                            stack.getLast().children.add(n);
                        }
                        stack.add(n);
                    }
                    case XMLStreamConstants.CHARACTERS -> {
                        if (!stack.isEmpty()) {
                            stack.getLast().text.append(r.getText());
                        }
                    }
                    case XMLStreamConstants.END_ELEMENT -> stack.removeLast();
                    default -> { }
                }
            }
            if (root == null) {
                throw new ParseFailure("MALFORMED_MESSAGE", "empty XML document");
            }
            return root;
        } catch (XMLStreamException e) {
            throw new ParseFailure("MALFORMED_MESSAGE", "XML is not well formed");
        }
    }

    String name() {
        return name;
    }

    String attribute(String key) {
        return attributes.get(key);
    }

    /** First descendant reached by following the child names; null when any step is missing. */
    XmlNode path(String... names) {
        XmlNode current = this;
        for (String n : names) {
            current = current == null ? null : current.child(n);
        }
        return current;
    }

    XmlNode child(String childName) {
        return children.stream().filter(c -> c.name.equals(childName)).findFirst().orElse(null);
    }

    List<XmlNode> children(String childName) {
        return children.stream().filter(c -> c.name.equals(childName)).toList();
    }

    List<XmlNode> children() {
        return children;
    }

    /** Trimmed own text, or null when empty. */
    String text() {
        String t = text.toString().trim();
        return t.isEmpty() ? null : t;
    }

    /** Text of the node at this path, or null. */
    String textAt(String... names) {
        XmlNode n = path(names);
        return n == null ? null : n.text();
    }
}
