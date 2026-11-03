package com.poc.sanction.orchestrator.pipeline;

import java.io.InputStream;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;
import org.springframework.core.io.ClassPathResource;
import org.springframework.stereotype.Component;
import org.yaml.snakeyaml.Yaml;

/**
 * PA-03: runs the INJ-01..INJ-07 regexes over all free text (case-insensitive). The pattern text in
 * {@code injection-patterns.yml} is PROPOSED; the BA / security owner supplies the final list.
 */
@Component
public class InjectionScanner {

    private final Map<String, Pattern> patterns = new LinkedHashMap<>();

    public InjectionScanner() throws java.io.IOException {
        try (InputStream in = new ClassPathResource("injection-patterns.yml").getInputStream()) {
            load(in);
        }
    }

    public InjectionScanner(InputStream yaml) {
        load(yaml);
    }

    @SuppressWarnings("unchecked")
    private void load(InputStream in) {
        Map<String, Object> root = new Yaml().load(in);
        for (Map<String, String> p : (List<Map<String, String>>) root.get("patterns")) {
            patterns.put(p.get("id"), Pattern.compile(p.get("regex"), Pattern.CASE_INSENSITIVE));
        }
    }

    /** Ids of every pattern found in any of the texts, in pattern order. */
    public List<String> scan(Collection<String> texts) {
        Set<String> found = new LinkedHashSet<>();
        for (String text : texts) {
            if (text == null) {
                continue;
            }
            patterns.forEach((id, p) -> {
                if (p.matcher(text).find()) {
                    found.add(id);
                }
            });
        }
        return new ArrayList<>(found);
    }
}
