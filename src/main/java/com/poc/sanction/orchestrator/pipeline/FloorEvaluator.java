package com.poc.sanction.orchestrator.pipeline;

import java.io.InputStream;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.springframework.core.io.ClassPathResource;
import org.springframework.stereotype.Component;
import org.yaml.snakeyaml.Yaml;

/**
 * Maps rule ids and AI flags to safety floors and minimum review levels, from {@code floor-rules.yml}
 * (shared-contracts section 8). A floor only raises the minimum level; nothing lowers it.
 */
@Component
public class FloorEvaluator {

    public static final String L2 = "L2";
    public static final String L3 = "L3";

    private final Map<String, String> levelByFloor = new LinkedHashMap<>();
    private final Map<String, String> floorByTrigger = new LinkedHashMap<>();

    public FloorEvaluator() throws java.io.IOException {
        try (InputStream in = new ClassPathResource("floor-rules.yml").getInputStream()) {
            load(in);
        }
    }

    public FloorEvaluator(InputStream yaml) {
        load(yaml);
    }

    @SuppressWarnings("unchecked")
    private void load(InputStream in) {
        Map<String, Object> root = new Yaml().load(in);
        Map<String, Map<String, Object>> floors = (Map<String, Map<String, Object>>) root.get("floors");
        floors.forEach((floor, def) -> {
            levelByFloor.put(floor, (String) def.get("min_level"));
            for (String trigger : (List<String>) def.get("triggers")) {
                floorByTrigger.put(trigger, floor);
            }
        });
    }

    /** Floors raised by these rule ids / flags; unknown triggers raise nothing. */
    public Set<String> floorsForTriggers(Collection<String> triggers) {
        Set<String> out = new LinkedHashSet<>();
        for (String t : triggers) {
            String floor = floorByTrigger.get(t);
            if (floor != null) {
                out.add(floor);
            }
        }
        return out;
    }

    public String minLevel(String floor) {
        return levelByFloor.getOrDefault(floor, L3);
    }

    /** The highest level any floor demands, or null when the set is empty. */
    public String highestLevel(Collection<String> floors) {
        if (floors.isEmpty()) {
            return null;
        }
        return floors.stream().anyMatch(f -> L3.equals(minLevel(f))) ? L3 : L2;
    }
}
