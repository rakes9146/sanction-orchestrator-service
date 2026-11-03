package com.poc.sanction.orchestrator.config;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import tools.jackson.databind.PropertyNamingStrategies;
import tools.jackson.databind.json.JsonMapper;

/** One mapper for the whole service: snake_case on the wire, as in the shared contracts. */
@Configuration
public class JsonSupport {

    public static JsonMapper newMapper() {
        return JsonMapper.builder().propertyNamingStrategy(PropertyNamingStrategies.SNAKE_CASE).build();
    }

    @Bean
    JsonMapper jsonMapper() {
        return newMapper();
    }
}
