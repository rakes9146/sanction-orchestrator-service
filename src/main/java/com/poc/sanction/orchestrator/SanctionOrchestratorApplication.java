package com.poc.sanction.orchestrator;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.ConfigurationPropertiesScan;

@SpringBootApplication
@ConfigurationPropertiesScan
public class SanctionOrchestratorApplication {
    public static void main(String[] args) {
        SpringApplication.run(SanctionOrchestratorApplication.class, args);
    }
}
