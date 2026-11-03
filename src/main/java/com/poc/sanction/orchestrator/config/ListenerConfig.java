package com.poc.sanction.orchestrator.config;

import com.poc.sanction.orchestrator.messaging.DlqPublisher;
import com.poc.sanction.orchestrator.messaging.ReactiveKafkaListener;
import com.poc.sanction.orchestrator.messaging.Topics;
import com.poc.sanction.orchestrator.pipeline.AiResultHandler;
import com.poc.sanction.orchestrator.pipeline.PaymentIntake;
import com.poc.sanction.orchestrator.pipeline.ReviewDecisionHandler;
import com.poc.sanction.orchestrator.pipeline.ScreeningResultHandler;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import tools.jackson.databind.ObjectMapper;

/** The four consumers: one topic + one consumer group + one handler each (shared-contracts section 5). */
@Configuration
public class ListenerConfig {

    @Bean
    ReactiveKafkaListener inboundListener(PaymentIntake handler, OrchestratorProperties props, ObjectMapper mapper,
                                          DlqPublisher dlq) {
        return new ReactiveKafkaListener("inbound", Topics.PAYMENTS_INBOUND, Topics.GROUP_INBOUND, handler, props,
                mapper, dlq);
    }

    @Bean
    ReactiveKafkaListener screeningResultListener(ScreeningResultHandler handler, OrchestratorProperties props,
                                                  ObjectMapper mapper, DlqPublisher dlq) {
        return new ReactiveKafkaListener("screening-result", Topics.SCREENING_RESULT, Topics.GROUP_SCREENING_RESULT,
                handler, props, mapper, dlq);
    }

    @Bean
    ReactiveKafkaListener aiResultListener(AiResultHandler handler, OrchestratorProperties props,
                                           ObjectMapper mapper, DlqPublisher dlq) {
        return new ReactiveKafkaListener("ai-result", Topics.AI_REVIEW_RESULT, Topics.GROUP_AI_RESULT, handler, props,
                mapper, dlq);
    }

    @Bean
    ReactiveKafkaListener reviewDecisionListener(ReviewDecisionHandler handler, OrchestratorProperties props,
                                                 ObjectMapper mapper, DlqPublisher dlq) {
        return new ReactiveKafkaListener("review-decision", Topics.REVIEW_DECISION, Topics.GROUP_REVIEW_DECISION,
                handler, props, mapper, dlq);
    }
}
