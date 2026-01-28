package ru.neustupov.leontimetask.config;

import io.micrometer.core.instrument.MeterRegistry;
import jakarta.annotation.PostConstruct;
import org.springframework.context.annotation.Configuration;
import ru.neustupov.leontimetask.service.TimeService;

@Configuration
public class MetricsConfig {

    private final MeterRegistry registry;
    private final TimeService timeService;

    public MetricsConfig(MeterRegistry registry, TimeService timeService) {
        this.registry = registry;
        this.timeService = timeService;
    }

    @PostConstruct
    public void registerQueueGauges() {
        registry.gauge("times.write_queue.size", timeService, TimeService::getWriteQueueSize);
        registry.gauge("times.recovery_buffer.size", timeService, TimeService::getRecoveryBufferSize);
    }
}
