package ru.neustupov.leontimetask.config;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.mongo.MongoClientSettingsBuilderCustomizer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.util.concurrent.TimeUnit;

@Configuration
public class MongoConfig {

    @Value("${app.mongo.connect-timeout-ms:2000}")
    private int connectTimeoutMs;

    @Value("${app.mongo.socket-timeout-ms:5000}")
    private int socketTimeoutMs;

    @Bean
    public MongoClientSettingsBuilderCustomizer mongoClientSettingsCustomizer() {
        return builder -> builder
                .applyToSocketSettings(sock -> sock
                        .connectTimeout(connectTimeoutMs, TimeUnit.MILLISECONDS)
                        .readTimeout(socketTimeoutMs, TimeUnit.MILLISECONDS))
                .applyToClusterSettings(cluster -> cluster
                        .serverSelectionTimeout(connectTimeoutMs, TimeUnit.MILLISECONDS));
    }
}
