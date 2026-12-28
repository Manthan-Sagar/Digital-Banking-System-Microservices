package com.banking.frauddetectionservice.controller;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.LinkedHashMap;
import java.util.Map;

@RestController
@RequestMapping("/internal/benchmark")
@ConditionalOnProperty(name = "benchmark.meta.enabled", havingValue = "true")
public class InternalBenchmarkController {

    @Value("${server.address:}")
    private String address;

    @Value("${benchmark.id:}")
    private String benchmarkId;

    @Value("${transfer.mode:kafka}")
    private String transferMode;

    @Value("${server.port:8084}")
    private int serverPort;

    @Value("${spring.kafka.bootstrap-servers:}")
    private String kafkaBootstrapServers;

    @Value("${account.service.url:}")
    private String accountServiceUrl;

    @Value("${fraud.max-transactions-per-minute:5}")
    private int maxTransactionsPerMinute;

    @Value("${spring.data.redis.host:localhost}")
    private String redisHost;

    @Value("${spring.data.redis.port:6379}")
    private int redisPort;

    @GetMapping("/info")
    public ResponseEntity<Map<String, Object>> info() {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("service", "fraud-detection-service");
        body.put("isolated", !benchmarkId.isBlank() && ("127.0.0.1".equals(address) || "localhost".equals(address)));
        body.put("benchmarkId", benchmarkId);
        body.put("transferMode", "http".equalsIgnoreCase(transferMode) ? "http" : "kafka");
        body.put("redisHost", redisHost);
        body.put("redisPort", redisPort);
        body.put("port", serverPort);
        body.put("kafkaBootstrapServers", kafkaBootstrapServers);
        body.put("accountServiceUrl", accountServiceUrl);
        body.put("maxTransactionsPerMinute", maxTransactionsPerMinute);
        return ResponseEntity.ok(body);
    }
}
