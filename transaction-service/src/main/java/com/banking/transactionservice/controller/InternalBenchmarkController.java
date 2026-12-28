package com.banking.transactionservice.controller;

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

    @Value("${server.port:8082}")
    private int serverPort;

    @Value("${spring.datasource.url:}")
    private String datasourceUrl;

    @Value("${spring.kafka.bootstrap-servers:}")
    private String kafkaBootstrapServers;

    @Value("${account.service.url:}")
    private String accountServiceUrl;

    @Value("${fraud.service.url:http://localhost:8084}")
    private String fraudServiceUrl;

    @Value("${notification.service.url:http://localhost:8085}")
    private String notificationServiceUrl;

    @Value("${spring.data.redis.host:localhost}")
    private String redisHost;

    @Value("${spring.data.redis.port:6379}")
    private int redisPort;

    @GetMapping("/info")
    public ResponseEntity<Map<String, Object>> info() {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("service", "transaction-service");
        body.put("isolated", !benchmarkId.isBlank() && ("127.0.0.1".equals(address) || "localhost".equals(address)));
        body.put("benchmarkId", benchmarkId);
        body.put("transferMode", "http".equalsIgnoreCase(transferMode) ? "http" : "kafka");
        body.put("redisHost", redisHost);
        body.put("redisPort", redisPort);
        body.put("port", serverPort);
        body.put("datasourceUrl", stripQueryAndUserInfo(datasourceUrl));
        body.put("kafkaBootstrapServers", kafkaBootstrapServers);
        body.put("accountServiceUrl", accountServiceUrl);
        body.put("fraudServiceUrl", fraudServiceUrl);
        body.put("notificationServiceUrl", notificationServiceUrl);
        return ResponseEntity.ok(body);
    }

    private static String stripQueryAndUserInfo(String url) {
        if (url == null) {
            return "";
        }
        int q = url.indexOf('?');
        return (q >= 0 ? url.substring(0, q) : url).replaceFirst("//[^/]*@", "//");
    }
}
