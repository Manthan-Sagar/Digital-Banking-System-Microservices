package com.banking.frauddetectionservice.controller;

import com.banking.frauddetectionservice.model.FraudCheckResult;
import com.banking.frauddetectionservice.service.FraudDetectionService;
import lombok.RequiredArgsConstructor;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.Map;

@RestController
@RequestMapping("/internal/fraud")
@ConditionalOnProperty(name = "transfer.mode", havingValue = "http")
@ConditionalOnProperty(name = "benchmark.meta.enabled", havingValue = "true")
@RequiredArgsConstructor
public class InternalFraudController {

    private final FraudDetectionService fraudDetectionService;

    @PostMapping("/check")
    public ResponseEntity<FraudCheckResult> check(@RequestBody Map<String, Object> payload) {
        return ResponseEntity.ok(fraudDetectionService.evaluateTransaction(payload, "http"));
    }
}
