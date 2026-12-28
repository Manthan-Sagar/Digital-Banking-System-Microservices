package com.banking.notificationservice.controller;

import com.banking.notificationservice.service.NotificationService;
import lombok.RequiredArgsConstructor;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.Map;

@RestController
@RequestMapping("/internal/notifications")
@ConditionalOnProperty(name = "transfer.mode", havingValue = "http")
@ConditionalOnProperty(name = "benchmark.meta.enabled", havingValue = "true")
@RequiredArgsConstructor
public class InternalNotificationController {

    private final NotificationService notificationService;

    @PostMapping("/transaction-completed")
    public ResponseEntity<Void> transactionCompleted(@RequestBody Map<String, Object> payload) {
        notificationService.notifyTransactionCompleted(payload, "http");
        return ResponseEntity.accepted().build();
    }

    @PostMapping("/otp-generated")
    public ResponseEntity<Void> otpGenerated(@RequestBody Map<String, Object> payload) {
        notificationService.notifyOtpGenerated(payload, "http");
        return ResponseEntity.accepted().build();
    }

    @PostMapping("/fraud-detected")
    public ResponseEntity<Void> fraudDetected(@RequestBody Map<String, Object> payload) {
        notificationService.notifyFraudDetected(payload, "http");
        return ResponseEntity.accepted().build();
    }

    @PostMapping("/transaction-refunded")
    public ResponseEntity<Void> transactionRefunded(@RequestBody Map<String, Object> payload) {
        notificationService.notifyTransactionRefunded(payload, "http");
        return ResponseEntity.accepted().build();
    }
}
