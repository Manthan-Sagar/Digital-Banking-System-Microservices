package com.banking.transactionservice.client;

import org.springframework.cloud.openfeign.FeignClient;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;

import java.util.Map;

@FeignClient(name = "notification-service", url = "${notification.service.url:http://localhost:8085}")
public interface NotificationServiceClient {

    @PostMapping("/internal/notifications/transaction-completed")
    void notifyTransactionCompleted(@RequestBody Map<String, Object> payload);

    @PostMapping("/internal/notifications/otp-generated")
    void notifyOtpGenerated(@RequestBody Map<String, Object> payload);

    @PostMapping("/internal/notifications/fraud-detected")
    void notifyFraudDetected(@RequestBody Map<String, Object> payload);

    @PostMapping("/internal/notifications/transaction-refunded")
    void notifyTransactionRefunded(@RequestBody Map<String, Object> payload);
}
