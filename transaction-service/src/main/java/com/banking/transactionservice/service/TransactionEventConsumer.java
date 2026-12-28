package com.banking.transactionservice.service;


import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Service;

import java.util.Map;

@Service
@Slf4j
@RequiredArgsConstructor
public class TransactionEventConsumer {

    private final TransactionService transactionService;

    @KafkaListener(topics = "verification.required")
    public void consumeVerificationRequired(
            @Payload Map<String, Object> payload){

        try{

            String transactionId =  (String) payload.get("transactionId");
            String accountNumber = (String) payload.get("accountNumber");
            String reason =  (String) payload.get("reason");

            log.info("Verification required - transaction: {} reason: {}",
                    transactionId, reason);

            transactionService.handleVerificationRequired(
                    transactionId, accountNumber, payload.get("amount"), reason);

        }
        catch(Exception e){
            log.error("Error handling verification required: {}", e.getMessage());
        }
    }

    @KafkaListener(topics = "fraud.check.clean")
    public void consumeFraudCheckCleanResult(
            @Payload Map<String, Object> payload){

        try{

            String transactionId =  (String) payload.get("transactionId");
            transactionService.processCleanResult(transactionId);
        }
        catch(Exception e){
            log.error("Error processing fraud check result: {}", e.getMessage());
        }
    }


}
