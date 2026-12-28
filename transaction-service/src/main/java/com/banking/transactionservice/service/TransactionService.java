package com.banking.transactionservice.service;

import com.banking.transactionservice.client.AccountServiceClient;
import com.banking.transactionservice.client.FraudServiceClient;
import com.banking.transactionservice.client.NotificationServiceClient;
import com.banking.transactionservice.dto.TransactionResponse;
import com.banking.transactionservice.dto.TransferRequest;
import com.banking.transactionservice.event.TransactionCompletedEvent;
import com.banking.transactionservice.event.TransactionInitiatedEvent;
import com.banking.transactionservice.exception.TransferExecutionException;
import com.banking.transactionservice.model.Transaction;
import com.banking.transactionservice.model.TransactionStatus;
import com.banking.transactionservice.model.TransactionType;
import com.banking.transactionservice.repository.TransactionRepository;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.http.HttpStatus;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.time.LocalDateTime;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.stream.Collectors;

@Service
@Slf4j
@RequiredArgsConstructor
public class TransactionService {

    private final TransactionRepository transactionRepository;
    private final AccountServiceClient accountServiceClient;
    private final FraudServiceClient fraudServiceClient;
    private final NotificationServiceClient notificationServiceClient;

    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final RedisTemplate<String, String> redisTemplate;
    private final MeterRegistry meterRegistry;

    @Value("${transfer.mode:kafka}")
    private String transferMode;

    @Value("${benchmark.meta.enabled:false}")
    private boolean benchmarkEnabled;

    private static final long OTP_EXPIRY_MINUTES = 5;
    private static final String TRANSACTION_INITIATED_TOPIC = "transaction.initiated";
    private static final String TRANSACTION_COMPLETED_TOPIC = "transaction.completed";
    private static final String TRANSACTION_REFUNDED_TOPIC = "transaction.refunded";
    private static final String TRANSACTION_OTP_GENERATED_TOPIC = "transaction.otp.generated";
    private static final String FRAUD_DETECTED_TOPIC = "fraud.detected";

    private boolean isHttpMode() {
        return benchmarkEnabled && "http".equalsIgnoreCase(transferMode);
    }

    private String normalizedMode() {
        return isHttpMode() ? "http" : "kafka";
    }

    public TransactionResponse transfer(TransferRequest request){
        String mode = normalizedMode();
        Timer.Sample sample = Timer.start(meterRegistry);
        String outcome = "failed_error";
        try {
            log.info("SAGA START (mode={}) - Transfer: {} -> {} amount: {}",
                    mode,
                    request.getSenderAccountNumber(),
                    request.getReceiverAccountNumber(),
                    request.getAmount());

            // SAGA STEP 1: Deduct from sender
            accountServiceClient.deductBalance(
                    request.getSenderAccountNumber(),
                    request.getAmount());

            Transaction transaction = new Transaction();
            transaction.setSenderAccountNumber(request.getSenderAccountNumber());
            transaction.setReceiverAccountNumber(request.getReceiverAccountNumber());
            transaction.setAmount(request.getAmount());
            transaction.setType(TransactionType.TRANSFER);
            transaction.setStatus(TransactionStatus.PROCESSING);
            transaction.setDescription(request.getDescription());
            transaction.setReferenceNumber(UUID.randomUUID().toString());

            Transaction savedTransaction = transactionRepository.save(transaction);
            log.info("Transaction saved as PROCESSING: {}", savedTransaction.getId());

            if (isHttpMode()) {
                TransactionResponse response = executeTransferHttp(savedTransaction);
                outcome = response.getStatus() == TransactionStatus.PENDING_VERIFICATION
                        ? "pending_verification"
                        : "completed";
                return response;
            }

            // SAGA STEP - 2: Publish for fraud check
            TransactionInitiatedEvent event = new TransactionInitiatedEvent(
                    savedTransaction.getId(),
                    savedTransaction.getSenderAccountNumber(),
                    savedTransaction.getReceiverAccountNumber(),
                    savedTransaction.getAmount(),
                    savedTransaction.getDescription()
            );

            kafkaTemplate.send(TRANSACTION_INITIATED_TOPIC, savedTransaction.getId(), event);
            log.info("SAGA STEP 2 - TransactionInitiatedEvent published: {}", savedTransaction.getId());
            outcome = "accepted_processing";
            return mapToResponse(savedTransaction);
        } catch (TransferExecutionException e) {
            outcome = e.getMetricOutcome() != null ? e.getMetricOutcome() : "failed_error";
            throw e;
        } finally {
            meterRegistry.counter("banking_transfer_requests_total", "mode", mode, "outcome", outcome).increment();
            sample.stop(Timer.builder("banking_transfer_accept_seconds")
                    .tag("mode", mode)
                    .publishPercentiles(0.5, 0.95, 0.99)
                    .publishPercentileHistogram()
                    .register(meterRegistry));
        }
    }

    private TransactionResponse executeTransferHttp(Transaction transaction) {
        Map<String, Object> fraudPayload = new HashMap<>();
        fraudPayload.put("transactionId", transaction.getId());
        fraudPayload.put("senderAccountNumber", transaction.getSenderAccountNumber());
        fraudPayload.put("receiverAccountNumber", transaction.getReceiverAccountNumber());
        fraudPayload.put("amount", transaction.getAmount());
        fraudPayload.put("description", transaction.getDescription());

        Map<String, Object> fraudResult;
        try {
            fraudResult = fraudServiceClient.checkTransaction(fraudPayload);
        } catch (Exception e) {
            String reason = "Fraud service unavailable: " + e.getMessage();
            TransactionResponse failed = failAndRefundHttp(transaction, reason);
            throw new TransferExecutionException(
                    HttpStatus.SERVICE_UNAVAILABLE, failed, "failed_fraud_unavailable", reason, e);
        }

        if (fraudResult == null || !(fraudResult.get("fraud") instanceof Boolean isFraud)) {
            String reason = "Fraud service unavailable: invalid or empty response";
            TransactionResponse failed = failAndRefundHttp(transaction, reason);
            throw new TransferExecutionException(
                    HttpStatus.SERVICE_UNAVAILABLE, failed, "failed_fraud_unavailable", reason, null);
        }

        if (isFraud) {
            String reason = fraudResult.get("reason") != null
                    ? fraudResult.get("reason").toString()
                    : "Fraud check triggered OTP verification";
            meterRegistry.counter("banking_transfer_verification_required_total", "mode", "http").increment();
            Transaction updated = handleVerificationRequired(
                    transaction.getId(),
                    transaction.getSenderAccountNumber(),
                    transaction.getAmount(),
                    reason);
            return mapToResponse(updated);
        }

        meterRegistry.counter("banking_transfer_fraud_clean_total", "mode", "http").increment();
        return mapToResponse(completeTransactionHttp(transaction));
    }

    private static String truncateFailureReason(String reason) {
        if (reason == null || reason.length() <= 250) {
            return reason;
        }
        return reason.substring(0, 247) + "...";
    }

    private TransactionResponse failAndRefundHttp(Transaction transaction, String reason) {
        String finalReason;
        try {
            accountServiceClient.refundBalance(
                    transaction.getSenderAccountNumber(),
                    transaction.getAmount());
            finalReason = "Sender refunded. " + reason;
        } catch (Exception refundEx) {
            log.error("HTTP mode refund failed for transaction {}: {}", transaction.getId(), refundEx.getMessage());
            finalReason = "Refund unconfirmed. Reconcile manually. " + reason;
        }
        transaction.setStatus(TransactionStatus.FAILED);
        transaction.setFailureReason(truncateFailureReason(finalReason));
        Transaction saved = transactionRepository.save(transaction);
        return mapToResponse(saved);
    }

    public Transaction handleVerificationRequired(
            String transactionId, String accountNumber, Object amount, String reason) {
        Transaction transaction = transactionRepository.findById(transactionId)
                .orElseThrow(() -> new RuntimeException(
                        "Transaction not found " + transactionId
                ));

        if (transaction.getStatus() != TransactionStatus.PROCESSING) {
            log.warn("Transaction {} not PROCESSING - skipping", transactionId);
            return transaction;
        }

        // Generate 6 digit otp
        String otp = String.format("%06d", (int) (Math.random() * 900000) + 100000);

        // Store OTP in Redis - expires in 5 minutes
        String otpKey = "verification:otp" + transactionId;
        redisTemplate.opsForValue().set(otpKey, otp, Duration.ofMinutes(OTP_EXPIRY_MINUTES));

        // Update Status
        transaction.setStatus(TransactionStatus.PENDING_VERIFICATION);
        Transaction saved = transactionRepository.save(transaction);

        log.info("OTP generated for transaction: {} expires in {} min",
                transactionId, OTP_EXPIRY_MINUTES);

        // Notify user
        Map<String, Object> otpEvent = new HashMap<>();
        otpEvent.put("transactionId", transactionId);
        otpEvent.put("accountNumber", accountNumber);
        otpEvent.put("reason", reason);
        otpEvent.put("otp", otp);
        otpEvent.put("amount", amount);

        if (isHttpMode()) {
            try {
                notificationServiceClient.notifyOtpGenerated(otpEvent);
            } catch (Exception e) {
                log.error("HTTP OTP notification failed for transaction {}: {}", transactionId, e.getMessage());
            }
        } else {
            meterRegistry.counter("banking_transfer_verification_required_total", "mode", "kafka").increment();
            kafkaTemplate.send(TRANSACTION_OTP_GENERATED_TOPIC, transactionId, otpEvent);
        }

        return saved;
    }

    public TransactionResponse getTransaction(String transactionId){
        return mapToResponse(transactionRepository
                .findById(transactionId)
                .orElseThrow(() ->  new RuntimeException(
                        "Transaction not found: "+transactionId
                )));
    }

    public List<TransactionResponse> getTransactionHistory(String accountNumber){

        return transactionRepository
                .findBySenderAccountNumberOrderByCreatedAtDesc(accountNumber)
                .stream()
                .map(this::mapToResponse)
                .collect(Collectors.toList());
    }

    public TransactionResponse verifyOTP(String transactionID, String otp){
        log.info("OTP verification for the transaction: {}", transactionID);

        Transaction transaction = transactionRepository.findById(transactionID)
                .orElseThrow(() -> new RuntimeException(
                        "Transaction not found "+transactionID
                ));

        // Never treat a missing code on a completed or uncertain transfer as an expired OTP.
        if (transaction.getStatus() != TransactionStatus.PENDING_VERIFICATION) {
            throw new TransferExecutionException(HttpStatus.CONFLICT, mapToResponse(transaction),
                    "verification_not_pending", "Transfer is not awaiting verification", null);
        }
        String otpKey = "verification:otp" + transactionID;
        String storedOtp = redisTemplate.opsForValue().get(otpKey);

        // Claim verification before touching balances. Retries cannot credit or refund twice.
        if (transactionRepository.claimVerification(transactionID,
                TransactionStatus.PENDING_VERIFICATION, TransactionStatus.PROCESSING) != 1) {
            throw new TransferExecutionException(HttpStatus.CONFLICT, getTransaction(transactionID),
                    "verification_not_pending", "Transfer already claimed", null);
        }
        transaction.setStatus(TransactionStatus.PROCESSING);

        if(storedOtp == null){
            // OTP EXPIRED
            log.warn("OTP expired for transaction: {}", transactionID);
            compensateTransaction(transaction, "OTP expired - transaction cancelled and amount refunded");
            return mapToResponse(transaction);
        }

        if(!storedOtp.equals(otp)){
            // BLOCK ACCOUNT AND REFUND
            log.warn("Wrong OTP - blocking account and refunding: {}", transactionID);
            redisTemplate.delete(otpKey);
            blockAccountAndCompensate(transaction,
                    "Wrong OTP entered - transaction cancelled, "+
                            "account blocked for security");

            return mapToResponse(transaction);
        }

        // OTP correct - complete transaction
        log.info("OTP verified - completing transaction: {}", transactionID);
        redisTemplate.delete(otpKey);
        completeTransaction(transaction);
        return mapToResponse(transaction);
    }

    private void compensateTransaction(Transaction transaction, String reason) {
        log.warn("SAGA COMPENSATION - refunding: {} amount: {}",
                transaction.getSenderAccountNumber(),
                transaction.getAmount());

        // CREDIT MONEY BACK TO SENDER SYNCHRONOUSLY
        accountServiceClient.refundBalance(
                transaction.getSenderAccountNumber(),
                transaction.getAmount());

        transaction.setStatus(TransactionStatus.FLAGGED);
        transaction.setFailureReason(reason +
                " - SAGA Compensation executed, amount refunded at "+ LocalDateTime.now());

        transactionRepository.save(transaction);

        // PUBLISH refund event - Notification service will alert user
        Map<String, Object> refundEvent = new HashMap<>();
        refundEvent.put("transactionId", transaction.getId());
        refundEvent.put("senderAccountNumber", transaction.getSenderAccountNumber());
        refundEvent.put("amount", transaction.getAmount());
        refundEvent.put("reason", reason);

        if (isHttpMode()) {
            try {
                notificationServiceClient.notifyTransactionRefunded(refundEvent);
            } catch (Exception e) {
                log.error("HTTP refund notification failed for transaction {}: {}", transaction.getId(), e.getMessage());
            }
        } else {
            kafkaTemplate.send(TRANSACTION_REFUNDED_TOPIC, transaction.getId(), refundEvent);
        }

        log.info("SAGA COMPENSATION COMPLETE - {} refunded to  {}",
                transaction.getAmount(), transaction.getSenderAccountNumber());
    }

    private void blockAccountAndCompensate(Transaction transaction, String reason){

        // Publish fraud.detected -> Account Service will block account
        Map<String, Object> fraudEvent = new HashMap<>();
        fraudEvent.put("transactionId", transaction.getId());
        fraudEvent.put("accountNumber", transaction.getSenderAccountNumber());
        fraudEvent.put("reason", reason);

        if (isHttpMode()) {
            accountServiceClient.blockAccount(transaction.getSenderAccountNumber());
            try {
                notificationServiceClient.notifyFraudDetected(fraudEvent);
            } catch (Exception e) {
                log.error("HTTP fraud notification failed for transaction {}: {}", transaction.getId(), e.getMessage());
            }
            log.warn("HTTP mode - account {} blocked synchronously", transaction.getSenderAccountNumber());
        } else {
            kafkaTemplate.send(FRAUD_DETECTED_TOPIC, transaction.getSenderAccountNumber(), fraudEvent);
            log.warn("fraud.detected published - account: {} will be blocked, Kindly contact to the bank",
                    transaction.getSenderAccountNumber());
        }

        // SAGA COMPENSATION - refund Sender
        compensateTransaction(transaction, reason);
    }

    private void completeTransaction(Transaction transaction){
        if (isHttpMode()) {
            completeTransactionHttp(transaction);
            return;
        }
        transaction.setStatus(TransactionStatus.COMPLETED);
        transaction.setCompletedAt(LocalDateTime.now());
        transactionRepository.save(transaction);

        TransactionCompletedEvent completedEvent = new TransactionCompletedEvent(
                transaction.getId(),
                transaction.getSenderAccountNumber(),
                transaction.getReceiverAccountNumber(),
                transaction.getAmount(),
                transaction.getDescription()
        );

        kafkaTemplate.send(TRANSACTION_COMPLETED_TOPIC, transaction.getId(), completedEvent);
        meterRegistry.counter("banking_transfer_completed_total", "mode", "kafka").increment();
        meterRegistry.counter("banking_transfer_credit_dispatched_total", "mode", "kafka").increment();

        log.info("SAGA COMPLETE - Transaction {} completed",
                transaction.getId());
    }

    private Transaction completeTransactionHttp(Transaction transaction) {
        // Never auto-refund if receiver credit fails or times out: credit outcome may be ambiguous.
        try {
            accountServiceClient.creditBalance(
                    transaction.getReceiverAccountNumber(),
                    transaction.getAmount());
        } catch (Exception e) {
            String reason = truncateFailureReason(
                    "Receiver credit uncertain: " + e.getMessage() + " - manual reconciliation required");
            log.error("HTTP mode receiver credit outcome uncertain for transaction {}: {}",
                    transaction.getId(), e.getMessage());
            TransactionResponse uncertainResponse = mapToResponse(transaction);
            uncertainResponse.setFailureReason(reason);
            try {
                transaction.setFailureReason(reason);
                uncertainResponse = mapToResponse(transactionRepository.save(transaction));
            } catch (Exception persistEx) {
                log.error("Failed persisting uncertain credit reason for transaction {}: {}",
                        transaction.getId(), persistEx.getMessage());
            }
            throw new TransferExecutionException(
                    HttpStatus.BAD_GATEWAY, uncertainResponse, "credit_uncertain", reason, e);
        }

        transaction.setStatus(TransactionStatus.COMPLETED);
        transaction.setCompletedAt(LocalDateTime.now());
        transaction.setFailureReason(null);
        Transaction saved;
        try {
            saved = transactionRepository.save(transaction);
        } catch (Exception e) {
            // Receiver was already credited; surface uncertain DB persistence without refunding.
            String reason = truncateFailureReason(
                    "Receiver credited; completion persist failed: " + e.getMessage()
                            + " - manual reconciliation required");
            log.error("HTTP mode completion persist failed after receiver credit for transaction {}: {}",
                    transaction.getId(), e.getMessage());
            TransactionResponse uncertainResponse = mapToResponse(transaction);
            uncertainResponse.setStatus(TransactionStatus.PROCESSING);
            uncertainResponse.setCompletedAt(null);
            uncertainResponse.setFailureReason(reason);
            throw new TransferExecutionException(
                    HttpStatus.INTERNAL_SERVER_ERROR, uncertainResponse, "completion_persist_uncertain", reason, e);
        }

        meterRegistry.counter("banking_transfer_completed_total", "mode", "http").increment();
        meterRegistry.counter("banking_transfer_credit_dispatched_total", "mode", "http").increment();

        Map<String, Object> completedEvent = new HashMap<>();
        completedEvent.put("transactionId", saved.getId());
        completedEvent.put("senderAccountNumber", saved.getSenderAccountNumber());
        completedEvent.put("receiverAccountNumber", saved.getReceiverAccountNumber());
        completedEvent.put("amount", saved.getAmount());
        completedEvent.put("description", saved.getDescription());
        try {
            notificationServiceClient.notifyTransactionCompleted(completedEvent);
        } catch (Exception e) {
            log.error("HTTP completion notification failed for transaction {}: {}", saved.getId(), e.getMessage());
        }

        log.info("HTTP COMPLETE - Transaction {} completed and receiver credited", saved.getId());
        return saved;
    }

    public void processCleanResult(String transactionID){

        Transaction transaction = transactionRepository.findById(transactionID)
                .orElseThrow(() -> new RuntimeException(
                        "Transaction not found "+transactionID
                ));

        if(transaction.getStatus() != TransactionStatus.PROCESSING){
            log.warn("Transaction {} not PROCESSING - skipping", transactionID);
            return;
        }

        meterRegistry.counter("banking_transfer_fraud_clean_total", "mode", "kafka").increment();
        completeTransaction(transaction);
    }


    private TransactionResponse mapToResponse(Transaction transaction){

        TransactionResponse response = new TransactionResponse();
        response.setId(transaction.getId());
        response.setSenderAccountNumber(
                transaction.getSenderAccountNumber());
        response.setReceiverAccountNumber(
                transaction.getReceiverAccountNumber());
        response.setAmount(transaction.getAmount());
        response.setType(transaction.getType());
        response.setStatus(transaction.getStatus());
        response.setDescription(transaction.getDescription());
        response.setReferenceNumber(transaction.getReferenceNumber());
        response.setFailureReason(transaction.getFailureReason());
        response.setCreatedAt(transaction.getCreatedAt());
        response.setCompletedAt(transaction.getCompletedAt());

        return response;
    }























}
