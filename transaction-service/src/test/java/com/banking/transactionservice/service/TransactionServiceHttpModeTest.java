package com.banking.transactionservice.service;

import com.banking.transactionservice.client.AccountServiceClient;
import com.banking.transactionservice.client.FraudServiceClient;
import com.banking.transactionservice.client.NotificationServiceClient;
import com.banking.transactionservice.dto.TransactionResponse;
import com.banking.transactionservice.dto.TransferRequest;
import com.banking.transactionservice.exception.TransferExecutionException;
import com.banking.transactionservice.model.Transaction;
import com.banking.transactionservice.model.TransactionStatus;
import com.banking.transactionservice.repository.TransactionRepository;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.data.redis.core.ValueOperations;
import org.springframework.http.HttpStatus;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.util.ReflectionTestUtils;

import java.math.BigDecimal;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class TransactionServiceHttpModeTest {

    @Mock
    private TransactionRepository transactionRepository;
    @Mock
    private AccountServiceClient accountServiceClient;
    @Mock
    private FraudServiceClient fraudServiceClient;
    @Mock
    private NotificationServiceClient notificationServiceClient;
    @Mock
    private KafkaTemplate<String, Object> kafkaTemplate;
    @Mock
    private RedisTemplate<String, String> redisTemplate;
    @Mock
    private ValueOperations<String, String> otpValues;

    private SimpleMeterRegistry meterRegistry;
    private TransactionService transactionService;

    @BeforeEach
    void setUp() {
        meterRegistry = new SimpleMeterRegistry();
        transactionService = new TransactionService(
                transactionRepository,
                accountServiceClient,
                fraudServiceClient,
                notificationServiceClient,
                kafkaTemplate,
                redisTemplate,
                meterRegistry
        );
        ReflectionTestUtils.setField(transactionService, "transferMode", "http");
        ReflectionTestUtils.setField(transactionService, "benchmarkEnabled", true);

        lenient().when(transactionRepository.save(any(Transaction.class))).thenAnswer(inv -> {
            Transaction tx = inv.getArgument(0);
            if (tx.getId() == null) {
                tx.setId("tx-test-1");
            }
            return tx;
        });
    }

    private TransferRequest sampleRequest() {
        return new TransferRequest("111111111111", "222222222222", new BigDecimal("10.00"), "test");
    }

    @Test
    void nullFraudResponseRefundsSenderAndReturnsUnavailable() {
        when(fraudServiceClient.checkTransaction(any())).thenReturn(null);

        assertThatThrownBy(() -> transactionService.transfer(sampleRequest()))
                .isInstanceOf(TransferExecutionException.class)
                .satisfies(ex -> {
                    TransferExecutionException tex = (TransferExecutionException) ex;
                    assertThat(tex.getStatus()).isEqualTo(HttpStatus.SERVICE_UNAVAILABLE);
                    assertThat(tex.getMetricOutcome()).isEqualTo("failed_fraud_unavailable");
                    assertThat(tex.getTransactionResponse().getStatus()).isEqualTo(TransactionStatus.FAILED);
                    assertThat(tex.getTransactionResponse().getFailureReason()).contains("invalid or empty response");
                });

        verify(accountServiceClient).refundBalance("111111111111", new BigDecimal("10.00"));
        verify(accountServiceClient, never()).creditBalance(eq("222222222222"), any());
    }

    @Test
    void missingOrNonBooleanFraudFieldIsRejectedAsUnavailable() {
        Map<String, Object> missingKey = new HashMap<>();
        missingKey.put("reason", "none");
        when(fraudServiceClient.checkTransaction(any())).thenReturn(missingKey);

        assertThatThrownBy(() -> transactionService.transfer(sampleRequest()))
                .isInstanceOf(TransferExecutionException.class)
                .satisfies(ex -> assertThat(((TransferExecutionException) ex).getMetricOutcome())
                        .isEqualTo("failed_fraud_unavailable"));

        Map<String, Object> stringBool = Map.of("fraud", "false");
        when(fraudServiceClient.checkTransaction(any())).thenReturn(stringBool);

        assertThatThrownBy(() -> transactionService.transfer(sampleRequest()))
                .isInstanceOf(TransferExecutionException.class)
                .satisfies(ex -> assertThat(((TransferExecutionException) ex).getMetricOutcome())
                        .isEqualTo("failed_fraud_unavailable"));

        verify(accountServiceClient, times(2)).refundBalance("111111111111", new BigDecimal("10.00"));
        verify(accountServiceClient, never()).creditBalance(eq("222222222222"), any());
    }

    @Test
    void longFraudErrorMessageIsTruncatedToFitVarchar255() {
        String longMessage = "Connection refused: " + "x".repeat(400);
        when(fraudServiceClient.checkTransaction(any())).thenThrow(new RuntimeException(longMessage));

        assertThatThrownBy(() -> transactionService.transfer(sampleRequest()))
                .isInstanceOf(TransferExecutionException.class)
                .satisfies(ex -> {
                    TransferExecutionException tex = (TransferExecutionException) ex;
                    assertThat(tex.getStatus()).isEqualTo(HttpStatus.SERVICE_UNAVAILABLE);
                    assertThat(tex.getTransactionResponse().getStatus()).isEqualTo(TransactionStatus.FAILED);
                    assertThat(tex.getTransactionResponse().getFailureReason().length()).isLessThanOrEqualTo(250);
                    assertThat(tex.getTransactionResponse().getFailureReason()).endsWith("...");
                });

        ArgumentCaptor<Transaction> saved = ArgumentCaptor.forClass(Transaction.class);
        verify(transactionRepository, times(2)).save(saved.capture());
        assertThat(saved.getAllValues().get(1).getFailureReason().length()).isLessThanOrEqualTo(250);
        verify(accountServiceClient).refundBalance("111111111111", new BigDecimal("10.00"));
    }

    @Test
    void ambiguousReceiverCreditFailureDoesNotAutoRefundSender() {
        when(fraudServiceClient.checkTransaction(any())).thenReturn(Map.of("fraud", false));
        doThrow(new RuntimeException("Read timed out waiting for account-service"))
                .when(accountServiceClient).creditBalance("222222222222", new BigDecimal("10.00"));

        assertThatThrownBy(() -> transactionService.transfer(sampleRequest()))
                .isInstanceOf(TransferExecutionException.class)
                .satisfies(ex -> {
                    TransferExecutionException tex = (TransferExecutionException) ex;
                    assertThat(tex.getStatus()).isEqualTo(HttpStatus.BAD_GATEWAY);
                    assertThat(tex.getMetricOutcome()).isEqualTo("credit_uncertain");
                    assertThat(tex.getTransactionResponse().getStatus()).isEqualTo(TransactionStatus.PROCESSING);
                    assertThat(tex.getTransactionResponse().getFailureReason())
                            .contains("Receiver credit uncertain")
                            .contains("manual reconciliation required");
                });

        verify(accountServiceClient, never()).refundBalance(eq("111111111111"), any());
        verify(accountServiceClient, times(1)).creditBalance("222222222222", new BigDecimal("10.00"));
        verify(notificationServiceClient, never()).notifyTransactionCompleted(any());
    }

    @Test
    void completionSaveFailureAfterReceiverCreditDoesNotAutoRefundSender() {
        when(fraudServiceClient.checkTransaction(any())).thenReturn(Map.of("fraud", false));
        when(transactionRepository.save(any(Transaction.class))).thenAnswer(inv -> {
            Transaction tx = inv.getArgument(0);
            if (tx.getStatus() == TransactionStatus.COMPLETED) {
                throw new DataAccessResourceFailureException("DB commit failed");
            }
            tx.setId("tx-test-save-fail");
            return tx;
        });

        assertThatThrownBy(() -> transactionService.transfer(sampleRequest()))
                .isInstanceOf(TransferExecutionException.class)
                .satisfies(ex -> {
                    TransferExecutionException tex = (TransferExecutionException) ex;
                    assertThat(tex.getStatus()).isEqualTo(HttpStatus.INTERNAL_SERVER_ERROR);
                    assertThat(tex.getMetricOutcome()).isEqualTo("completion_persist_uncertain");
                    assertThat(tex.getTransactionResponse().getStatus()).isEqualTo(TransactionStatus.PROCESSING);
                    assertThat(tex.getTransactionResponse().getCompletedAt()).isNull();
                    assertThat(tex.getTransactionResponse().getFailureReason())
                            .contains("Receiver credited; completion persist failed");
                });

        verify(accountServiceClient, times(1)).creditBalance("222222222222", new BigDecimal("10.00"));
        verify(accountServiceClient, never()).refundBalance(eq("111111111111"), any());
    }

    @Test
    void notificationFailureAfterCreditAndSaveStillCompletesWithoutRefund() {
        when(fraudServiceClient.checkTransaction(any())).thenReturn(Map.of("fraud", false));
        doThrow(new RuntimeException("notification down"))
                .when(notificationServiceClient).notifyTransactionCompleted(any());

        TransactionResponse response = transactionService.transfer(sampleRequest());

        assertThat(response.getStatus()).isEqualTo(TransactionStatus.COMPLETED);
        assertThat(response.getCompletedAt()).isNotNull();
        verify(accountServiceClient, times(1)).creditBalance("222222222222", new BigDecimal("10.00"));
        verify(accountServiceClient, never()).refundBalance(eq("111111111111"), any());
    }

    @Test
    void httpModeRequiresExplicitBenchmarkOptIn() {
        ReflectionTestUtils.setField(transactionService, "benchmarkEnabled", false);
        assertThat(transactionService.transfer(sampleRequest()).getStatus()).isEqualTo(TransactionStatus.PROCESSING);
        verify(kafkaTemplate).send(eq("transaction.initiated"), eq("tx-test-1"), any());
        verify(fraudServiceClient, never()).checkTransaction(any());
    }

    @Test
    void repeatedVerificationDoesNotRefundCompletedOrUncertainTransfer() {
        Transaction tx = new Transaction();
        tx.setId("tx");
        when(transactionRepository.findById("tx")).thenReturn(Optional.of(tx));
        for (TransactionStatus state : new TransactionStatus[] {TransactionStatus.COMPLETED, TransactionStatus.PROCESSING}) {
            tx.setStatus(state);
            assertThatThrownBy(() -> transactionService.verifyOTP("tx", "123456"))
                    .isInstanceOfSatisfying(TransferExecutionException.class,
                            e -> assertThat(e.getStatus()).isEqualTo(HttpStatus.CONFLICT));
        }
        verify(redisTemplate, never()).opsForValue();
        verify(accountServiceClient, never()).refundBalance(any(), any());
        verify(accountServiceClient, never()).creditBalance(any(), any());
    }

    private Transaction pendingVerification() {
        Transaction tx = new Transaction();
        tx.setId("tx");
        tx.setSenderAccountNumber("111111111111");
        tx.setReceiverAccountNumber("222222222222");
        tx.setAmount(new BigDecimal("10.00"));
        tx.setStatus(TransactionStatus.PENDING_VERIFICATION);
        when(transactionRepository.findById("tx")).thenReturn(Optional.of(tx));
        when(redisTemplate.opsForValue()).thenReturn(otpValues);
        when(otpValues.get("verification:otptx")).thenReturn("123456");
        return tx;
    }

    @Test
    void concurrentVerificationMustWinClaimBeforeCredit() {
        pendingVerification();
        when(transactionRepository.claimVerification("tx", TransactionStatus.PENDING_VERIFICATION,
                TransactionStatus.PROCESSING)).thenReturn(0);
        assertThatThrownBy(() -> transactionService.verifyOTP("tx", "123456"))
                .isInstanceOfSatisfying(TransferExecutionException.class,
                        e -> assertThat(e.getStatus()).isEqualTo(HttpStatus.CONFLICT));
        verify(accountServiceClient, never()).creditBalance(any(), any());
        verify(accountServiceClient, never()).refundBalance(any(), any());
        verify(redisTemplate, never()).delete("verification:otptx");
    }

    @Test
    void otpCreditTimeoutCannotBeReplayedAsExpiryRefund() {
        Transaction tx = pendingVerification();
        when(transactionRepository.claimVerification("tx", TransactionStatus.PENDING_VERIFICATION,
                TransactionStatus.PROCESSING)).thenReturn(1);
        doThrow(new RuntimeException("Timed out")).when(accountServiceClient).creditBalance(any(), any());
        assertThatThrownBy(() -> transactionService.verifyOTP("tx", "123456"))
                .isInstanceOfSatisfying(TransferExecutionException.class,
                        e -> assertThat(e.getMetricOutcome()).isEqualTo("credit_uncertain"));
        assertThat(tx.getStatus()).isEqualTo(TransactionStatus.PROCESSING);
        assertThatThrownBy(() -> transactionService.verifyOTP("tx", "123456"))
                .isInstanceOfSatisfying(TransferExecutionException.class,
                        e -> assertThat(e.getStatus()).isEqualTo(HttpStatus.CONFLICT));
        verify(accountServiceClient).creditBalance(tx.getReceiverAccountNumber(), tx.getAmount());
        verify(accountServiceClient, never()).refundBalance(any(), any());
    }

    @Test
    void kafkaModeRemainsAsyncAndSkipsHttpClients() {
        ReflectionTestUtils.setField(transactionService, "transferMode", "kafka");

        TransactionResponse response = transactionService.transfer(sampleRequest());

        assertThat(response.getStatus()).isEqualTo(TransactionStatus.PROCESSING);
        verify(kafkaTemplate).send(eq("transaction.initiated"), eq("tx-test-1"), any());
        verify(fraudServiceClient, never()).checkTransaction(any());
        verify(notificationServiceClient, never()).notifyTransactionCompleted(any());
        verify(accountServiceClient, never()).creditBalance(any(), any());
    }
}
