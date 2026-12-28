package com.banking.accountservice.service;

import com.banking.accountservice.controller.AccountController;
import com.banking.accountservice.model.Account;
import com.banking.accountservice.repository.AccountRepository;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.Map;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class AccountCreditMetricsTest {
    private final AccountRepository repository = mock(AccountRepository.class);
    private final SimpleMeterRegistry registry = new SimpleMeterRegistry();
    private final AccountService service = new AccountService(repository, registry);

    @Test
    void failedKafkaCreditCountsOnce() {
        when(repository.findByAccountNumber("receiver")).thenReturn(Optional.empty());
        service.consumeTransactionCompleted(Map.of("receiverAccountNumber", "receiver", "amount", "10.00"));
        assertThat(registry.get("banking_account_credit_total")
                .tags("source", "kafka", "outcome", "error").counter().count()).isEqualTo(1.0);
    }

    @Test
    void refundIsNotAReceiverCredit() {
        Account sender = new Account();
        sender.setBalance(BigDecimal.TEN);
        when(repository.findByAccountNumber("sender")).thenReturn(Optional.of(sender));
        new AccountController(service).creditBalance("sender", BigDecimal.TEN, true);

        assertThat(sender.getBalance()).isEqualByComparingTo("20.00");
        assertThat(registry.get("banking_account_credit_total")
                .tags("source", "refund", "outcome", "ok").counter().count()).isEqualTo(1.0);
        assertThat(registry.find("banking_account_credit_total").tag("source", "http").counter()).isNull();
    }
}
