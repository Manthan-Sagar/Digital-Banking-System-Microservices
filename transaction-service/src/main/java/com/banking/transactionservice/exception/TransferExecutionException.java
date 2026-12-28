package com.banking.transactionservice.exception;

import com.banking.transactionservice.dto.TransactionResponse;
import lombok.Getter;
import org.springframework.http.HttpStatus;

@Getter
public class TransferExecutionException extends RuntimeException {

    private final HttpStatus status;
    private final TransactionResponse transactionResponse;
    private final String metricOutcome;

    public TransferExecutionException(
            HttpStatus status,
            TransactionResponse transactionResponse,
            String metricOutcome,
            String message,
            Throwable cause) {
        super(message, cause);
        this.status = status;
        this.transactionResponse = transactionResponse;
        this.metricOutcome = metricOutcome;
    }
}
