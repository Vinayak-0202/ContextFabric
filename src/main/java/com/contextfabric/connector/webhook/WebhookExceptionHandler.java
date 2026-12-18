package com.contextfabric.connector.webhook;

import com.contextfabric.ingestion.IngestionExceptionHandler;
import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

@RestControllerAdvice(assignableTypes = WebhookController.class)
public class WebhookExceptionHandler extends IngestionExceptionHandler {

    @ExceptionHandler(InvalidWebhookSignatureException.class)
    public ProblemDetail authenticationFailed(InvalidWebhookSignatureException failure) {
        return ProblemDetail.forStatusAndDetail(HttpStatus.UNAUTHORIZED, failure.getMessage());
    }
}
