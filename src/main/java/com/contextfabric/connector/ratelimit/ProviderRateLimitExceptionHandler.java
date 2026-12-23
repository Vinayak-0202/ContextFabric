package com.contextfabric.connector.ratelimit;

import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

@RestControllerAdvice
public class ProviderRateLimitExceptionHandler {

    @ExceptionHandler(ProviderRateLimitException.class)
    public ResponseEntity<ProblemDetail> rateLimited(ProviderRateLimitException failure) {
        long seconds = failure.decision().retryAfterSeconds();
        var problem = ProblemDetail.forStatusAndDetail(HttpStatus.TOO_MANY_REQUESTS, failure.getMessage());
        problem.setTitle("Provider rate limit exceeded");
        problem.setProperty("errorCode", "ACCOUNT_RATE_LIMITED");
        problem.setProperty("retryAfterSeconds", seconds);
        return ResponseEntity.status(HttpStatus.TOO_MANY_REQUESTS)
                .header(HttpHeaders.RETRY_AFTER, Long.toString(seconds)).body(problem);
    }
}
