package com.contextfabric.ingestion;

import java.sql.SQLException;

import com.contextfabric.source.SourceNotFoundException;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

@RestControllerAdvice(assignableTypes = IngestionController.class)
public class IngestionExceptionHandler {

    @ExceptionHandler(EventConflictException.class)
    public ProblemDetail handleConflict(EventConflictException exception) {
        return ProblemDetail.forStatusAndDetail(HttpStatus.CONFLICT, exception.getMessage());
    }

    @ExceptionHandler({EventNotFoundException.class, SourceNotFoundException.class})
    public ProblemDetail handleNotFound(RuntimeException exception) {
        return ProblemDetail.forStatusAndDetail(HttpStatus.NOT_FOUND, exception.getMessage());
    }

    @ExceptionHandler(DataIntegrityViolationException.class)
    public ProblemDetail handleUnsupportedValue(DataIntegrityViolationException exception) {
        if (exception.getMostSpecificCause() instanceof SQLException cause) {
            return switch (cause.getSQLState()) {
                case "22003", "22021", "22P05" -> ProblemDetail.forStatusAndDetail(
                        HttpStatus.BAD_REQUEST, "The event contains a number or character PostgreSQL cannot store");
                case null, default -> throw exception;
            };
        }
        throw exception;
    }
}
