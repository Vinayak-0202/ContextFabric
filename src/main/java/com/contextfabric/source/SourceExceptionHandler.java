package com.contextfabric.source;

import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

@RestControllerAdvice(assignableTypes = SourceController.class)
public class SourceExceptionHandler {

	@ExceptionHandler(SourceNotFoundException.class)
	public ProblemDetail handleNotFound(SourceNotFoundException exception) {
		return ProblemDetail.forStatusAndDetail(HttpStatus.NOT_FOUND, exception.getMessage());
	}

	@ExceptionHandler(TenantNotFoundException.class)
	public ProblemDetail handleTenantNotFound(TenantNotFoundException exception) {
		return ProblemDetail.forStatusAndDetail(HttpStatus.NOT_FOUND, exception.getMessage());
	}

}
