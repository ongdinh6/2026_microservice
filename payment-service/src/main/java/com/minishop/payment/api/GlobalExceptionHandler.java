package com.minishop.payment.api;

import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.servlet.mvc.method.annotation.ResponseEntityExceptionHandler;

/** Lớp cha đã đổi mọi lỗi MVC chuẩn (kể cả ResponseStatusException) thành ProblemDetail (RFC 9457). */
@RestControllerAdvice
class GlobalExceptionHandler extends ResponseEntityExceptionHandler {
}
