package com.sentinel.consumer.exception;

import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.ResponseStatus;

@ResponseStatus(HttpStatus.CONFLICT)
public class AlertAlreadyResolvedException extends RuntimeException {
  public AlertAlreadyResolvedException(String alertId) {
    super("Alert '" + alertId + "' is already resolved");
  }
}
