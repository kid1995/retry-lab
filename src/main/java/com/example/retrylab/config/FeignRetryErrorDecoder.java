package com.example.retrylab.config;

import feign.Response;
import feign.RetryableException;
import feign.codec.ErrorDecoder;

import java.util.Date;
import java.util.Set;

/**
 * ErrorDecoder.Default only ever produces a RetryableException — the one type
 * Retryer.Default actually acts on — when the response carries a Retry-After
 * header; otherwise it returns a plain FeignException that the Retryer never
 * sees. Most real downstreams (and this lab's DownstreamController simulator)
 * never send Retry-After on a 5xx, so relying on the default decoder unmodified
 * would silently disable retry. This decoder bypasses that gate by mapping
 * app.retry.retryable-statuses to RetryableException unconditionally.
 */
public class FeignRetryErrorDecoder implements ErrorDecoder {

    private final ErrorDecoder defaultDecoder = new ErrorDecoder.Default();
    private final Set<Integer> retryableStatuses;

    public FeignRetryErrorDecoder(Set<Integer> retryableStatuses) {
        this.retryableStatuses = retryableStatuses;
    }

    @Override
    public Exception decode(String methodKey, Response response) {
        int status = response.status();
        // Only app.retry.retryable-statuses (502/503/504 by default — transient gateway/proxy
        // errors) are retried. 500 is usually a logic/data bug — retrying wastes attempts.
        if (retryableStatuses.contains(status)) {
            return new RetryableException(
                    status,
                    "Transient HTTP status: " + status,
                    response.request().httpMethod(),
                    (Throwable) null,
                    (Date) null,
                    response.request());
        }
        return defaultDecoder.decode(methodKey, response);
    }
}
