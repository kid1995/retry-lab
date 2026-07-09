package de.elpa.lab.retry.config;

import feign.Response;
import feign.RetryableException;
import feign.codec.ErrorDecoder;

import java.util.Date;

public class FeignRetryErrorDecoder implements ErrorDecoder {

    private final ErrorDecoder defaultDecoder = new ErrorDecoder.Default();

    @Override
    public Exception decode(String methodKey, Response response) {
        int status = response.status();
        // Only transient gateway/proxy errors (502, 503, 504) are retried.
        // 500 is usually a logic/data bug — retrying wastes attempts (ELPA4-159).
        if (status == 502 || status == 503 || status == 504) {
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
