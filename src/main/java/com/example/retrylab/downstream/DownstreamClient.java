package com.example.retrylab.downstream;

import org.springframework.cloud.openfeign.FeignClient;
import org.springframework.web.bind.annotation.GetMapping;

/**
 * Feign client pointing to the configurable downstream URL.
 * For single-node demo: points to self (localhost).
 * For chain demo: points to the next node in the chain.
 */
@FeignClient(name = "downstream", url = "${app.downstream-url}")
public interface DownstreamClient {

    @GetMapping("/downstream/response")
    String getResponse();
}
