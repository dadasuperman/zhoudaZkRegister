package com.zhouda.zkregister;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import java.util.Objects;

@JsonIgnoreProperties(ignoreUnknown = true)
public record ServiceInstance(String serviceId, ServiceMetadata metadata) {
	public ServiceInstance {
		if (serviceId == null || serviceId.isBlank()) {
			throw new IllegalArgumentException("serviceId must not be blank");
		}
		Objects.requireNonNull(metadata, "metadata");
	}

	public String serviceName() {
		return metadata.serviceName();
	}

	public String host() {
		return metadata.host();
	}

	public int port() {
		return metadata.port();
	}
}
