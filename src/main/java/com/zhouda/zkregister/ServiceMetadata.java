/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 *
 * Modified by zhouda for standalone microservice registration and discovery.
 */

package com.zhouda.zkregister;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.Objects;

@JsonIgnoreProperties(ignoreUnknown = true)
public record ServiceMetadata(String serviceName, String host, int port, Map<String, String> attributes) {
	public ServiceMetadata {
		requireText(serviceName, "serviceName", 255);
		requireText(host, "host", 255);
		if (port < 1 || port > 65535) {
			throw new IllegalArgumentException("port must be between 1 and 65535");
		}
		Objects.requireNonNull(attributes, "attributes");
		attributes.forEach((key, value) -> {
			requireText(key, "attribute key", 255);
			Objects.requireNonNull(value, "attribute value");
		});
		attributes = Map.copyOf(attributes);
	}

	public ServiceMetadata(String serviceName, String host, int port) {
		this(serviceName, host, port, Map.of());
	}

	public String getServiceName() {
		return serviceName;
	}

	public String getHost() {
		return host;
	}

	public int getPort() {
		return port;
	}

	public Map<String, String> getAttributes() {
		return attributes;
	}

	private static void requireText(String value, String name, int maxBytes) {
		if (value == null || value.isBlank()) {
			throw new IllegalArgumentException(name + " must not be blank");
		}
		if (value.getBytes(StandardCharsets.UTF_8).length > maxBytes) {
			throw new IllegalArgumentException(name + " exceeds " + maxBytes + " UTF-8 bytes");
		}
	}
}
