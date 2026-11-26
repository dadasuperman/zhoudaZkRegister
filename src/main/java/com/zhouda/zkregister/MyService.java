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

public class MyService implements AutoCloseable {
	private final ServiceDiscovery serviceDiscovery;
	private final String serviceId;
	private final ServiceMetadata metadata;
	private ServiceRegistration registration;

	public MyService(ServiceDiscovery serviceDiscovery, String serviceId, ServiceMetadata metadata) {
		this.serviceDiscovery = serviceDiscovery;
		this.serviceId = serviceId;
		this.metadata = metadata;
	}

	public synchronized void start() {
		if (registration == null) {
			registration = serviceDiscovery.register(serviceId, metadata);
		}
	}

	public synchronized void stop() {
		if (registration != null) {
			registration.close();
			registration = null;
		}
	}

	public ServiceDiscovery getServiceDiscovery() {
		return serviceDiscovery;
	}

	public ServiceMetadata getMetadata() {
		return metadata;
	}

	public String getServiceId() {
		return serviceId;
	}

	public synchronized boolean isRunning() {
		return registration != null;
	}

	@Override
	public void close() {
		stop();
	}
}
