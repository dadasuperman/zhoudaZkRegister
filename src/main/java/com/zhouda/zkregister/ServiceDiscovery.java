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

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArraySet;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.zookeeper.CreateMode;
import org.apache.zookeeper.KeeperException;
import org.apache.zookeeper.WatchedEvent;
import org.apache.zookeeper.Watcher;
import org.apache.zookeeper.ZooDefs;
import org.apache.zookeeper.ZooKeeper;
import org.apache.zookeeper.data.ACL;
import org.apache.zookeeper.data.Stat;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class ServiceDiscovery implements AutoCloseable {
	private static final Logger LOGGER = LoggerFactory.getLogger(ServiceDiscovery.class);
	private static final ObjectMapper MAPPER = new ObjectMapper()
			.configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false);
	private static final Comparator<ServiceInstance> INSTANCE_ORDER = Comparator
			.comparing(ServiceInstance::serviceName)
			.thenComparing(ServiceInstance::serviceId);

	private final String zkAddress;
	private final Mode mode;
	private final Duration sessionTimeout;
	private final Duration connectionTimeout;
	private final Duration pollInterval;
	private final List<ACL> acl;
	private final List<AuthCredentials> authInfo;
	private final String registryRoot;
	private final CountDownLatch connected = new CountDownLatch(1);
	private final Object lifecycleLock = new Object();
	private final Map<String, Registration> registrations = new HashMap<>();
	private final Set<ServiceChangeListener> listeners = new CopyOnWriteArraySet<>();
	private final AtomicInteger refreshScheduled = new AtomicInteger();

	private volatile ZooKeeper zookeeper;
	private volatile ScheduledExecutorService executor;
	private volatile boolean started;
	private volatile boolean closed;

	public ServiceDiscovery(String zkAddress, String cluster, Mode mode) {
		this(builder(zkAddress, cluster).withMode(mode));
	}

	private ServiceDiscovery(Builder builder) {
		this.zkAddress = builder.zkAddress;
		this.mode = builder.mode;
		this.sessionTimeout = builder.sessionTimeout;
		this.connectionTimeout = builder.connectionTimeout;
		this.pollInterval = builder.pollInterval;
		// ZooKeeper 3.9 calls acl.contains(null), which throws on JDK immutable lists.
		this.acl = Collections.unmodifiableList(new ArrayList<>(builder.acl));
		this.authInfo = List.copyOf(builder.authInfo);
		this.registryRoot = ZkPath.registryRoot(builder.cluster);
	}

	public static Builder builder(String zkAddress, String cluster) {
		return new Builder(zkAddress, cluster);
	}

	public ServiceDiscovery start() {
		synchronized (lifecycleLock) {
			if (closed) {
				throw new ZkRegisterException("ServiceDiscovery is closed");
			}
			if (started) {
				return this;
			}
			executor = newScheduledExecutor();
			try {
				zookeeper = new ZooKeeper(zkAddress, Math.toIntExact(millis(sessionTimeout)), watcher);
				authInfo.forEach(info -> zookeeper.addAuthInfo(info.scheme(), info.auth()));
				if (!connected.await(millis(connectionTimeout), TimeUnit.MILLISECONDS)) {
					throw new ZkRegisterException("Timed out connecting to ZooKeeper at " + zkAddress);
				}
				ZkPath.ensurePath(zookeeper, registryRoot, acl);
				if (mode == Mode.WATCH) {
					notifyListeners(readServices(true));
				}
				started = true;
				if (mode == Mode.POLL) {
					executor.scheduleWithFixedDelay(this::poll, millis(pollInterval), millis(pollInterval),
							TimeUnit.MILLISECONDS);
				}
				return this;
			} catch (InterruptedException exception) {
				Thread.currentThread().interrupt();
				throw new ZkRegisterException("Interrupted while connecting to ZooKeeper", exception);
			} catch (Exception exception) {
				closeInternal();
				if (exception instanceof ZkRegisterException registerException) {
					throw registerException;
				}
				throw new ZkRegisterException("Failed to start ServiceDiscovery", exception);
			}
		}
	}

	public ServiceRegistration register(String serviceId, ServiceMetadata metadata) {
		Objects.requireNonNull(serviceId, "serviceId");
		Objects.requireNonNull(metadata, "metadata");
		synchronized (lifecycleLock) {
			ensureStarted();
			if (registrations.containsKey(serviceId)) {
				throw new ZkRegisterException("Service is already registered: " + serviceId);
			}
			Registration registration = new Registration(serviceId, metadata);
			registration.registerNow();
			registrations.put(serviceId, registration);
			return registration;
		}
	}

	public void deregister(String serviceId) {
		Objects.requireNonNull(serviceId, "serviceId");
		Registration registration;
		synchronized (lifecycleLock) {
			registration = registrations.get(serviceId);
		}
		if (registration != null) {
			registration.close();
		}
	}

	public List<ServiceInstance> findAllServices() {
		ensureStarted();
		return readServices(false);
	}

	public ServiceSubscription subscribe(ServiceChangeListener listener) {
		Objects.requireNonNull(listener, "listener");
		ensureStarted();
		if (mode == Mode.NONE) {
			throw new ZkRegisterException("Change subscriptions require WATCH or POLL mode");
		}
		listeners.add(listener);
		return () -> listeners.remove(listener);
	}

	@Override
	public void close() {
		synchronized (lifecycleLock) {
			closeInternal();
		}
	}

	private void closeInternal() {
		if (closed) {
			return;
		}
		closed = true;
		started = false;
		registrations.values().forEach(Registration::abort);
		registrations.clear();
		listeners.clear();
		ScheduledExecutorService scheduledExecutor = executor;
		executor = null;
		if (scheduledExecutor != null) {
			scheduledExecutor.shutdown();
		}
		ZooKeeper client = zookeeper;
		if (client != null) {
			try {
				client.close();
			} catch (InterruptedException exception) {
				Thread.currentThread().interrupt();
				LOGGER.warn("Interrupted while closing ZooKeeper client", exception);
			} catch (RuntimeException exception) {
				LOGGER.warn("Failed to close ZooKeeper client cleanly", exception);
			}
		}
	}

	private void ensureStarted() {
		if (closed || !started || zookeeper == null) {
			throw new ZkRegisterException("ServiceDiscovery must be started before use");
		}
	}

	private ZooKeeper client() {
		ZooKeeper client = zookeeper;
		if (closed || client == null) {
			throw new ZkRegisterException("ServiceDiscovery is closed");
		}
		return client;
	}

	private List<ServiceInstance> readServices(boolean installWatches) {
		ZooKeeper client = client();
		ZkPath.ensurePath(client, registryRoot, acl);
		try {
			List<String> serviceNodes = client.getChildren(registryRoot, installWatches ? watcher : null);
			serviceNodes.sort(String::compareTo);
			List<ServiceInstance> services = new ArrayList<>();
			Set<String> serviceIds = new HashSet<>();
			for (String serviceNode : serviceNodes) {
				String serviceRoot = registryRoot + "/" + serviceNode;
				try {
					List<String> instanceNodes = client.getChildren(serviceRoot, installWatches ? watcher : null);
					instanceNodes.sort(String::compareTo);
					for (String instanceNode : instanceNodes) {
						String instancePath = serviceRoot + "/" + instanceNode;
						Stat stat = new Stat();
						byte[] data = client.getData(instancePath, installWatches ? watcher : null, stat);
						if (stat.getEphemeralOwner() == 0) {
							throw new ZkRegisterException("Registered node is not ephemeral: " + instancePath);
						}
						ServiceInstance instance = MAPPER.readValue(data, ServiceInstance.class);
						String expectedPath = ZkPath.instancePath(registryRoot, instance.serviceName(), instance.serviceId());
						if (!expectedPath.equals(instancePath)) {
							throw new ZkRegisterException("Service metadata does not match its ZooKeeper path: " + instancePath);
						}
						if (!serviceIds.add(instance.serviceId())) {
							throw new ZkRegisterException("Duplicate serviceId in registry: " + instance.serviceId());
						}
						services.add(instance);
					}
				} catch (KeeperException.NoNodeException ignored) {
				}
			}
			services.sort(INSTANCE_ORDER);
			return List.copyOf(services);
		} catch (KeeperException exception) {
			throw new ZkRegisterException("Failed to discover services", exception);
		} catch (IOException exception) {
			throw new ZkRegisterException("Failed to deserialize service metadata", exception);
		} catch (InterruptedException exception) {
			Thread.currentThread().interrupt();
			throw new ZkRegisterException("Interrupted while discovering services", exception);
		}
	}

	private void notifyListeners(List<ServiceInstance> services) {
		for (ServiceChangeListener listener : listeners) {
			try {
				listener.onServicesChanged(services);
			} catch (RuntimeException exception) {
				LOGGER.warn("Service change listener failed", exception);
			}
		}
	}

	private void poll() {
		if (closed || mode != Mode.POLL) {
			return;
		}
		try {
			notifyListeners(readServices(false));
		} catch (RuntimeException exception) {
			LOGGER.warn("Failed to refresh service discovery cache", exception);
		}
	}

	private void scheduleRefresh() {
		if (closed || mode != Mode.WATCH || !started || !refreshScheduled.compareAndSet(0, 1)) {
			return;
		}
		try {
			executor.execute(this::refreshLoop);
		} catch (RejectedExecutionException exception) {
			refreshScheduled.set(0);
			if (!closed) {
				LOGGER.warn("Failed to schedule service discovery refresh", exception);
			}
		}
	}

	private void refreshLoop() {
		refreshScheduled.set(0);
		if (closed || mode != Mode.WATCH || !started) {
			return;
		}
		try {
			notifyListeners(readServices(true));
		} catch (RuntimeException exception) {
			LOGGER.warn("Failed to refresh watched services; retrying", exception);
			scheduleRetry(this::scheduleRefresh);
		} finally {
			if (refreshScheduled.get() != 0) {
				scheduleRefresh();
			}
		}
	}

	private void scheduleRetry(Runnable task) {
		ScheduledExecutorService scheduledExecutor = executor;
		if (closed || scheduledExecutor == null) {
			return;
		}
		try {
			scheduledExecutor.schedule(task, 1, TimeUnit.SECONDS);
		} catch (RejectedExecutionException exception) {
			if (!closed) {
				LOGGER.warn("Failed to schedule ZooKeeper retry", exception);
			}
		}
	}

	private final Watcher watcher = event -> {
		if (event.getState() == Watcher.Event.KeeperState.SyncConnected) {
			connected.countDown();
			if (started && !closed) {
				synchronized (lifecycleLock) {
					List<Registration> current = List.copyOf(registrations.values());
					current.forEach(Registration::scheduleReconnect);
				}
				scheduleRefresh();
			}
		} else if (event.getState() == Watcher.Event.KeeperState.Expired) {
			LOGGER.warn("ZooKeeper session expired; registrations and watches will be restored on reconnect");
		}
		if (event.getType() != Watcher.Event.EventType.None && started && !closed) {
			scheduleRefresh();
		}
	};

	private ScheduledExecutorService newScheduledExecutor() {
		ScheduledThreadPoolExecutor scheduledExecutor = new ScheduledThreadPoolExecutor(1, runnable -> {
			Thread thread = new Thread(runnable, "zhouda-zk-register-" + System.identityHashCode(this));
			thread.setDaemon(true);
			return thread;
		});
		scheduledExecutor.setRemoveOnCancelPolicy(true);
		return scheduledExecutor;
	}

	private static long millis(Duration duration) {
		long value = duration.toMillis();
		if (value <= 0) {
			throw new IllegalArgumentException("Duration must be greater than zero");
		}
		return value;
	}

	private static byte[] serialize(ServiceInstance instance) {
		try {
			return MAPPER.writeValueAsBytes(instance);
		} catch (JsonProcessingException exception) {
			throw new ZkRegisterException("Failed to serialize service metadata", exception);
		}
	}

	public static final class Builder {
		private final String zkAddress;
		private final String cluster;
		private Mode mode = Mode.WATCH;
		private Duration sessionTimeout = Duration.ofSeconds(30);
		private Duration connectionTimeout = Duration.ofSeconds(10);
		private Duration pollInterval = Duration.ofSeconds(30);
		private List<ACL> acl = ZooDefs.Ids.OPEN_ACL_UNSAFE;
		private List<AuthCredentials> authInfo = List.of();

		private Builder(String zkAddress, String cluster) {
			if (zkAddress == null || zkAddress.isBlank()) {
				throw new IllegalArgumentException("zkAddress must not be blank");
			}
			ZkPath.registryRoot(cluster);
			this.zkAddress = zkAddress;
			this.cluster = cluster;
		}

		public Builder withMode(Mode mode) {
			this.mode = Objects.requireNonNull(mode, "mode");
			return this;
		}

		public Builder withSessionTimeout(Duration sessionTimeout) {
			this.sessionTimeout = Objects.requireNonNull(sessionTimeout, "sessionTimeout");
			return this;
		}

		public Builder withConnectionTimeout(Duration connectionTimeout) {
			this.connectionTimeout = Objects.requireNonNull(connectionTimeout, "connectionTimeout");
			return this;
		}

		public Builder withPollInterval(Duration pollInterval) {
			this.pollInterval = Objects.requireNonNull(pollInterval, "pollInterval");
			return this;
		}

		public Builder withAcl(List<ACL> acl) {
			this.acl = List.copyOf(Objects.requireNonNull(acl, "acl"));
			return this;
		}

		public Builder withAuthInfo(String scheme, byte[] auth) {
			Objects.requireNonNull(scheme, "scheme");
			Objects.requireNonNull(auth, "auth");
			List<AuthCredentials> updated = new ArrayList<>(authInfo);
			updated.add(new AuthCredentials(scheme, auth.clone()));
			this.authInfo = List.copyOf(updated);
			return this;
		}

		public ServiceDiscovery build() {
			long sessionTimeoutMillis = millis(sessionTimeout);
			if (sessionTimeoutMillis < 1000 || sessionTimeoutMillis > Integer.MAX_VALUE) {
				throw new IllegalArgumentException("sessionTimeout must be between one second and Integer.MAX_VALUE milliseconds");
			}
			millis(connectionTimeout);
			millis(pollInterval);
			return new ServiceDiscovery(this);
		}
	}

	private record AuthCredentials(String scheme, byte[] auth) {
	}

	private final class Registration implements ServiceRegistration {
		private final String serviceId;
		private final String path;
		private volatile ServiceMetadata metadata;
		private volatile boolean closed;
		private final AtomicInteger reconnectScheduled = new AtomicInteger();

		private Registration(String serviceId, ServiceMetadata metadata) {
			this.serviceId = serviceId;
			this.metadata = metadata;
			this.path = ZkPath.instancePath(registryRoot, metadata.serviceName(), serviceId);
		}

		@Override
		public String serviceId() {
			return serviceId;
		}

		@Override
		public ServiceMetadata metadata() {
			return metadata;
		}

		@Override
		public void update(ServiceMetadata metadata) {
			Objects.requireNonNull(metadata, "metadata");
			if (!metadata.serviceName().equals(this.metadata.serviceName())) {
				throw new ZkRegisterException("Cannot change serviceName for an existing registration");
			}
			synchronized (this) {
				if (closed) {
					throw new ZkRegisterException("Registration is closed: " + serviceId);
				}
				registerNow();
				try {
					client().setData(path, serialize(new ServiceInstance(serviceId, metadata)), -1);
					this.metadata = metadata;
				} catch (KeeperException exception) {
					throw new ZkRegisterException("Failed to update service metadata for " + serviceId, exception);
				} catch (InterruptedException exception) {
					Thread.currentThread().interrupt();
					throw new ZkRegisterException("Interrupted while updating service metadata for " + serviceId,
							exception);
				}
			}
		}

		@Override
		public void close() {
			synchronized (this) {
				if (closed) {
					return;
				}
				ZooKeeper client = zookeeper;
				if (client != null) {
					try {
						client.delete(path, -1);
					} catch (KeeperException.NoNodeException ignored) {
					} catch (KeeperException exception) {
						throw new ZkRegisterException("Failed to delete service registration " + serviceId, exception);
					} catch (InterruptedException exception) {
						Thread.currentThread().interrupt();
						throw new ZkRegisterException("Interrupted while deleting service registration " + serviceId,
								exception);
					}
				}
				closed = true;
			}
			synchronized (lifecycleLock) {
				registrations.remove(serviceId, this);
			}
		}

		private void abort() {
			closed = true;
		}

		private synchronized void registerNow() {
			if (closed) {
				return;
			}
			ZooKeeper client = client();
			ZkPath.ensurePath(client, ZkPath.servicePath(registryRoot, metadata.serviceName()), acl);
			try {
				Stat stat = client.exists(path, false);
				if (stat != null) {
					verifyOwnership(client, stat);
					client.setData(path, serialize(new ServiceInstance(serviceId, metadata)), -1);
					return;
				}
				try {
					client.create(path, serialize(new ServiceInstance(serviceId, metadata)), acl, CreateMode.EPHEMERAL);
				} catch (KeeperException.NodeExistsException exception) {
					Stat existing = client.exists(path, false);
					if (existing == null) {
						throw exception;
					}
					verifyOwnership(client, existing);
					client.setData(path, serialize(new ServiceInstance(serviceId, metadata)), -1);
				}
			} catch (KeeperException exception) {
				throw new ZkRegisterException("Failed to register service " + serviceId, exception);
			} catch (InterruptedException exception) {
				Thread.currentThread().interrupt();
				throw new ZkRegisterException("Interrupted while registering service " + serviceId, exception);
			}
		}

		private void verifyOwnership(ZooKeeper client, Stat stat) throws KeeperException, InterruptedException {
			if (stat.getEphemeralOwner() != client.getSessionId()) {
				throw new ZkRegisterException("Service is already registered by another session: " + serviceId);
			}
		}

		private void scheduleReconnect() {
			if (closed || !reconnectScheduled.compareAndSet(0, 1)) {
				return;
			}
			try {
				executor.execute(this::reconnectLoop);
			} catch (RejectedExecutionException exception) {
				reconnectScheduled.set(0);
				if (!closed) {
					LOGGER.warn("Failed to schedule service re-registration " + serviceId, exception);
				}
			}
		}

		private void reconnectLoop() {
			reconnectScheduled.set(0);
			if (closed) {
				return;
			}
			try {
				registerNow();
			} catch (RuntimeException exception) {
				LOGGER.warn("Failed to restore service registration " + serviceId + "; retrying", exception);
				scheduleRetry(this::scheduleReconnect);
			} finally {
				if (reconnectScheduled.get() != 0) {
					scheduleReconnect();
				}
			}
		}
	}
}
