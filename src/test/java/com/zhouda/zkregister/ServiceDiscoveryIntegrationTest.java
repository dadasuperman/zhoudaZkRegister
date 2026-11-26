package com.zhouda.zkregister;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;
import org.apache.zookeeper.ZooDefs;
import org.apache.zookeeper.data.ACL;
import org.apache.zookeeper.data.Id;
import org.apache.zookeeper.server.auth.DigestAuthenticationProvider;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

public class ServiceDiscoveryIntegrationTest {
	private static EmbeddedZooKeeper server;
	private ServiceDiscovery discovery;

	@BeforeClass
	public static void startZooKeeper() throws Exception {
		server = new EmbeddedZooKeeper();
	}

	@AfterClass
	public static void stopZooKeeper() throws Exception {
		if (server != null) {
			server.close();
		}
	}

	@Before
	public void startDiscovery() {
		discovery = ServiceDiscovery.builder(server.connectString(), UUID.randomUUID().toString())
				.withMode(Mode.NONE)
				.build()
				.start();
	}

	@After
	public void closeDiscovery() {
		if (discovery != null) {
			discovery.close();
		}
	}

	@Test
	public void registersAndDiscoversTypedInstance() {
		ServiceMetadata metadata = new ServiceMetadata("order-service", "127.0.0.1", 8080,
				Map.of("zone", "a", "version", "1.0"));
		ServiceRegistration registration = discovery.register("order-1", metadata);

		assertEquals(List.of(new ServiceInstance("order-1", metadata)), discovery.findAllServices());
		assertEquals(metadata, registration.metadata());
		registration.close();
	}

	@Test
	public void deregistrationRemovesEphemeralNodeAndAllowsReuse() {
		ServiceMetadata metadata = new ServiceMetadata("order-service", "127.0.0.1", 8080);
		ServiceRegistration registration = discovery.register("order-1", metadata);

		registration.close();
		registration.close();
		assertTrue(discovery.findAllServices().isEmpty());

		ServiceRegistration replacement = discovery.register("order-1", metadata);
		assertEquals(1, discovery.findAllServices().size());
		replacement.close();
	}

	@Test
	public void rejectsDuplicateServiceId() {
		ServiceMetadata metadata = new ServiceMetadata("order-service", "127.0.0.1", 8080);
		discovery.register("order-1", metadata);

		assertThrows(ZkRegisterException.class, () -> discovery.register("order-1", metadata));
	}

	@Test
	public void updatesMetadataWithoutChangingRegistration() {
		ServiceMetadata initial = new ServiceMetadata("order-service", "127.0.0.1", 8080, Map.of("version", "1"));
		ServiceRegistration registration = discovery.register("order-1", initial);
		ServiceMetadata updated = new ServiceMetadata("order-service", "127.0.0.1", 8081, Map.of("version", "2"));

		registration.update(updated);

		assertEquals(updated, registration.metadata());
		assertEquals(List.of(new ServiceInstance("order-1", updated)), discovery.findAllServices());
		assertThrows(ZkRegisterException.class,
				() -> registration.update(new ServiceMetadata("other-service", "127.0.0.1", 8081)));
		registration.close();
	}

	@Test
	public void isolatesDifferentServices() {
		ServiceMetadata order = new ServiceMetadata("order-service", "127.0.0.1", 8080);
		ServiceMetadata payment = new ServiceMetadata("payment-service", "127.0.0.1", 9080);
		discovery.register("order-1", order);
		discovery.register("payment-1", payment);

		assertEquals(2, discovery.findAllServices().size());
		assertTrue(discovery.findAllServices().stream().anyMatch(instance -> instance.serviceName().equals("order-service")));
		assertTrue(discovery.findAllServices().stream().anyMatch(instance -> instance.serviceName().equals("payment-service")));
	}

	@Test
	public void encodesServiceNamesAndIdsAsPathSegments() {
		ServiceMetadata metadata = new ServiceMetadata("order/service 中文", "127.0.0.1", 8080);
		discovery.register("node/1 中文", metadata);

		assertEquals(List.of(new ServiceInstance("node/1 中文", metadata)), discovery.findAllServices());
	}

	@Test
	public void validatesMetadataAndLifecycle() {
		assertThrows(IllegalArgumentException.class, () -> new ServiceMetadata(" ", "127.0.0.1", 8080));
		assertThrows(IllegalArgumentException.class, () -> new ServiceMetadata("order-service", "127.0.0.1", 0));
		assertThrows(ZkRegisterException.class, () -> discovery.subscribe(services -> {
		}));

		discovery.close();
		assertThrows(ZkRegisterException.class, () -> discovery.register("order-1",
				new ServiceMetadata("order-service", "127.0.0.1", 8080)));
		assertThrows(ZkRegisterException.class, discovery::findAllServices);
		discovery.close();
	}

	@Test(timeout = 20000)
	public void watchModePublishesCurrentSnapshotsForAddUpdateAndRemove() throws Exception {
		try (ServiceDiscovery watched = ServiceDiscovery.builder(server.connectString(), UUID.randomUUID().toString())
				.withMode(Mode.WATCH)
				.build()
				.start()) {
			BlockingQueue<List<ServiceInstance>> changes = new LinkedBlockingQueue<>();
			ServiceSubscription subscription = watched.subscribe(changes::add);
			try {
				ServiceRegistration first = watched.register("order-1",
						new ServiceMetadata("order-service", "127.0.0.1", 8080));
				awaitSnapshot(changes, instances -> instances.size() == 1 && instances.get(0).serviceId().equals("order-1"));

				first.update(new ServiceMetadata("order-service", "127.0.0.1", 8081, Map.of("version", "2")));
				awaitSnapshot(changes, instances -> instances.size() == 1 && instances.get(0).port() == 8081);

				ServiceRegistration second = watched.register("order-2",
						new ServiceMetadata("order-service", "127.0.0.1", 8082));
				awaitSnapshot(changes, instances -> instances.size() == 2);

				first.close();
				awaitSnapshot(changes, instances -> instances.size() == 1 && instances.get(0).serviceId().equals("order-2"));
				second.close();
				awaitSnapshot(changes, List::isEmpty);
			} finally {
				subscription.close();
			}
		}
	}

	@Test(timeout = 20000)
	public void pollModePublishesPeriodicSnapshots() throws Exception {
		try (ServiceDiscovery polled = ServiceDiscovery.builder(server.connectString(), UUID.randomUUID().toString())
				.withMode(Mode.POLL)
				.withPollInterval(Duration.ofMillis(100))
				.build()
				.start()) {
			BlockingQueue<List<ServiceInstance>> changes = new LinkedBlockingQueue<>();
			ServiceSubscription subscription = polled.subscribe(changes::add);
			try {
				ServiceRegistration registration = polled.register("order-1",
						new ServiceMetadata("order-service", "127.0.0.1", 8080));
				awaitSnapshot(changes, instances -> instances.size() == 1);
				registration.close();
				awaitSnapshot(changes, List::isEmpty);
			} finally {
				subscription.close();
			}
		}
	}

	@Test(timeout = 20000)
	public void listenerFailureDoesNotStopOtherListeners() throws Exception {
		try (ServiceDiscovery watched = ServiceDiscovery.builder(server.connectString(), UUID.randomUUID().toString())
				.withMode(Mode.WATCH)
				.build()
				.start()) {
			BlockingQueue<List<ServiceInstance>> changes = new LinkedBlockingQueue<>();
			watched.subscribe(services -> {
				throw new IllegalStateException("listener failure");
			});
			ServiceSubscription subscription = watched.subscribe(changes::add);
			try {
				watched.register("order-1", new ServiceMetadata("order-service", "127.0.0.1", 8080));
				awaitSnapshot(changes, instances -> instances.size() == 1);
			} finally {
				subscription.close();
			}
		}
	}

	@Test(timeout = 20000)
	public void closingRegistryRemovesItsEphemeralRegistrations() throws Exception {
		String cluster = UUID.randomUUID().toString();
		try (ServiceDiscovery observer = discoveryFor(cluster)) {
			try (ServiceDiscovery owner = ServiceDiscovery.builder(server.connectString(), cluster)
					.withMode(Mode.NONE)
					.build()
					.start()) {
				owner.register("order-1", new ServiceMetadata("order-service", "127.0.0.1", 8080));
				assertEquals(1, observer.findAllServices().size());
			}
			assertTrue(observer.findAllServices().isEmpty());
		}
	}

	@Test(timeout = 30000)
	public void restoresRegistrationAndWatchAfterSessionExpiry() throws Exception {
		String cluster = UUID.randomUUID().toString();
		try (ServiceDiscovery watched = ServiceDiscovery.builder(server.connectString(), cluster)
				.withMode(Mode.WATCH)
				.withSessionTimeout(Duration.ofSeconds(2))
				.withConnectionTimeout(Duration.ofSeconds(5))
				.build()
				.start()) {
			BlockingQueue<List<ServiceInstance>> changes = new LinkedBlockingQueue<>();
			ServiceSubscription subscription = watched.subscribe(changes::add);
			try {
				watched.register("order-1", new ServiceMetadata("order-service", "127.0.0.1", 8080));
				awaitSnapshot(changes, instances -> instances.size() == 1);

				server.restartAfterSessionTimeout();
				awaitSnapshot(changes, instances -> instances.size() == 1
						&& instances.get(0).serviceId().equals("order-1"), Duration.ofSeconds(20));
				assertEquals(1, watched.findAllServices().size());
			} finally {
				subscription.close();
			}
		}
	}

	@Test
	public void supportsDigestAuthenticationAndAcl() throws Exception {
		String user = "registry-user";
		String password = "change-me";
		String credentials = user + ":" + password;
		ACL acl = new ACL(ZooDefs.Perms.ALL,
				new Id("digest", DigestAuthenticationProvider.generateDigest(credentials)));
		try (ServiceDiscovery secured = ServiceDiscovery.builder(server.connectString(), UUID.randomUUID().toString())
				.withMode(Mode.NONE)
				.withAuthInfo("digest", credentials.getBytes(StandardCharsets.UTF_8))
				.withAcl(List.of(acl))
				.build()
				.start()) {
			ServiceMetadata metadata = new ServiceMetadata("secure-service", "127.0.0.1", 8443);
			secured.register("secure-1", metadata);
			assertEquals(List.of(new ServiceInstance("secure-1", metadata)), secured.findAllServices());
		}
	}

	private ServiceDiscovery discoveryFor(String cluster) {
		return ServiceDiscovery.builder(server.connectString(), cluster).withMode(Mode.NONE).build().start();
	}

	private static void awaitSnapshot(BlockingQueue<List<ServiceInstance>> queue,
			Predicate<List<ServiceInstance>> predicate) throws InterruptedException {
		awaitSnapshot(queue, predicate, Duration.ofSeconds(10));
	}

	private static void awaitSnapshot(BlockingQueue<List<ServiceInstance>> queue,
			Predicate<List<ServiceInstance>> predicate, Duration timeout) throws InterruptedException {
		long deadline = System.nanoTime() + timeout.toNanos();
		while (System.nanoTime() < deadline) {
			List<ServiceInstance> snapshot = queue.poll(100, TimeUnit.MILLISECONDS);
			if (snapshot != null && predicate.test(snapshot)) {
				return;
			}
		}
		fail("Timed out waiting for matching service snapshot");
	}
}
