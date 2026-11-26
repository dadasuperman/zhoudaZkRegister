package com.zhouda.zkregister;

import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.List;
import org.apache.zookeeper.CreateMode;
import org.apache.zookeeper.KeeperException;
import org.apache.zookeeper.ZooKeeper;
import org.apache.zookeeper.data.ACL;
import org.apache.zookeeper.data.Stat;

final class ZkPath {
	private static final Base64.Encoder ENCODER = Base64.getUrlEncoder().withoutPadding();

	private ZkPath() {
	}

	static String registryRoot(String cluster) {
		return "/zhouda-registry/" + encode(cluster, "cluster") + "/services";
	}

	static String servicePath(String registryRoot, String serviceName) {
		return registryRoot + "/" + encode(serviceName, "serviceName");
	}

	static String instancePath(String registryRoot, String serviceName, String serviceId) {
		return servicePath(registryRoot, serviceName) + "/" + encode(serviceId, "serviceId");
	}

	static void ensurePath(ZooKeeper client, String path, List<ACL> acl) {
		StringBuilder current = new StringBuilder();
		for (String segment : path.substring(1).split("/")) {
			current.append('/').append(segment);
			try {
				client.create(current.toString(), null, acl, CreateMode.PERSISTENT);
			} catch (KeeperException.NodeExistsException ignored) {
				verifyPersistentPath(client, current.toString());
			} catch (KeeperException exception) {
				throw new ZkRegisterException("Failed to create ZooKeeper path " + current, exception);
			} catch (InterruptedException exception) {
				Thread.currentThread().interrupt();
				throw new ZkRegisterException("Interrupted while creating ZooKeeper path " + current, exception);
			}
		}
	}

	private static void verifyPersistentPath(ZooKeeper client, String path) {
		try {
			Stat stat = client.exists(path, false);
			if (stat == null || stat.getEphemeralOwner() != 0) {
				throw new ZkRegisterException("ZooKeeper path is not a persistent node: " + path);
			}
		} catch (KeeperException exception) {
			throw new ZkRegisterException("Failed to verify ZooKeeper path " + path, exception);
		} catch (InterruptedException exception) {
			Thread.currentThread().interrupt();
			throw new ZkRegisterException("Interrupted while verifying ZooKeeper path " + path, exception);
		}
	}

	private static String encode(String value, String name) {
		if (value == null || value.isBlank()) {
			throw new IllegalArgumentException(name + " must not be blank");
		}
		if (value.getBytes(StandardCharsets.UTF_8).length > 512) {
			throw new IllegalArgumentException(name + " exceeds 512 UTF-8 bytes");
		}
		return ENCODER.encodeToString(value.getBytes(StandardCharsets.UTF_8));
	}
}
