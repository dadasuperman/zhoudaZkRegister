package com.zhouda.zkregister;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.stream.Stream;
import org.apache.zookeeper.server.NIOServerCnxnFactory;
import org.apache.zookeeper.server.ZooKeeperServer;

final class EmbeddedZooKeeper implements AutoCloseable {
	private final Path dataDir;
	private int port;
	private NIOServerCnxnFactory connectionFactory;
	private ZooKeeperServer server;

	EmbeddedZooKeeper() throws Exception {
		dataDir = Files.createTempDirectory("zhouda-zk-register-test-");
		startNewServer();
	}

	String connectString() {
		return "127.0.0.1:" + port;
	}

	void restart() throws Exception {
		int previousPort = port;
		shutdown();
		port = previousPort;
		startNewServer();
	}

	void restartAfterSessionTimeout() throws Exception {
		Thread.sleep(2500);
		restart();
	}

	private void startNewServer() throws Exception {
		server = new ZooKeeperServer(dataDir.toFile(), dataDir.toFile(), 2000);
		connectionFactory = new NIOServerCnxnFactory();
		connectionFactory.configure(new InetSocketAddress("127.0.0.1", port), 100);
		connectionFactory.startup(server, true);
		port = connectionFactory.getLocalPort();
	}

	private void shutdown() throws IOException {
		if (server != null) {
			server.shutdown();
			if (server.getTxnLogFactory() != null) {
				server.getTxnLogFactory().close();
			}
			server = null;
		}
		if (connectionFactory != null) {
			connectionFactory.shutdown();
			connectionFactory = null;
		}
	}

	@Override
	public void close() throws IOException {
		shutdown();
		try (Stream<Path> paths = Files.walk(dataDir)) {
			for (Path path : paths.sorted(Comparator.reverseOrder()).toList()) {
				Files.deleteIfExists(path);
			}
		}
	}
}
