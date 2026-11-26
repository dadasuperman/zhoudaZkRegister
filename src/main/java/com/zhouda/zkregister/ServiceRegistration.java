package com.zhouda.zkregister;

public interface ServiceRegistration extends AutoCloseable {
	String serviceId();

	ServiceMetadata metadata();

	void update(ServiceMetadata metadata);

	@Override
	void close();
}
