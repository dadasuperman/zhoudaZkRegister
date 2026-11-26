package com.zhouda.zkregister;

public interface ServiceSubscription extends AutoCloseable {
	@Override
	void close();
}
