package com.zhouda.zkregister;

import java.util.List;

@FunctionalInterface
public interface ServiceChangeListener {
	void onServicesChanged(List<ServiceInstance> services);
}
