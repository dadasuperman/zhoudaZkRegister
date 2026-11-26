package com.zhouda.zkregister;

public class ZkRegisterException extends RuntimeException {
	public ZkRegisterException(String message) {
		super(message);
	}

	public ZkRegisterException(String message, Throwable cause) {
		super(message, cause);
	}
}
