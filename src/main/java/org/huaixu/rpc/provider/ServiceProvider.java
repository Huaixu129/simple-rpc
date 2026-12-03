package org.huaixu.rpc.provider;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

public class ServiceProvider {

    private final Map<String, Object> serviceMap = new ConcurrentHashMap<>();

    public <T> void register(Class<T> interfaceClass, T serviceImpl) {
        serviceMap.put(interfaceClass.getName(), serviceImpl);
    }

    public Object getService(String interfaceName) {
        Object service = serviceMap.get(interfaceName);
        if (service == null) {
            throw new IllegalArgumentException("Service not found: " + interfaceName);
        }
        return service;
    }
}
