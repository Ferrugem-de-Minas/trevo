package io.github.ferrugemdeminas.trevo;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Presents an object as a JDBC interface. The interfaces have hundreds of methods; each class here
 * writes, with the same name and parameters, only the ones that mean something to Trevo.
 */
final class Shim implements InvocationHandler {
    private static final Map<Class<?>, Map<Method, Optional<Method>>> FOUND = new ConcurrentHashMap<>();

    private final Object target;
    private final boolean lenient;
    private final Map<Method, Optional<Method>> found;

    private Shim(Object target, boolean lenient) {
        this.target = target;
        this.lenient = lenient;
        this.found = FOUND.computeIfAbsent(target.getClass(), c -> new ConcurrentHashMap<>());
    }

    static <T> T of(Class<T> type, Object target) {
        return wrap(type, target, false);
    }

    /** What the object doesn't implement answers "no", zero or empty instead of failing. */
    static <T> T lenient(Class<T> type, Object target) {
        return wrap(type, target, true);
    }

    private static <T> T wrap(Class<T> type, Object target, boolean lenient) {
        return type.cast(Proxy.newProxyInstance(Shim.class.getClassLoader(), new Class<?>[] {type}, new Shim(target, lenient)));
    }

    /** The object behind a proxy made here. */
    static Object target(Object proxy) {
        return ((Shim) Proxy.getInvocationHandler(proxy)).target;
    }

    @Override
    public Object invoke(Object proxy, Method method, Object[] args) throws Throwable {
        if (method.getDeclaringClass() == Object.class) {
            switch (method.getName()) {
                case "equals": return proxy == args[0];
                case "hashCode": return System.identityHashCode(proxy);
                default: return target.toString();
            }
        }
        Optional<Method> own = found.get(method);
        if (own == null) {
            own = find(method);
            found.put(method, own);
        }
        if (own.isPresent()) {
            try {
                return own.get().invoke(target, args);
            } catch (InvocationTargetException e) {
                throw e.getCause();
            }
        }
        switch (method.getName()) {
            case "isWrapperFor": return ((Class<?>) args[0]).isInstance(proxy);
            case "unwrap":
                if (((Class<?>) args[0]).isInstance(proxy)) return proxy;
                throw new SQLException("Not a wrapper for " + ((Class<?>) args[0]).getName());
            case "beginRequest":
            case "endRequest": return null;
            default:
        }
        if (lenient) {
            Class<?> type = method.getReturnType();
            if (type == boolean.class) return false;
            if (type == int.class) return 0;
            if (type == long.class) return 0L;
            if (type == String.class) return "";
            if (type == ResultSet.class) return Results.of(new Column[0], java.util.List.of());
        }
        throw new SQLFeatureNotSupportedException("Trevo does not support " + method.getName());
    }

    private Optional<Method> find(Method method) {
        try {
            Method own = target.getClass().getDeclaredMethod(method.getName(), method.getParameterTypes());
            own.setAccessible(true);
            return Optional.of(own);
        } catch (NoSuchMethodException e) {
            return Optional.empty();
        }
    }
}
