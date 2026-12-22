package io.github.ferrugemdeminas.trevo.bridge;

import io.github.ferrugemdeminas.trevo.function.AggregateFunction;
import io.github.ferrugemdeminas.trevo.function.RowFunction;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/** Calls the functions that the user wrote in Java, many rows at a time. */
final class Functions {
    private final Map<String, Class<?>> classes = new ConcurrentHashMap<>();
    private final Map<String, RowFunction> functions = new ConcurrentHashMap<>();

    void call(DataInputStream in, DataOutputStream out) throws Exception {
        String name = Bridge.text(in);
        List<String> jars = new ArrayList<>();
        for (int n = in.readInt(); n > 0; n--) jars.add(Bridge.text(in));
        String key = name + jars;
        Class<?> type = classes.get(key);
        if (type == null) {
            type = load(name, jars);
            classes.put(key, type);
        }
        Thread.currentThread().setContextClassLoader(type.getClassLoader());
        boolean aggregate = in.readBoolean();
        Class<?> expected = aggregate ? AggregateFunction.class : RowFunction.class;
        if (!expected.isAssignableFrom(type)) {
            throw new IllegalArgumentException(name + " must implement " + expected.getName() + (aggregate ? "" : ", or have aggregate = true"));
        }
        int returns = in.readUnsignedByte();
        int rows = in.readInt();
        int[] types = new int[in.readInt()];
        for (int i = 0; i < types.length; i++) types[i] = in.readUnsignedByte();
        RowFunction function = null;
        if (!aggregate) {
            function = functions.get(key);
            if (function == null) functions.put(key, function = (RowFunction) type.getDeclaredConstructor().newInstance());
        }
        for (int row = 0; row < rows; row++) {
            Object result;
            try {
                if (aggregate) {
                    AggregateFunction group = (AggregateFunction) type.getDeclaredConstructor().newInstance();
                    for (int n = in.readInt(); n > 0; n--) group.add(read(in, types[0]));
                    result = group.result();
                } else {
                    Object[] arguments = new Object[types.length];
                    for (int i = 0; i < types.length; i++) arguments[i] = read(in, types[i]);
                    result = function.call(arguments);
                }
            } catch (IOException e) {
                throw e;
            } catch (Exception | StackOverflowError e) {
                // Its own message may say nothing without the name of the exception.
                throw new IllegalStateException(name + " failed: " + e, e);
            }
            out.writeBoolean(result != null);
            if (result != null) write(out, result, returns, name);
        }
    }

    private static Class<?> load(String name, List<String> jars) throws Exception {
        List<URL> urls = new ArrayList<>();
        for (String jar : jars) {
            if (!Files.exists(Path.of(jar))) throw new IllegalArgumentException(jar + " does not exist");
            urls.add(Path.of(jar).toUri().toURL());
        }
        // Never closed: its classes live as long as this process.
        ClassLoader loader = new URLClassLoader(urls.toArray(new URL[0]), Functions.class.getClassLoader());
        try {
            return Class.forName(name, true, loader);
        } catch (ClassNotFoundException e) {
            throw new IllegalArgumentException("there is no class " + name + " in " + jars);
        }
    }

    private static Object read(DataInputStream in, int type) throws IOException {
        if (!in.readBoolean()) return null;
        switch (type) {
            case 1: return in.readLong() != 0;
            case 2: case 3: case 4: return in.readLong();
            case 5: case 6: return in.readDouble();
            case 7: return new BigDecimal(Bridge.text(in));
            case 8: return LocalDate.ofEpochDay(in.readLong());
            case 9: return LocalTime.ofNanoOfDay(in.readLong() * 1000);
            case 10: return LocalDateTime.ofInstant(instant(in.readLong()), ZoneOffset.UTC);
            case 11: return instant(in.readLong());
            case 13: return in.readNBytes(in.readInt());
            default: return Bridge.text(in);
        }
    }

    private static Instant instant(long micros) {
        return Instant.ofEpochSecond(Math.floorDiv(micros, 1_000_000L), Math.floorMod(micros, 1_000_000L) * 1000);
    }

    static void write(DataOutputStream out, Object v, int type, String name) throws IOException {
        try {
            switch (type) {
                case 1: out.writeLong((Boolean) v ? 1 : 0); break;
                case 2: case 3: case 4: out.writeLong(number(v).longValueExact()); break;
                case 5: case 6: out.writeDouble(((Number) v).doubleValue()); break;
                case 7: Bridge.put(out, number(v).toPlainString()); break;
                case 8: out.writeLong(((LocalDate) v).toEpochDay()); break;
                case 9: out.writeLong(((LocalTime) v).toNanoOfDay() / 1000); break;
                case 10: out.writeLong(Rows.micros(((LocalDateTime) v).toInstant(ZoneOffset.UTC))); break;
                case 11: out.writeLong(Rows.micros((Instant) v)); break;
                case 13: Bridge.put(out, (byte[]) v); break;
                default: Bridge.put(out, v.toString());
            }
        } catch (ClassCastException | ArithmeticException e) {
            throw new IllegalStateException(name + " gave " + v + ", a " + v.getClass().getName() + ", which is not of the type expected");
        }
    }

    private static BigDecimal number(Object v) {
        if (v instanceof BigDecimal) return (BigDecimal) v;
        if (v instanceof BigInteger) return new BigDecimal((BigInteger) v);
        // NaN and the infinities have no decimal form.
        if (v instanceof Double || v instanceof Float) {
            if (!Double.isFinite(((Number) v).doubleValue())) throw new ArithmeticException();
            return new BigDecimal(v.toString());
        }
        return BigDecimal.valueOf(((Number) v).longValue());
    }
}
