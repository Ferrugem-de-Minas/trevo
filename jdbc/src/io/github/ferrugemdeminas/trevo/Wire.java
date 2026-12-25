package io.github.ferrugemdeminas.trevo;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.security.MessageDigest;
import java.sql.SQLException;
import java.sql.SQLNonTransientConnectionException;
import java.sql.SQLTimeoutException;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * The engine, running in a process of its own: if it crashes, the program that uses the driver goes on.
 * The messages are described in src/interface/protocol.rs.
 */
final class Wire {
    static final int OPEN = 1, METADATA = 2, EXECUTE = 3, FETCH = 4, CLOSE = 5, CANCEL = 6, USE = 7,
            PUT_SOURCE = 8, REMOVE_SOURCE = 9, REFRESH = 10, PUT_TABLE = 11, REMOVE_TABLE = 12,
            PLAN = 13, PROGRESS = 14, RESET = 15, SAVE_SOURCE = 16, TRANSACTION = 17;

    interface Body {
        void write(DataOutputStream out) throws IOException;
    }

    private final Process process;
    private final DataOutputStream out;
    private final Map<Integer, CompletableFuture<DataInputStream>> waiting = new ConcurrentHashMap<>();
    private final AtomicInteger ids = new AtomicInteger();
    private final StringBuffer log = new StringBuffer();
    private final Thread logging;
    private volatile boolean ended;

    Wire(String engine) throws SQLException {
        try {
            String program = engine != null ? engine : extract().toString();
            ProcessBuilder builder = new ProcessBuilder(program, "serve");
            prepare(builder);
            process = builder.start();
        } catch (IOException e) {
            throw new SQLNonTransientConnectionException("Can't start the Trevo engine: " + e.getMessage(), "08001", e);
        }
        out = new DataOutputStream(new BufferedOutputStream(process.getOutputStream()));
        logging = daemon("trevo-log", this::readLog);
        daemon("trevo-answers", this::readAnswers);
    }

    /** For the sources that need a JDBC driver, which run in this same Java. */
    static void prepare(ProcessBuilder builder) {
        Map<String, String> env = builder.environment();
        env.putIfAbsent("TREVO_JAVA", Path.of(System.getProperty("java.home"), "bin", "java").toString());
        String jar = jar();
        if (jar != null) env.putIfAbsent("TREVO_JAR", jar);
    }

    /** Where this class came from. */
    private static String jar() {
        try {
            return Path.of(Wire.class.getProtectionDomain().getCodeSource().getLocation().toURI()).toString();
        } catch (Exception e) {
            // Only the sources that need it will complain.
            return null;
        }
    }

    private static Thread daemon(String name, Runnable work) {
        Thread thread = new Thread(work, name);
        thread.setDaemon(true);
        thread.start();
        return thread;
    }

    private void readLog() {
        byte[] buffer = new byte[1024];
        try (InputStream err = process.getErrorStream()) {
            for (int n; (n = err.read(buffer)) > 0; ) {
                log.append(new String(buffer, 0, n, StandardCharsets.UTF_8));
                if (log.length() > 8192) log.delete(0, log.length() - 4096);
            }
        } catch (IOException ignored) {
            // The process ended.
        }
    }

    private void readAnswers() {
        try (DataInputStream in = new DataInputStream(new BufferedInputStream(process.getInputStream(), 1 << 16))) {
            while (true) {
                byte[] answer = in.readNBytes(in.readInt());
                DataInputStream body = new DataInputStream(new ByteArrayInputStream(answer));
                CompletableFuture<DataInputStream> call = waiting.remove(body.readInt());
                if (call != null) call.complete(body);
            }
        } catch (IOException e) {
            // The end of the process, expected or not.
        } finally {
            ended = true;
            waiting.values().forEach(call -> call.completeExceptionally(new IOException("ended")));
        }
    }

    boolean alive() {
        return !ended && process.isAlive();
    }

    /** Sends a request without waiting for the answer. */
    CompletableFuture<DataInputStream> send(int operation, Body body) throws SQLException {
        int id = ids.incrementAndGet();
        CompletableFuture<DataInputStream> call = new CompletableFuture<>();
        try {
            ByteArrayOutputStream bytes = new ByteArrayOutputStream();
            DataOutputStream request = new DataOutputStream(bytes);
            request.writeInt(id);
            request.writeByte(operation);
            body.write(request);
            waiting.put(id, call);
            synchronized (out) {
                out.writeInt(bytes.size());
                bytes.writeTo(out);
                out.flush();
            }
        } catch (IOException e) {
            waiting.remove(id);
            throw gone();
        }
        // The reader may have finished between the test and the registration.
        if (ended && waiting.remove(id) != null) throw gone();
        return call;
    }

    DataInputStream call(int operation, Body body) throws SQLException {
        return await(send(operation, body), 0);
    }

    /** Waits for an answer; `deadline` is in System.nanoTime(), or 0 to wait forever. */
    DataInputStream await(CompletableFuture<DataInputStream> call, long deadline) throws SQLException {
        try {
            DataInputStream in = deadline == 0 ? call.get() : call.get(Math.max(0, deadline - System.nanoTime()), TimeUnit.NANOSECONDS);
            if (in.readUnsignedByte() != 0) throw new SQLException(text(in));
            return in;
        } catch (ExecutionException e) {
            throw gone();
        } catch (TimeoutException e) {
            throw new SQLTimeoutException("The query took longer than its timeout");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new SQLException("Interrupted while waiting for the Trevo engine");
        } catch (IOException e) {
            throw broken(e);
        }
    }

    static SQLException broken(IOException e) {
        return new SQLException("Unexpected answer from the Trevo engine", e);
    }

    private SQLException gone() {
        try {
            // Its last words may still be on the way.
            logging.join(1000);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        String why = log.toString().trim();
        // Nobody closes it before the driver does, so 0 is no news.
        if (why.isEmpty() && !process.isAlive() && process.exitValue() != 0) why = "exit code " + process.exitValue();
        return new SQLNonTransientConnectionException("The Trevo engine stopped" + (why.isEmpty() ? "" : ": " + why), "08006");
    }

    void close() {
        try {
            out.close();
        } catch (IOException ignored) {
            // Already gone.
        }
        // The engine uses this time to stop the queries still running in the databases.
        daemon("trevo-close", () -> {
            try {
                if (!process.waitFor(10, TimeUnit.SECONDS)) process.destroyForcibly();
            } catch (InterruptedException e) {
                process.destroyForcibly();
            }
        });
    }

    static byte[] bytes(DataInputStream in) throws IOException {
        return in.readNBytes(in.readInt());
    }

    static String text(DataInputStream in) throws IOException {
        return new String(bytes(in), StandardCharsets.UTF_8);
    }

    static void put(DataOutputStream out, byte[] value) throws IOException {
        out.writeInt(value.length);
        out.write(value);
    }

    static void put(DataOutputStream out, String value) throws IOException {
        put(out, value.getBytes(StandardCharsets.UTF_8));
    }

    static void put(DataOutputStream out, Map<String, String> pairs) throws IOException {
        out.writeInt(pairs.size());
        for (Map.Entry<String, String> pair : pairs.entrySet()) {
            put(out, pair.getKey());
            put(out, pair.getValue());
        }
    }

    static void putOptional(DataOutputStream out, String value) throws IOException {
        out.writeByte(value == null ? 0 : 1);
        if (value != null) put(out, value);
    }

    static String platform() {
        String os = System.getProperty("os.name").toLowerCase(Locale.ROOT);
        String arch = System.getProperty("os.arch");
        String name = os.contains("win") ? "windows" : os.contains("mac") ? "macos" : "linux";
        return name + "-" + (arch.equals("aarch64") || arch.equals("arm64") ? "arm64" : arch.equals("amd64") ? "x86_64" : arch);
    }

    /** Copies the engine out of the JAR, once per version. */
    static synchronized Path extract() throws IOException {
        // Checked once by each program, unless somebody cleans the cache meanwhile.
        if (extracted == null || !Files.isRegularFile(extracted)) extracted = unpack();
        return extracted;
    }

    private static Path extracted;

    private static Path unpack() throws IOException {
        String platform = platform();
        String file = platform.startsWith("windows") ? "trevo.exe" : "trevo";
        byte[] program;
        try (InputStream in = Wire.class.getResourceAsStream("/native/" + platform + "/" + file)) {
            if (in == null) {
                throw new IOException("this JAR has no engine for " + platform + "; build it and set the property \"engine\" to its path");
            }
            program = in.readAllBytes();
        }
        Path dir = cache().resolve(hash(program));
        Path path = dir.resolve(file);
        // The content is checked, because what is in this file is going to be executed.
        if (Files.isRegularFile(path) && hash(Files.readAllBytes(path)).equals(hash(program))) return path;
        Files.createDirectories(dir);
        Path temporary = Files.createTempFile(dir, "trevo", ".tmp");
        try {
            Files.write(temporary, program);
            if (!temporary.toFile().setExecutable(true, true)) throw new IOException("can't make " + temporary + " executable");
            try {
                Files.move(temporary, path, StandardCopyOption.ATOMIC_MOVE);
            } catch (AtomicMoveNotSupportedException e) {
                Files.move(temporary, path, StandardCopyOption.REPLACE_EXISTING);
            }
        } finally {
            Files.deleteIfExists(temporary);
        }
        return path;
    }

    private static Path cache() {
        String home = System.getProperty("user.home");
        String platform = platform();
        String set = System.getenv(platform.startsWith("windows") ? "LOCALAPPDATA" : "XDG_CACHE_HOME");
        if (set != null && !set.isEmpty()) return Path.of(set, "trevo");
        return platform.startsWith("macos") ? Path.of(home, "Library", "Caches", "trevo") : Path.of(home, ".cache", "trevo");
    }

    private static String hash(byte[] data) throws IOException {
        try {
            StringBuilder hex = new StringBuilder();
            for (byte b : MessageDigest.getInstance("SHA-256").digest(data)) hex.append(String.format("%02x", b));
            return hex.toString();
        } catch (java.security.NoSuchAlgorithmException e) {
            throw new IOException(e);
        }
    }
}
