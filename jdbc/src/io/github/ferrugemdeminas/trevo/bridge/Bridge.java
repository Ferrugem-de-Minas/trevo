package io.github.ferrugemdeminas.trevo.bridge;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.sql.SQLException;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * The process that lets the engine use the JDBC driver of any database. It talks over stdin and
 * stdout, in the format described in src/infrastructure/sources/jdbc.rs, and ends with its input.
 */
public final class Bridge {
    private static final int OPEN = 1, TABLES = 2, DESCRIBE = 3, QUERY = 4, FETCH = 5, CLOSE = 6, BEGIN = 7, EXECUTE = 8, COMMIT = 9, DISCARD = 10,
            CALL = 11, READ = 12, MARK = 13, BACK = 14;

    private final Map<Integer, Database> databases = new ConcurrentHashMap<>();
    private final Map<Integer, Rows> rows = new ConcurrentHashMap<>();
    private final Map<Integer, Transaction> transactions = new ConcurrentHashMap<>();
    private final Functions functions = new Functions();
    private final AtomicInteger ids = new AtomicInteger();

    private Bridge() {}

    public static void main(String[] args) throws IOException {
        DataOutputStream out = new DataOutputStream(new BufferedOutputStream(System.out, 1 << 16));
        // A driver that prints something must not break the conversation.
        System.setOut(new PrintStream(System.err, true));
        Bridge bridge = new Bridge();
        ExecutorService workers = Executors.newCachedThreadPool(work -> {
            Thread thread = new Thread(work, "trevo-bridge");
            thread.setDaemon(true);
            return thread;
        });
        try (DataInputStream in = new DataInputStream(new BufferedInputStream(System.in))) {
            while (true) {
                byte[] request = in.readNBytes(in.readInt());
                workers.execute(() -> bridge.answer(request, out));
            }
        } catch (EOFException e) {
            // The engine ended.
        }
        // Not waiting for the databases: closing the sockets is enough.
        Runtime.getRuntime().halt(0);
    }

    private void answer(byte[] request, DataOutputStream out) {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        DataOutputStream answer = new DataOutputStream(bytes);
        try {
            DataInputStream in = new DataInputStream(new ByteArrayInputStream(request));
            int id = in.readInt();
            answer.writeInt(id);
            answer.writeByte(0);
            try {
                handle(in.readUnsignedByte(), in, answer);
            } catch (Exception | LinkageError | OutOfMemoryError e) {
                bytes.reset();
                answer.writeInt(id);
                answer.writeByte(1);
                put(answer, message(e));
            }
            synchronized (out) {
                out.writeInt(bytes.size());
                bytes.writeTo(out);
                out.flush();
            }
        } catch (IOException e) {
            Runtime.getRuntime().halt(1);
        }
    }

    private void handle(int operation, DataInputStream in, DataOutputStream out) throws Exception {
        switch (operation) {
            case OPEN: {
                Database database = new Database(in);
                database.describe(out);
                int id = ids.incrementAndGet();
                databases.put(id, database);
                out.writeInt(id);
                break;
            }
            case TABLES:
                databases.get(in.readInt()).tables(out);
                break;
            case DESCRIBE:
                databases.get(in.readInt()).columns(text(in), out);
                break;
            case QUERY: {
                Database database = databases.get(in.readInt());
                int id = in.readInt();
                Rows found = new Rows(database, in);
                // Before it runs, so that it can be cancelled.
                rows.put(id, found);
                try {
                    found.start();
                } catch (SQLException | RuntimeException e) {
                    rows.remove(id);
                    throw e;
                }
                break;
            }
            case FETCH: {
                int id = in.readInt();
                Rows found = rows.get(id);
                if (found == null) throw new SQLException("the result is already closed");
                if (!found.page(out)) rows.remove(id);
                break;
            }
            case CLOSE: {
                int id = in.readInt();
                Rows found = rows.remove(id);
                if (found != null) found.cancel();
                Transaction open = transactions.remove(id);
                if (open != null) open.close();
                break;
            }
            case BEGIN: {
                int id = ids.incrementAndGet();
                Transaction begun = new Transaction(databases.get(in.readInt()));
                transactions.put(id, begun);
                out.writeInt(id);
                out.writeBoolean(begun.undoes());
                break;
            }
            case EXECUTE:
                out.writeLong(transactions.get(in.readInt()).execute(text(in)));
                break;
            case READ: {
                Rows found = transactions.get(in.readInt()).read(in);
                rows.put(in.readInt(), found);
                break;
            }
            case COMMIT:
                transactions.remove(in.readInt()).commit();
                break;
            case MARK:
                out.writeBoolean(transactions.get(in.readInt()).mark());
                break;
            case BACK:
                transactions.get(in.readInt()).back();
                break;
            case DISCARD:
                databases.remove(in.readInt()).close();
                break;
            case CALL:
                functions.call(in, out);
                break;
            default:
                throw new IOException("unknown operation " + operation);
        }
    }

    private static String message(Throwable e) {
        String text = e.getMessage();
        if (text == null || text.isBlank()) text = e.toString();
        if (e instanceof LinkageError || e instanceof ClassNotFoundException) text = "the JDBC driver is incomplete: " + e;
        if (e instanceof OutOfMemoryError) text = "the Java process ran out of memory";
        return text.strip();
    }

    static String text(DataInputStream in) throws IOException {
        return new String(in.readNBytes(in.readInt()), StandardCharsets.UTF_8);
    }

    static void put(DataOutputStream out, byte[] value) throws IOException {
        out.writeInt(value.length);
        out.write(value);
    }

    static void put(DataOutputStream out, String value) throws IOException {
        put(out, (value == null ? "" : value).getBytes(StandardCharsets.UTF_8));
    }
}
