import java.sql.*;
import java.util.Properties;

/** The JAR starts its engine and joins two SQLite sources. Needs no server. */
public class Smoke {
    public static void main(String[] args) throws Exception {
        Properties p = new Properties();
        p.setProperty("source.a", "sqlite:dev/metas.sqlite");
        p.setProperty("source.b", "sqlite:dev/metas.sqlite");
        try (Connection c = DriverManager.getConnection("jdbc:trevo:", p);
                ResultSet r = c.createStatement().executeQuery("select count(*) from a.metas x join b.metas y on x.cliente_id = y.cliente_id")) {
            r.next();
            if (r.getInt(1) != 3) throw new AssertionError(r.getInt(1));
            System.out.println("ok on " + System.getProperty("os.name") + " " + System.getProperty("os.arch"));
        }
    }
}
