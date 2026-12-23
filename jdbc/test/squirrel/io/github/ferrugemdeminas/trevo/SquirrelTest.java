package io.github.ferrugemdeminas.trevo;

import java.io.File;
import java.sql.Connection;
import java.sql.ResultSet;
import javax.swing.JMenu;
import javax.swing.JMenuBar;
import javax.swing.SwingUtilities;
import net.sourceforge.squirrel_sql.client.IApplication;
import net.sourceforge.squirrel_sql.client.Main;
import net.sourceforge.squirrel_sql.client.gui.db.SQLAlias;
import net.sourceforge.squirrel_sql.client.plugin.PluginInfo;
import net.sourceforge.squirrel_sql.fw.sql.ISQLDriver;

/**
 * Opens a real SQuirreL that has the plugin. The arguments are the ones of SQuirreL, after the file
 * of a configuration with a source called sales. Needs a display.
 */
public final class SquirrelTest {
    private static final String DRIVER = "io.github.ferrugemdeminas.trevo.TrevoDriver";

    static boolean menu(JMenuBar bar) {
        for (int i = 0; i < bar.getMenuCount(); i++) {
            JMenu menu = bar.getMenu(i);
            for (int j = 0; menu != null && j < menu.getItemCount(); j++) {
                if (menu.getItem(j) != null && String.valueOf(menu.getItem(j).getText()).startsWith("Trevo:")) return true;
            }
        }
        return false;
    }

    public static void main(String[] args) throws Exception {
        try {
            Main.main(java.util.Arrays.copyOfRange(args, 1, args.length));
            IApplication app = null;
            ISQLDriver driver = null;
            boolean[] shown = {false};
            for (int i = 0; i < 300 && !(driver != null && shown[0]); i++) {
                Thread.sleep(100);
                app = Main.getApplication();
                try {
                    if (app == null || app.getAliasesAndDriversManager() == null || app.getMainFrame() == null) continue;
                } catch (NullPointerException e) {
                    // Still starting.
                    continue;
                }
                for (ISQLDriver d : app.getAliasesAndDriversManager().getDriverList()) if (DRIVER.equals(d.getDriverClassName())) driver = d;
                IApplication now = app;
                SwingUtilities.invokeAndWait(() -> shown[0] = now.getMainFrame().getJMenuBar() != null && menu(now.getMainFrame().getJMenuBar()));
            }
            if (driver == null || !driver.isJDBCDriverClassLoaded()) throw new AssertionError("the driver was not registered: " + driver);
            if (!shown[0]) throw new AssertionError("the window is not in the menu");
            Object plugin = null;
            for (PluginInfo info : app.getPluginManager().getPluginInformation()) if ("trevo".equals(info.getInternalName())) plugin = info.getPlugin();
            // The plugin has a class loader of its own.
            java.lang.reflect.Method alias = plugin.getClass().getDeclaredMethod("alias", File.class);
            alias.setAccessible(true);
            Object known = plugin;
            for (int i = 0; i < 2; i++) SwingUtilities.invokeAndWait(() -> {
                try {
                    alias.invoke(known, new File(args[0]));
                } catch (ReflectiveOperationException e) {
                    throw new IllegalStateException(e);
                }
            });
            if (app.getAliasesAndDriversManager().getAliasList().size() != 1) throw new AssertionError("one alias, once");
            SQLAlias made = app.getAliasesAndDriversManager().getAliasList().get(0);
            Connection c = app.getSQLDriverManager().getConnection(driver, made, null, null).getConnection();
            try (ResultSet r = c.createStatement().executeQuery("select count(*) from sales.orders")) {
                r.next();
                if (r.getInt(1) != 1000) throw new AssertionError("the query gave " + r.getInt(1));
            }
            c.close();
            System.out.println("ok  SQuirreL");
            Runtime.getRuntime().halt(0);
        } catch (Throwable e) {
            e.printStackTrace();
            Runtime.getRuntime().halt(1);
        }
    }
}
