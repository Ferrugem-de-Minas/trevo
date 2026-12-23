package io.github.ferrugemdeminas.trevo;

import java.awt.event.ActionEvent;
import java.io.File;
import java.util.Arrays;
import javax.swing.AbstractAction;
import net.sourceforge.squirrel_sql.client.IApplication;
import net.sourceforge.squirrel_sql.client.gui.db.AliasesAndDriversManager;
import net.sourceforge.squirrel_sql.client.gui.db.SQLAlias;
import net.sourceforge.squirrel_sql.client.plugin.DefaultPlugin;
import net.sourceforge.squirrel_sql.client.plugin.PluginException;
import net.sourceforge.squirrel_sql.fw.id.UidIdentifier;
import net.sourceforge.squirrel_sql.fw.sql.ISQLDriver;

/**
 * Trevo inside SQuirreL SQL Client. The JAR of the driver, copied to the folder plugins as trevo.jar, is
 * also the plugin: it registers the driver, and puts the window of Trevo in the menu of the plugins.
 */
public class SquirrelPlugin extends DefaultPlugin {
    @Override
    public String getInternalName() {
        // The same as the file, because SQuirreL looks for the plugin's things by it.
        return "trevo";
    }

    @Override
    public String getDescriptiveName() {
        return "Trevo";
    }

    @Override
    public String getAuthor() {
        return "Ferrugem de Minas";
    }

    @Override
    public String getVersion() {
        return TrevoDriver.VERSION;
    }

    @Override
    public void initialize() throws PluginException {
        super.initialize();
        try {
            driver();
        } catch (Exception e) {
            throw new PluginException(e);
        }
        _app.addToMenu(IApplication.IMenuIDs.PLUGINS_MENU, new AbstractAction("Trevo: databases in one query…") {
            private static final long serialVersionUID = 1L;

            @Override
            public void actionPerformed(ActionEvent event) {
                Studio studio = new Studio();
                studio.whenOpen(file -> alias(file));
                studio.setVisible(true);
            }
        });
    }

    private ISQLDriver driver() throws Exception {
        AliasesAndDriversManager all = _app.getAliasesAndDriversManager();
        String jar = getPluginJarFilePath();
        for (ISQLDriver known : all.getDriverList()) {
            if (!TrevoDriver.class.getName().equals(known.getDriverClassName())) continue;
            // SQuirreL may have moved, or the user may have registered it with another JAR that is gone.
            if (known.getJarFileNames().length == 0 || !Arrays.stream(known.getJarFileNames()).allMatch(f -> new File(f).isFile())) {
                known.setJarFileNames(new String[] {jar});
                all.refreshDriver(known, _app.getMessageHandler());
            }
            return known;
        }
        ISQLDriver driver = all.createDriver(new UidIdentifier());
        driver.setName("Trevo");
        driver.setDriverClassName(TrevoDriver.class.getName());
        driver.setUrl(TrevoDriver.PREFIX + "/path/to/trevo.toml");
        driver.setWebSiteUrl("https://github.com/Ferrugem-de-Minas/trevo");
        driver.setJarFileNames(new String[] {jar});
        all.addDriver(driver, _app.getMessageHandler());
        return driver;
    }

    /** What is open in the window becomes an alias, once. */
    void alias(File file) {
        String url = TrevoDriver.PREFIX + file.getPath();
        AliasesAndDriversManager all = _app.getAliasesAndDriversManager();
        for (SQLAlias known : all.getAliasList()) if (url.equals(known.getUrl())) return;
        try {
            SQLAlias alias = all.createAlias(new UidIdentifier());
            alias.setName("Trevo: " + file.getName());
            alias.setDriverIdentifier(driver().getIdentifier());
            alias.setUrl(url);
            // The passwords are in the file.
            alias.setAutoLogon(true);
            all.addAlias(alias);
        } catch (Exception e) {
            _app.showErrorDialog("Trevo could not add the alias", e);
        }
    }
}
