package io.github.ferrugemdeminas.trevo;

import java.awt.BorderLayout;
import java.awt.Component;
import java.awt.GridBagConstraints;
import java.awt.GridBagLayout;
import java.awt.Insets;
import java.io.File;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.TreeMap;
import javax.swing.JButton;
import javax.swing.JCheckBox;
import javax.swing.JComboBox;
import javax.swing.JFileChooser;
import javax.swing.JLabel;
import javax.swing.JPanel;
import javax.swing.JPasswordField;
import javax.swing.JTextField;

/** The questions about one database. */
final class SourceForm extends JPanel {
    private static final long serialVersionUID = 1L;

    /** How the URL starts, and the usual port. No port is for the ones that are not a server. */
    enum Kind {
        POSTGRES("PostgreSQL", "postgres", "5432"),
        MYSQL("MySQL", "mysql", "3306"),
        MARIADB("MariaDB", "mariadb", "3306"),
        CLICKHOUSE("ClickHouse", "clickhouse", "8123"),
        MONGODB("MongoDB", "mongodb", "27017"),
        SPLUNK("Splunk", "splunk", "8089"),
        SERVICENOW("ServiceNow", "servicenow", "443"),
        SQLITE("SQLite", "sqlite", ""),
        FILES("CSV or Excel files", "file", ""),
        ODBC("Another one, through ODBC", "odbc", ""),
        JDBC("Another one, through JDBC", "jdbc", "");

        final String title, scheme, port;

        Kind(String title, String scheme, String port) {
            this.title = title;
            this.scheme = scheme;
            this.port = port;
        }

        boolean server() {
            return !port.isEmpty();
        }

        boolean database() {
            return server() && this != SPLUNK && this != SERVICENOW;
        }

        boolean writable() {
            return this != MONGODB && this != SPLUNK && this != SERVICENOW && this != FILES;
        }

        @Override
        public String toString() {
            return title;
        }
    }

    final JComboBox<Kind> kind = new JComboBox<>(Kind.values());
    final JTextField name = new JTextField(28);
    final JTextField host = new JTextField("localhost");
    final JTextField port = new JTextField();
    final JTextField database = new JTextField();
    /** The path, the connection string or the JDBC URL. */
    final JTextField address = new JTextField();
    final JTextField driver = new JTextField();
    final JTextField user = new JTextField();
    final JPasswordField password = new JPasswordField();
    final JCheckBox writable = new JCheckBox("Allow INSERT, UPDATE and DELETE");
    private final JLabel addressLabel = new JLabel();
    private final Map<Component, JLabel> labels = new LinkedHashMap<>();
    private final JPanel addressRow, driverRow;

    SourceForm() {
        super(new GridBagLayout());
        addressRow = chosen(address, true);
        driverRow = chosen(driver, false);
        row(new JLabel("Kind"), kind);
        row(new JLabel("Name in the queries"), name);
        row(new JLabel("Host"), host);
        row(new JLabel("Port"), port);
        row(new JLabel("Database"), database);
        row(addressLabel, addressRow);
        row(new JLabel("JAR of its driver"), driverRow);
        row(new JLabel("User"), user);
        row(new JLabel("Password"), password);
        row(new JLabel(), writable);
        kind.addActionListener(e -> adapt());
        adapt();
    }

    private void row(JLabel label, Component field) {
        GridBagConstraints at = new GridBagConstraints();
        at.gridy = labels.size();
        at.insets = new Insets(3, 4, 3, 4);
        at.anchor = GridBagConstraints.LINE_START;
        add(label, at);
        at.gridx = 1;
        at.weightx = 1;
        at.fill = GridBagConstraints.HORIZONTAL;
        add(field, at);
        label.setLabelFor(field);
        labels.put(field, label);
    }

    private JPanel chosen(JTextField field, boolean folders) {
        JPanel panel = new JPanel(new BorderLayout(4, 0));
        JButton button = new JButton("Choose…");
        button.addActionListener(e -> {
            JFileChooser chooser = new JFileChooser(new File(field.getText()));
            if (folders) chooser.setFileSelectionMode(JFileChooser.FILES_AND_DIRECTORIES);
            if (chooser.showOpenDialog(this) == JFileChooser.APPROVE_OPTION) field.setText(chooser.getSelectedFile().getPath());
        });
        panel.add(field);
        panel.add(button, BorderLayout.LINE_END);
        return panel;
    }

    private void show(Component field, boolean visible) {
        field.setVisible(visible);
        labels.get(field).setVisible(visible);
    }

    private void adapt() {
        Kind k = (Kind) kind.getSelectedItem();
        port.setText(k.port);
        show(host, k.server());
        show(port, k.server());
        show(database, k.database());
        show(addressRow, !k.server());
        addressLabel.setText(k == Kind.ODBC ? "Connection string" : k == Kind.JDBC ? "JDBC URL" : k == Kind.FILES ? "File or folder" : "File");
        addressRow.getComponent(1).setVisible(k == Kind.SQLITE || k == Kind.FILES);
        show(driverRow, k == Kind.JDBC);
        boolean login = k != Kind.SQLITE && k != Kind.FILES;
        show(user, login);
        show(password, login);
        show(writable, k.writable());
        java.awt.Window window = javax.swing.SwingUtilities.getWindowAncestor(this);
        if (window != null) window.pack();
    }

    /** The same options of the configuration file. */
    Map<String, String> options() {
        Kind k = (Kind) kind.getSelectedItem();
        Map<String, String> options = new TreeMap<>();
        String url;
        if (k.server()) {
            String path = k.database() ? encoded(database.getText().trim()) : "";
            url = k.scheme + "://" + host.getText().trim() + ":" + port.getText().trim() + "/" + path + (k == Kind.MONGODB ? "?authSource=admin" : "");
        } else {
            String text = address.getText().trim();
            if (k == Kind.FILES || k == Kind.SQLITE) text = text.replace("%", "%25").replace("#", "%23");
            url = text.startsWith(k.scheme + ":") ? text : k.scheme + ":" + text;
        }
        options.put("url", url);
        if (k == Kind.JDBC && !driver.getText().isBlank()) options.put("driver", driver.getText().trim());
        if (user.isVisible() && !user.getText().isBlank()) options.put("user", user.getText().trim());
        if (password.isVisible() && password.getPassword().length > 0) options.put("password", new String(password.getPassword()));
        if (k.writable() && writable.isSelected()) options.put("writable", "true");
        return options;
    }

    private static String encoded(String text) {
        return java.net.URLEncoder.encode(text, java.nio.charset.StandardCharsets.UTF_8).replace("+", "%20");
    }
}
