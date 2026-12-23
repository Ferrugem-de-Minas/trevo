package io.github.ferrugemdeminas.trevo;

import java.awt.BorderLayout;
import java.awt.Component;
import java.awt.Dimension;
import java.awt.FlowLayout;
import java.awt.Font;
import java.awt.Toolkit;
import java.awt.event.ActionEvent;
import java.awt.event.KeyEvent;
import java.awt.event.WindowAdapter;
import java.awt.event.WindowEvent;
import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.SQLWarning;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.ExecutionException;
import java.util.prefs.Preferences;
import javax.swing.AbstractAction;
import javax.swing.BorderFactory;
import javax.swing.JButton;
import javax.swing.JCheckBox;
import javax.swing.JFileChooser;
import javax.swing.JFrame;
import javax.swing.JLabel;
import javax.swing.JOptionPane;
import javax.swing.JPanel;
import javax.swing.JScrollPane;
import javax.swing.JSpinner;
import javax.swing.JSplitPane;
import javax.swing.JTabbedPane;
import javax.swing.JTable;
import javax.swing.JTextArea;
import javax.swing.JToolBar;
import javax.swing.JTree;
import javax.swing.KeyStroke;
import javax.swing.SpinnerNumberModel;
import javax.swing.SwingWorker;
import javax.swing.Timer;
import javax.swing.UIManager;
import javax.swing.table.DefaultTableCellRenderer;
import javax.swing.table.DefaultTableModel;
import javax.swing.tree.DefaultMutableTreeNode;
import javax.swing.tree.DefaultTreeModel;
import javax.swing.tree.TreePath;

/** The window: the databases of a configuration file, and queries over all of them. */
final class Studio extends JFrame {
    private static final long serialVersionUID = 1L;
    private static final String TITLE = "Trevo";

    /** What takes time, away from the thread of the window. */
    interface Work<T> {
        T run() throws Exception;
    }

    interface Done<T> {
        void with(T result);
    }

    private final DefaultTreeModel databases = new DefaultTreeModel(new DefaultMutableTreeNode());
    final JTree tree = new JTree(databases);
    final JTextArea editor = new JTextArea();
    final JTable results = table();
    final JTable steps = table();
    final JTextArea messages = new JTextArea();
    final JTabbedPane tabs = new JTabbedPane();
    final JLabel status = new JLabel("Open a configuration, or start with the example.");
    private final JButton run = new JButton("Run");
    private final JButton explain = new JButton("Explain");
    private final JButton stop = new JButton("Stop");
    private final JCheckBox there = new JCheckBox("Let databases do joins", true);
    private final JSpinner limit = new JSpinner(new SpinnerNumberModel(1000, 1, 1_000_000, 1000));
    private final Preferences preferences = Preferences.userNodeForPackage(Studio.class);

    private transient TrevoConnection connection;
    private transient volatile TrevoStatement running;
    private File file;
    /** What EXPLAIN said of `planned`, to compare with what happens. */
    private transient List<Step> plan = List.of();
    private String planned = "";
    private int working;
    private transient java.util.function.Consumer<File> opened = f -> {};

    Studio() {
        super(TITLE);
        setDefaultCloseOperation(DISPOSE_ON_CLOSE);
        addWindowListener(new WindowAdapter() {
            @Override
            public void windowClosed(WindowEvent e) {
                disconnect();
            }
        });
        Font code = new Font(Font.MONOSPACED, Font.PLAIN, UIManager.getFont("Label.font").getSize() + 1);
        editor.setFont(code);
        editor.setTabSize(2);
        editor.setMargin(new java.awt.Insets(6, 6, 6, 6));
        messages.setFont(code);
        messages.setEditable(false);
        messages.setLineWrap(true);
        messages.setWrapStyleWord(true);

        JToolBar bar = new JToolBar();
        bar.setFloatable(false);
        button(bar, "Open…", this::choose);
        button(bar, "New…", this::create);
        button(bar, "Example", this::example);
        bar.addSeparator();
        button(bar, "Add database…", this::add);
        button(bar, "Edit file…", this::edit);
        button(bar, "Refresh", this::refresh);

        JPanel actions = new JPanel(new FlowLayout(FlowLayout.LEADING));
        run.addActionListener(e -> run());
        explain.addActionListener(e -> explain());
        stop.addActionListener(e -> stop());
        run.setToolTipText("The whole text, or only what is selected (Ctrl+Enter)");
        there.setToolTipText("Without it, Trevo reads the tables and does the joins and aggregations itself");
        for (Component c : new Component[] {run, explain, stop, there, new JLabel("Rows:"), limit}) actions.add(c);
        int menu = Toolkit.getDefaultToolkit().getMenuShortcutKeyMaskEx();
        shortcut(KeyStroke.getKeyStroke(KeyEvent.VK_ENTER, menu), this::run);

        JPanel query = new JPanel(new BorderLayout());
        query.add(new JScrollPane(editor));
        query.add(actions, BorderLayout.PAGE_END);
        tabs.add("Results", new JScrollPane(results));
        tabs.add("Steps", new JScrollPane(steps));
        tabs.add("Messages", new JScrollPane(messages));
        JSplitPane right = new JSplitPane(JSplitPane.VERTICAL_SPLIT, query, tabs);
        right.setDividerLocation(240);
        tree.setRootVisible(false);
        tree.setShowsRootHandles(true);
        tree.addMouseListener(new java.awt.event.MouseAdapter() {
            @Override
            public void mouseClicked(java.awt.event.MouseEvent e) {
                TreePath path = tree.getPathForLocation(e.getX(), e.getY());
                if (e.getClickCount() == 2 && path != null) insert(path);
            }
        });
        JSplitPane all = new JSplitPane(JSplitPane.HORIZONTAL_SPLIT, new JScrollPane(tree), right);
        all.setDividerLocation(280);
        status.setBorder(BorderFactory.createEmptyBorder(3, 6, 3, 6));
        add(bar, BorderLayout.PAGE_START);
        add(all);
        add(status, BorderLayout.PAGE_END);
        setSize(new Dimension(1100, 720));
        setLocationByPlatform(true);
        buttons();
    }

    private static JTable table() {
        JTable table = new JTable(new DefaultTableModel()) {
            private static final long serialVersionUID = 1L;

            @Override
            public boolean isCellEditable(int row, int column) {
                return false;
            }
        };
        table.setAutoResizeMode(JTable.AUTO_RESIZE_OFF);
        table.setCellSelectionEnabled(true);
        table.setDefaultRenderer(Object.class, new DefaultTableCellRenderer() {
            private static final long serialVersionUID = 1L;

            @Override
            public Component getTableCellRendererComponent(JTable t, Object v, boolean s, boolean f, int row, int column) {
                Component cell = super.getTableCellRendererComponent(t, v == null ? "NULL" : v, s, f, row, column);
                setHorizontalAlignment(v instanceof Number ? TRAILING : LEADING);
                if (!s) cell.setForeground(v == null ? UIManager.getColor("Label.disabledForeground") : t.getForeground());
                return cell;
            }
        });
        return table;
    }

    private static void button(JToolBar bar, String text, Runnable action) {
        JButton button = new JButton(text);
        button.addActionListener(e -> action.run());
        bar.add(button);
    }

    private void shortcut(KeyStroke key, Runnable action) {
        editor.getInputMap().put(key, action);
        editor.getActionMap().put(action, new AbstractAction() {
            private static final long serialVersionUID = 1L;

            @Override
            public void actionPerformed(ActionEvent e) {
                action.run();
            }
        });
    }

    private void buttons() {
        boolean free = working == 0;
        run.setEnabled(free && connection != null);
        explain.setEnabled(free && connection != null);
        stop.setEnabled(running != null);
    }

    private <T> void work(String doing, Work<T> work, Done<T> done) {
        working++;
        status.setText(doing);
        buttons();
        new SwingWorker<T, Void>() {
            @Override
            protected T doInBackground() throws Exception {
                return work.run();
            }

            @Override
            protected void done() {
                working--;
                try {
                    done.with(get());
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                } catch (ExecutionException e) {
                    failed(e.getCause());
                }
                buttons();
            }
        }.execute();
    }

    private void failed(Throwable e) {
        messages.setText(String.valueOf(e.getMessage() == null ? e : e.getMessage()));
        messages.setCaretPosition(0);
        tabs.setSelectedIndex(2);
        status.setText("It didn't work.");
    }

    /** Who wants to know about each configuration that opens. */
    void whenOpen(java.util.function.Consumer<File> listener) {
        opened = listener;
    }

    boolean busy() {
        return working > 0;
    }

    // The configuration

    private JFileChooser chooser() {
        String last = preferences.get("last", "");
        JFileChooser chooser = new JFileChooser(last.isEmpty() ? null : new File(last).getParentFile());
        chooser.setFileFilter(new javax.swing.filechooser.FileNameExtensionFilter("Configuration of Trevo (*.toml)", "toml"));
        return chooser;
    }

    private void choose() {
        JFileChooser chooser = chooser();
        if (chooser.showOpenDialog(this) == JFileChooser.APPROVE_OPTION) open(chooser.getSelectedFile());
    }

    private void create() {
        JFileChooser chooser = chooser();
        chooser.setSelectedFile(new File("trevo.toml"));
        if (chooser.showSaveDialog(this) != JFileChooser.APPROVE_OPTION) return;
        File chosen = chooser.getSelectedFile();
        if (chosen.exists()) {
            JOptionPane.showMessageDialog(this, chosen.getName() + " already exists. Open it, and add databases to it.");
            return;
        }
        disconnect();
        file = chosen;
        setTitle(TITLE + " - " + chosen.getName());
        databases.setRoot(new DefaultMutableTreeNode());
        add();
    }

    void open(File chosen) {
        file = chosen.getAbsoluteFile();
        setTitle(TITLE + " - " + chosen.getName());
        preferences.put("last", file.getPath());
        connect();
    }

    private void example() {
        JFileChooser chooser = new JFileChooser();
        chooser.setDialogTitle("Folder for the databases of the example");
        chooser.setSelectedFile(new File(chooser.getCurrentDirectory(), "trevo-example"));
        if (chooser.showSaveDialog(this) == JFileChooser.APPROVE_OPTION) example(chooser.getSelectedFile());
    }

    void example(File folder) {
        work("Creating the example…", () -> {
            Process process = new ProcessBuilder(Wire.extract().toString(), "demo", folder.getPath()).start();
            process.getOutputStream().close();
            String path = new String(process.getInputStream().readAllBytes(), StandardCharsets.UTF_8).trim();
            String error = new String(process.getErrorStream().readAllBytes(), StandardCharsets.UTF_8).trim();
            if (process.waitFor() != 0) throw new IOException(error);
            return new File(path);
        }, found -> {
            editor.setText("select c.state, count(*) as orders, sum(o.total) as total\nfrom sales.orders o\n"
                    + "join crm.customers p on p.id = o.customer_id\njoin crm.cities c on c.id = p.city_id\n"
                    + "group by c.state\norder by total desc");
            open(found);
        });
    }

    private void disconnect() {
        TrevoConnection old = connection;
        connection = null;
        if (old == null) return;
        try {
            old.close();
        } catch (SQLException e) {
            // It is going away anyway.
        }
    }

    private void connect() {
        disconnect();
        databases.setRoot(new DefaultMutableTreeNode());
        String url = TrevoDriver.PREFIX + file.getPath();
        work("Connecting…", () -> {
            TrevoConnection fresh = (TrevoConnection) new TrevoDriver().connect(url, new Properties());
            try {
                List<String> warnings = new ArrayList<>();
                for (SQLWarning w = fresh.getWarnings(); w != null; w = w.getNextWarning()) warnings.add(w.getMessage());
                return Map.entry(fresh, Map.entry(read(fresh), warnings));
            } catch (SQLException e) {
                fresh.close();
                throw e;
            }
        }, found -> {
            // Somebody may have opened another one meanwhile.
            disconnect();
            connection = found.getKey();
            show(found.getValue().getKey());
            opened.accept(file);
            List<String> warnings = found.getValue().getValue();
            status.setText(warnings.isEmpty() ? "Connected." : warnings.size() + " of the databases can't be reached: see Messages.");
            messages.setText(String.join("\n", warnings));
        });
    }

    private static DefaultMutableTreeNode read(TrevoConnection from) throws SQLException {
        DefaultMutableTreeNode root = new DefaultMutableTreeNode(), source = null, schema = null, table = null;
        // Already in memory: the driver asks the engine once for everything.
        try (ResultSet r = from.getMetaData().getColumns(null, null, "%", "%")) {
            while (r.next()) {
                source = child(root, source, r.getString("TABLE_CAT"));
                schema = child(source, schema, r.getString("TABLE_SCHEM"));
                table = child(schema, table, r.getString("TABLE_NAME"));
                table.add(new DefaultMutableTreeNode(new Leaf(r.getString("COLUMN_NAME"), r.getString("TYPE_NAME"))));
            }
        }
        return root;
    }

    /** The rows come in order, so only the last child may be the one. */
    private static DefaultMutableTreeNode child(DefaultMutableTreeNode parent, DefaultMutableTreeNode last, String name) {
        if (last != null && last.getParent() == parent && name.equals(last.getUserObject())) return last;
        DefaultMutableTreeNode fresh = new DefaultMutableTreeNode(name);
        parent.add(fresh);
        return fresh;
    }

    private static final class Leaf implements java.io.Serializable {
        private static final long serialVersionUID = 1L;
        final String name, type;

        Leaf(String name, String type) {
            this.name = name;
            this.type = type;
        }

        @Override
        public String toString() {
            return type == null || type.isEmpty() ? name : name + "  " + type;
        }
    }

    private void show(DefaultMutableTreeNode root) {
        databases.setRoot(root);
        for (int i = 0; i < root.getChildCount(); i++) {
            DefaultMutableTreeNode source = (DefaultMutableTreeNode) root.getChildAt(i);
            tree.expandPath(new TreePath(source.getPath()));
            if (source.getChildCount() == 1) tree.expandPath(new TreePath(((DefaultMutableTreeNode) source.getChildAt(0)).getPath()));
        }
    }

    /** Writes in the editor the name of what was clicked. */
    private void insert(TreePath path) {
        DefaultMutableTreeNode node = (DefaultMutableTreeNode) path.getLastPathComponent();
        Object[] names = node.getUserObjectPath();
        if (names.length == 5) editor.replaceSelection(identifier(((Leaf) names[4]).name));
        if (names.length == 4) editor.replaceSelection(identifier((String) names[1]) + "." + identifier((String) names[2]) + "." + identifier((String) names[3]));
    }

    private static String identifier(String name) {
        return name.matches("[a-z_][a-z0-9_]*") ? name : Relation.quoted(name);
    }

    private boolean needsFile() {
        if (file != null) return false;
        JOptionPane.showMessageDialog(this, "Open a configuration first, or create a new one.");
        return true;
    }

    private void add() {
        if (needsFile()) return;
        SourceForm form = new SourceForm();
        while (JOptionPane.showConfirmDialog(this, form, "Add a database", JOptionPane.OK_CANCEL_OPTION, JOptionPane.PLAIN_MESSAGE) == JOptionPane.OK_OPTION) {
            String name = form.name.getText().trim();
            if (name.matches("[a-z_][a-z0-9_]*")) {
                add(name, form.options());
                return;
            }
            JOptionPane.showMessageDialog(this, "The name needs lowercase letters, digits and _, so that it needs no quotes in SQL.");
        }
    }

    /** Tries to connect, and only then writes it in the file. */
    void add(String name, Map<String, String> options) {
        work("Connecting to " + name + "…", () -> {
            try (TrevoConnection trial = (TrevoConnection) DriverManager.getConnection(TrevoDriver.PREFIX + TrevoDriver.EMPTY)) {
                trial.putSource(name, options);
                ((Session) Shim.target(trial)).saveSource(file.getPath(), name, options);
            }
            return name;
        }, found -> open(file));
    }

    private void edit() {
        if (needsFile()) return;
        Path path = file.toPath();
        String text;
        try {
            text = Files.exists(path) ? Files.readString(path) : "";
        } catch (IOException e) {
            failed(e);
            return;
        }
        JTextArea area = new JTextArea(text, 24, 90);
        area.setFont(editor.getFont());
        if (JOptionPane.showConfirmDialog(this, new JScrollPane(area), file.getName(), JOptionPane.OK_CANCEL_OPTION, JOptionPane.PLAIN_MESSAGE) != JOptionPane.OK_OPTION) return;
        try {
            Files.writeString(path, area.getText());
            connect();
        } catch (IOException e) {
            failed(e);
        }
    }

    private void refresh() {
        if (connection == null) {
            if (file != null) connect();
            return;
        }
        TrevoConnection current = connection;
        work("Reading the tables again…", () -> {
            for (Catalog.Source source : ((Session) Shim.target(current)).metadata().sources) {
                if (!source.name.equals("trevo")) current.refresh(source.name);
            }
            return read(current);
        }, root -> {
            show(root);
            status.setText("Refreshed.");
        });
    }

    // Queries

    private String sql() {
        String selected = editor.getSelectedText();
        return selected == null || selected.isBlank() ? editor.getText() : selected;
    }

    private static final class Answer {
        String[] names;
        final List<Object[]> rows = new ArrayList<>();
        long changed = -1;
        boolean more;
        List<Step> steps = List.of();
        double seconds;
    }

    void run() {
        TrevoConnection current = connection;
        String sql = sql();
        if (current == null || busy() || sql.isBlank()) return;
        int most = (Integer) limit.getValue();
        boolean atSource = there.isSelected();
        TrevoStatement statement;
        try {
            statement = current.createStatement().unwrap(TrevoStatement.class);
            if (!atSource) statement.setRunAtSource(false);
        } catch (SQLException e) {
            failed(e);
            return;
        }
        running = statement;
        long start = System.nanoTime();
        if (!planned.equals(atSource + sql)) plan = List.of();
        // Every half second, how far each step is.
        Timer timer = new Timer(500, null);
        timer.addActionListener(e -> new SwingWorker<List<Step>, Void>() {
            @Override
            protected List<Step> doInBackground() throws Exception {
                return statement.progress();
            }

            @Override
            protected void done() {
                try {
                    if (timer.isRunning()) show(plan, get());
                } catch (InterruptedException | ExecutionException ignored) {
                    // The query itself says what went wrong.
                }
            }
        }.execute());
        timer.start();
        work("Running…", () -> {
            Answer answer = new Answer();
            try (Statement s = statement) {
                if (s.execute(sql)) {
                    ResultSet r = s.getResultSet();
                    answer.names = new String[r.getMetaData().getColumnCount()];
                    for (int i = 0; i < answer.names.length; i++) answer.names[i] = r.getMetaData().getColumnLabel(i + 1);
                    while (r.next()) {
                        if (answer.rows.size() == most) {
                            answer.more = true;
                            break;
                        }
                        Object[] row = new Object[answer.names.length];
                        for (int i = 0; i < row.length; i++) row[i] = shown(r, i + 1);
                        answer.rows.add(row);
                    }
                    answer.steps = statement.progress();
                } else {
                    answer.changed = s.getLargeUpdateCount();
                }
                answer.seconds = (System.nanoTime() - start) / 1e9;
                return answer;
            } finally {
                timer.stop();
                running = null;
            }
        }, answer -> {
            messages.setText("");
            String time = String.format(" in %.2f s.", answer.seconds);
            if (answer.names == null) {
                status.setText(answer.changed + " rows changed" + time);
                return;
            }
            results.setModel(new DefaultTableModel(answer.rows.toArray(new Object[0][]), answer.names));
            fit(results);
            show(plan, answer.steps);
            tabs.setSelectedIndex(0);
            status.setText((answer.more ? "The first " : "") + answer.rows.size() + " rows" + time);
        });
    }

    private static Object shown(ResultSet r, int i) throws SQLException {
        Object value = r.getObject(i);
        // Numbers go to the right. The rest is easier to read as the driver writes it.
        return value == null || value instanceof Number ? value : r.getString(i);
    }

    void explain() {
        TrevoConnection current = connection;
        String sql = sql();
        if (current == null || busy() || sql.isBlank()) return;
        boolean atSource = there.isSelected();
        work("Asking the databases for estimates…", () -> current.plan(sql.trim().replaceFirst(";$", ""), atSource ? null : false, new Object[0]), found -> {
            plan = found;
            planned = atSource + sql;
            show(plan, List.of());
            messages.setText("");
            tabs.setSelectedIndex(1);
            status.setText("How many rows each step should give. Run it to compare.");
        });
    }

    void stop() {
        TrevoStatement current = running;
        if (current == null) return;
        try {
            current.cancel();
        } catch (SQLException e) {
            failed(e);
        }
    }

    private void show(List<Step> expected, List<Step> found) {
        boolean both = !expected.isEmpty() && !found.isEmpty() && names(expected).equals(names(found));
        // The plan that is running may be another one, if the first didn't fit in memory.
        List<Step> main = found.isEmpty() ? expected : found;
        DefaultTableModel model = new DefaultTableModel(new String[] {"Step", "Expected rows", "Rows so far", "Expected work"}, 0);
        for (int i = 0; i < main.size(); i++) {
            Step guess = both ? expected.get(i) : found.isEmpty() ? main.get(i) : null;
            Step real = found.isEmpty() ? null : found.get(i);
            model.addRow(new Object[] {
                "   ".repeat(main.get(i).depth()) + main.get(i).name(),
                guess == null || guess.rows() < 0 ? "?" : (Object) guess.rows(),
                real == null || real.rows() < 0 ? "" : (Object) real.rows(),
                guess == null || guess.cost() < 0 ? "?" : (Object) guess.cost()});
        }
        steps.setModel(model);
        fit(steps);
    }

    private static List<String> names(List<Step> steps) {
        List<String> names = new ArrayList<>();
        for (Step s : steps) names.add(s.depth() + s.name());
        return names;
    }

    /** Each column as wide as what is in its first rows, within reason. */
    private static void fit(JTable table) {
        for (int c = 0; c < table.getColumnCount(); c++) {
            int width = table.getTableHeader().getDefaultRenderer()
                    .getTableCellRendererComponent(table, table.getColumnName(c), false, false, -1, c).getPreferredSize().width;
            for (int r = 0; r < Math.min(table.getRowCount(), 100); r++) {
                width = Math.max(width, table.prepareRenderer(table.getCellRenderer(r, c), r, c).getPreferredSize().width);
            }
            table.getColumnModel().getColumn(c).setPreferredWidth(Math.min(width + 16, 420));
        }
    }
}
