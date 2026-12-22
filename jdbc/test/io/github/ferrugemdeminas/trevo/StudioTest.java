package io.github.ferrugemdeminas.trevo;

import java.awt.image.BufferedImage;
import java.io.File;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import javax.imageio.ImageIO;
import javax.swing.SwingUtilities;

/** Uses the window as a person would. Needs a display. The argument is an empty folder. */
public final class StudioTest {
    interface Code {
        void run() throws Exception;
    }

    private static Studio studio;
    private static Path folder;

    /** In the thread of the window, and then waits for what it started. */
    static void act(Runnable code) throws Exception {
        SwingUtilities.invokeAndWait(code);
        boolean[] busy = {true};
        for (int i = 0; busy[0]; i++) {
            if (i > 300) throw new AssertionError("still working after 30 s: " + studio.status.getText());
            Thread.sleep(100);
            SwingUtilities.invokeAndWait(() -> busy[0] = studio.busy());
        }
    }

    static void check(boolean fine, String what) {
        if (!fine) throw new AssertionError(what + "; status: " + studio.status.getText() + "; messages: " + studio.messages.getText());
    }

    static void picture(String name) throws Exception {
        SwingUtilities.invokeAndWait(() -> {
            BufferedImage image = new BufferedImage(studio.getWidth(), studio.getHeight(), BufferedImage.TYPE_INT_RGB);
            studio.paint(image.getGraphics());
            try {
                ImageIO.write(image, "png", folder.resolve(name + ".png").toFile());
            } catch (java.io.IOException e) {
                throw new java.io.UncheckedIOException(e);
            }
        });
    }

    public static void main(String[] args) throws Exception {
        folder = Path.of(args[0]);
        SwingUtilities.invokeAndWait(() -> {
            studio = new Studio();
            studio.setVisible(true);
        });
        try {
            act(() -> studio.example(new File(folder.toFile(), "example")));
            act(() -> {});
            check(studio.tree.getRowCount() > 8, "the tables show up");
            act(studio::explain);
            check(studio.steps.getRowCount() > 3 && !"?".equals(studio.steps.getValueAt(0, 1)), "the plan has estimates");
            picture("plan");
            act(studio::run);
            check(studio.results.getRowCount() == 3 && "MG".equals(studio.results.getValueAt(0, 0)), "the result");
            check(Long.valueOf(3).equals(studio.steps.getValueAt(0, 2)), "the rows of each step");
            picture("results");
            act(() -> studio.editor.setText("select nada from sales.orders"));
            act(studio::run);
            check(studio.messages.getText().contains("nada"), "the error shows up");

            Path file = folder.resolve("example/trevo.toml");
            Files.writeString(folder.resolve("extra.csv"), "a,b\n1,x\n");
            act(() -> studio.add("extra", Map.of("url", "file:" + folder.resolve("extra.csv"))));
            act(() -> {});
            check(Files.readString(file).contains("[sources.extra]"), "the new source is in the file");
            act(() -> studio.editor.setText("select b from extra.extra"));
            act(studio::run);
            check("x".equals(studio.results.getValueAt(0, 0)), "the new source answers");
            String before = Files.readString(file);
            act(() -> studio.add("broken", Map.of("url", "sqlite:/nada/x.sqlite", "password", "segredo")));
            check(before.equals(Files.readString(file)), "what doesn't connect is not saved");

            act(() -> studio.editor.setText("select count(*) from sales.items a, sales.items b, sales.items c where a.price + b.price + c.price < 0"));
            SwingUtilities.invokeAndWait(studio::run);
            Thread.sleep(1500);
            act(studio::stop);
            check(studio.status.getText().startsWith("It didn't"), "it stops");

            SourceForm form = new SourceForm();
            form.host.setText("db.example.com");
            form.database.setText("my sales");
            form.user.setText("ana");
            form.writable.setSelected(true);
            check(form.options().equals(Map.of("url", "postgres://db.example.com:5432/my%20sales", "user", "ana", "writable", "true")), "the form: " + form.options());
            form.kind.setSelectedItem(SourceForm.Kind.FILES);
            form.address.setText("/a/b.csv");
            check(form.options().equals(Map.of("url", "file:/a/b.csv")), "the form of files: " + form.options());
            System.out.println("ok  window");
            SwingUtilities.invokeAndWait(studio::dispose);
            System.exit(0);
        } catch (Throwable e) {
            e.printStackTrace();
            System.exit(1);
        }
    }
}
