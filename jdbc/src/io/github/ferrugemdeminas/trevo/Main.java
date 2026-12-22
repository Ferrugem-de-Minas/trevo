package io.github.ferrugemdeminas.trevo;

import java.awt.GraphicsEnvironment;
import java.io.File;
import java.util.ArrayList;
import java.util.List;
import javax.swing.SwingUtilities;

/**
 * What {@code java -jar trevo-jdbc.jar} does: opens the window, or runs the same commands of the
 * trevo program that is inside the JAR.
 */
public final class Main {
    private Main() {}

    public static void main(String[] args) throws Exception {
        boolean file = args.length == 1 && new File(args[0]).isFile();
        if (args.length > 0 && !file || GraphicsEnvironment.isHeadless()) {
            List<String> command = new ArrayList<>(List.of(Wire.extract().toString()));
            command.addAll(List.of(args));
            ProcessBuilder builder = new ProcessBuilder(command).inheritIO();
            Wire.prepare(builder);
            System.exit(builder.start().waitFor());
        }
        SwingUtilities.invokeLater(() -> {
            Studio studio = new Studio();
            studio.setVisible(true);
            if (file) studio.open(new File(args[0]));
        });
    }
}
