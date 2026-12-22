package io.github.ferrugemdeminas.trevo;

import java.io.DataInputStream;
import java.io.IOException;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;

/** What exists in the sources, as the engine last saw it. */
final class Catalog {
    static final class Source {
        String name, kind, defaultSchema;
        boolean writable;
        final List<Table> tables = new ArrayList<>();
    }

    static final class Table {
        String schema, name;
        boolean view;
        final List<Field> fields = new ArrayList<>();
    }

    static final class Field {
        Column column;
        String nativeType;
        boolean nullable;
        /** Position in the primary key, or 0. */
        int key;
    }

    final List<Source> sources = new ArrayList<>();

    static Catalog read(DataInputStream in) throws SQLException {
        try {
            Catalog catalog = new Catalog();
            for (int s = in.readInt(); s > 0; s--) {
                Source source = new Source();
                source.name = Wire.text(in);
                source.kind = Wire.text(in);
                source.defaultSchema = Wire.text(in);
                source.writable = in.readBoolean();
                for (int t = in.readInt(); t > 0; t--) {
                    Table table = new Table();
                    table.schema = Wire.text(in);
                    table.name = Wire.text(in);
                    table.view = in.readBoolean();
                    for (int c = in.readInt(); c > 0; c--) {
                        Field field = new Field();
                        String name = Wire.text(in);
                        field.nativeType = Wire.text(in);
                        field.column = new Column(name, in.readUnsignedByte(), in.readUnsignedByte(), in.readByte());
                        field.nullable = in.readBoolean();
                        field.key = in.readInt();
                        table.fields.add(field);
                    }
                    source.tables.add(table);
                }
                catalog.sources.add(source);
            }
            return catalog;
        } catch (IOException e) {
            throw Wire.broken(e);
        }
    }
}
