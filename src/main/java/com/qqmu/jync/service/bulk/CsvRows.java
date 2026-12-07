package com.qqmu.jync.service.bulk;

import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.PushbackReader;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/** Minimal RFC 4180 parser for the import templates (UTF-8, optional BOM, quoted cells). */
public final class CsvRows {

    private final List<String> headers;
    private final List<Row> rows;

    private CsvRows(List<String> headers, List<Row> rows) {
        this.headers = headers;
        this.rows = rows;
    }

    public static CsvRows parse(InputStream input) throws IOException {
        try (PushbackReader reader = new PushbackReader(
                new InputStreamReader(input, StandardCharsets.UTF_8), 2)) {
            List<List<String>> records = new ArrayList<>();
            List<String> current = new ArrayList<>();
            StringBuilder cell = new StringBuilder();
            boolean quoted = false;
            int ch;
            boolean first = true;
            while ((ch = reader.read()) != -1) {
                char c = (char) ch;
                if (first) {
                    first = false;
                    if (c == '﻿') {
                        continue;
                    }
                }
                if (quoted) {
                    if (c == '"') {
                        int next = reader.read();
                        if (next == '"') {
                            cell.append('"');
                        } else {
                            quoted = false;
                            if (next != -1) {
                                reader.unread(next);
                            }
                        }
                    } else {
                        cell.append(c);
                    }
                } else if (c == '"' && cell.length() == 0) {
                    quoted = true;
                } else if (c == ',') {
                    current.add(cell.toString());
                    cell.setLength(0);
                } else if (c == '\n') {
                    current.add(cell.toString());
                    cell.setLength(0);
                    records.add(current);
                    current = new ArrayList<>();
                } else if (c != '\r') {
                    cell.append(c);
                }
            }
            if (quoted) {
                throw new IOException("unterminated quoted CSV cell");
            }
            if (cell.length() > 0 || !current.isEmpty()) {
                current.add(cell.toString());
                records.add(current);
            }
            if (records.isEmpty()) {
                return new CsvRows(List.of(), List.of());
            }
            List<String> header = new ArrayList<>();
            for (String value : records.get(0)) {
                header.add(value.trim().toLowerCase(Locale.ROOT));
            }
            List<Row> rows = new ArrayList<>();
            for (int i = 1; i < records.size(); i++) {
                List<String> values = records.get(i);
                if (values.stream().allMatch(v -> v == null || v.isBlank())) {
                    continue;
                }
                // The downloadable templates carry one commented example row. Only the
                // "# " marker is a comment: a legitimate name such as "#prod-db" must still
                // import instead of disappearing without a row error.
                if (values.get(0).trim().startsWith("# ")) {
                    continue;
                }
                Map<String, String> byHeader = new LinkedHashMap<>();
                for (int c = 0; c < header.size(); c++) {
                    byHeader.put(header.get(c), c < values.size() ? values.get(c) : "");
                }
                rows.add(new Row(i + 1, byHeader));
            }
            return new CsvRows(List.copyOf(header), List.copyOf(rows));
        }
    }

    public List<String> headers() {
        return headers;
    }

    /**
     * Rewrites header and row keys through a canonicalizer, so a template downloaded in
     * another UI language imports through the same column names.
     */
    public CsvRows mapHeaders(java.util.function.UnaryOperator<String> mapper) {
        List<String> mappedHeaders = headers.stream().map(mapper).toList();
        List<Row> mappedRows = rows.stream().map(row -> {
            Map<String, String> values = new LinkedHashMap<>();
            row.values().forEach((key, value) -> values.put(mapper.apply(key), value));
            return new Row(row.line(), values);
        }).toList();
        return new CsvRows(mappedHeaders, mappedRows);
    }

    public List<Row> rows() {
        return rows;
    }

    public record Row(int line, Map<String, String> values) {
        public String get(String name) {
            String value = values.get(name.toLowerCase(Locale.ROOT));
            return value == null ? "" : value;
        }

        public String trimmed(String name) {
            return get(name).trim();
        }
    }
}
