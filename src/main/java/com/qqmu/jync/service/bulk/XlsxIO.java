package com.qqmu.jync.service.bulk;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.zip.ZipEntry;
import java.util.zip.ZipInputStream;
import java.util.zip.ZipOutputStream;

import javax.xml.stream.XMLInputFactory;
import javax.xml.stream.XMLStreamConstants;
import javax.xml.stream.XMLStreamReader;

/**
 * Minimal SpreadsheetML reader / writer for the import templates: enough for the workbook
 * this class generates (inline strings plus list data-validations) and for what Excel or
 * WPS writes back (shared or inline strings, numbers, booleans). No POI on purpose — the
 * template's only exotic feature is the dropdown validation, and the jar stays light.
 *
 * <p>The dropdowns exist because half the columns are closed vocabularies (source / target
 * kind, capture strategy, initial offset, enabled): a list validation beats a free-text
 * cell that fails at import time, and the strategy list speaks the UI language so
 * 「轮询」 is selectable instead of 「POLLING」. The importer accepts both spellings.
 */
public final class XlsxIO {

    private XlsxIO() {
    }

    /**
     * @param dropdowns closed value list per zero-based column, rendered as an in-cell
     *                  pick-list from row 2 down (row 1 is the header)
     */
    public static byte[] workbook(List<String> headers, List<List<String>> rows,
                                  Map<Integer, List<String>> dropdowns) {
        StringBuilder sheet = new StringBuilder(
                "<?xml version=\"1.0\" encoding=\"UTF-8\" standalone=\"yes\"?>"
                        + "<worksheet xmlns=\"http://schemas.openxmlformats.org/"
                        + "spreadsheetml/2006/main\"><sheetData>");
        appendRow(sheet, 1, headers);
        for (int i = 0; i < rows.size(); i++) {
            appendRow(sheet, i + 2, rows.get(i));
        }
        sheet.append("</sheetData>");
        if (!dropdowns.isEmpty()) {
            sheet.append("<dataValidations count=\"").append(dropdowns.size()).append("\">");
            for (Map.Entry<Integer, List<String>> entry : dropdowns.entrySet()) {
                // Excel caps an inline list formula at 255 chars; today's longest list
                // (capture strategies, localized) sits near 140 — keep new entries short
                // or move the list to a hidden sheet before crossing that line.
                String col = columnLetter(entry.getKey());
                // showDropDown="0" is the OOXML inverse: 0 renders the in-cell arrow.
                sheet.append("<dataValidation type=\"list\" allowBlank=\"1\" showDropDown=\"0\" sqref=\"")
                        .append(col).append("2:").append(col).append("1048576\"><formula1>&quot;")
                        .append(escape(String.join(",", entry.getValue())))
                        .append("&quot;</formula1></dataValidation>");
            }
            sheet.append("</dataValidations>");
        }
        sheet.append("</worksheet>");

        ByteArrayOutputStream out = new ByteArrayOutputStream();
        try (ZipOutputStream zip = new ZipOutputStream(out)) {
            put(zip, "[Content_Types].xml",
                    "<?xml version=\"1.0\" encoding=\"UTF-8\" standalone=\"yes\"?>"
                            + "<Types xmlns=\"http://schemas.openxmlformats.org/package/2006/content-types\">"
                            + "<Default Extension=\"rels\" ContentType=\"application/vnd.openxmlformats-package.relationships+xml\"/>"
                            + "<Default Extension=\"xml\" ContentType=\"application/xml\"/>"
                            + "<Override PartName=\"/xl/workbook.xml\" ContentType=\"application/vnd.openxmlformats-officedocument.spreadsheetml.sheet.main+xml\"/>"
                            + "<Override PartName=\"/xl/worksheets/sheet1.xml\" ContentType=\"application/vnd.openxmlformats-officedocument.spreadsheetml.worksheet+xml\"/>"
                            + "</Types>");
            put(zip, "_rels/.rels",
                    "<?xml version=\"1.0\" encoding=\"UTF-8\" standalone=\"yes\"?>"
                            + "<Relationships xmlns=\"http://schemas.openxmlformats.org/package/2006/relationships\">"
                            + "<Relationship Id=\"rId1\" Type=\"http://schemas.openxmlformats.org/officeDocument/2006/relationships/officeDocument\" Target=\"xl/workbook.xml\"/>"
                            + "</Relationships>");
            put(zip, "xl/workbook.xml",
                    "<?xml version=\"1.0\" encoding=\"UTF-8\" standalone=\"yes\"?>"
                            + "<workbook xmlns=\"http://schemas.openxmlformats.org/spreadsheetml/2006/main\" "
                            + "xmlns:r=\"http://schemas.openxmlformats.org/officeDocument/2006/relationships\">"
                            + "<sheets><sheet name=\"tasks\" sheetId=\"1\" r:id=\"rId1\"/></sheets></workbook>");
            put(zip, "xl/_rels/workbook.xml.rels",
                    "<?xml version=\"1.0\" encoding=\"UTF-8\" standalone=\"yes\"?>"
                            + "<Relationships xmlns=\"http://schemas.openxmlformats.org/package/2006/relationships\">"
                            + "<Relationship Id=\"rId1\" Type=\"http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet\" Target=\"worksheets/sheet1.xml\"/>"
                            + "</Relationships>");
            put(zip, "xl/worksheets/sheet1.xml", sheet.toString());
        } catch (IOException e) {
            throw new IllegalStateException("cannot write the xlsx template", e);
        }
        return out.toByteArray();
    }

    /**
     * First worksheet as raw records; the caller owns header / comment conventions.
     * Every zip entry is held in memory: fine for template-scale workbooks (a few MB
     * of sheet XML at 5000 rows), but if the import scope ever widens to arbitrary
     * production workbooks (styles, themes, comments, pivots) stream instead.
     */
    public static List<List<String>> read(InputStream input) throws IOException {
        return read(input, Integer.MAX_VALUE);
    }

    /** Same as {@link #read(InputStream)} but fails after {@code maxRows} sheet rows. */
    public static List<List<String>> read(InputStream input, int maxRows) throws IOException {
        Map<String, byte[]> entries = new HashMap<>();
        long total = 0;
        try (ZipInputStream zip = new ZipInputStream(input)) {
            ZipEntry entry;
            while ((entry = zip.getNextEntry()) != null) {
                if (entry.isDirectory()) {
                    continue;
                }
                // Zip-bomb guard: a template-scale workbook decompresses to kilobytes;
                // anything past these caps is hostile or not our template at all.
                byte[] bytes = readCapped(zip);
                total += bytes.length;
                if (total > MAX_TOTAL_UNCOMPRESSED || entries.size() >= MAX_ENTRIES) {
                    throw new IOException("error.csv.notXlsx");
                }
                entries.put(entry.getName(), bytes);
            }
        }
        List<String> shared = new ArrayList<>();
        byte[] sharedXml = entries.get("xl/sharedStrings.xml");
        if (sharedXml != null) {
            shared = sharedStrings(sharedXml);
        }
        // Excel names worksheets sheetN.xml, but hand-rolled or third-party writers are
        // free to use any file name under xl/worksheets/ — accept them all, sorted, so
        // sheet1 wins when it exists and a lone odd name still imports.
        // Numeric suffix order, not lexicographic: "sheet10" sorts before "sheet2" as a
        // string, so a workbook whose first sheet is not literally sheet1 read the wrong
        // sheet (or an empty one). Non-sheetN names sort after and still import alone.
        String sheet = entries.keySet().stream()
                .filter(name -> name.startsWith("xl/worksheets/") && name.endsWith(".xml"))
                .min(java.util.Comparator.comparingInt(XlsxIO::sheetOrder)
                        .thenComparing(java.util.Comparator.naturalOrder()))
                .orElseThrow(() -> new IOException("error.csv.notXlsx"));
        return readSheet(entries.get(sheet), shared, maxRows);
    }

    /** sheet1 < sheet2 < … < sheet10; anything not matching sheetN sorts last. */
    private static int sheetOrder(String name) {
        java.util.regex.Matcher m = java.util.regex.Pattern
                .compile("sheet(\\d+)\\.xml$").matcher(name);
        if (!m.find() || m.group(1).length() > 9) {
            return Integer.MAX_VALUE;
        }
        return Integer.parseInt(m.group(1));
    }

    /** Per-entry and whole-archive caps: an upload is a filled template, not an archive dump. */
    private static final long MAX_ENTRY_UNCOMPRESSED = 64L * 1024 * 1024;
    private static final long MAX_TOTAL_UNCOMPRESSED = 128L * 1024 * 1024;
    /** Empty entries never add to the byte total; cap the count so they cannot pile up. */
    private static final int MAX_ENTRIES = 1024;
    /** One cell past this many characters is not a template value. */
    private static final int MAX_CELL_CHARS = 1_048_576;

    private static byte[] readCapped(java.io.InputStream in) throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        byte[] buffer = new byte[8192];
        long written = 0;
        int read;
        while ((read = in.read(buffer)) != -1) {
            written += read;
            if (written > MAX_ENTRY_UNCOMPRESSED) {
                throw new IOException("error.csv.notXlsx");
            }
            out.write(buffer, 0, read);
        }
        return out.toByteArray();
    }

    private static void put(ZipOutputStream zip, String name, String content)
            throws IOException {
        zip.putNextEntry(new ZipEntry(name));
        zip.write(content.getBytes(StandardCharsets.UTF_8));
        zip.closeEntry();
    }

    private static void appendRow(StringBuilder sheet, int rowNum, List<String> values) {
        sheet.append("<row r=\"").append(rowNum).append("\">");
        for (int c = 0; c < values.size(); c++) {
            String value = values.get(c);
            sheet.append("<c r=\"").append(columnLetter(c)).append(rowNum).append('"');
            if (value == null || value.isEmpty()) {
                sheet.append("/>");
                continue;
            }
            sheet.append(" t=\"inlineStr\"><is><t xml:space=\"preserve\">")
                    .append(escape(value)).append("</t></is></c>");
        }
        sheet.append("</row>");
    }

    /** 0-based column index to A1 letters; the Z/AA boundary is the classic off-by-one. */
    static String columnLetter(int index) {
        StringBuilder name = new StringBuilder();
        for (int i = index; i >= 0; i = i / 26 - 1) {
            name.insert(0, (char) ('A' + i % 26));
        }
        return name.toString();
    }

    private static String escape(String value) {
        return value.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;");
    }

    private static List<String> sharedStrings(byte[] xml) throws IOException {
        List<String> out = new ArrayList<>();
        try {
        XMLStreamReader reader = reader(xml);
        StringBuilder current = null;
        boolean phonetic = false;
        while (reader.hasNext()) {
            int event = reader.next();
            if (event == XMLStreamConstants.START_ELEMENT) {
                if ("si".equals(reader.getLocalName())) {
                    current = new StringBuilder();
                } else if ("rPh".equals(reader.getLocalName())) {
                    // East-Asian phonetic hints live in <rPh><t>…</t></rPh>; appending them
                    // would stick the reading onto every rendered name.
                    phonetic = true;
                } else if ("t".equals(reader.getLocalName()) && current != null && !phonetic) {
                    current.append(reader.getElementText());
                }
            } else if (event == XMLStreamConstants.END_ELEMENT
                    && "rPh".equals(reader.getLocalName())) {
                phonetic = false;
            } else if (event == XMLStreamConstants.END_ELEMENT
                    && "si".equals(reader.getLocalName()) && current != null) {
                out.add(current.toString());
                current = null;
            }
        }
        reader.close();
        return out;
        } catch (javax.xml.stream.XMLStreamException e) {
            throw new IOException("error.csv.notXlsx", e);
        }
    }

    private static List<List<String>> readSheet(byte[] xml, List<String> shared, int maxRows)
            throws IOException {
        List<List<String>> records = new ArrayList<>();
        try {
        XMLStreamReader reader = reader(xml);
        List<String> row = null;
        int column = -1;
        String type = null;
        StringBuilder value = null;
        while (reader.hasNext()) {
            int event = reader.next();
            if (event == XMLStreamConstants.START_ELEMENT) {
                String name = reader.getLocalName();
                if ("row".equals(name)) {
                    row = new ArrayList<>();
                } else if ("c".equals(name)) {
                    String ref = reader.getAttributeValue(null, "r");
                    column = ref == null ? (row == null ? 0 : row.size())
                            : columnIndex(ref);
                    // A hostile r="XFE1" style ref would pad the row with millions of
                    // blanks before the real cell lands; Excel's own ceiling is 16384.
                    if (column >= 16384) {
                        throw new IOException("error.csv.notXlsx");
                    }
                    type = reader.getAttributeValue(null, "t");
                    value = null;
                } else if ("v".equals(name) || "t".equals(name)) {
                    // Rich-text cells carry several <t> runs (<is><r><t>a</t></r><r><t>b</t>…);
                    // overwriting would keep only the last run and silently truncate names.
                    if (value == null) {
                        value = new StringBuilder();
                    }
                    value.append(reader.getElementText());
                }
            } else if (event == XMLStreamConstants.END_ELEMENT) {
                String name = reader.getLocalName();
                if ("c".equals(name) && row != null) {
                    String text = value == null ? "" : value.toString();
                    if ("s".equals(type)) {
                        // A malformed shared-string index (blank or non-numeric <v>) must
                        // surface as the friendly not-a-workbook error, not a raw 500.
                        int index;
                        try {
                            index = Integer.parseInt(text.trim());
                        } catch (NumberFormatException badIndex) {
                            throw new IOException("error.csv.notXlsx", badIndex);
                        }
                        text = index >= 0 && index < shared.size() ? shared.get(index) : "";
                    } else if ("b".equals(type)) {
                        text = "1".equals(text.trim()) ? "TRUE" : "FALSE";
                    }
                    // Place by the r attribute, not by arrival order: a writer is free to
                    // emit cells out of sequence and gap-filling by position would then
                    // shift every later value into the wrong column.
                    if (text.length() > MAX_CELL_CHARS) {
                        throw new IOException("error.csv.cellTooLarge");
                    }
                    while (row.size() <= column) {
                        row.add("");
                    }
                    row.set(column, text);
                } else if ("row".equals(name) && row != null) {
                    // Only rows with a value count: Excel templates often carry hundreds of
                    // formatted-empty rows below the data, and those must not turn a legal
                    // file into "too many rows" (CSV counts the same way).
                    boolean hasValue = false;
                    for (String cell : row) {
                        if (cell != null && !cell.isBlank()) {
                            hasValue = true;
                            break;
                        }
                    }
                    if (hasValue) {
                        records.add(row);
                    }
                    row = null;
                    // Header plus a small comment allowance; the business cap still applies
                    // in the services. The point is failing before the whole sheet is held.
                    if (records.size() > (long) maxRows + 200) {
                        throw new IOException("error.csv.tooManyRows");
                    }
                }
            }
        }
        reader.close();
        return records;
        } catch (javax.xml.stream.XMLStreamException e) {
            throw new IOException("error.csv.notXlsx", e);
        }
    }

    private static int columnIndex(String ref) {
        int index = 0;
        for (int i = 0; i < ref.length(); i++) {
            char c = Character.toUpperCase(ref.charAt(i));
            if (c < 'A' || c > 'Z') {
                break;
            }
            index = index * 26 + (c - 'A' + 1);
        }
        return Math.max(0, index - 1);
    }

    private static XMLStreamReader reader(byte[] xml) throws IOException {
        try {
            XMLInputFactory factory = XMLInputFactory.newInstance();
            factory.setProperty(XMLInputFactory.IS_SUPPORTING_EXTERNAL_ENTITIES, false);
            factory.setProperty(XMLInputFactory.SUPPORT_DTD, false);
            return factory.createXMLStreamReader(new java.io.ByteArrayInputStream(xml));
        } catch (javax.xml.stream.XMLStreamException e) {
            throw new IOException("error.csv.notXlsx", e);
        }
    }
}
