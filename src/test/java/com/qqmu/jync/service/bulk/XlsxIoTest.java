package com.qqmu.jync.service.bulk;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.zip.ZipEntry;
import java.util.zip.ZipOutputStream;

import org.junit.jupiter.api.Test;

/**
 * The reader meets workbooks this codebase never writes itself: Excel and WPS emit shared
 * strings, rich-text runs and — occasionally — cells out of column order. Every one of those
 * shapes must survive into the import row unchanged.
 */
class XlsxIoTest {

    @Test
    void richTextRunsAreConcatenatedNotOverwritten() throws Exception {
        List<List<String>> records = XlsxIO.read(new ByteArrayInputStream(sheetOnly(
                "<row r=\"1\"><c r=\"A1\" t=\"inlineStr\"><is><t>name</t></is></c></row>"
                        + "<row r=\"2\"><c r=\"A2\" t=\"inlineStr\"><is>"
                        + "<r><t>hello </t></r><r><t>world</t></r>"
                        + "</is></c></row>")));

        assertThat(records).hasSize(2);
        assertThat(records.get(1).get(0)).isEqualTo("hello world");
    }

    @Test
    void outOfOrderCellsLandInTheirOwnColumns() throws Exception {
        List<List<String>> records = XlsxIO.read(new ByteArrayInputStream(sheetOnly(
                "<row r=\"1\"><c r=\"A1\" t=\"inlineStr\"><is><t>name</t></is></c>"
                        + "<c r=\"B1\" t=\"inlineStr\"><is><t>kind</t></is></c></row>"
                        + "<row r=\"2\"><c r=\"B2\" t=\"inlineStr\"><is><t>JDBC</t></is></c>"
                        + "<c r=\"A2\" t=\"inlineStr\"><is><t>nightly</t></is></c></row>")));

        assertThat(records.get(1)).containsExactly("nightly", "JDBC");
    }

    @Test
    void sharedStringsAndBooleansRoundTrip() throws Exception {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        try (ZipOutputStream zip = new ZipOutputStream(out)) {
            zip.putNextEntry(new ZipEntry("xl/sharedStrings.xml"));
            zip.write(("<?xml version=\"1.0\"?><sst xmlns=\"x\"><si><t>name</t></si>"
                    + "<si><t>nightly</t></si></sst>").getBytes(StandardCharsets.UTF_8));
            zip.closeEntry();
            zip.putNextEntry(new ZipEntry("xl/worksheets/sheet1.xml"));
            zip.write(("<?xml version=\"1.0\"?><worksheet xmlns=\"x\"><sheetData>"
                    + "<row r=\"1\"><c r=\"A1\" t=\"s\"><v>0</v></c>"
                    + "<c r=\"B1\" t=\"b\"><v>1</v></c></row>"
                    + "<row r=\"2\"><c r=\"A2\" t=\"s\"><v>1</v></c>"
                    + "<c r=\"B2\" t=\"b\"><v>0</v></c></row>"
                    + "</sheetData></worksheet>").getBytes(StandardCharsets.UTF_8));
            zip.closeEntry();
        }

        List<List<String>> records =
                XlsxIO.read(new ByteArrayInputStream(out.toByteArray()));

        assertThat(records.get(1)).containsExactly("nightly", "FALSE");
    }

    private static byte[] sheetOnly(String sheetData) throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        try (ZipOutputStream zip = new ZipOutputStream(out)) {
            zip.putNextEntry(new ZipEntry("xl/worksheets/sheet1.xml"));
            zip.write(("<?xml version=\"1.0\"?><worksheet xmlns=\"x\"><sheetData>"
                    + sheetData + "</sheetData></worksheet>")
                    .getBytes(StandardCharsets.UTF_8));
            zip.closeEntry();
        }
        return out.toByteArray();
    }

    @Test
    void aMalformedSharedStringIndexBecomesTheFriendlyError() throws Exception {
        byte[] bad = sheetOnly(
                "<row r=\"1\"><c r=\"A1\" t=\"s\"><v>abc</v></c></row>");

        assertThatThrownBy(() -> XlsxIO.read(new ByteArrayInputStream(bad)))
                .isInstanceOf(IOException.class)
                .hasMessage("error.csv.notXlsx");
    }

    @Test
    void lowerCaseCellRefsStillResolveToTheirColumns() throws Exception {
        List<List<String>> records = XlsxIO.read(new ByteArrayInputStream(sheetOnly(
                "<row r=\"1\"><c r=\"a1\" t=\"inlineStr\"><is><t>name</t></is></c>"
                        + "<c r=\"b1\" t=\"inlineStr\"><is><t>kind</t></is></c></row>")));

        assertThat(records.get(0)).containsExactly("name", "kind");
    }

    @Test
    void aWorkbookWhoseOnlySheetIsNotNamedSheet1StillReads() throws Exception {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        try (ZipOutputStream zip = new ZipOutputStream(out)) {
            zip.putNextEntry(new ZipEntry("xl/worksheets/data.xml"));
            zip.write(("<?xml version=\"1.0\"?><worksheet xmlns=\"x\"><sheetData>"
                    + "<row r=\"1\"><c r=\"A1\" t=\"inlineStr\"><is><t>name</t></is></c></row>"
                    + "</sheetData></worksheet>").getBytes(StandardCharsets.UTF_8));
            zip.closeEntry();
        }

        List<List<String>> records =
                XlsxIO.read(new ByteArrayInputStream(out.toByteArray()));

        assertThat(records).containsExactly(List.of("name"));
    }

    @Test
    void aHostileHugeColumnRefIsRefusedInsteadOfPaddingMillionsOfBlanks() throws Exception {
        byte[] bad = sheetOnly(
                "<row r=\"1\"><c r=\"XFE1\" t=\"inlineStr\"><is><t>x</t></is></c></row>");

        assertThatThrownBy(() -> XlsxIO.read(new ByteArrayInputStream(bad)))
                .isInstanceOf(IOException.class)
                .hasMessage("error.csv.notXlsx");
    }
}
