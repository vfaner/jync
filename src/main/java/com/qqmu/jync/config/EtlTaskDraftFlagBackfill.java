package com.qqmu.jync.config;

import java.io.Reader;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;

import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.jdbc.core.ConnectionCallback;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;

import lombok.extern.slf4j.Slf4j;

/**
 * Fills {@code etl_task.draft_flag} on rows written before the column existed.
 *
 * <p>{@code ddl-auto: update} adds the column nullable, so every legacy row reads back as
 * null. The list/batch projections rely on the persisted flag to avoid casting the SQL LOB
 * on every 2.5-second poll; this one-time, idempotent backfill reads each remaining row's
 * extraction (streaming the CLOB only to look for the first non-whitespace character) and
 * writes the same verdict {@code EtlTask#isDraft()} computes. A failure is logged, not
 * rethrown: the application still computes drafts from the entity when editing/prechecking.
 */
@Component
@Slf4j
public class EtlTaskDraftFlagBackfill implements ApplicationRunner {

    private final JdbcTemplate jdbcTemplate;

    public EtlTaskDraftFlagBackfill(JdbcTemplate jdbcTemplate) {
        this.jdbcTemplate = jdbcTemplate;
    }

    @Override
    public void run(ApplicationArguments args) {
        try {
            Integer updated = jdbcTemplate.execute((ConnectionCallback<Integer>) connection -> {
                boolean autoCommit = connection.getAutoCommit();
                if (!autoCommit) {
                    connection.setAutoCommit(true);
                }
                try {
                    return backfill(connection);
                } finally {
                    if (!autoCommit) {
                        connection.setAutoCommit(false);
                    }
                }
            });
            if (updated != null && updated > 0) {
                log.info("Backfilled etl_task.draft_flag on {} legacy task row(s)", updated);
            }
        } catch (RuntimeException e) {
            log.warn("Could not backfill etl_task.draft_flag; legacy rows still use computed "
                    + "draft state on edit/precheck: {}", e.getMessage());
        }
    }

    private int backfill(Connection connection) throws SQLException {
        List<Long> draftIds = new ArrayList<>();
        List<Long> completeIds = new ArrayList<>();
        try (PreparedStatement select = connection.prepareStatement(
                "SELECT id, target_table, source_collection, source_sql FROM etl_task "
                        + "WHERE draft_flag IS NULL");
             ResultSet rs = select.executeQuery()) {
            while (rs.next()) {
                long id = rs.getLong(1);
                String targetTable = rs.getString(2);
                String collection = rs.getString(3);
                boolean draft = isBlank(targetTable)
                        || (isBlank(collection) && !hasNonWhitespace(rs, 4));
                (draft ? draftIds : completeIds).add(id);
            }
        }
        int changed = updateFlag(connection, draftIds, true);
        changed += updateFlag(connection, completeIds, false);
        return changed;
    }

    private int updateFlag(Connection connection, List<Long> ids, boolean draft)
            throws SQLException {
        if (ids.isEmpty()) {
            return 0;
        }
        int changed = 0;
        try (PreparedStatement update = connection.prepareStatement(
                "UPDATE etl_task SET draft_flag = ? WHERE id = ? AND draft_flag IS NULL")) {
            for (int from = 0; from < ids.size(); from += 500) {
                int to = Math.min(ids.size(), from + 500);
                for (int i = from; i < to; i++) {
                    update.setBoolean(1, draft);
                    update.setLong(2, ids.get(i));
                    update.addBatch();
                }
                int[] counts = update.executeBatch();
                for (int count : counts) {
                    if (count > 0) {
                        changed += count;
                    }
                }
            }
        }
        return changed;
    }

    private static boolean hasNonWhitespace(ResultSet rs, int column)
            throws SQLException {
        try (Reader reader = rs.getCharacterStream(column)) {
            if (reader == null) {
                return false;
            }
            char[] buffer = new char[512];
            int read;
            while ((read = reader.read(buffer)) >= 0) {
                for (int i = 0; i < read; i++) {
                    if (!Character.isWhitespace(buffer[i])) {
                        return true;
                    }
                }
            }
            return false;
        } catch (java.io.IOException e) {
            throw new SQLException("Could not read etl_task.source_sql for draft backfill", e);
        }
    }

    private static boolean isBlank(String value) {
        return value == null || value.isBlank();
    }
}
