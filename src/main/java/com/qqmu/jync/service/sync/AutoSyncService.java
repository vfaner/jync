package com.qqmu.jync.service.sync;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.function.Consumer;
import java.util.function.Predicate;

import org.springframework.stereotype.Service;

import com.qqmu.jync.dto.SyncConfig;
import com.qqmu.jync.model.ChangeType;
import com.qqmu.jync.model.ObjectType;
import com.qqmu.jync.model.Project;
import com.qqmu.jync.repository.ProjectRepository;

import lombok.extern.slf4j.Slf4j;
import tools.jackson.databind.ObjectMapper;

/**
 * Adds source tables that appear after the project's 「自动同步新增表」 switch was enabled.
 *
 * <p>The first cycle after enabling snapshots the current source table list; only tables seen
 * later are added, so flipping the switch on an existing project never sweeps in tables the
 * operator deliberately left unselected. Auto-added names are persisted into the project's
 * selection and the snapshot, so a restart (or the operator removing one by hand) does not
 * add the same table again.
 *
 * <p>This service only owns discovery/persistence. The polling engine then reads the enlarged
 * selection and gives each new table its normal first full load; log-CDC projects reconcile
 * through their consumer's per-table baseline path instead.
 */
@Slf4j
@Service
public class AutoSyncService {

    /** Safety valve: one bad migration must not enqueue hundreds of tables in a single cycle. */
    static final int MAX_PER_CYCLE = 20;

    private final ProjectRepository projects;
    private final ObjectMapper objectMapper;
    private final SyncStateWriter stateWriter;

    public AutoSyncService(ProjectRepository projects, ObjectMapper objectMapper,
                           SyncStateWriter stateWriter) {
        this.projects = projects;
        this.objectMapper = objectMapper;
        this.stateWriter = stateWriter;
    }

    /**
     * @return the source-spelling names added this call (empty when disabled, on the snapshot
     *     cycle, or when nothing new appeared)
     */
    public synchronized List<String> reconcile(Project project, SyncConfig config,
                                                List<String> sourceTables) {
        return reconcile(project, config, sourceTables, table -> true);
    }

    /**
     * @param eligible decides whether a newly seen table may be auto-added (for example, the
     *     CDC and polling paths require a primary key); rejected names are recorded in the
     *     ignored list with a log notice, while a predicate exception leaves the candidate
     *     to be retried on a later scan
     */
    public synchronized List<String> reconcile(Project project, SyncConfig config,
                                                List<String> sourceTables,
                                                Predicate<String> eligible) {
        if (!config.isAutoSyncNewTables() || sourceTables == null) {
            return List.of();
        }
        // A legacy "sync everything" project already picks new tables up by definition.
        if (!config.isObjectSelectionExplicit() && config.getTables().isEmpty()) {
            return List.of();
        }
        List<String> known = config.getAutoSyncKnownTables();
        if (known == null) {
            List<String> snapshot = new ArrayList<>(sourceTables);
            config.setAutoSyncKnownTables(new ArrayList<>(snapshot));
            persist(project, config, fresh -> fresh.setAutoSyncKnownTables(new ArrayList<>(snapshot)));
            log.info("Project '{}': auto-sync enabled; snapshotted {} existing source table(s)",
                    project.getName(), sourceTables.size());
            return List.of();
        }

        Set<String> knownUpper = upper(known);
        Set<String> selectedUpper = upper(config.getTables());
        if (config.getAutoSyncIgnoredTables() == null) {
            config.setAutoSyncIgnoredTables(new ArrayList<>());
        }
        Set<String> ignoredUpper = upper(config.getAutoSyncIgnoredTables());
        List<String> added = new ArrayList<>();
        List<String> rejected = new ArrayList<>();
        for (String table : sourceTables) {
            if (table == null || table.isBlank()) {
                continue;
            }
            String key = table.toUpperCase(Locale.ROOT);
            if (knownUpper.contains(key) || selectedUpper.contains(key)
                    || ignoredUpper.contains(key)) {
                continue;
            }
            boolean acceptable;
            try {
                acceptable = eligible.test(table);
            } catch (RuntimeException e) {
                // A metadata hiccup must not permanently blacklist a valid new table.
                log.warn("Project '{}': cannot check auto-sync candidate {}; retrying on a"
                                + " later scan: {}", project.getName(), table, e.toString());
                continue;
            }
            if (!acceptable) {
                // Permanent ineligibility (e.g. keyless table): remember the decision so
                // every later poll does not re-read its metadata and log the skip again.
                config.getAutoSyncIgnoredTables().add(table);
                ignoredUpper.add(key);
                rejected.add(table);
                continue;
            }
            if (added.size() >= MAX_PER_CYCLE) {
                log.warn("Project '{}': more than {} new source tables appeared in one cycle;"
                                + " the rest will be added on a later cycle",
                        project.getName(), MAX_PER_CYCLE);
                break;
            }
            added.add(table);
            knownUpper.add(key);
            selectedUpper.add(key);
        }
        if (added.isEmpty() && rejected.isEmpty()) {
            return List.of();
        }
        List<String> addedCopy = List.copyOf(added);
        List<String> rejectedCopy = List.copyOf(rejected);
        if (!added.isEmpty()) {
            config.getTables().addAll(added);
            known.addAll(added);
        }
        persist(project, config, fresh -> {
            if (!addedCopy.isEmpty()) {
                java.util.Set<String> tables = fresh.getTables() == null
                        ? new java.util.LinkedHashSet<>() : new java.util.LinkedHashSet<>(fresh.getTables());
                for (String table : addedCopy) {
                    addIfMissing(tables, table);
                }
                fresh.setTables(tables);
                List<String> knownTables = fresh.getAutoSyncKnownTables() == null
                        ? new ArrayList<>() : new ArrayList<>(fresh.getAutoSyncKnownTables());
                for (String table : addedCopy) {
                    addIfMissing(knownTables, table);
                }
                fresh.setAutoSyncKnownTables(knownTables);
            }
            if (!rejectedCopy.isEmpty()) {
                List<String> ignored = fresh.getAutoSyncIgnoredTables() == null
                        ? new ArrayList<>() : new ArrayList<>(fresh.getAutoSyncIgnoredTables());
                for (String table : rejectedCopy) {
                    addIfMissing(ignored, table);
                }
                fresh.setAutoSyncIgnoredTables(ignored);
            }
        });
        if (!added.isEmpty()) {
            String names = String.join(", ", added);
            log.info("Project '{}': auto-sync added {} new source table(s): {}",
                    project.getName(), added.size(), names);
            stateWriter.recordLog(project.getId(), ObjectType.PROJECT, project.getName(),
                    ChangeType.UPDATE, "auto-sync added " + added.size() + " new table(s): "
                            + names, true, 0L);
        }
        if (!rejected.isEmpty()) {
            String names = String.join(", ", rejected);
            log.info("Project '{}': auto-sync skipped {} new table(s) without a primary key"
                    + " (select manually if needed): {}", project.getName(), rejected.size(),
                    names);
            stateWriter.recordLog(project.getId(), ObjectType.PROJECT, project.getName(),
                    ChangeType.UPDATE, "auto-sync skipped " + rejected.size()
                            + " new table(s) without a primary key: " + names, true, 0L);
        }
        return added;
    }

    /** Undoes a batch whose baseline failed, so the next attempt sees the tables as new. */
    public synchronized void rollback(Project project, SyncConfig config, List<String> added) {
        if (added == null || added.isEmpty()) {
            return;
        }
        Set<String> upper = upper(added);
        config.getTables().removeIf(t -> t != null && upper.contains(t.toUpperCase(Locale.ROOT)));
        if (config.getAutoSyncKnownTables() != null) {
            config.getAutoSyncKnownTables().removeIf(t -> t != null
                    && upper.contains(t.toUpperCase(Locale.ROOT)));
        }
        persist(project, config, fresh -> {
            if (fresh.getTables() != null) {
                java.util.Set<String> freshTables = new java.util.LinkedHashSet<>(fresh.getTables());
                freshTables.removeIf(t -> t != null
                        && upper.contains(t.toUpperCase(Locale.ROOT)));
                fresh.setTables(freshTables);
            }
            if (fresh.getAutoSyncKnownTables() != null) {
                fresh.getAutoSyncKnownTables().removeIf(t -> t != null
                        && upper.contains(t.toUpperCase(Locale.ROOT)));
            }
        });
    }

    /** Records a candidate as permanently ignored (for example, a keyless table). */
    public synchronized void ignore(Project project, SyncConfig config, String table) {
        if (table == null || table.isBlank()) {
            return;
        }
        List<String> ignored = config.getAutoSyncIgnoredTables();
        if (ignored.stream().anyMatch(t -> t.equalsIgnoreCase(table))) {
            return;
        }
        ignored.add(table);
        persist(project, config, fresh -> {
            List<String> freshIgnored = fresh.getAutoSyncIgnoredTables() == null
                    ? new ArrayList<>() : new ArrayList<>(fresh.getAutoSyncIgnoredTables());
            addIfMissing(freshIgnored, table);
            fresh.setAutoSyncIgnoredTables(freshIgnored);
        });
    }

    /**
     * Persists only the auto-sync deltas into the freshest stored config, preserving fields
     * an operator may have saved while this sync cycle was running (column rules, mappings…).
     */
    private void persist(Project project, SyncConfig config, Consumer<SyncConfig> delta) {
        try {
            Long projectId = project.getId();
            // Bounded compare-and-set retry: merge the auto-sync delta into the freshest row
            // and only write when updated_at still matches what we read. A concurrent
            // operator save bumps updated_at and wins; we re-read and merge our delta again
            // instead of overwriting their edit with the pre-save snapshot.
            for (int attempt = 0; attempt < 3; attempt++) {
                Project fresh = projects.findById(projectId).orElse(null);
                if (fresh == null) {
                    // Not persisted (hand-built test or deleted row): keep the old in-memory
                    // save fallback without a CAS target.
                    delta.accept(config);
                    String json = objectMapper.writeValueAsString(config);
                    project.setSyncConfig(json);
                    projects.save(project);
                    return;
                }
                SyncConfig target = config;
                if (fresh != project && fresh.getSyncConfig() != null
                        && !fresh.getSyncConfig().isBlank()) {
                    try {
                        SyncConfig current = objectMapper.readValue(fresh.getSyncConfig(),
                                SyncConfig.class);
                        if (current != null) {
                            delta.accept(current);
                            target = current;
                        } else {
                            delta.accept(config);
                        }
                    } catch (RuntimeException e) {
                        delta.accept(config);
                    }
                } else {
                    delta.accept(config);
                }
                String json = objectMapper.writeValueAsString(target);
                java.time.Instant now = java.time.Instant.now();
                if (projects.compareAndSetSyncConfig(projectId, fresh.getUpdatedAt(), now,
                        json) > 0) {
                    project.setSyncConfig(json);
                    project.setUpdatedAt(now);
                    fresh.setSyncConfig(json);
                    fresh.setUpdatedAt(now);
                    return;
                }
            }
            log.warn("Project '{}': auto-sync table list could not be persisted after "
                    + "concurrent edits; it will be retried on the next cycle", project.getName());
        } catch (RuntimeException e) {
            // The in-memory config still carries the new names, so the current cycle uses
            // them; the next cycle retries the snapshot/write.
            log.warn("Project '{}': could not persist the auto-sync table list: {}",
                    project.getName(), e.getMessage());
        }
    }

    private static void addIfMissing(java.util.Collection<String> values, String name) {
        if (name == null) {
            return;
        }
        for (String value : values) {
            if (value != null && value.equalsIgnoreCase(name)) {
                return;
            }
        }
        values.add(name);
    }

    private static Set<String> upper(Collection<String> names) {
        Set<String> out = new HashSet<>();
        if (names != null) {
            for (String name : names) {
                if (name != null) {
                    out.add(name.toUpperCase(Locale.ROOT));
                }
            }
        }
        return out;
    }
}
