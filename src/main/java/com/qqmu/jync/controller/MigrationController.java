package com.qqmu.jync.controller;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;

import jakarta.servlet.http.HttpServletRequest;

import org.springframework.stereotype.Controller;
import org.springframework.ui.Model;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.ModelAttribute;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.servlet.mvc.support.RedirectAttributes;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.node.ObjectNode;
import com.qqmu.jync.service.auth.AccessGuard;
import com.qqmu.jync.service.auth.Ownership;
import com.qqmu.jync.dto.MigrationTaskForm;
import com.qqmu.jync.model.MigrationConnection;
import com.qqmu.jync.model.MigrationRunTrigger;
import com.qqmu.jync.model.MigrationRun;
import com.qqmu.jync.model.MigrationTask;
import com.qqmu.jync.model.MigrationType;
import com.qqmu.jync.repository.MigrationRunRepository;
import com.qqmu.jync.service.migration.MigrationConnectionService;
import com.qqmu.jync.service.migration.MigrationPrecheckResult;
import com.qqmu.jync.service.migration.MigrationTaskService;
import com.qqmu.jync.service.migration.MigrationTypeHandler;
import com.qqmu.jync.service.migration.MigrationRunStore;
import com.qqmu.jync.service.migration.MigrationTypeRegistry;

/**
 * Server-rendered pages for dedicated migrations.
 *
 * <p>Listing and detail pages are readable by every signed-in user, like the ETL pages. The
 * forms are admin-only through {@code ADMIN_ONLY_GET}, and every action is a POST, which the
 * blanket rule already restricts to administrators. A viewer therefore never sees a control
 * whose submission would be refused.
 */
@Controller
@RequestMapping("/migrations")
public class MigrationController {

    private static final ObjectMapper JSON = new ObjectMapper();

    private final MigrationTaskService taskService;
    private final MigrationConnectionService connectionService;
    private final MigrationTypeRegistry registry;
    private final MigrationRunRepository runRepository;
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private MigrationRunStore runStore;

    public MigrationController(MigrationTaskService taskService,
                               MigrationConnectionService connectionService,
                               MigrationTypeRegistry registry,
                               MigrationRunRepository runRepository) {
        this.taskService = taskService;
        this.connectionService = connectionService;
        this.registry = registry;
        this.runRepository = runRepository;
    }

    @GetMapping
    public String home(Model model) {
        List<TypeCard> cards = new ArrayList<>();
        for (MigrationType type : MigrationType.values()) {
            boolean available = type.available() && registry.isRegistered(type);
            long taskCount = available ? taskService.countByType(type) : 0;
            cards.add(new TypeCard(type, available, taskCount));
        }
        model.addAttribute("cards", cards);
        return "migration-home";
    }

    @GetMapping("/{type}")
    public String list(@PathVariable String type, Model model, RedirectAttributes flash) {
        MigrationType resolved = resolve(type, flash);
        if (resolved == null) {
            return "redirect:/migrations";
        }
        if (!isAvailable(resolved)) {
            flash.addFlashAttribute("error", "error.migration.type.unknown");
            return "redirect:/migrations";
        }
        List<MigrationTask> tasks = taskService.findByType(resolved);
        // One batched lease read for the whole list (isRunning per row would issue one
        // SELECT per task on every page load).
        java.util.Set<Long> live = taskService.runningIds(
                tasks.stream().map(MigrationTask::getId).toList());
        Map<Long, Boolean> running = new HashMap<>();
        for (MigrationTask task : tasks) {
            running.put(task.getId(), live.contains(task.getId()));
        }
        model.addAttribute("type", resolved);
        model.addAttribute("tasks", tasks);
        model.addAttribute("running", running);
        model.addAttribute("connectionNames", connectionNames());
        return "migration-list";
    }

    @GetMapping("/{type}/new")
    public String createForm(@PathVariable String type, Model model, RedirectAttributes flash) {
        MigrationType resolved = resolve(type, flash);
        if (resolved == null) {
            return "redirect:/migrations";
        }
        MigrationTypeHandler handler = handlerOrRedirect(resolved, flash);
        if (handler == null) {
            return "redirect:/migrations";
        }
        MigrationTaskForm form = new MigrationTaskForm();
        form.setType(resolved);
        model.addAttribute("task", form);
        addFormOptions(model, resolved, handler, handler.defaultOptions());
        return "migration-form";
    }

    @GetMapping("/{type}/{id}/edit")
    public String editForm(@PathVariable String type, @PathVariable Long id, Model model,
                           RedirectAttributes flash) {
        MigrationType resolved = resolve(type, flash);
        if (resolved == null) {
            return "redirect:/migrations";
        }
        MigrationTypeHandler handler = handlerOrRedirect(resolved, flash);
        if (handler == null) {
            return "redirect:/migrations";
        }
        MigrationTask task = taskService.findById(id).orElse(null);
        if (task == null || task.getType() != resolved) {
            flash.addFlashAttribute("error", "error.migration.not.found");
            return "redirect:/migrations/" + type;
        }
        AccessGuard.current().requireEditable(task.getOwnerUsername());
        model.addAttribute("task", formFor(task));
        addFormOptions(model, resolved, handler, storedOptions(task, handler),
                task.getOwnerUsername());
        return "migration-form";
    }

    /*
     * The path segment is name {@code typeKey}, not {@code type}: Spring MVC merges URI
     * template variables into @ModelAttribute binding, so a {type} segment would be bound to
     * MigrationTaskForm.type as the enum-key string and fail conversion with a 400.
     */
    @PostMapping("/{typeKey}/save")
    public String save(@PathVariable String typeKey,
                       @ModelAttribute("task") MigrationTaskForm form,
                       HttpServletRequest request,
                       Model model, RedirectAttributes flash) {
        MigrationType resolved = resolve(typeKey, flash);
        if (resolved == null) {
            return "redirect:/migrations";
        }
        form.setType(resolved);
        ObjectNode submitted = formOptions(request);
        try {
            MigrationTask saved = taskService.save(form, submitted, AccessGuard.current());
            flash.addFlashAttribute("message", "msg.migration.saved");
            return "redirect:/migrations/" + typeKey + "/" + saved.getId();
        } catch (IllegalArgumentException | IllegalStateException e) {
            model.addAttribute("error", e.getMessage());
            MigrationTypeHandler handler = registry.find(resolved).orElse(null);
            addFormOptions(model, resolved, handler, displayOptions(handler, submitted),
                    storedOwner(form));
            return "migration-form";
        }
    }

    @PostMapping("/{typeKey}/precheck")
    public String precheck(@PathVariable String typeKey,
                           @ModelAttribute("task") MigrationTaskForm form,
                           HttpServletRequest request,
                           Model model, RedirectAttributes flash) {
        MigrationType resolved = resolve(typeKey, flash);
        if (resolved == null) {
            return "redirect:/migrations";
        }
        MigrationTypeHandler handler = handlerOrRedirect(resolved, flash);
        if (handler == null) {
            return "redirect:/migrations";
        }
        form.setType(resolved);
        ObjectNode submitted = formOptions(request);
        JsonNode options = displayOptions(handler, submitted);
        try {
            MigrationConnection source = connection(form.getSourceConnectionId(),
                    "error.migration.source.missing");
            MigrationConnection target = connection(form.getTargetConnectionId(),
                    "error.migration.target.missing");
            // The rehearsal dials both stored endpoints and creates a throwaway index on the
            // target, so it obeys the same reference rule as saving a task.
            AccessGuard actor = AccessGuard.current();
            Ownership.requireReferenceable(source.getOwnerUsername(), source.getName(), actor);
            Ownership.requireReferenceable(target.getOwnerUsername(), target.getName(), actor);
            MigrationPrecheckResult result = handler.precheck(
                    transientTask(form, resolved), options, source, target);
            model.addAttribute("precheck", result);
        } catch (IllegalArgumentException | IllegalStateException e) {
            model.addAttribute("error", e.getMessage());
        }
        addFormOptions(model, resolved, handler, options, storedOwner(form));
        return "migration-form";
    }

    @GetMapping("/{type}/{id}")
    public String detail(@PathVariable String type, @PathVariable Long id, Model model,
                         RedirectAttributes flash) {
        MigrationType resolved = resolve(type, flash);
        if (resolved == null) {
            return "redirect:/migrations";
        }
        if (!isAvailable(resolved)) {
            flash.addFlashAttribute("error", "error.migration.type.unknown");
            return "redirect:/migrations";
        }
        MigrationTask task = taskService.findById(id).orElse(null);
        if (task == null || task.getType() != resolved) {
            flash.addFlashAttribute("error", "error.migration.not.found");
            return "redirect:/migrations/" + type;
        }
        model.addAttribute("type", resolved);
        model.addAttribute("task", task);
        model.addAttribute("running", taskService.isRunning(id));
        model.addAttribute("connectionNames", connectionNames());
        model.addAttribute("runs", runRepository
                .findTop50ByMigrationTaskIdOrderByStartedAtDesc(id));
        return "migration-detail";
    }

    @GetMapping("/{type}/{id}/runs/{runId}")
    public String runDetail(@PathVariable String type, @PathVariable Long id,
                            @PathVariable Long runId, Model model,
                            RedirectAttributes flash) {
        MigrationType resolved = resolve(type, flash);
        if (resolved == null) {
            return "redirect:/migrations";
        }
        MigrationTask task = taskService.findById(id).orElse(null);
        if (task == null || task.getType() != resolved) {
            flash.addFlashAttribute("error", "error.migration.not.found");
            return "redirect:/migrations/" + type;
        }
        MigrationRun run = runRepository.findById(runId).orElse(null);
        if (run == null || !id.equals(run.getMigrationTaskId())) {
            flash.addFlashAttribute("error", "error.migration.run.notFound");
            return "redirect:/migrations/" + type + "/" + id;
        }
        model.addAttribute("type", resolved);
        model.addAttribute("task", task);
        model.addAttribute("run", run);
        model.addAttribute("indices", runStore == null
                ? java.util.List.of() : runStore.indices(runId));
        return "migration-run-detail";
    }

    @PostMapping("/{type}/{id}/run")
    public String run(@PathVariable String type, @PathVariable Long id,
                      RedirectAttributes flash) {
        MigrationType resolved = resolve(type, flash);
        if (resolved == null) {
            return "redirect:/migrations";
        }
        if (taskForType(resolved, id, flash) == null) {
            return "redirect:/migrations/" + type;
        }
        // submit() has no actor of its own: the caller must qualify before it runs.
        taskService.requireEditable(id, AccessGuard.current());
        try {
            if (taskService.submit(id, MigrationRunTrigger.MANUAL)) {
                flash.addFlashAttribute("message", "msg.migration.started");
            } else {
                flash.addFlashAttribute("error", "error.migration.running");
            }
        } catch (IllegalArgumentException | IllegalStateException e) {
            flash.addFlashAttribute("error", e.getMessage());
        }
        return "redirect:/migrations/" + type + "/" + id;
    }

    @PostMapping("/{type}/{id}/cancel")
    public String cancel(@PathVariable String type, @PathVariable Long id,
                         RedirectAttributes flash) {
        MigrationType resolved = resolve(type, flash);
        if (resolved == null) {
            return "redirect:/migrations";
        }
        if (taskForType(resolved, id, flash) == null) {
            return "redirect:/migrations/" + type;
        }
        if (taskService.cancel(id, AccessGuard.current())) {
            flash.addFlashAttribute("message", "msg.migration.cancelling");
        } else {
            flash.addFlashAttribute("error", "error.migration.not.running");
        }
        return "redirect:/migrations/" + type + "/" + id;
    }

    @PostMapping("/{type}/{id}/enable")
    public String enable(@PathVariable String type, @PathVariable Long id,
                         RedirectAttributes flash) {
        return changeEnabled(type, id, true, flash);
    }

    @PostMapping("/{type}/{id}/disable")
    public String disable(@PathVariable String type, @PathVariable Long id,
                          RedirectAttributes flash) {
        return changeEnabled(type, id, false, flash);
    }

    @PostMapping("/{type}/{id}/delete")
    public String delete(@PathVariable String type, @PathVariable Long id,
                         RedirectAttributes flash) {
        MigrationType resolved = resolve(type, flash);
        if (resolved == null) {
            return "redirect:/migrations";
        }
        if (taskForType(resolved, id, flash) == null) {
            return "redirect:/migrations/" + type;
        }
        try {
            taskService.delete(id, AccessGuard.current());
            flash.addFlashAttribute("message", "msg.migration.deleted");
        } catch (IllegalArgumentException | IllegalStateException e) {
            flash.addFlashAttribute("error", e.getMessage());
        }
        return "redirect:/migrations/" + type;
    }

    private String changeEnabled(String type, Long id, boolean enabled,
                                 RedirectAttributes flash) {
        MigrationType resolved = resolve(type, flash);
        if (resolved == null) {
            return "redirect:/migrations";
        }
        if (taskForType(resolved, id, flash) == null) {
            return "redirect:/migrations/" + type;
        }
        try {
            taskService.setEnabled(id, enabled, AccessGuard.current());
            flash.addFlashAttribute("message",
                    enabled ? "msg.migration.enabled" : "msg.migration.disabled");
        } catch (IllegalArgumentException | IllegalStateException e) {
            flash.addFlashAttribute("error", e.getMessage());
        }
        return "redirect:/migrations/" + type + "/" + id;
    }

    /**
     * A write action carries the type in its URL; the task must actually belong there. Loading it
     * first keeps a stale link or a hand-edited type segment from running, cancelling, toggling
     * or deleting another type's task — and from writing a run row for an id that no longer
     * exists.
     */
    private MigrationTask taskForType(MigrationType type, Long id, RedirectAttributes flash) {
        MigrationTask task = taskService.findById(id).orElse(null);
        if (task == null || task.getType() != type) {
            flash.addFlashAttribute("error", "error.migration.not.found");
            return null;
        }
        return task;
    }

    private void addFormOptions(Model model, MigrationType type, MigrationTypeHandler handler,
                                JsonNode options) {
        addFormOptions(model, type, handler, options, null);
    }

    /**
     * @param resourceOwner the owner of the task being edited, or null for a new task — a new
     *                      task belongs to the caller, so its selectors list the caller's
     *                      connections; an edit keeps the stored owner's scope
     */
    private void addFormOptions(Model model, MigrationType type, MigrationTypeHandler handler,
                                JsonNode options, String resourceOwner) {
        List<MigrationConnection> all = connectionService.findAll();
        List<MigrationConnection> sources = new ArrayList<>();
        List<MigrationConnection> targets = new ArrayList<>();
        String scope = optionScope(resourceOwner, AccessGuard.current());
        for (MigrationConnection connection : all) {
            if (scope != null && !scope.equals(connection.getOwnerUsername())) {
                continue;
            }
            if (handler != null && handler.sourceKinds().contains(connection.getKind())) {
                sources.add(connection);
            }
            if (handler != null && handler.targetKinds().contains(connection.getKind())) {
                targets.add(connection);
            }
        }
        // The saved picks are appended even when they fall outside the scope: the selector
        // must render the stored reference instead of silently offering another one.
        MigrationTaskForm form = (MigrationTaskForm) model.getAttribute("task");
        if (form != null) {
            appendSelected(all, sources, form.getSourceConnectionId());
            appendSelected(all, targets, form.getTargetConnectionId());
        }
        model.addAttribute("type", type);
        model.addAttribute("handler", handler);
        model.addAttribute("options", options == null ? JSON.createObjectNode() : options);
        model.addAttribute("sourceConnections", sources);
        model.addAttribute("targetConnections", targets);
    }

    /** The stored task's owner for a form that only carries its id, or null for a new task. */
    private String storedOwner(MigrationTaskForm form) {
        if (form == null || form.getId() == null) {
            return null;
        }
        return taskService.findById(form.getId())
                .map(MigrationTask::getOwnerUsername)
                .orElse(null);
    }

    private static void appendSelected(List<MigrationConnection> all,
                                       List<MigrationConnection> options, Long selectedId) {
        if (selectedId == null || options.stream().anyMatch(c -> selectedId.equals(c.getId()))) {
            return;
        }
        all.stream().filter(c -> selectedId.equals(c.getId())).findFirst().ifPresent(options::add);
    }

    /**
     * The connection scope for a form: the owner of the task being edited, otherwise the
     * caller. An administrator gets everything only when neither applies.
     */
    private static String optionScope(String resourceOwner, AccessGuard access) {
        if (resourceOwner != null) {
            return resourceOwner;
        }
        return access.isAdmin() ? null : access.username();
    }

    private Map<Long, String> connectionNames() {
        Map<Long, String> names = new HashMap<>();
        for (MigrationConnection connection : connectionService.findAll()) {
            names.put(connection.getId(), connection.getName());
        }
        return names;
    }

    private MigrationConnection connection(Long id, String errorKey) {
        if (id == null) {
            throw new IllegalArgumentException(errorKey);
        }
        return connectionService.findById(id)
                .orElseThrow(() -> new IllegalArgumentException(errorKey));
    }

    private static MigrationTask transientTask(MigrationTaskForm form, MigrationType type) {
        MigrationTask task = new MigrationTask();
        task.setId(form.getId());
        task.setName(form.getName());
        task.setDescription(form.getDescription());
        task.setType(type);
        task.setSourceConnectionId(form.getSourceConnectionId());
        task.setTargetConnectionId(form.getTargetConnectionId());
        task.setCronExpression(form.getCronExpression());
        task.setEnabled(form.isEnabled());
        task.setTimeoutSeconds(form.getTimeoutSeconds());
        return task;
    }

    private static MigrationTaskForm formFor(MigrationTask task) {
        MigrationTaskForm form = new MigrationTaskForm();
        form.setId(task.getId());
        form.setName(task.getName());
        form.setDescription(task.getDescription());
        form.setType(task.getType());
        form.setSourceConnectionId(task.getSourceConnectionId());
        form.setTargetConnectionId(task.getTargetConnectionId());
        form.setCronExpression(task.getCronExpression());
        form.setEnabled(Boolean.TRUE.equals(task.getEnabled()));
        form.setTimeoutSeconds(task.getTimeoutSeconds());
        return form;
    }

    /**
     * Options a form re-renders. Starts from the handler's defaults so a partially stored
     * blob (or one written by an older release) still renders every field, then overlays the
     * values the user actually submitted. No validation happens here: a rejected save must
     * show exactly what was typed.
     */
    private static ObjectNode displayOptions(MigrationTypeHandler handler, ObjectNode submitted) {
        ObjectNode display = handler == null
                ? JSON.createObjectNode()
                : copyObject(handler.defaultOptions());
        if (submitted != null) {
            Iterator<Map.Entry<String, JsonNode>> fields = submitted.properties().iterator();
            while (fields.hasNext()) {
                Map.Entry<String, JsonNode> entry = fields.next();
                String key = entry.getKey();
                if (key.startsWith("opt.")) {
                    key = key.substring("opt.".length());
                }
                display.set(key, entry.getValue());
            }
        }
        return display;
    }

    private static JsonNode storedOptions(MigrationTask task, MigrationTypeHandler handler) {
        ObjectNode stored = copyObject(handler.defaultOptions());
        if (task.getOptionsJson() == null || task.getOptionsJson().isBlank()) {
            return stored;
        }
        try {
            JsonNode parsed = JSON.readTree(task.getOptionsJson());
            if (parsed != null && parsed.isObject()) {
                stored.setAll((ObjectNode) parsed);
            }
        } catch (tools.jackson.core.JacksonException ignored) {
            // A corrupt blob still renders the form with defaults; saving overwrites it.
        }
        return stored;
    }

    private static ObjectNode copyObject(JsonNode node) {
        return node instanceof ObjectNode ? ((ObjectNode) node).deepCopy()
                : JSON.createObjectNode();
    }

    /**
     * Collects the type-specific {@code opt.*} parameters. A checkbox precedes its same-named
     * hidden input, so the first value wins: checked yields both "true" and "false", unchecked
     * yields only "false".
     */
    private static ObjectNode formOptions(HttpServletRequest request) {
        ObjectNode node = JSON.createObjectNode();
        for (Map.Entry<String, String[]> entry : request.getParameterMap().entrySet()) {
            String key = entry.getKey();
            if (!key.startsWith("opt.")) {
                continue;
            }
            String[] values = entry.getValue();
            if (values == null || values.length == 0) {
                continue;
            }
            node.put(key, values[0]);
        }
        return node;
    }

    private boolean isAvailable(MigrationType type) {
        return type.available() && registry.isRegistered(type);
    }

    private MigrationTypeHandler handlerOrRedirect(MigrationType type, RedirectAttributes flash) {
        if (!isAvailable(type)) {
            flash.addFlashAttribute("error", "error.migration.type.unknown");
            return null;
        }
        MigrationTypeHandler handler = registry.find(type).orElse(null);
        if (handler == null) {
            flash.addFlashAttribute("error", "error.migration.type.unknown");
        }
        return handler;
    }

    private static MigrationType resolve(String key, RedirectAttributes flash) {
        try {
            return MigrationType.fromKey(key);
        } catch (IllegalArgumentException e) {
            flash.addFlashAttribute("error", "error.migration.type.unknown");
            return null;
        }
    }

    /** One card on the landing page; unavailable types keep their place without a handler. */
    public record TypeCard(MigrationType type, boolean available, long taskCount) {
    }
}
