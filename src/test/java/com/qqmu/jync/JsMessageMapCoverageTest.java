package com.qqmu.jync;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * Every message key that can reach the browser is resolvable by the browser.
 *
 * <p>JSON endpoints answer with an i18n <em>key</em>, not text: {@code app.js} runs it through
 * {@code t()}, which looks the key up in {@code window.JyncMessages} and — when it is absent —
 * falls back to returning the key itself. Nothing renders {@code ??key??}, so the leak is silent
 * until a user reports "it showed an English error": the reset button refused with
 * {@code error.project.sync.in.progress} because that key was in the bundles but not in the map.
 *
 * <p>Three checks, each aimed at one way the map drifts:
 * <ol>
 *   <li>a reference in the map that neither bundle defines (the page renders {@code ??key??}),
 *   <li>a key a REST controller returns that was never added to the map,
 *   <li>a refusal the project-control buttons can receive that was never added to the map.
 * </ol>
 */
class JsMessageMapCoverageTest {

    /** The dictionary template served as /js/messages.js (no longer inline in layout). */
    private static final Path LAYOUT = Path.of("src/main/resources/templates/js/messages.html");

    /*
     * UpgradeApiController is here for the two keys its ok() bodies carry. Its refusals are
     * not: UpgradeService resolves them with their arguments before throwing
     * (text("error.upgrade.alreadyLatest", current)), so the 409 body already holds a finished
     * sentence and app.js's t() passes it through untouched.
     */
    private static final List<Path> JSON_CONTROLLERS = List.of(
            Path.of("src/main/java/com/qqmu/jync/controller/api/ProjectApiController.java"),
            Path.of("src/main/java/com/qqmu/jync/controller/CdcApiController.java"),
            Path.of("src/main/java/com/qqmu/jync/controller/api/RedisRebuildApiController.java"),
            Path.of("src/main/java/com/qqmu/jync/controller/api/UpgradeApiController.java"),
            Path.of("src/main/java/com/qqmu/jync/controller/api/TableMaintenanceApiController.java"),
            Path.of("src/main/java/com/qqmu/jync/controller/api/DatabaseApiController.java"));

    /**
     * Refusals reachable from the buttons backed by the two controllers above.
     *
     * <p>Curated rather than scraped: {@code ProjectService} also throws keys that only ever
     * render server-side (a redirect flash, a validation page), and dragging those into the map
     * would grow every page for nothing. The cost is that a new refusal must be listed here —
     * which is the point: someone has to decide it can reach a toast.
     */
    private static final List<String> CONTROL_REFUSALS = List.of(
            "error.project.not.found",
            "error.project.stop.before.reset",
            "error.project.sync.in.progress",
            "error.project.lock.not.held",
            "error.project.cdc.use.rebaseline",
            "error.project.cdc.reset.use.rebaseline",
            "error.project.cdc.not.cdc",
            "error.project.no.objects",
            "error.project.no.options",
            "error.project.cursor.priority.cdc",
            "error.project.cursor.priority.too.many",
            "error.project.cursor.priority.invalid",
            "error.project.stop.before.config",
            "error.project.stillStopping",
            "cdc.rebaseline.not.holder",
            "error.project.redis.rebuild.mustStop",
            "error.project.redis.rebuild.notRedis",
            "error.project.redis.rebuild.sweepRequired",
            // start: a stale page or a direct API call still reaches these. The settings page
            // localizes its own refusals server-side, but the start toast does not.
            "error.project.redis.target.required",
            "error.project.redis.cdcOnly",
            "error.project.redis.projection.rebuildRequired",
            "error.project.redis.prefixConflict",
            "error.project.redis.prefixGlob",
            "error.redis.target.not.found",
            "error.table.reload.failed",
            "error.table.reload.busy",
            "error.table.reload.stopFirst",
            "error.table.reload.jdbcOnly",
            "error.table.reload.fanout",
            "error.table.reload.noData",
            "error.table.reload.notSelected",
            "error.table.reload.tableRequired",
            "error.table.reload.config",
            "error.unexpected");

    /**
     * The TLS certificate fields' upload button answers failures with a toast. Those keys come
     * back in the stage endpoint's JSON, not in a rendered page, so neither the bundle-parity
     * check nor the controller scan below would notice them missing from the map — the toast
     * would just show {@code error.tls.fileTooLarge} verbatim.
     */
    private static final List<String> TLS_STAGE_REFUSALS = List.of(
            "error.tls.fileRequired",
            "error.tls.fileTooLarge",
            "error.tls.pathInvalid",
            "error.tls.saveFailed",
            "error.tls.configControlled");

    @Test
    @DisplayName("every key the map references exists in both bundles")
    void mapReferencesExistInBothBundles() throws Exception {
        Set<String> refs = referencedKeys();
        assertThat(refs).isNotEmpty();

        Set<String> en = I18nBundleParityTest.keysOf("i18n/messages.properties");
        Set<String> zh = I18nBundleParityTest.keysOf("i18n/messages_zh_CN.properties");

        assertThat(missing(refs, en))
                .as("layout.html references these keys but messages.properties has no value")
                .isEmpty();
        assertThat(missing(refs, zh))
                .as("layout.html references these keys but messages_zh_CN.properties has no value")
                .isEmpty();
    }

    @Test
    @DisplayName("every key the JSON controllers return is in the browser map")
    void controllerKeysAreInTheMap() throws Exception {
        Set<String> map = mapKeys();

        Set<String> returned = new TreeSet<>();
        for (Path controller : JSON_CONTROLLERS) {
            String source = Files.readString(controller, StandardCharsets.UTF_8);
            Matcher m = Pattern.compile("\"((?:msg|error|warn|cdc)\\.[A-Za-z0-9_.]+)\"")
                    .matcher(source);
            while (m.find()) {
                returned.add(m.group(1));
            }
        }

        assertThat(returned).as("sanity: the controllers do return literal keys").isNotEmpty();
        assertThat(missing(returned, map))
                .as("these keys reach app.js's t() and would be shown as the raw key")
                .isEmpty();
    }

    @Test
    @DisplayName("every refusal the project buttons can show is in the browser map")
    void controlRefusalsAreInTheMap() throws Exception {
        assertThat(missing(new TreeSet<>(CONTROL_REFUSALS), mapKeys()))
                .as("the button shows the raw key instead of this sentence")
                .isEmpty();
    }

    /**
     * 助手确认卡点击后用 {@code t(body.message)} 渲染结果，服务端的 messageKey 全部来自
     * SupportActionService 的返回分支（异常 key 是服务方法动态抛的，控制器扫描看不见）。
     * 漏一个，卡片上直接显示 error.migration.running 这样的键——正是迁移模块修过的老问题。
     */
    private static final List<String> SUPPORT_ACTION_RESULT_KEYS = List.of(
            "support.action.done",
            "support.action.expired",
            "support.action.failed",
            "error.accessDenied",
            "cdc.rebaseline.not.holder",
            "error.cdc.rebaseline.restartFailed",
            "error.etl.running",
            "error.etl.notRunning",
            "error.migration.running",
            "error.migration.not.running");

    @Test
    @DisplayName("every confirmation-card outcome key is in the browser map")
    void supportActionResultKeysAreInTheMap() throws Exception {
        assertThat(missing(new TreeSet<>(SUPPORT_ACTION_RESULT_KEYS), mapKeys()))
                .as("the confirmation card shows the raw key instead of this sentence")
                .isEmpty();
    }

    @Test
    @DisplayName("every refusal the TLS upload button can show is in the browser map")
    void tlsStageRefusalsAreInTheMap() throws Exception {
        assertThat(missing(new TreeSet<>(TLS_STAGE_REFUSALS), mapKeys()))
                .as("the TLS upload toast shows the raw key instead of this sentence")
                .isEmpty();
    }

    /**
     * app.js renders many labels through {@code t('literal')} at runtime (pager ranges,
     * date-picker arrows, row-count badges). The checks above only see keys that arrive in
     * JSON bodies or appear in the curated lists, so a literal that never reached the map
     * silently renders itself: the row-count dialog shipped {@code rowcount.pageRange} as
     * visible text that way.
     */
    @Test
    @DisplayName("every literal key the app scripts pass to t() is in the browser map")
    void appJsLiteralKeysAreInTheMap() throws Exception {
        // app.js is split per domain; t() literals live in whichever file renders the label,
        // so every app*.js must be scanned, not just the core file.
        StringBuilder source = new StringBuilder();
        try (var paths = Files.list(Path.of("src/main/resources/static/js"))) {
            for (Path js : paths.filter(p -> p.getFileName().toString().startsWith("app"))
                    .sorted().toList()) {
                source.append(Files.readString(js, StandardCharsets.UTF_8)).append('\n');
            }
        }
        // A lower-case first segment plus at least one dot is the message-key shape. DOM and
        // selector literals ("td", ".field", "Content-Type") cannot match it.
        Matcher m = Pattern.compile("\\bt\\('([a-z][A-Za-z0-9_]*(?:\\.[A-Za-z0-9_\\-]+)+)'\\)")
                .matcher(source);
        Set<String> used = new TreeSet<>();
        while (m.find()) {
            used.add(m.group(1));
        }
        assertThat(used).as("sanity: the app scripts do call t() with literal keys")
                .isNotEmpty();
        assertThat(missing(used, mapKeys()))
                .as("t() falls back to the raw key, which is what the user then sees")
                .isEmpty();
    }

    /**
     * Probe labels are resolved with a key <em>built at runtime</em>: {@code t('cdc.check.' +
     * check.name)} in app.js. The checks above only see literal keys, so a probe check whose
     * label never reached the map is invisible to them and lands on the connection page's test
     * panel as the raw key. That is how YashanDB's YStream checks shipped: every line of a
     * 崖山 source test read "cdc.check.YSTREAM_SOURCE — …" instead of its sentence.
     */
    /**
     * The precheck modal resolves each row's label with {@code t(check.messageKey)}. Those keys
     * are literals in a service, not in a controller body, so the controller scan above cannot
     * see them — the whole Redis precheck panel shipped as raw keys for that reason. Both
     * engines are scanned together because the modal renders their checks through one code path.
     */
    @Test
    @DisplayName("every precheck check's message key is in the browser map")
    void everyPrecheckMessageKeyIsInTheMap() throws Exception {
        List<Path> precheckSources = List.of(
                Path.of("src/main/java/com/qqmu/jync/service/sync/SyncPrecheckService.java"),
                Path.of("src/main/java/com/qqmu/jync/service/projection/redis/"
                        + "RedisPrecheckService.java"));

        Set<String> keys = new TreeSet<>();
        for (Path source : precheckSources) {
            String text = Files.readString(source, StandardCharsets.UTF_8);
            Matcher m = Pattern.compile("\"(precheck\\.[A-Za-z0-9_.]+)\"").matcher(text);
            while (m.find()) {
                keys.add(m.group(1));
            }
        }

        assertThat(keys).as("sanity: the precheck services do return literal keys").isNotEmpty();
        assertThat(missing(keys, mapKeys()))
                .as("app.js renders these with t(check.messageKey); a missing one shows the key")
                .isEmpty();
    }

    @Test
    @DisplayName("every CDC probe check has a label in the browser map")
    void everyCdcProbeCheckLabelIsInTheMap() throws Exception {
        Set<String> checkKeys = new TreeSet<>();
        for (String key : I18nBundleParityTest.keysOf("i18n/messages.properties")) {
            if (key.startsWith("cdc.check.")) {
                checkKeys.add(key);
            }
        }

        assertThat(checkKeys).as("sanity: the bundles do define the probe labels").isNotEmpty();
        assertThat(missing(checkKeys, mapKeys()))
                .as("app.js resolves these at runtime (t('cdc.check.' + name)); a missing one "
                        + "renders as the raw key in the connection test panel")
                .isEmpty();
    }

    @Test
    @DisplayName("every table-reload label is in the browser map")
    void everyTableReloadLabelIsInTheMap() throws Exception {
        Set<String> keys = new TreeSet<>();
        for (String key : I18nBundleParityTest.keysOf("i18n/messages.properties")) {
            if (key.startsWith("tableReload.")) {
                keys.add(key);
            }
        }
        assertThat(keys).as("sanity: the bundles do define the table-reload labels").isNotEmpty();
        assertThat(missing(keys, mapKeys()))
                .as("a missing key reaches the browser as the raw key")
                .isEmpty();
    }

    private static Set<String> mapKeys() throws Exception {
        Matcher key = Pattern.compile("'([^']+)'\\s*:").matcher(mapBlock());
        Set<String> keys = new TreeSet<>();
        while (key.find()) {
            keys.add(key.group(1));
        }
        return keys;
    }

    private static Set<String> referencedKeys() throws Exception {
        Matcher ref = Pattern.compile("#\\{([^}]+)}").matcher(mapBlock());
        Set<String> keys = new TreeSet<>();
        while (ref.find()) {
            keys.add(ref.group(1));
        }
        return keys;
    }

    /** The {@code window.JyncMessages = { ... }} body; asserting it non-empty guards the parse. */
    private static String mapBlock() throws Exception {
        String html = Files.readString(LAYOUT, StandardCharsets.UTF_8);
        Matcher block = Pattern.compile(
                "window\\.JyncMessages\\s*=\\s*\\{(.*?)\\n\\s*};", Pattern.DOTALL).matcher(html);
        assertThat(block.find()).as("templates/js/messages.html defines window.JyncMessages").isTrue();
        return block.group(1);
    }

    private static Set<String> missing(Set<String> wanted, Set<String> present) {
        Set<String> diff = new TreeSet<>(wanted);
        diff.removeAll(present);
        return diff;
    }
}
