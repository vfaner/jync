package com.qqmu.jync;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.core.io.Resource;
import org.springframework.core.io.support.PathMatchingResourcePatternResolver;

/**
 * Static wiring checks across the SSR templates and the split browser scripts.
 *
 * <p>The 7000-line {@code app.js} was split into seven files that share helpers through an
 * internal {@code window.Jync} namespace, while pages keep calling the public
 * {@code window.JyncUI} surface and scripts reach into markup through {@code data-role}
 * hooks. All three wirings are pure string conventions: a helper dropped during a refactor,
 * a renamed export, or a {@code data-role} attribute renamed in a template while the handler
 * stayed behind produce no build error and no console error — the button just silently does
 * nothing, the same failure shape {@code IconSpriteReferenceTest} guards for icons. These
 * tests fail the build instead.
 *
 * <p>Each check is deliberately non-vacuous: comments are stripped (prose mentioning a
 * selector is not a definition), selector literals are removed from the definition corpus
 * (a {@code querySelector('[data-role="x"]')} must not define its own hook), Thymeleaf
 * {@code th:attr="data-role=…"} bindings count as definitions, resources are keyed by path
 * (same-named templates live in several directories), and every side asserts it found the
 * members it is supposed to find.
 */
class FrontendWiringIntegrityTest {

    /**
     * An attribute definition. Selector literals are removed before this runs and JS string
     * escapes are normalized, so the same pattern works for markup and generated fragments.
     */
    private static final Pattern DATA_ROLE_QUOTED = Pattern.compile(
            "data-role=[\"']([A-Za-z0-9_-]+)[\"']");
    private static final Pattern DATA_ROLE_SELECTOR = Pattern.compile(
            "\\[data-role=[\"']([A-Za-z0-9_-]+)[\"']\\]");
    private static final Pattern TH_ATTR = Pattern.compile("th:attr=\"([^\"]*)\"");
    private static final Pattern TH_ATTR_LITERAL = Pattern.compile("'([A-Za-z0-9_-]+)'");
    /** data-role names are kebab-case; the JS identifier pattern would reject them. */
    private static final Pattern ROLE_NAME = Pattern.compile("[A-Za-z0-9_-]+");
    private static final Pattern INLINE_SCRIPT = Pattern.compile(
            "(?s)<script[^>]*>(.*?)</script>");
    private static final Pattern HTML_COMMENT = Pattern.compile("(?s)<!--.*?-->");
    private static final Pattern JS_BLOCK_COMMENT = Pattern.compile("(?s)/\\*.*?\\*/");
    /** A line comment; `://` (a URL inside a string) is left alone. */
    private static final Pattern JS_LINE_COMMENT = Pattern.compile("(?<!:)//[^\\n]*");
    private static final Pattern JYNC_UI_REF = Pattern.compile(
            "JyncUI\\s*\\.\\s*([A-Za-z_$][\\w$]*)"
                    + "|\\(\\s*window\\.JyncUI\\s*\\|\\|\\s*\\{\\s*\\}\\s*\\)\\s*\\.\\s*([A-Za-z_$][\\w$]*)"
                    + "|JyncUI\\s*\\[\\s*'([A-Za-z_$][\\w$]*)'\\s*\\]");
    private static final Pattern JYNC_DEF = Pattern.compile(
            "Jync\\.([A-Za-z_$][\\w$]*)\\s*=[^=]");
    private static final Pattern JYNC_REF = Pattern.compile(
            "Jync\\.([A-Za-z_$][\\w$]*)");
    private static final Pattern IDENTIFIER = Pattern.compile("[A-Za-z_$][\\w$]*");

    private final PathMatchingResourcePatternResolver resolver =
            new PathMatchingResourcePatternResolver();

    /** Keyed by resource URL: templates share basenames across directories. */
    private Map<String, String> readAll(String locationPattern) throws IOException {
        Map<String, String> contents = new TreeMap<>();
        for (Resource resource : resolver.getResources(locationPattern)) {
            try (InputStream in = resource.getInputStream()) {
                contents.put(resource.getURL().toString(),
                        new String(in.readAllBytes(), StandardCharsets.UTF_8));
            }
        }
        return contents;
    }

    private static String stripHtmlComments(String source) {
        return HTML_COMMENT.matcher(source).replaceAll(" ");
    }

    private static String stripJsComments(String source) {
        String noBlocks = JS_BLOCK_COMMENT.matcher(source).replaceAll(" ");
        return JS_LINE_COMMENT.matcher(noBlocks).replaceAll(" ");
    }

    /** JS string escapes are normalized so `data-role=\"x\"` and `data-role="x"` look alike. */
    private static String normalizeEscapes(String source) {
        return source.replace("\\\"", "\"");
    }

    private static Set<String> rolesDefinedInMarkup(String rawTemplate) {
        Set<String> roles = new TreeSet<>();
        String markup = stripHtmlComments(rawTemplate);
        // Selectors inside inline scripts are consumers, not definitions.
        markup = INLINE_SCRIPT.matcher(markup).replaceAll(" ");
        Matcher quoted = DATA_ROLE_QUOTED.matcher(markup);
        while (quoted.find()) {
            roles.add(quoted.group(1));
        }
        Matcher attr = TH_ATTR.matcher(markup);
        while (attr.find()) {
            for (String segment : attr.group(1).split(",")) {
                String trimmed = segment.trim();
                if (!trimmed.startsWith("data-role=")) {
                    continue;
                }
                String rest = trimmed.substring("data-role=".length()).trim();
                if (ROLE_NAME.matcher(rest).matches()) {
                    // th:attr="data-role=ddl-open,…" — a bare attribute name.
                    roles.add(rest);
                } else {
                    // th:attr="data-role=${…} ? 'polling-only' : null" — a conditional
                    // literal; every quoted literal in the binding is a possible value.
                    Matcher literal = TH_ATTR_LITERAL.matcher(rest);
                    while (literal.find()) {
                        roles.add(literal.group(1));
                    }
                }
            }
        }
        return roles;
    }

    private static Set<String> rolesGeneratedInScript(String rawScript) {
        String script = normalizeEscapes(stripJsComments(rawScript));
        // A selector literal is the consumer side of the hook, never its definition.
        script = DATA_ROLE_SELECTOR.matcher(script).replaceAll(" ");
        Set<String> roles = new TreeSet<>();
        Matcher matcher = DATA_ROLE_QUOTED.matcher(script);
        while (matcher.find()) {
            roles.add(matcher.group(1));
        }
        return roles;
    }

    private static Set<String> rolesSelectedAnywhere(String rawSource) {
        Set<String> roles = new TreeSet<>();
        Matcher matcher = DATA_ROLE_SELECTOR.matcher(normalizeEscapes(rawSource));
        while (matcher.find()) {
            roles.add(matcher.group(1));
        }
        return roles;
    }

    @Test
    @DisplayName("每份样式表都在布局里引用；页面专用样式按页面条件加载")
    void stylesheetsAreDeclaredAndPageScoped() throws IOException {
        String layout = readAll("classpath:templates/layout.html").values().iterator().next();
        Map<String, String> sheets = readAll("classpath*:static/css/*.css");
        assertThat(sheets).as("样式表文件").isNotEmpty();
        for (String url : sheets.keySet()) {
            String name = url.substring(url.lastIndexOf('/') + 1);
            assertThat(layout).as("%s 在 layout.html 中声明", name)
                    .contains("/css/" + name + "(v=${assetVersion})");
        }
        // Base CSS is always loaded; per-page styles must carry a th:if condition.
        Pattern link = Pattern.compile("(?s)<link\\b[^>]*>");
        Matcher m = link.matcher(layout);
        Map<String, String> pageStyles = new TreeMap<>();
        while (m.find()) {
            String tag = m.group();
            for (String name : new String[] {"app-workflow.css", "app-sql.css", "app-support.css"}) {
                if (tag.contains(name)) {
                    pageStyles.put(name, tag);
                }
            }
        }
        assertThat(pageStyles).as("页面专用样式都必须能识别到")
                .containsKeys("app-workflow.css", "app-sql.css", "app-support.css");
        assertThat(pageStyles.get("app-workflow.css"))
                .contains("th:if=", "etl-workflows");
        assertThat(pageStyles.get("app-sql.css"))
                .contains("th:if=", "openApiDocs", "change-logs", "databases");
        assertThat(pageStyles.get("app-support.css"))
                .contains("th:if=", "supportEnabled");
    }

    @Test
    @DisplayName("所有返回附件的 POST 表单都带 data-download（防提交置灰锁死按钮）")
    void everyPostAttachmentFormCarriesTheDataDownloadMarker() throws IOException {
        // app-init.js disables the submit button on every native POST submit and counts on
        // the navigation — or the data-download opt-out — to stop it sticking. A download
        // response never navigates, so a form without the marker leaves its button disabled
        // until the fallback timer fires. This list is the closed set of POST routes that
        // produce attachments; a new one must be added here AND marked in its template.
        List<String> downloadEndpoints = List.of(
                "/projects/bulk/export", "/system-config/export", "/api/diagnostics/bundle");
        Pattern form = Pattern.compile("(?s)<form\\b[^>]*>");
        int checked = 0;
        for (Map.Entry<String, String> entry
                : readAll("classpath*:templates/**/*.html").entrySet()) {
            Matcher m = form.matcher(entry.getValue());
            while (m.find()) {
                String tag = m.group();
                if (!tag.contains("method=\"post\"")
                        || downloadEndpoints.stream().noneMatch(tag::contains)) {
                    continue;
                }
                checked++;
                assertThat(tag).as(entry.getKey()).contains("data-download");
            }
        }
        // Non-vacuous: every known attachment route has exactly its form in the templates.
        assertThat(checked).isEqualTo(downloadEndpoints.size());
    }

    @Test
    @DisplayName("脚本/样式选择的每个 data-role 都有真实定义（不是选择器字面量在自我定义）")
    void everySelectedDataRoleHasADefinition() throws IOException {
        Map<String, String> templates = readAll("classpath*:templates/**/*.html");
        Map<String, String> scripts = readAll("classpath*:static/js/*.js");
        Map<String, String> styles = readAll("classpath*:static/css/*.css");

        Set<String> defined = new TreeSet<>();
        for (String template : templates.values()) {
            defined.addAll(rolesDefinedInMarkup(template));
        }
        for (String script : scripts.values()) {
            defined.addAll(rolesGeneratedInScript(script));
        }

        // Consumers: selectors in JS, CSS and the templates' inline scripts.
        Set<String> selected = new TreeSet<>();
        for (String script : scripts.values()) {
            selected.addAll(rolesSelectedAnywhere(stripJsComments(script)));
        }
        for (String style : styles.values()) {
            selected.addAll(rolesSelectedAnywhere(style));
        }
        for (String template : templates.values()) {
            Matcher inline = INLINE_SCRIPT.matcher(stripHtmlComments(template));
            while (inline.find()) {
                selected.addAll(rolesSelectedAnywhere(inline.group(1)));
            }
        }

        // Non-vacuity: the scans must really see both sides of the convention.
        assertThat(defined)
                .as("应能在模板属性里找到它，也能在 th:attr 绑定里找到它")
                .contains("polling-only", "ddl-open");
        assertThat(selected).as("脚本/样式应当选中一批 data-role").contains("api-btn");

        Set<String> dangling = new TreeSet<>(selected);
        dangling.removeAll(defined);
        assertThat(dangling)
                .as("脚本或样式在用 [data-role=…] 选择元素，但没有任何模板/脚本生成标记在定义它——"
                        + "处理器还在、挂钩没了，对应的交互会静默失效")
                .isEmpty();
    }

    @Test
    @DisplayName("页面与脚本引用的每个 JyncUI 成员都在 app-init.js 的导出表里")
    void everyReferencedJyncUiMemberIsExported() throws IOException {
        String appInit = readAll("classpath*:static/js/app-init.js")
                .values().iterator().next();
        String block = jyncUiExportBlock(appInit);
        Set<String> exported = jyncUiMembers(block);

        // The table must parse as an object literal, not stop at the first "};" — and a
        // ternary value must not leak its operands as member names.
        assertThat(exported).contains("toast", "t", "bindCardRefresh");

        Set<String> referenced = new TreeSet<>();
        Map<String, String> assets = new TreeMap<>();
        assets.putAll(readAll("classpath*:templates/**/*.html"));
        assets.putAll(readAll("classpath*:static/js/*.js"));
        for (String asset : assets.values()) {
            String text = stripHtmlComments(stripJsComments(asset));
            Matcher ref = JYNC_UI_REF.matcher(text);
            while (ref.find()) {
                String name = ref.group(1) != null ? ref.group(1)
                        : ref.group(2) != null ? ref.group(2) : ref.group(3);
                referenced.add(name);
            }
        }
        assertThat(referenced)
                .as("页面应当真实调用这个入口；为空说明引用扫描失配")
                .contains("toast", "bindCardRefresh");

        Set<String> missing = new TreeSet<>(referenced);
        missing.removeAll(exported);
        assertThat(missing)
                .as("模板或脚本调用了 JyncUI.<名字>，但 app-init.js 的导出表里没有它——"
                        + "调用会静默变成 undefined")
                .isEmpty();
    }

    @Test
    @DisplayName("拆分文件之间引用的每个 window.Jync 助手都有注册语句")
    void everyReferencedJyncNamespaceHelperIsRegistered() throws IOException {
        Map<String, String> scripts = readAll("classpath*:static/js/*.js");
        StringBuilder all = new StringBuilder();
        for (String script : scripts.values()) {
            all.append(stripJsComments(script)).append('\n');
        }
        // Templates may also call into the namespace from inline scripts.
        for (String template : readAll("classpath*:templates/**/*.html").values()) {
            Matcher inline = INLINE_SCRIPT.matcher(stripHtmlComments(template));
            while (inline.find()) {
                all.append(stripJsComments(inline.group(1))).append('\n');
            }
        }
        String corpus = all.toString();

        Set<String> defined = new TreeSet<>();
        Matcher def = JYNC_DEF.matcher(corpus);
        while (def.find()) {
            defined.add(def.group(1));
        }
        assertThat(defined)
                .as("注册语句必须真实存在；为空说明扫描失配")
                .contains("bindProtocolSelect");

        Set<String> missing = new TreeSet<>();
        Matcher ref = JYNC_REF.matcher(corpus);
        while (ref.find()) {
            String name = ref.group(1);
            if (!defined.contains(name)) {
                missing.add(name);
            }
        }
        assertThat(missing)
                .as("脚本用 Jync.<名字> 取用共享助手，但没有任何文件注册过它——"
                        + "拆分文件间的命名空间断链会静默变成 undefined")
                .isEmpty();
    }

    /** The object literal after {@code window.JyncUI =}, up to its matching closing brace. */
    private static String jyncUiExportBlock(String source) {
        String marker = "window.JyncUI = {";
        int start = source.indexOf(marker);
        assertThat(start)
                .as("app-init.js 必须组装 window.JyncUI 导出表")
                .isGreaterThanOrEqualTo(0);
        int depth = 0;
        for (int i = start + marker.length() - 1; i < source.length(); i++) {
            char c = source.charAt(i);
            if (c == '{') {
                depth++;
            } else if (c == '}') {
                depth--;
                if (depth == 0) {
                    return source.substring(start + marker.length(), i);
                }
            }
        }
        throw new AssertionError("window.JyncUI 的对象字面量没有闭合");
    }

    /** Member names of an object-literal body: top-level `key: value` and shorthand keys. */
    private static Set<String> jyncUiMembers(String block) {
        Set<String> members = new LinkedHashSet<>();
        for (String entry : splitTopLevel(block)) {
            String trimmed = entry.trim();
            if (trimmed.isEmpty()) {
                continue;
            }
            int colon = topLevelColon(trimmed);
            String key = colon >= 0 ? trimmed.substring(0, colon).trim() : trimmed;
            if (IDENTIFIER.matcher(key).matches()) {
                members.add(key);
            }
        }
        return members;
    }

    private static List<String> splitTopLevel(String text) {
        List<String> parts = new ArrayList<>();
        int depth = 0;
        char quote = 0;
        int start = 0;
        for (int i = 0; i < text.length(); i++) {
            char c = text.charAt(i);
            if (quote != 0) {
                if (c == '\\') {
                    i++;
                } else if (c == quote) {
                    quote = 0;
                }
                continue;
            }
            if (c == '\'' || c == '"') {
                quote = c;
            } else if (c == '(' || c == '{' || c == '[') {
                depth++;
            } else if (c == ')' || c == '}' || c == ']') {
                depth--;
            } else if (c == ',' && depth == 0) {
                parts.add(text.substring(start, i));
                start = i + 1;
            }
        }
        parts.add(text.substring(start));
        return parts;
    }

    private static int topLevelColon(String text) {
        int depth = 0;
        char quote = 0;
        for (int i = 0; i < text.length(); i++) {
            char c = text.charAt(i);
            if (quote != 0) {
                if (c == '\\') {
                    i++;
                } else if (c == quote) {
                    quote = 0;
                }
                continue;
            }
            if (c == '\'' || c == '"') {
                quote = c;
            } else if (c == '(' || c == '{' || c == '[') {
                depth++;
            } else if (c == ')' || c == '}' || c == ']') {
                depth--;
            } else if (c == ':' && depth == 0) {
                return i;
            }
        }
        return -1;
    }
}
