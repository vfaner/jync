package com.qqmu.jync;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * app.js is split into per-domain files that share helpers through the internal
 * {@code window.Jync} namespace. Two invariants keep the split from rotting silently:
 *
 * <ol>
 *   <li>layout.html declares every {@code app*.js} file, core first and {@code app-init.js}
 *       last — heavy domain files are page-scoped with {@code th:if}, and init before a
 *       domain file would wire DOMContentLoaded with undefined binders.</li>
 *   <li>Every {@code var x = Jync.x;} alias resolves to a {@code Jync.x = x;} registration
 *       in a file loaded <em>earlier</em>. An alias of a later (or never) registered name is
 *       silently {@code undefined} at parse time — the split's one real failure mode, and
 *       invisible until a click handler throws in the browser.</li>
 * </ol>
 */
class AppJsSplitIntegrityTest {

    private static final Path JS_DIR = Path.of("src/main/resources/static/js");
    private static final Path LAYOUT = Path.of("src/main/resources/templates/layout.html");

    private static final Pattern ALIAS =
            Pattern.compile("(?m)^  var (\\w+) = Jync\\.\\1;$");
    private static final Pattern REGISTER =
            Pattern.compile("(?m)^  Jync\\.(\\w+) = \\1;$");
    private static final Pattern SCRIPT_TAG =
            Pattern.compile("<script th:src=\"@\\{/js/(app[\\w-]*\\.js)\\(v=");

    /** The order layout.html actually loads the app scripts in. */
    private static List<String> layoutOrder() throws IOException {
        String layout = Files.readString(LAYOUT, StandardCharsets.UTF_8);
        Matcher m = SCRIPT_TAG.matcher(layout);
        List<String> order = new ArrayList<>();
        while (m.find()) {
            order.add(m.group(1));
        }
        return order;
    }

    private static List<String> filesOnDisk() throws IOException {
        try (Stream<Path> paths = Files.list(JS_DIR)) {
            return paths.map(p -> p.getFileName().toString())
                    .filter(name -> name.startsWith("app") && name.endsWith(".js"))
                    .sorted()
                    .toList();
        }
    }

    @Test
    @DisplayName("layout loads every app script, core first and init last")
    void layoutLoadsEveryAppScriptInOrder() throws IOException {
        List<String> order = layoutOrder();
        assertThat(order).containsExactlyInAnyOrderElementsOf(filesOnDisk());
        assertThat(order.get(0)).isEqualTo("app.js");
        assertThat(order.get(order.size() - 1)).isEqualTo("app-init.js");
    }

    @Test
    @DisplayName("heavy domain scripts are page-scoped; core and init stay global")
    void heavyDomainScriptsArePageScoped() throws IOException {
        String layout = Files.readString(LAYOUT, StandardCharsets.UTF_8);
        Pattern tag = Pattern.compile("(?s)<script\\b([^>]*)>");
        Pattern src = Pattern.compile("th:src=\"@\\{/js/(app[\\w-]*\\.js)\\(v=");
        Map<String, Boolean> scoped = new HashMap<>();
        Matcher tagMatcher = tag.matcher(layout);
        while (tagMatcher.find()) {
            String attrs = tagMatcher.group(1);
            Matcher srcMatcher = src.matcher(attrs);
            if (srcMatcher.find()) {
                scoped.put(srcMatcher.group(1), attrs.contains("th:if="));
            }
        }
        assertThat(scoped).containsEntry("app.js", false)
                .containsEntry("app-chrome.js", false)
                .containsEntry("app-init.js", false)
                .containsEntry("app-project.js", true)
                .containsEntry("app-etl.js", true)
                .containsEntry("app-live.js", true)
                .containsEntry("app-dashboard.js", true)
                .containsEntry("app-chrome-upgrade.js", true)
                .containsEntry("app-chrome-ai.js", true)
                .containsEntry("app-chrome-logs.js", true);
    }

    @Test
    @DisplayName("every Jync alias is registered by an earlier-loaded file")
    void everyAliasResolvesAgainstAnEarlierFile() throws IOException {
        List<String> order = layoutOrder();
        Map<String, String> registeredBy = new HashMap<>();
        List<String> problems = new ArrayList<>();
        for (String file : order) {
            String source = Files.readString(JS_DIR.resolve(file), StandardCharsets.UTF_8);
            Matcher alias = ALIAS.matcher(source);
            while (alias.find()) {
                String name = alias.group(1);
                if (!registeredBy.containsKey(name)) {
                    problems.add(file + " aliases Jync." + name
                            + " but no earlier file registers it");
                }
            }
            Matcher register = REGISTER.matcher(source);
            while (register.find()) {
                registeredBy.putIfAbsent(register.group(1), file);
            }
        }
        assertThat(problems).isEmpty();
        // Sanity: the namespace is actually populated; an empty map would pass the check
        // above vacuously.
        assertThat(registeredBy).hasSizeGreaterThan(100);
    }

    @Test
    @DisplayName("only app-init.js assembles the public JyncUI entry")
    void jyncUiIsAssembledOnceInInit() throws IOException {
        for (String file : filesOnDisk()) {
            String source = Files.readString(JS_DIR.resolve(file), StandardCharsets.UTF_8);
            assertThat(source.contains("window.JyncUI ="))
                    .as("%s defines window.JyncUI", file)
                    .isEqualTo(file.equals("app-init.js"));
        }
    }
}
