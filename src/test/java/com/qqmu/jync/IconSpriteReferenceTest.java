package com.qqmu.jync;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.charset.StandardCharsets;
import java.util.LinkedHashSet;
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
 * Every icon {@code <use>} in a template names a symbol that the external sprite
 * {@code static/vendor/icons.svg} actually defines.
 *
 * <p>Thymeleaf substitutes nothing when a sprite id is missing: the {@code <use>} simply points at
 * an element that does not exist, the SVG keeps its box and paints nothing, and the button renders
 * with an empty gap where the icon should be. No exception, no log line, and the page still passes
 * every other test — v1.8.1 shipped the bulk-plan page's「导出 CSV」button that way.
 */
class IconSpriteReferenceTest {

    private static final String SPRITE = "static/vendor/icons.svg";
    private static final Pattern USE_TAG = Pattern.compile("<use\\b[^>]*>");
    /**
     * Either a rendered inline reference ({@code href="#name"}) or a literal inside the
     * Thymeleaf sprite concatenation ({@code th:href="@{/vendor/icons.svg...} + '#name'"}).
     * Runtime-only ids like {@code ${'#' + node.icon}} carry no literal and are skipped here.
     */
    private static final Pattern USE_ID = Pattern.compile(
            "(?:href=\"[^\"]*#([a-z0-9-]+)\"|'#([a-z0-9-]+)')");
    private static final Pattern INLINE_HREF = Pattern.compile("<use\\b[^>]*\\shref=\"#");
    private static final Pattern SYMBOL = Pattern.compile("<symbol\\b[^>]*?\\bid=\"([^\"]+)\"");
    /** Comments mention {@code <use href="#name">} as prose; scanning them would invent uses. */
    private static final Pattern COMMENT = Pattern.compile("<!--.*?-->", Pattern.DOTALL);

    @Test
    @DisplayName("every icon <use> resolves to a defined symbol in the external sprite")
    void everyIconReferenceResolves() throws Exception {
        Set<String> defined = symbolIds();
        Map<String, Set<String>> usedBy = referencesByTemplate();

        Map<String, Set<String>> unresolved = new TreeMap<>();
        usedBy.forEach((template, ids) -> {
            Set<String> missing = new TreeSet<>(ids);
            missing.removeAll(defined);
            if (!missing.isEmpty()) {
                unresolved.put(template, missing);
            }
        });

        assertThat(unresolved)
                .as("these icon ids have no <symbol id=\"…\"> in %s, so the icon renders "
                        + "as an empty box: %s", SPRITE, defined)
                .isEmpty();
    }

    /**
     * A scan that finds nothing passes trivially; a typo in the pattern, a moved templates
     * directory, or an empty sprite would all look like success. This pins that both sides of the
     * comparison are populated.
     */
    @Test
    @DisplayName("the scan actually reads the sprite and the templates")
    void theScanIsNotVacuous() throws Exception {
        assertThat(symbolIds()).as("symbols parsed from %s", SPRITE).contains("check-lg");

        Map<String, Set<String>> usedBy = referencesByTemplate();
        assertThat(usedBy).as("templates with at least one icon reference").isNotEmpty();
        assertThat(usedBy.values().stream().flatMap(Set::stream))
                .as("icon ids referenced across all templates")
                .contains("check-lg");
        // Fragments are th:replace'd into every list page, so an icon missing there breaks
        // dozens of pages; a top-level-only scan would report clean.
        assertThat(usedBy).as("fragments under templates/ are scanned too")
                .containsKey("pager.html");
    }

    @Test
    @DisplayName("no template falls back to an inline #id icon reference")
    void noTemplateUsesInlineFragmentReferences() throws Exception {
        PathMatchingResourcePatternResolver resolver = new PathMatchingResourcePatternResolver();
        Set<String> inlineUsers = new TreeSet<>();
        for (Resource template : resolver.getResources("classpath:templates/**/*.html")) {
            String body = COMMENT.matcher(new String(template.getInputStream().readAllBytes(),
                    StandardCharsets.UTF_8)).replaceAll("");
            if (INLINE_HREF.matcher(body).find()) {
                inlineUsers.add(template.getFilename());
            }
        }
        assertThat(inlineUsers)
                .as("<use href=\"#id\"> only resolves against the current document; the sprite "
                        + "is external now, so every reference must carry the versioned sprite URL")
                .isEmpty();
        assertThat(new String(resolver.getResource("classpath:templates/layout.html")
                .getInputStream().readAllBytes(), StandardCharsets.UTF_8))
                .doesNotContain("fragments/icons");
    }

    @Test
    @DisplayName("every standalone page shell publishes the sprite URL for JS-built icons")
    void everyShellPublishesTheSpriteUrl() throws Exception {
        for (String shell : new String[] {
                "templates/layout.html", "templates/login.html",
                "templates/login-external.html", "templates/login-otp.html",
                "templates/error-metadata.html"}) {
            assertThat(read(shell))
                    .as("%s lets app.js/theme.js resolve icon <use> hrefs", shell)
                    .contains("name=\"icon-sprite\"", "/vendor/icons.svg");
        }
    }

    private static Set<String> symbolIds() throws Exception {
        return matches(read(SPRITE), SYMBOL);
    }

    /** Template resource path → the icon ids it references, in file order. */
    private static Map<String, Set<String>> referencesByTemplate() throws Exception {
        Map<String, Set<String>> usedBy = new TreeMap<>();
        Resource[] templates = new PathMatchingResourcePatternResolver()
                // ** covers templates/*.html and templates/fragments/*.html alike.
                .getResources("classpath:templates/**/*.html");
        for (Resource template : templates) {
            String body = COMMENT.matcher(new String(template.getInputStream().readAllBytes(),
                    StandardCharsets.UTF_8)).replaceAll("");
            Set<String> ids = new LinkedHashSet<>();
            Matcher tags = USE_TAG.matcher(body);
            while (tags.find()) {
                Matcher ref = USE_ID.matcher(tags.group());
                while (ref.find()) {
                    ids.add(ref.group(1) != null ? ref.group(1) : ref.group(2));
                }
            }
            if (!ids.isEmpty()) {
                usedBy.put(template.getFilename(), ids);
            }
        }
        return usedBy;
    }

    private static Set<String> matches(String body, Pattern pattern) {
        Set<String> ids = new LinkedHashSet<>();
        Matcher m = pattern.matcher(body);
        while (m.find()) {
            ids.add(m.group(1));
        }
        return ids;
    }

    private static String read(String classpathResource) throws Exception {
        return new String(new PathMatchingResourcePatternResolver()
                .getResource("classpath:" + classpathResource).getInputStream().readAllBytes(),
                StandardCharsets.UTF_8);
    }
}
