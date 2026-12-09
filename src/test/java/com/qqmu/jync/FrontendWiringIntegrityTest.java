package com.qqmu.jync;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.io.InputStream;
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
 * <p>Deliberately static (no browser, no npm): the checks only assert that every referenced
 * name exists somewhere in the shipped assets, which is exactly the class of regression the
 * split introduced and the offline build philosophy allows.
 */
class FrontendWiringIntegrityTest {

    private static final Pattern DATA_ROLE = Pattern.compile("data-role=\"([A-Za-z0-9_-]+)\"");
    private static final Pattern DATA_ROLE_SELECTOR = Pattern.compile(
            "\\[data-role=\"([A-Za-z0-9_-]+)\"\\]");
    private static final Pattern INLINE_SCRIPT = Pattern.compile(
            "(?s)<script[^>]*>(.*?)</script>");
    private static final Pattern JYNC_UI_BLOCK = Pattern.compile(
            "(?s)window\\.JyncUI\\s*=\\s*\\{(.*?)};");
    private static final Pattern JYNC_UI_MEMBER = Pattern.compile("([A-Za-z_$][\\w$]*)\\s*:");
    private static final Pattern JYNC_UI_REF = Pattern.compile(
            "JyncUI\\s*\\.\\s*([A-Za-z_$][\\w$]*)");
    private static final Pattern JYNC_DEF = Pattern.compile(
            "Jync\\.([A-Za-z_$][\\w$]*)\\s*=[^=]");
    private static final Pattern JYNC_REF = Pattern.compile(
            "Jync\\.([A-Za-z_$][\\w$]*)");

    private final PathMatchingResourcePatternResolver resolver =
            new PathMatchingResourcePatternResolver();

    private Map<String, String> readAll(String locationPattern) throws IOException {
        Map<String, String> contents = new TreeMap<>();
        for (Resource resource : resolver.getResources(locationPattern)) {
            try (InputStream in = resource.getInputStream()) {
                contents.put(resource.getFilename(),
                        new String(in.readAllBytes(), StandardCharsets.UTF_8));
            }
        }
        return contents;
    }

    @Test
    @DisplayName("脚本/样式选择的每个 data-role 都有模板或脚本在定义")
    void everySelectedDataRoleHasADefinition() throws IOException {
        Map<String, String> templates = readAll("classpath*:templates/**/*.html");
        Map<String, String> scripts = readAll("classpath*:static/js/*.js");
        Map<String, String> styles = readAll("classpath*:static/css/*.css");

        // Definitions: the attribute itself, in a template or in JS-generated markup.
        Set<String> defined = new TreeSet<>();
        for (String source : templates.values()) {
            Matcher matcher = DATA_ROLE.matcher(source);
            while (matcher.find()) {
                defined.add(matcher.group(1));
            }
        }
        for (String source : scripts.values()) {
            Matcher matcher = DATA_ROLE.matcher(source);
            while (matcher.find()) {
                defined.add(matcher.group(1));
            }
        }

        // Consumers: [data-role="x"] selectors in JS, CSS and the templates' inline scripts.
        // The reverse direction (every defined role is consumed) is deliberately NOT checked:
        // some attributes are semantic markers for humans and Thymeleaf conditions.
        StringBuilder consumerCorpus = new StringBuilder();
        scripts.values().forEach(consumerCorpus::append);
        styles.values().forEach(consumerCorpus::append);
        for (String template : templates.values()) {
            Matcher matcher = INLINE_SCRIPT.matcher(template);
            while (matcher.find()) {
                consumerCorpus.append(matcher.group(1));
            }
        }
        Set<String> selected = new TreeSet<>();
        Matcher matcher = DATA_ROLE_SELECTOR.matcher(consumerCorpus);
        while (matcher.find()) {
            selected.add(matcher.group(1));
        }

        Set<String> dangling = new TreeSet<>(selected);
        dangling.removeAll(defined);
        assertThat(dangling)
                .as("脚本或样式在用 [data-role=…] 选择元素，但没有任何模板/脚本定义它——"
                        + "处理器还在、挂钩没了，对应的交互会静默失效")
                .isEmpty();
    }

    @Test
    @DisplayName("页面与脚本引用的每个 JyncUI 成员都在 app-init.js 的导出表里")
    void everyReferencedJyncUiMemberIsExported() throws IOException {
        String appInit = readAll("classpath*:static/js/app-init.js")
                .values().iterator().next();
        Matcher block = JYNC_UI_BLOCK.matcher(appInit);
        assertThat(block.find()).as("app-init.js 必须组装 window.JyncUI 导出表").isTrue();
        Set<String> exported = new LinkedHashSet<>();
        Matcher member = JYNC_UI_MEMBER.matcher(block.group(1));
        while (member.find()) {
            exported.add(member.group(1));
        }
        assertThat(exported).as("导出表不能为空").isNotEmpty();

        Set<String> referenced = new TreeSet<>();
        Map<String, String> assets = new TreeMap<>();
        assets.putAll(readAll("classpath*:templates/**/*.html"));
        assets.putAll(readAll("classpath*:static/js/*.js"));
        for (Map.Entry<String, String> asset : assets.entrySet()) {
            Matcher ref = JYNC_UI_REF.matcher(asset.getValue());
            while (ref.find()) {
                referenced.add(ref.group(1));
            }
        }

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
        scripts.values().forEach(all::append);
        // Templates may also call into the namespace from inline scripts.
        for (String template : readAll("classpath*:templates/**/*.html").values()) {
            Matcher matcher = INLINE_SCRIPT.matcher(template);
            while (matcher.find()) {
                all.append(matcher.group(1));
            }
        }
        String corpus = all.toString();

        Set<String> defined = new TreeSet<>();
        Matcher def = JYNC_DEF.matcher(corpus);
        while (def.find()) {
            defined.add(def.group(1));
        }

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
}
