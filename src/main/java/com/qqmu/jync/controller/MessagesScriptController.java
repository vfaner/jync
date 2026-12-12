package com.qqmu.jync.controller;

import java.io.IOException;
import java.util.Locale;

import org.springframework.stereotype.Controller;
import org.springframework.util.StringUtils;
import org.springframework.web.bind.annotation.GetMapping;
import org.thymeleaf.context.WebContext;
import org.thymeleaf.spring6.SpringTemplateEngine;
import org.thymeleaf.web.servlet.JakartaServletWebApplication;

import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;

/**
 * Serves the browser-side message dictionary as a cacheable same-origin script.
 *
 * <p>The dictionary used to be a ~38 KB inline block in every authenticated page, so every
 * navigation re-transferred and re-parsed it. It is rendered from the same Thymeleaf template
 * the layout used to include ({@code templates/js/messages.html}) and addressed with the
 * build token plus the locale, which lets {@link com.qqmu.jync.config.StaticAssetCacheFilter}
 * mark it immutable: a given URL's bytes never change, and the locale is part of the URL so a
 * shared cache cannot hand a Chinese body to an English page.
 *
 * <p>The path lives under {@code /js/**}, which the security configuration already treats as
 * public; the content is UI copy only and contains no credentials or user data.
 */
@Controller
public class MessagesScriptController {

    private final SpringTemplateEngine templateEngine;

    public MessagesScriptController(SpringTemplateEngine templateEngine) {
        this.templateEngine = templateEngine;
    }

    @GetMapping("/js/messages.js")
    public void messages(HttpServletRequest request, HttpServletResponse response)
            throws IOException {
        Locale locale = request.getLocale();
        String language = request.getParameter("lang");
        boolean languageInKey = false;
        if (StringUtils.hasText(language)) {
            // The page's own locale decides the body: the URL is the cache key, so it must be
            // the only input besides the build token. Only the two shipped bundles are
            // accepted, keeping the cache-key space finite.
            String tag = language.trim().toLowerCase(Locale.ROOT);
            if (tag.startsWith("zh")) {
                locale = Locale.SIMPLIFIED_CHINESE;
                languageInKey = true;
            } else if (tag.startsWith("en")) {
                locale = Locale.ENGLISH;
                languageInKey = true;
            }
        }
        // Pass the locale explicitly: WebContext(IWebExchange) takes the thread-bound
        // locale at construction time, which is not the page's locale for a background
        // fetch. SpringMessageResolver resolves #{...} from the context locale.
        WebContext context = new WebContext(JakartaServletWebApplication
                .buildApplication(request.getServletContext())
                .buildExchange(request, response, locale), locale);
        String script = templateEngine.process("js/messages", context);
        response.setCharacterEncoding("UTF-8");
        response.setContentType("application/javascript;charset=UTF-8");
        if (!languageInKey) {
            // Without lang the body follows Accept-Language, which is NOT part of the URL;
            // the static filter would otherwise mark it immutable and a shared cache could
            // serve Chinese copy to an English page. Direct hits stay uncached.
            response.setHeader("Cache-Control", "private, no-cache");
        }
        response.getWriter().write(script);
    }
}
