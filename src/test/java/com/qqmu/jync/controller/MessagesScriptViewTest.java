package com.qqmu.jync.controller;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.boot.webmvc.test.autoconfigure.WebMvcTest;
import org.springframework.test.web.servlet.MockMvc;

/**
 * The browser dictionary is now an external, versioned script instead of a 38 KB inline
 * block. It must stay plain JavaScript (no page chrome), honour the {@code lang} the page
 * used, and carry the same translations the bundles do.
 */
@WebMvcTest(MessagesScriptController.class)
@AutoConfigureMockMvc(addFilters = false)
class MessagesScriptViewTest {

    @Autowired
    private MockMvc mvc;

    private String script(String lang) throws Exception {
        return mvc.perform(get("/js/messages.js").param("lang", lang)
                        .header("Accept-Language", lang))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();
    }

    @Test
    void servesTheChineseDictionaryAsPlainJavaScript() throws Exception {
        String js = script("zh-CN");

        assertThat(js)
                .contains("window.JyncMessages = {")
                // Thymeleaf's JavaScript inlining escapes non-ASCII, so the Chinese body
                // cannot be asserted literally here; the English test below pins the value.
                .contains("'msg.sync.started': \"")
                .doesNotContain("Synchronization started.", "<script", "<!DOCTYPE");
    }

    @Test
    void theLanguageParameterSelectsTheBundle() throws Exception {
        assertThat(script("en-US"))
                .contains("'msg.sync.started': \"Synchronization started.\"");
    }
}
