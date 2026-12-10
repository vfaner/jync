package com.qqmu.jync.controller;

import org.springframework.stereotype.Controller;
import org.springframework.ui.Model;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.ModelAttribute;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.servlet.mvc.support.RedirectAttributes;

import com.qqmu.jync.dto.KafkaTargetForm;
import com.qqmu.jync.service.auth.AccessGuard;
import com.qqmu.jync.service.kafka.KafkaTargetService;

/** Server-rendered CRUD for Kafka event-stream targets. */
@Controller
@RequestMapping("/kafka/targets")
public class KafkaTargetController {

    /** Optional so the controller's view tests keep their constructor (absent = FULL). */
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private com.qqmu.jync.service.settings.ConnectionDetailsPolicy connectionDetails;

    /** Upper bound on one health request, so a crafted id list cannot become a scan. */
    private static final int MAX_HEALTH_IDS = 40;

    private final KafkaTargetService service;

    public KafkaTargetController(KafkaTargetService service) {
        this.service = service;
    }

    /** Live health JSON for the list's automatic status dots; same shape as /api/databases/health. */
    @GetMapping("/health")
    @org.springframework.web.bind.annotation.ResponseBody
    public java.util.List<KafkaTargetService.Health> health(
            @RequestParam(required = false) String ids,
            @RequestParam(defaultValue = "false") boolean refresh) {
        java.util.List<Long> parsed = null;
        if (ids != null && !ids.isBlank()) {
            parsed = new java.util.ArrayList<>();
            for (String part : ids.split(",")) {
                if (parsed.size() >= MAX_HEALTH_IDS) {
                    break;
                }
                try {
                    Long id = Long.parseLong(part.trim());
                    if (!parsed.contains(id)) {
                        parsed.add(id);
                    }
                } catch (NumberFormatException ignored) {
                    // A stale cell id is ignored; the other cells still get their result.
                }
            }
        }
        return service.health(parsed, AccessGuard.current(), refresh);
    }

    @GetMapping
    public String list(Model model) {
        model.addAttribute("targets", service.findAll());
        // Broker 地址与数据库地址同一口径：安全加固开启或 viewer 视角下部分遮蔽。
        model.addAttribute("maskDetails", connectionDetails != null
                && connectionDetails.maskedFor(AccessGuard.current().role()));
        return "kafka-targets";
    }

    @GetMapping("/new")
    public String createForm(Model model) {
        model.addAttribute("form", new KafkaTargetForm());
        return "kafka-target-form";
    }

    @GetMapping("/{id}/edit")
    public String editForm(@PathVariable Long id, Model model, RedirectAttributes flash) {
        try {
            service.find(id).ifPresent(target ->
                    AccessGuard.current().requireEditable(target.getOwnerUsername()));
            model.addAttribute("form", service.formFor(id));
            return "kafka-target-form";
        } catch (IllegalArgumentException e) {
            flash.addFlashAttribute("error", e.getMessage());
            return "redirect:/kafka/targets";
        }
    }

    @PostMapping("/save")
    public String save(@ModelAttribute KafkaTargetForm form,
                       @RequestParam(required = false) String rawPassword,
                       RedirectAttributes flash) {
        try {
            service.save(form, rawPassword, AccessGuard.current());
            flash.addFlashAttribute("message", "msg.kafka.target.saved");
            return "redirect:/kafka/targets";
        } catch (IllegalArgumentException | IllegalStateException e) {
            flash.addFlashAttribute("error", e.getMessage());
            return form.getId() != null
                    ? "redirect:/kafka/targets/" + form.getId() + "/edit"
                    : "redirect:/kafka/targets/new";
        }
    }

    @PostMapping("/{id}/delete")
    public String delete(@PathVariable Long id, RedirectAttributes flash) {
        try {
            service.delete(id, AccessGuard.current());
            flash.addFlashAttribute("message", "msg.kafka.target.deleted");
        } catch (IllegalArgumentException | IllegalStateException e) {
            flash.addFlashAttribute("error", e.getMessage());
        }
        return "redirect:/kafka/targets";
    }

    @PostMapping("/verify")
    public String verify(@ModelAttribute KafkaTargetForm form,
                         @RequestParam(required = false) String rawPassword,
                         Model model) {
        KafkaTargetService.VerifyResult result = service.verify(form, rawPassword,
                AccessGuard.current());
        model.addAttribute("form", form);
        if (result.ok()) {
            model.addAttribute("message", result.messageKey());
        } else {
            model.addAttribute("error", result.messageKey());
            if (result.detail() != null) {
                model.addAttribute("errorDetail", result.detail());
            }
        }
        return "kafka-target-form";
    }
}
