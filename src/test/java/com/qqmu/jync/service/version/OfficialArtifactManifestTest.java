package com.qqmu.jync.service.version;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

/** The official manifest is one JSON object; its version and digest must belong together. */
class OfficialArtifactManifestTest {

    private static final String SHA = "ab".repeat(32);

    @Test
    void parsesTheMatchingVersionAndRejectsEverythingElse() {
        String body = "{\"version\": \"2.7.2\", \"sha256\": \"" + SHA + "\"}";

        assertThat(OfficialArtifactManifest.parse(body, "2.7.2")).isEqualTo(SHA);
        // Release tags carry the v prefix; the site manifest does not.
        assertThat(OfficialArtifactManifest.parse(body, "v2.7.2")).isEqualTo(SHA);
        assertThat(OfficialArtifactManifest.parse(body, "2.7.3")).isNull();
        assertThat(OfficialArtifactManifest.parse(
                "{\"version\":\"2.7.2\",\"sha256\":\"not-a-hash\"}", "2.7.2")).isNull();
        assertThat(OfficialArtifactManifest.parse("not json", "2.7.2")).isNull();
        assertThat(OfficialArtifactManifest.parse("[]", "2.7.2")).isNull();
    }

    @Test
    void fieldsFromDifferentObjectsAreNotCombined() {
        String body = "{\"version\":\"2.7.2\"},\"sha256\":\"" + SHA + "\"";
        assertThat(OfficialArtifactManifest.parse(body, "2.7.2")).isNull();
    }

    @Test
    void parsesSizeAndUploadTimeForTheUpgradeSource() {
        OfficialArtifactManifest.Manifest manifest = OfficialArtifactManifest.parseManifest(
                "{\"version\":\"v2.7.4\",\"sha256\":\"" + SHA
                        + "\",\"sizeBytes\":148078524,\"updatedAt\":\"2026-12-15 20:02\"}");

        assertThat(manifest).isNotNull();
        assertThat(manifest.version()).isEqualTo("2.7.4");
        assertThat(manifest.tag()).isEqualTo("v2.7.4");
        assertThat(manifest.sha256()).isEqualTo(SHA);
        assertThat(manifest.sizeBytes()).isEqualTo(148078524L);
        assertThat(manifest.updatedAt()).isNotNull();
    }
}
