package com.qqmu.jync.service.version;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.time.Instant;
import java.util.List;

import org.junit.jupiter.api.Test;

import com.qqmu.jync.service.version.ReleaseFeed.Asset;
import com.qqmu.jync.service.version.ReleaseFeed.Release;

class OfficialSiteReleaseFeedTest {

    private static final String SHA = "ab".repeat(32);

    private static OfficialArtifactManifest.Manifest manifest(String version) {
        return new OfficialArtifactManifest.Manifest(version, SHA, 12345L,
                Instant.parse("2026-12-15T12:00:00Z"));
    }

    @Test
    void latestMapsTheManifestToTheFixedJarDownload() throws Exception {
        OfficialArtifactManifest source = mock(OfficialArtifactManifest.class);
        when(source.current()).thenReturn(manifest("2.7.4"));
        OfficialSiteReleaseFeed feed = new OfficialSiteReleaseFeed(source);

        Release release = feed.latestFrom(ReleaseFeed.Source.SITE);

        assertThat(release.tag()).isEqualTo("v2.7.4");
        assertThat(release.source()).isEqualTo(ReleaseFeed.Source.SITE);
        Asset jar = release.jarAsset(ReleaseFeed.JAR_ASSET_NAME);
        assertThat(jar.url()).isEqualTo(OfficialSiteReleaseFeed.DOWNLOAD_URL);
        assertThat(jar.sha256()).isEqualTo(SHA);
        assertThat(jar.sizeBytes()).isEqualTo(12345L);
    }

    @Test
    void byTagRejectsAVersionTheManifestDoesNotDescribe() {
        OfficialArtifactManifest source = mock(OfficialArtifactManifest.class);
        when(source.current()).thenReturn(manifest("2.7.4"));
        OfficialSiteReleaseFeed feed = new OfficialSiteReleaseFeed(source);

        assertThatThrownBy(() -> feed.byTagFrom(ReleaseFeed.Source.SITE, "v2.7.3"))
                .isInstanceOf(IllegalStateException.class);
    }

    @Test
    void unavailableManifestAndWrongSourceAreRefused() {
        OfficialArtifactManifest source = mock(OfficialArtifactManifest.class);
        when(source.current()).thenReturn(null);
        OfficialSiteReleaseFeed feed = new OfficialSiteReleaseFeed(source);

        assertThatThrownBy(feed::latest).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> feed.latestFrom(ReleaseFeed.Source.GITHUB))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
