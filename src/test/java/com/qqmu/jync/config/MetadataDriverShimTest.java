package com.qqmu.jync.config;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.sql.Connection;
import java.sql.Driver;
import java.util.Properties;

import org.junit.jupiter.api.Test;

class MetadataDriverShimTest {

    @Test
    void delegatesUrlAcceptanceAndConnectionToTheInstalledDriver() throws Exception {
        Driver driver = mock(Driver.class);
        Connection connection = mock(Connection.class);
        Properties properties = new Properties();
        when(driver.acceptsURL("jdbc:gaussdb://h/db")).thenReturn(true);
        when(driver.connect("jdbc:gaussdb://h/db", properties)).thenReturn(connection);
        MetadataDriverShim.install(driver);
        MetadataDriverShim shim = new MetadataDriverShim();

        assertThat(shim.acceptsURL("jdbc:gaussdb://h/db")).isTrue();
        assertThat(shim.connect("jdbc:gaussdb://h/db", properties)).isSameAs(connection);
        verify(driver).connect("jdbc:gaussdb://h/db", properties);
    }
}
