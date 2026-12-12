package com.qqmu.jync.service.migration.connection;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;

import org.springframework.stereotype.Component;

import com.qqmu.jync.model.MigrationConnection;
import com.qqmu.jync.service.connection.DataSourceManager;
import com.qqmu.jync.util.CryptoUtil;

import lombok.extern.slf4j.Slf4j;

/** Opens JDBC connections to a KingbaseES target; credentials only ever come from the form. */
@Component
@Slf4j
public class KingbaseConnectionFactory {

    private final CryptoUtil cryptoUtil;

    public KingbaseConnectionFactory(CryptoUtil cryptoUtil) {
        this.cryptoUtil = cryptoUtil;
    }

    /** The effective JDBC URL: the stored base URL plus any driver parameters. */
    public String url(MigrationConnection connection) {
        String base = connection.getBaseUrl() == null ? "" : connection.getBaseUrl().trim();
        String extra = stripSeparators(connection, connection.getExtraParams());
        String url;
        if (extra == null) {
            url = base;
        } else {
            while (base.endsWith("?") || base.endsWith("&")) {
                base = base.substring(0, base.length() - 1);
            }
            url = base + (base.indexOf('?') >= 0 ? '&' : '?') + extra;
        }
        // The stored base URL is pasted verbatim by the operator and may itself carry the
        // pgjdbc/Kingbase class-instantiation family (?socketFactory=..., ?loggerFile=...).
        // validateUrl is the same gate the sync connections use; per-key filtering above
        // only covers extraParams.
        DataSourceManager.validateCustomUrl(url, connectionLabel(connection));
        return url;
    }

    /** Users paste parameter lists with a leading {@code ?} or {@code &}; it is not part of it. */
    private static String stripSeparators(MigrationConnection connection, String extraParams) {
        if (extraParams == null) {
            return null;
        }
        String extra = extraParams.trim();
        while (extra.startsWith("?") || extra.startsWith("&")) {
            extra = extra.substring(1);
        }
        if (extra.isEmpty()) {
            return null;
        }
        // Same per-key guard the sync connections use: the Kingbase fork derives from pgjdbc
        // and inherits the class-instantiation parameter family (socketFactory & friends),
        // so a stored parameter must not be able to smuggle one into the URL. Unsafe keys
        // are dropped with a warning rather than failing the connection open.
        StringBuilder safe = new StringBuilder(extra.length());
        for (String token : extra.split("[&;]")) {
            int eq = token.indexOf('=');
            String key = (eq >= 0 ? token.substring(0, eq) : token).trim();
            String value = eq >= 0 ? token.substring(eq + 1).trim() : "";
            if (key.isEmpty()) {
                continue;
            }
            try {
                String pair = DataSourceManager.validatedExtraParam(key, value);
                if (safe.length() > 0) {
                    safe.append('&');
                }
                safe.append(pair);
            } catch (IllegalArgumentException e) {
                log.warn("Refused unsafe JDBC property '{}' on migration connection '{}'",
                        key, connectionLabel(connection));
            }
        }
        return safe.length() == 0 ? null : safe.toString();
    }

    /** Name for warnings; only the key (never the value) is logged. */
    private static String connectionLabel(MigrationConnection connection) {
        return connection == null ? "?" : String.valueOf(connection.getId());
    }

    public Connection open(MigrationConnection connection) throws SQLException {
        return open(connection, cryptoUtil.decrypt(connection.getPasswordEnc()));
    }

    public Connection open(MigrationConnection connection, String plainPassword)
            throws SQLException {
        return DriverManager.getConnection(url(connection), connection.getUsername(),
                plainPassword);
    }
}
