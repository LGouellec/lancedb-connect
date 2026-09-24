package com.lancedb.connect;

import java.io.IOException;
import java.io.InputStream;
import java.util.Properties;

final class VersionUtil {
    private static final String VERSION;

    static {
        String version = "unknown";
        try (InputStream in =
                VersionUtil.class.getResourceAsStream("/lancedb-kafka-connect-version.properties")) {
            if (in != null) {
                Properties props = new Properties();
                props.load(in);
                version = props.getProperty("version", version);
            }
        } catch (IOException e) {
            // Fall back to "unknown"; this is metadata only and never fatal to the connector.
        }
        VERSION = version;
    }

    private VersionUtil() {}

    static String getVersion() {
        return VERSION;
    }
}
