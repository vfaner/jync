package com.qqmu.jync.service.cdc;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** Collects the column layouts a binlog transaction was decoded with. */
public final class CdcLayoutSignatures {

    private CdcLayoutSignatures() {
    }

    public static Map<String, String> of(
            List<CdcEventStreamHandler.TableChange> changes) {
        Map<String, String> layouts = new LinkedHashMap<>();
        if (changes == null) {
            return layouts;
        }
        for (CdcEventStreamHandler.TableChange change : changes) {
            String signature = change.binding.getLayoutSignature();
            if (signature != null) {
                layouts.put(change.binding.getDatabase() + "." + change.binding.getTable(),
                        signature);
            }
        }
        return layouts;
    }
}
