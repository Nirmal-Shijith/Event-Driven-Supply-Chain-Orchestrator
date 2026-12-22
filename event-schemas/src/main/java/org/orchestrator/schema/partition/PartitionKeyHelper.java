package org.orchestrator.schema.partition;

public final class PartitionKeyHelper {

    private static final String DELIMITER = ":";

    private PartitionKeyHelper() {}

    public static String generateKey(String region, String skuId) {
        if (region == null || region.isBlank()) {
            throw new IllegalArgumentException("region cannot be null or blank");
        }
        if (skuId == null || skuId.isBlank()) {
            throw new IllegalArgumentException("skuId cannot be null or blank");
        }
        return region.trim() + DELIMITER + skuId.trim();
    }

    public static String parseRegion(String compositeKey) {
        return splitKey(compositeKey)[0];
    }

    public static String parseSkuId(String compositeKey) {
        return splitKey(compositeKey)[1];
    }

    private static String[] splitKey(String compositeKey) {
        if (compositeKey == null || compositeKey.isBlank()) {
            throw new IllegalArgumentException("compositeKey cannot be null or blank");
        }
        String[] parts = compositeKey.split(DELIMITER, 2);
        if (parts.length != 2 || parts[0].isBlank() || parts[1].isBlank()) {
            throw new IllegalArgumentException("Invalid composite key format. Expected 'region:skuId', got: " + compositeKey);
        }
        return parts;
    }
}
