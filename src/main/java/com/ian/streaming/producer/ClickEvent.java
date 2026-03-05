package com.ian.streaming.producer;

import java.util.Objects;

public final class ClickEvent {

    private final String userId;
    private final String productId;
    private final long timestamp;

    public ClickEvent(String userId, String productId, long timestamp) {
        this.userId = userId;
        this.productId = productId;
        this.timestamp = timestamp;
    }

    public String getUserId() {
        return userId;
    }

    public String getProductId() {
        return productId;
    }

    public long getTimestamp() {
        return timestamp;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o)
            return true; // fast path
        if (o == null || getClass() != o.getClass())
            return false; // null/type check

        ClickEvent that = (ClickEvent) o;

        if (timestamp != that.timestamp)
            return false; // compare primitives
        if (!Objects.equals(userId, that.userId))
            return false; // compare objects safely
        return Objects.equals(productId, that.productId); // compare productId
    }

    // ===== hashCode() =====
    @Override
    public int hashCode() {
        int result = userId != null ? userId.hashCode() : 0;
        result = 31 * result + (productId != null ? productId.hashCode() : 0);
        result = 31 * result + Long.hashCode(timestamp);
        return result;
    }
}