package com.salesstream.model;

import java.io.Serializable;

public class CategoryAggregate implements Serializable {

    private static final long serialVersionUID = 1L;

    private String category;
    private double totalAmount;
    private long totalQuantity;
    private long transactionCount;

    public CategoryAggregate() {
    }

    public CategoryAggregate(String category, double totalAmount, long totalQuantity, long transactionCount) {
        this.category = category;
        this.totalAmount = totalAmount;
        this.totalQuantity = totalQuantity;
        this.transactionCount = transactionCount;
    }

    public String getCategory() {
        return category;
    }

    public void setCategory(String category) {
        this.category = category;
    }

    public double getTotalAmount() {
        return totalAmount;
    }

    public void setTotalAmount(double totalAmount) {
        this.totalAmount = totalAmount;
    }

    public long getTotalQuantity() {
        return totalQuantity;
    }

    public void setTotalQuantity(long totalQuantity) {
        this.totalQuantity = totalQuantity;
    }

    public long getTransactionCount() {
        return transactionCount;
    }

    public void setTransactionCount(long transactionCount) {
        this.transactionCount = transactionCount;
    }
}
