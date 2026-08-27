package com.salesstream.function;

import com.salesstream.model.CategoryAggregate;
import com.salesstream.model.SalesTransaction;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

public class CategoryAggregator extends KeyedProcessFunction<String, SalesTransaction, CategoryAggregate> {

    private static final long serialVersionUID = 1L;

    private transient ValueState<CategoryAggregate> aggregateState;

    @Override
    public void open(Configuration parameters) {
        aggregateState = getRuntimeContext().getState(
                new ValueStateDescriptor<>("category-aggregate", CategoryAggregate.class));
    }

    @Override
    public void processElement(SalesTransaction transaction, Context ctx, Collector<CategoryAggregate> out) throws Exception {
        CategoryAggregate current = aggregateState.value();
        if (current == null) {
            current = new CategoryAggregate(transaction.getCategory(), 0.0, 0L, 0L);
        }

        double lineTotal = transaction.getPrice() * transaction.getQuantity();
        CategoryAggregate updated = new CategoryAggregate(
                transaction.getCategory(),
                current.getTotalAmount() + lineTotal,
                current.getTotalQuantity() + transaction.getQuantity(),
                current.getTransactionCount() + 1);

        aggregateState.update(updated);
        out.collect(updated);
    }
}
