package com.salesstream.serialization;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.salesstream.model.SalesTransaction;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.connector.kafka.source.reader.deserializer.KafkaRecordDeserializationSchema;
import org.apache.flink.util.Collector;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;

public class TransactionDeserializationSchema implements KafkaRecordDeserializationSchema<SalesTransaction> {

    private static final long serialVersionUID = 1L;
    private static final Logger LOG = LoggerFactory.getLogger(TransactionDeserializationSchema.class);

    private transient ObjectMapper objectMapper;

    private ObjectMapper mapper() {
        if (objectMapper == null) {
            objectMapper = new ObjectMapper();
        }
        return objectMapper;
    }

    @Override
    public void deserialize(ConsumerRecord<byte[], byte[]> record, Collector<SalesTransaction> out) throws IOException {
        byte[] value = record.value();
        if (value == null) {
            return;
        }
        try {
            out.collect(mapper().readValue(value, SalesTransaction.class));
        } catch (Exception e) {
            LOG.warn("Dropping unparseable message (partition={}, offset={}): {}",
                    record.partition(), record.offset(), e.getMessage());
        }
    }

    @Override
    public TypeInformation<SalesTransaction> getProducedType() {
        return TypeInformation.of(SalesTransaction.class);
    }
}
