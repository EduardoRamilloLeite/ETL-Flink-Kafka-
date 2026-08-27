package com.salesstream;

import com.salesstream.function.CategoryAggregator;
import com.salesstream.model.CategoryAggregate;
import com.salesstream.model.SalesTransaction;
import com.salesstream.serialization.TransactionDeserializationSchema;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.connector.jdbc.JdbcConnectionOptions;
import org.apache.flink.connector.jdbc.JdbcExecutionOptions;
import org.apache.flink.connector.jdbc.JdbcSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.SinkFunction;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.Statement;
import java.sql.Timestamp;
import java.time.OffsetDateTime;

public class SalesTransactionJob {

    private static final Logger LOG = LoggerFactory.getLogger(SalesTransactionJob.class);

    public static void main(String[] args) throws Exception {
        String kafkaBootstrapServers = getEnv("KAFKA_BOOTSTRAP_SERVERS", "broker:29092");
        String kafkaTopic = getEnv("KAFKA_TOPIC", "sales-transactions");
        String kafkaGroupId = getEnv("KAFKA_GROUP_ID", "sales-transactions-flink-job");

        String postgresHost = getEnv("POSTGRES_HOST", "postgres");
        String postgresPort = getEnv("POSTGRES_PORT", "5432");
        String postgresDb = getEnv("POSTGRES_DB", "salesdb");
        String postgresUser = getEnv("POSTGRES_USER", "flink");
        String postgresPassword = getEnv("POSTGRES_PASSWORD", "flink_password");

        String jdbcUrl = String.format("jdbc:postgresql://%s:%s/%s", postgresHost, postgresPort, postgresDb);

        ensureSchema(jdbcUrl, postgresUser, postgresPassword);

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

        KafkaSource<SalesTransaction> source = KafkaSource.<SalesTransaction>builder()
                .setBootstrapServers(kafkaBootstrapServers)
                .setTopics(kafkaTopic)
                .setGroupId(kafkaGroupId)
                .setStartingOffsets(OffsetsInitializer.earliest())
                .setDeserializer(new TransactionDeserializationSchema())
                .build();

        DataStream<SalesTransaction> transactions = env.fromSource(
                source, WatermarkStrategy.noWatermarks(), "kafka-sales-transactions");

        transactions
                .addSink(buildTransactionsSink(jdbcUrl, postgresUser, postgresPassword))
                .name("upsert-transactions-postgres");

        transactions
                .keyBy(SalesTransaction::getCategory, Types.STRING)
                .process(new CategoryAggregator())
                .name("category-aggregator")
                .addSink(buildCategorySummarySink(jdbcUrl, postgresUser, postgresPassword))
                .name("upsert-category-summary-postgres");

        env.execute("sales-transactions-pipeline");
    }

    private static SinkFunction<SalesTransaction> buildTransactionsSink(String jdbcUrl, String user, String password) {
        return JdbcSink.sink(
                "INSERT INTO transactions " +
                        "(id, product, category, price, quantity, brand, currency, customer, transaction_date, payment_method) " +
                        "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?) " +
                        "ON CONFLICT (id) DO UPDATE SET " +
                        "product = EXCLUDED.product, category = EXCLUDED.category, price = EXCLUDED.price, " +
                        "quantity = EXCLUDED.quantity, brand = EXCLUDED.brand, currency = EXCLUDED.currency, " +
                        "customer = EXCLUDED.customer, transaction_date = EXCLUDED.transaction_date, " +
                        "payment_method = EXCLUDED.payment_method",
                (statement, transaction) -> {
                    statement.setString(1, transaction.getId());
                    statement.setString(2, transaction.getProduct());
                    statement.setString(3, transaction.getCategory());
                    statement.setDouble(4, transaction.getPrice());
                    statement.setInt(5, transaction.getQuantity());
                    statement.setString(6, transaction.getBrand());
                    statement.setString(7, transaction.getCurrency());
                    statement.setString(8, transaction.getCustomer());
                    statement.setTimestamp(9, toTimestamp(transaction.getTransactionDate()));
                    statement.setString(10, transaction.getPaymentMethod());
                },
                JdbcExecutionOptions.builder()
                        .withBatchSize(200)
                        .withBatchIntervalMs(500)
                        .withMaxRetries(3)
                        .build(),
                new JdbcConnectionOptions.JdbcConnectionOptionsBuilder()
                        .withUrl(jdbcUrl)
                        .withDriverName("org.postgresql.Driver")
                        .withUsername(user)
                        .withPassword(password)
                        .build());
    }

    private static SinkFunction<CategoryAggregate> buildCategorySummarySink(String jdbcUrl, String user, String password) {
        return JdbcSink.sink(
                "INSERT INTO category_summary (category, total_amount, total_quantity, transaction_count, updated_at) " +
                        "VALUES (?, ?, ?, ?, now()) " +
                        "ON CONFLICT (category) DO UPDATE SET " +
                        "total_amount = EXCLUDED.total_amount, total_quantity = EXCLUDED.total_quantity, " +
                        "transaction_count = EXCLUDED.transaction_count, updated_at = now()",
                (statement, aggregate) -> {
                    statement.setString(1, aggregate.getCategory());
                    statement.setDouble(2, aggregate.getTotalAmount());
                    statement.setLong(3, aggregate.getTotalQuantity());
                    statement.setLong(4, aggregate.getTransactionCount());
                },
                JdbcExecutionOptions.builder()
                        .withBatchSize(50)
                        .withBatchIntervalMs(500)
                        .withMaxRetries(3)
                        .build(),
                new JdbcConnectionOptions.JdbcConnectionOptionsBuilder()
                        .withUrl(jdbcUrl)
                        .withDriverName("org.postgresql.Driver")
                        .withUsername(user)
                        .withPassword(password)
                        .build());
    }

    private static Timestamp toTimestamp(String isoDateTime) {
        return Timestamp.from(OffsetDateTime.parse(isoDateTime).toInstant());
    }

    private static String getEnv(String key, String defaultValue) {
        String value = System.getenv(key);
        return (value == null || value.isBlank()) ? defaultValue : value;
    }

    private static void ensureSchema(String jdbcUrl, String user, String password) throws Exception {
        LOG.info("Ensuring schema at {}", jdbcUrl);
        try (Connection connection = DriverManager.getConnection(jdbcUrl, user, password);
             Statement statement = connection.createStatement()) {

            statement.execute(
                    "CREATE TABLE IF NOT EXISTS transactions (" +
                            "id VARCHAR(64) PRIMARY KEY," +
                            "product VARCHAR(255) NOT NULL," +
                            "category VARCHAR(128) NOT NULL," +
                            "price NUMERIC(12,2) NOT NULL," +
                            "quantity INTEGER NOT NULL," +
                            "brand VARCHAR(128)," +
                            "currency VARCHAR(8)," +
                            "customer VARCHAR(255)," +
                            "transaction_date TIMESTAMP NOT NULL," +
                            "payment_method VARCHAR(64)," +
                            "ingested_at TIMESTAMP NOT NULL DEFAULT now()" +
                            ")");

            statement.execute(
                    "CREATE TABLE IF NOT EXISTS category_summary (" +
                            "category VARCHAR(128) PRIMARY KEY," +
                            "total_amount NUMERIC(14,2) NOT NULL," +
                            "total_quantity BIGINT NOT NULL," +
                            "transaction_count BIGINT NOT NULL," +
                            "updated_at TIMESTAMP NOT NULL DEFAULT now()" +
                            ")");
        }
    }
}
