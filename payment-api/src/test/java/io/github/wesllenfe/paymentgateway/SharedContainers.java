package io.github.wesllenfe.paymentgateway;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Map;

import org.springframework.context.ApplicationContextInitializer;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.core.env.MapPropertySource;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.utility.DockerImageName;

public class SharedContainers implements ApplicationContextInitializer<ConfigurableApplicationContext> {

    public static final String POSTGRES_IMAGE = "postgres:18.7-alpine";
    public static final String KAFKA_IMAGE = "apache/kafka:4.4.0";
    public static final String DATABASE_PROPERTY = "test.database";

    private static final PostgreSQLContainer POSTGRES = new PostgreSQLContainer(DockerImageName.parse(POSTGRES_IMAGE));
    private static final KafkaContainer KAFKA = new KafkaContainer(DockerImageName.parse(KAFKA_IMAGE));

    static {
        POSTGRES.start();
        KAFKA.start();
    }

    public static KafkaContainer kafka() {
        return KAFKA;
    }

    @Override
    public void initialize(ConfigurableApplicationContext context) {
        String database = context.getEnvironment().getProperty(DATABASE_PROPERTY, POSTGRES.getDatabaseName());
        context.getEnvironment().getPropertySources().addFirst(new MapPropertySource("sharedContainers", Map.of(
            "spring.datasource.url", jdbcUrl(database),
            "spring.datasource.username", POSTGRES.getUsername(),
            "spring.datasource.password", POSTGRES.getPassword(),
            "spring.kafka.bootstrap-servers", KAFKA.getBootstrapServers())));
    }

    private static synchronized String jdbcUrl(String database) {
        if (!database.matches("[a-z_]+")) {
            throw new IllegalArgumentException("Unsupported test database name: " + database);
        }
        if (!database.equals(POSTGRES.getDatabaseName())) {
            createIfMissing(database);
        }
        return "jdbc:postgresql://" + POSTGRES.getHost() + ":" + POSTGRES.getMappedPort(5432) + "/" + database;
    }

    private static void createIfMissing(String database) {
        try (Connection connection = DriverManager.getConnection(POSTGRES.getJdbcUrl(), POSTGRES.getUsername(),
                POSTGRES.getPassword());
             Statement statement = connection.createStatement();
             ResultSet exists = statement.executeQuery(
                 "SELECT 1 FROM pg_database WHERE datname = '" + database + "'")) {
            if (!exists.next()) {
                statement.execute("CREATE DATABASE " + database);
            }
        } catch (SQLException e) {
            throw new IllegalStateException(e);
        }
    }
}
