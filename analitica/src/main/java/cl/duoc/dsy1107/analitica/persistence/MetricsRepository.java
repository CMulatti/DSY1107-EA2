package cl.duoc.dsy1107.analitica.persistence;

import cl.duoc.dsy1107.analitica.model.MonthlyMetrics;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

import java.util.List;
import java.util.Optional;

/** The SQL of analitica. No business rules here. */
@Repository
public class MetricsRepository {

    private final JdbcClient jdbc;

    public MetricsRepository(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    /**
     * Records that an event was processed.
     * Returns false if its id was already there: the PRIMARY KEY rejects the duplicate.
     */
    public boolean markProcessed(String messageId) {
        try {
            jdbc.sql("INSERT INTO processed_message (message_id) VALUES (:id)")
                    .param("id", messageId)
                    .update();
            return true;
        } catch (DuplicateKeyException e) {
            return false;
        }
    }

    /**
     * Adds to the counters of a month, creating the row if it does not exist.
     * It is one atomic statement, so two consumers updating the same month cannot lose a count.
     */
    public void addToPeriod(String period, long created, long approved, long rejected, long approvedDays) {
        jdbc.sql("""
                INSERT INTO monthly_metrics (period, created, approved, rejected, approved_days)
                VALUES (:period, :created, :approved, :rejected, :days) AS added
                ON DUPLICATE KEY UPDATE
                    created       = monthly_metrics.created       + added.created,
                    approved      = monthly_metrics.approved      + added.approved,
                    rejected      = monthly_metrics.rejected      + added.rejected,
                    approved_days = monthly_metrics.approved_days + added.approved_days
                """)
                .param("period", period)
                .param("created", created)
                .param("approved", approved)
                .param("rejected", rejected)
                .param("days", approvedDays)
                .update();
    }

    // Turns one SQL row into a MonthlyMetrics object. Shared by both queries below.
    private static final RowMapper<MonthlyMetrics> METRICS_MAPPER = (rs, rowNum) -> new MonthlyMetrics(
            rs.getString("period"),
            rs.getLong("created"),
            rs.getLong("approved"),
            rs.getLong("rejected"),
            rs.getLong("approved_days"));

    public Optional<MonthlyMetrics> findByPeriod(String period) {
        return jdbc.sql("""
                    SELECT period, created, approved, rejected, approved_days
                    FROM monthly_metrics
                    WHERE period = :period
                    """)
                .param("period", period)
                .query(METRICS_MAPPER)
                .optional();
    }

    public List<MonthlyMetrics> findAll() {
        return jdbc.sql("""
                    SELECT period, created, approved, rejected, approved_days
                    FROM monthly_metrics
                    ORDER BY period
                    """)
                .query(METRICS_MAPPER)
                .list();
    }
}