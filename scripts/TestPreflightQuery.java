import com.fasterxml.jackson.databind.ObjectMapper;
import com.flight.api.service.QueryService;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.SingleConnectionDataSource;

import java.sql.Connection;
import java.sql.DriverManager;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/** Run with -ea against a local test transaction. Never commit synthetic forecasts. */
public class TestPreflightQuery {
    @SuppressWarnings("unchecked")
    static List<Map<String, Object>> rows(Map<String, Object> data, String key) {
        return (List<Map<String, Object>>) data.get(key);
    }

    public static void main(String[] args) throws Exception {
        String run = UUID.randomUUID().toString().replace("-", "");
        try (Connection conn = DriverManager.getConnection("jdbc:mysql://127.0.0.1:3306/flight_delay",
                System.getenv("MYSQL_FLIGHT_USER"), System.getenv("MYSQL_FLIGHT_PASSWORD"))) {
            conn.setAutoCommit(false);
            try {
                JdbcTemplate db = new JdbcTemplate(new SingleConnectionDataSource(conn, true));
                QueryService service = new QueryService(db);
                double[][] pairs = {{.1,.3},{.3,.15},{.3,.5},{.5,.4},{.3,.3},{.15,.18},{.1,.1},{.5,.1}};
                String[] expected = {"NEW","CLEARED","UP","DOWN","PERSISTENT","UP","STABLE","FIRST"};
                for (int i = 0; i < pairs.length; i++) {
                    for (int lead : new int[]{30,120}) {
                        db.update("INSERT INTO preflight_score (run_id,seq,horizon,airline,fl_number,origin,dest," +
                                "scheduled_time,issued_for,scored_at,deadline,speedup,model_version,score,threshold,features)" +
                                " VALUES (?,?,?,'AA',?,'JFK','DEN',NOW(),NOW(),UTC_TIMESTAMP(6)," +
                                "TIMESTAMPADD(MINUTE,?,UTC_TIMESTAMP(6)),1,'preflight-v3.2',?,?," +
                                "JSON_OBJECT('watch_threshold',0.15,'high_threshold',0.40,'raw_score',0.1," +
                                "'weather_missing',0,'explanation',JSON_ARRAY(JSON_OBJECT('group','airport','delta',0.125))))",
                                run,i+1,lead,100+i,i==7 && lead==30 ? -1 : lead,
                                pairs[i][lead==30 ? 1 : 0],lead==30 ? .2015 : .1999);
                    }
                }
                Map<String, Object> active = service.preflight(run);
                assert rows(active,"upcoming").size()==8;
                for (Map<String,Object> row : rows(active,"upcoming")) {
                    int i = ((Number)row.get("seq")).intValue()-1;
                    assert expected[i].equals(row.get("transition_type")) : row;
                    if (i==5) assert "WATCH".equals(row.get("risk"));
                    if (i==7) assert ((Number)row.get("horizon")).intValue()==120;
                }
                db.update("INSERT INTO preflight_outcome(run_id,seq,result_at,arr_delay,cancelled,diverted) " +
                        "SELECT run_id,seq,UTC_TIMESTAMP(6),IF(seq IN (1,6),20,0),seq=8,0 FROM preflight_score " +
                        "WHERE run_id=? AND horizon=120",run);
                Map<String, Object> done = service.preflight(run);
                assert rows(done,"upcoming").isEmpty();
                Map<String,Object> summary = rows(done,"flights").get(0);
                String[] fields = {"evaluated","hits","false_alarms","misses","new_count","cleared_count","persistent_count"};
                int[] counts = {7,1,4,1,1,1,3};
                for (int i=0; i<fields.length; i++)
                    assert ((Number)summary.get(fields[i])).intValue()==counts[i] : summary;
                assert "PENDING".equals(rows(done,"health").get(0).get("health"));
                assert rows(done,"results").get(0).get("explanation").toString().contains("airport");
                // Two windows with identical actuals but sharply worse recent forecasts.
                db.update("INSERT INTO preflight_score (run_id,seq,horizon,airline,fl_number,origin,dest," +
                        "scheduled_time,issued_for,scored_at,deadline,speedup,model_version,score,threshold,features) " +
                        "WITH RECURSIVE nums AS (SELECT 1 n UNION ALL SELECT n+1 FROM nums WHERE n<1000) " +
                        "SELECT ?,n+100+extra,30,'AA',1,'JFK','DEN',NOW(),NOW(),UTC_TIMESTAMP(6)," +
                        "UTC_TIMESTAMP(6)+INTERVAL 1 HOUR,1,'health-test',IF(extra=0,0.99,0.01),0.2,JSON_OBJECT() " +
                        "FROM nums CROSS JOIN (SELECT 0 extra UNION ALL SELECT 1000) offsets_test",run);
                db.update("INSERT INTO preflight_outcome(run_id,seq,result_at,arr_delay,cancelled,diverted) " +
                        "SELECT run_id,seq,UTC_TIMESTAMP(6),20,0,0 FROM preflight_score " +
                        "WHERE run_id=? AND model_version='health-test'",run);
                Map<String,Object> degraded = service.preflight(run);
                Map<String,Object> h = rows(degraded,"health").stream()
                        .filter(m -> "health-test".equals(m.get("model_version"))).findFirst().get();
                assert "WARN".equals(h.get("health")) : h;
                assert ((Number)h.get("n")).intValue()==1000;
                assert ((Number)h.get("previous_brier")).doubleValue()<0.001;
                assert ((Number)h.get("ece")).doubleValue()>0.98;
                ObjectMapper mapper = new ObjectMapper().findAndRegisterModules();
                mapper.disable(com.fasterxml.jackson.databind.SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);
                System.out.println(mapper.writeValueAsString(degraded));
                System.out.println(mapper.writeValueAsString(active));
                System.out.println(mapper.writeValueAsString(done));
            } finally {
                conn.rollback();
            }
        }
    }
}
