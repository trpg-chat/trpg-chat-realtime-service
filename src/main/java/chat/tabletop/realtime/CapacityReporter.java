package chat.tabletop.realtime;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.UUID;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.ContextClosedEvent;
import org.springframework.context.event.EventListener;
import org.springframework.dao.DataAccessException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Component
class CapacityReporter {
    private static final long FRESHNESS_MILLIS = 45_000;
    private record Observation(String value, long time) {}

    private final ArrayDeque<Observation> published = new ArrayDeque<>();
    private boolean retired;
    private final String id = UUID.randomUUID().toString();
    private final String key;
    private final String node;
    private final int target;
    private final StringRedisTemplate redis;
    private final Realtime realtime;

    CapacityReporter(StringRedisTemplate redis, Realtime realtime,
                     @Value("${REALTIME_POOL:default}") String pool,
                     @Value("${REALTIME_NODE:local}") String node,
                     @Value("${REALTIME_CONNECTION_TARGET:200}") int target) {
        if (target < 1) throw new IllegalArgumentException("REALTIME_CONNECTION_TARGET must be positive");
        this.key = "trpg:realtime:capacity:" + pool;
        this.redis = redis;
        this.realtime = realtime;
        this.node = node;
        this.target = target;
    }

    @EventListener(ApplicationReadyEvent.class)
    @Scheduled(initialDelay = 10000, fixedDelay = 10000)
    synchronized void report() {
        if (retired || !realtime.canReportCapacity()) return;
        long now = Instant.now().toEpochMilli();
        String sample = id + "|" + node + "|" + realtime.connectionCount() + "|" + target + "|" + now;
        try {
            var samples = redis.opsForZSet();
            samples.add(key, sample, now);
            published.addLast(new Observation(sample, now));
            long stale = now - FRESHNESS_MILLIS;
            published.removeIf(observation -> observation.time() <= stale);
            samples.removeRangeByScore(key, Double.NEGATIVE_INFINITY, stale);
            redis.expire(key, Duration.ofMillis(FRESHNESS_MILLIS * 2));
        } catch (DataAccessException unavailable) {
            LoggerFactory.getLogger(CapacityReporter.class).warn("Unable to report realtime capacity");
        }
    }

    @EventListener(ContextClosedEvent.class)
    synchronized void retire() {
        retired = true;
        if (published.isEmpty()) return;
        try {
            redis.opsForZSet().remove(key, published.stream().map(Observation::value).toArray());
        } catch (DataAccessException unavailable) {
            LoggerFactory.getLogger(CapacityReporter.class).warn("Unable to retire realtime capacity");
        }
    }
}
