package chat.tabletop.realtime;

import jakarta.servlet.http.Cookie;
import jakarta.servlet.http.HttpServletRequest;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import org.springframework.dao.DataAccessException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.RedisScript;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;
import org.springframework.web.server.ResponseStatusException;

@Component
class ChannelAccess {
    record Identity(Long channel, Long server, long user, String sessionHash) {}

    private static final RedisScript<Long> RATE = RedisScript.of("""
            local count = redis.call('INCR', KEYS[1])
            if count == 1 then redis.call('EXPIRE', KEYS[1], ARGV[1]) end
            return count
            """, Long.class);

    private final JdbcTemplate jdbc;
    private final StringRedisTemplate redis;

    ChannelAccess(JdbcTemplate jdbc, StringRedisTemplate redis) {
        this.jdbc = jdbc;
        this.redis = redis;
    }

    Identity connect(HttpServletRequest request, boolean accountWide) {
        String sessionHash = sessionHash(request);
        if (sessionHash == null) throw new ResponseStatusException(HttpStatus.UNAUTHORIZED);
        try {
            long user = authenticatedUser(sessionHash)
                    .orElseThrow(() -> new ResponseStatusException(HttpStatus.UNAUTHORIZED));
            if (!sameOrigin(request)) throw new ResponseStatusException(HttpStatus.FORBIDDEN);
            Long channel = accountWide ? null : Long.valueOf(request.getParameter("channelId"));
            Long count = redis.execute(RATE, List.of("trpg:limit:socket:" + hash(Long.toString(user))), "60");
            if (count == null) throw new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE);
            if (count > 60) throw new ResponseStatusException(HttpStatus.TOO_MANY_REQUESTS);
            Long server = channel == null ? null : jdbc.query(
                    "SELECT server_id FROM channels WHERE id=?", (row, index) -> row.getLong(1), channel)
                    .stream().findFirst().orElseThrow(() -> new ResponseStatusException(HttpStatus.FORBIDDEN));
            var identity = new Identity(channel, server, user, sessionHash);
            if (!allowed(identity)) throw new ResponseStatusException(HttpStatus.FORBIDDEN);
            return identity;
        } catch (NumberFormatException error) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST);
        } catch (DataAccessException error) {
            throw new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE);
        }
    }

    private Optional<Long> authenticatedUser(String sessionHash) {
        return jdbc.query("""
                SELECT u.id FROM sessions s JOIN users u ON u.id=s.user_id
                WHERE s.token_hash=? AND s.expires_at>now() AND NOT u.banned
                """, (row, index) -> row.getLong(1), sessionHash).stream().findFirst();
    }

    boolean allowed(Identity identity) {
        if (identity.channel() == null) return authenticatedUser(identity.sessionHash()).isPresent();
        return !allowedSessions(identity.channel(), List.of(identity.sessionHash())).isEmpty();
    }

    Set<String> allowedSessions(long channel, List<String> sessionHashes) {
        return Set.copyOf(jdbc.queryForList("""
                SELECT auth.token_hash FROM channels c JOIN servers s ON s.id=c.server_id
                JOIN members m ON m.server_id=s.id JOIN users u ON u.id=m.user_id
                JOIN sessions auth ON auth.user_id=u.id
                WHERE c.id=? AND auth.token_hash=ANY(string_to_array(?, ',')) AND auth.expires_at>now()
                  AND NOT s.disabled AND NOT c.archived AND NOT u.banned
                  AND 'VIEW_CHANNEL'=ANY(trpg_channel_permissions(c.id,u.id))
                """, String.class, channel, String.join(",", sessionHashes)));
    }

    Set<String> serverSessions(long server, List<String> sessionHashes) {
        return Set.copyOf(jdbc.queryForList("""
                SELECT auth.token_hash FROM members m JOIN users u ON u.id=m.user_id
                JOIN sessions auth ON auth.user_id=u.id JOIN servers s ON s.id=m.server_id
                WHERE m.server_id=? AND auth.token_hash=ANY(string_to_array(?, ','))
                  AND auth.expires_at>now() AND NOT u.banned AND NOT s.disabled
                """, String.class, server, String.join(",", sessionHashes)));
    }

    void touch(long user) {
        redis.opsForValue().set("trpg:online:" + user, "1", Duration.ofSeconds(45));
    }

    private static String sessionHash(HttpServletRequest request) {
        if (request.getCookies() != null) {
            for (Cookie cookie : request.getCookies()) {
                if ("trpg_session".equals(cookie.getName())) {
                    String token = cookie.getValue();
                    return token != null && token.length() == 43 ? hash(token) : null;
                }
            }
        }
        return null;
    }

    private static String hash(String value) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256")
                    .digest(value.getBytes(StandardCharsets.UTF_8)));
        } catch (NoSuchAlgorithmException error) {
            throw new IllegalStateException(error);
        }
    }

    private static boolean sameOrigin(HttpServletRequest request) {
        String origin = request.getHeader("Origin");
        if (origin == null) return true;
        try {
            URI uri = URI.create(origin);
            String scheme = request.getScheme();
            int port = uri.getPort() == -1 ? ("https".equals(scheme) ? 443 : 80) : uri.getPort();
            return scheme.equalsIgnoreCase(uri.getScheme()) && request.getServerName().equalsIgnoreCase(uri.getHost())
                    && request.getServerPort() == port;
        } catch (IllegalArgumentException error) {
            return false;
        }
    }
}
