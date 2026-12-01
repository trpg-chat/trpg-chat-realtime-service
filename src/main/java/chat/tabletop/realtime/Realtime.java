package chat.tabletop.realtime;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import org.slf4j.LoggerFactory;
import org.springframework.context.event.ContextClosedEvent;
import org.springframework.context.event.EventListener;
import org.springframework.dao.DataAccessException;
import org.springframework.data.redis.connection.Message;
import org.springframework.data.redis.connection.MessageListener;
import org.springframework.data.redis.connection.SubscriptionListener;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Component
class Realtime implements MessageListener, SubscriptionListener {
    private static final String UNREAD_CHANGED = "{\"type\":\"unread\"}";
    private static final String PERMISSIONS_CHANGED = "{\"type\":\"permissions\"}";
    private static final String NOTIFICATIONS_CHANGED = "{\"type\":\"notifications\"}";
    enum End { ACCESS, RECONNECT }

    interface Stream {
        void ready() throws IOException;
        void send(String payload) throws IOException;
        void heartbeat() throws IOException;
        void close(End reason);
    }

    private record Connection(String key, ChannelAccess.Identity identity, Stream stream) {}

    private final Map<String, Connection> streams = new ConcurrentHashMap<>();
    private final AtomicBoolean subscribedBefore = new AtomicBoolean();
    private final AtomicBoolean resync = new AtomicBoolean();
    private final AtomicBoolean draining = new AtomicBoolean();
    private final ChannelAccess access;
    private final ObjectMapper json;

    Realtime(ChannelAccess access, ObjectMapper json) {
        this.access = access;
        this.json = json;
    }

    void register(String key, ChannelAccess.Identity identity, Stream stream) {
        var connection = new Connection(key, identity, stream);
        synchronized (connection) {
            streams.put(key, connection);
            if (!verify(connection)) return;
            try {
                access.touch(identity.user());
                stream.ready();
            } catch (IOException | IllegalStateException | DataAccessException error) {
                close(connection, End.RECONNECT);
            }
        }
    }

    void unregister(String key) {
        streams.remove(key);
    }

    int connectionCount() {
        return streams.size();
    }

    boolean canReportCapacity() {
        return subscribedBefore.get() && !draining.get();
    }

    @Override
    public void onMessage(Message notification, byte[] pattern) {
        byte[] body = notification.getBody();
        try {
            var event = json.readTree(body);
            if (event == null) return;
            switch (event.path("type").asText()) {
                case "message" -> {
                    var message = event.path("message");
                    long channel = message.path("channelId").asLong();
                    if (channel > 0) {
                        String payload = new String(body, StandardCharsets.UTF_8);
                        broadcast(channel, payload);
                        if (message.path("deleted").asBoolean()) {
                            broadcastToAccounts(channel, UNREAD_CHANGED);
                        } else if (!message.hasNonNull("editedAt")) {
                            broadcastToAccounts(channel, payload);
                        }
                    }
                }
                case "pins", "tabletop" -> {
                    long channel = event.path("channelId").asLong();
                    if (channel > 0) broadcast(channel, new String(body, StandardCharsets.UTF_8));
                }
                case "realtime-placement" -> reconnectServer(event.path("serverId").asLong());
                case "notifications" -> notifyAccounts(NOTIFICATIONS_CHANGED);
                case "read" -> notifyAccountUnread(event.path("userId").asLong());
                case "access" -> accessChanged(event.path("serverId").asLong(), event.path("formerMember").asLong());
                default -> { }
            }
        } catch (IOException error) {
            LoggerFactory.getLogger(Realtime.class).warn("Unable to decode a realtime event");
        }
    }

    private void broadcast(long channel, String payload) {
        for (var connection : streams.values()) {
            if (!Objects.equals(connection.identity().channel(), channel)) continue;
            synchronized (connection) {
                if (verify(connection)) deliver(connection, payload);
            }
        }
    }

    private void broadcastToAccounts(long channel, String payload) {
        var candidates = streams.values().stream()
                .filter(connection -> connection.identity().channel() == null)
                .toList();
        if (candidates.isEmpty()) return;
        try {
            var sessions = candidates.stream().map(connection -> connection.identity().sessionHash()).distinct().toList();
            var allowed = access.allowedSessions(channel, sessions);
            for (var connection : candidates) {
                if (allowed.contains(connection.identity().sessionHash())) deliver(connection, payload);
            }
        } catch (DataAccessException error) {
            candidates.forEach(connection -> close(connection, End.RECONNECT));
        }
    }

    private void accessChanged(long server, long formerMember) {
        var accounts = new ArrayList<Connection>();
        for (var connection : streams.values()) {
            if (verify(connection) && connection.identity().channel() == null) {
                deliver(connection, UNREAD_CHANGED);
                accounts.add(connection);
            }
        }
        if (server == 0 || accounts.isEmpty()) return;
        try {
            var hashes = accounts.stream().map(connection -> connection.identity().sessionHash()).distinct().toList();
            var allowed = access.serverSessions(server, hashes);
            for (var connection : accounts) {
                if (connection.identity().user() == formerMember || allowed.contains(connection.identity().sessionHash())) {
                    deliver(connection, PERMISSIONS_CHANGED);
                }
            }
        } catch (DataAccessException error) {
            accounts.forEach(connection -> close(connection, End.RECONNECT));
        }
    }

    private void notifyAccounts(String payload) {
        for (var connection : streams.values()) {
            if (connection.identity().channel() == null && verify(connection)) deliver(connection, payload);
        }
    }

    private void notifyAccountUnread(long user) {
        for (var connection : streams.values()) {
            if (connection.identity().channel() == null && connection.identity().user() == user) {
                synchronized (connection) {
                    if (verify(connection)) deliver(connection, UNREAD_CHANGED);
                }
            }
        }
    }

    private void deliver(Connection connection, String payload) {
        synchronized (connection) {
            if (streams.get(connection.key()) != connection || draining.get()) return;
            try {
                connection.stream().send(payload);
            } catch (IOException | IllegalStateException error) {
                close(connection, End.RECONNECT);
            }
        }
    }

    @Override
    public void onChannelSubscribed(byte[] channel, long count) {
        if (subscribedBefore.getAndSet(true)) requireResync();
    }

    void requireResync() {
        resync.set(true);
    }

    @Scheduled(fixedDelay = 15000)
    void heartbeat() {
        if (resync.getAndSet(false)) {
            // Redis Pub/Sub cannot replay gaps. Reconnecting clients reload PostgreSQL history.
            reconnectClients();
            return;
        }
        for (var connection : streams.values()) {
            synchronized (connection) {
                if (!verify(connection)) continue;
                try {
                    connection.stream().heartbeat();
                    access.touch(connection.identity().user());
                } catch (IOException | IllegalStateException | DataAccessException error) {
                    close(connection, End.RECONNECT);
                }
            }
        }
    }

    @EventListener(ContextClosedEvent.class)
    void drain() {
        draining.set(true);
        reconnectClients();
    }

    private void reconnectServer(long server) {
        for (var connection : streams.values()) {
            if (Objects.equals(connection.identity().server(), server)) close(connection, End.RECONNECT);
        }
    }

    private void reconnectClients() {
        streams.values().forEach(connection -> close(connection, End.RECONNECT));
    }

    private boolean verify(Connection connection) {
        synchronized (connection) {
            if (streams.get(connection.key()) != connection) return false;
            try {
                if (!draining.get() && access.allowed(connection.identity())) return true;
                close(connection, draining.get() ? End.RECONNECT : End.ACCESS);
            } catch (DataAccessException error) {
                close(connection, End.RECONNECT);
            }
            return false;
        }
    }

    private void close(Connection connection, End reason) {
        synchronized (connection) {
            if (streams.remove(connection.key(), connection)) connection.stream().close(reason);
        }
    }
}
