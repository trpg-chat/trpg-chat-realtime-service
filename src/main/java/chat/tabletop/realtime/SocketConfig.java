package chat.tabletop.realtime;

import java.io.IOException;
import java.util.Map;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.actuate.health.Health;
import org.springframework.boot.actuate.health.HealthIndicator;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.task.SimpleAsyncTaskExecutor;
import org.springframework.data.redis.connection.RedisConnectionFactory;
import org.springframework.data.redis.listener.ChannelTopic;
import org.springframework.data.redis.listener.RedisMessageListenerContainer;
import org.springframework.http.HttpStatus;
import org.springframework.http.server.ServerHttpRequest;
import org.springframework.http.server.ServerHttpResponse;
import org.springframework.http.server.ServletServerHttpRequest;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.scheduling.concurrent.ThreadPoolTaskExecutor;
import org.springframework.web.server.ResponseStatusException;
import org.springframework.web.socket.CloseStatus;
import org.springframework.web.socket.PingMessage;
import org.springframework.web.socket.TextMessage;
import org.springframework.web.socket.WebSocketHandler;
import org.springframework.web.socket.WebSocketSession;
import org.springframework.web.socket.config.annotation.EnableWebSocket;
import org.springframework.web.socket.config.annotation.WebSocketConfigurer;
import org.springframework.web.socket.config.annotation.WebSocketHandlerRegistry;
import org.springframework.web.socket.handler.ConcurrentWebSocketSessionDecorator;
import org.springframework.web.socket.handler.TextWebSocketHandler;
import org.springframework.web.socket.server.HandshakeInterceptor;

@Configuration
@EnableWebSocket
@EnableScheduling
class SocketConfig implements WebSocketConfigurer {
    private final Realtime realtime;
    private final ChannelAccess access;

    SocketConfig(Realtime realtime, ChannelAccess access) {
        this.realtime = realtime;
        this.access = access;
    }

    @Bean(defaultCandidate = false)
    ThreadPoolTaskExecutor realtimeDispatchExecutor() {
        var executor = new ThreadPoolTaskExecutor();
        executor.setCorePoolSize(1);
        executor.setMaxPoolSize(1);
        executor.setQueueCapacity(512);
        executor.setThreadNamePrefix("realtime-dispatch-");
        executor.setRejectedExecutionHandler((task, pool) -> realtime.requireResync());
        return executor;
    }

    @Bean(defaultCandidate = false)
    SimpleAsyncTaskExecutor realtimeSubscriptionExecutor() {
        return new SimpleAsyncTaskExecutor("realtime-subscription-");
    }

    @Bean
    RedisMessageListenerContainer realtimeSubscriptions(RedisConnectionFactory connections,
            @Qualifier("realtimeDispatchExecutor") ThreadPoolTaskExecutor dispatch,
            @Qualifier("realtimeSubscriptionExecutor") SimpleAsyncTaskExecutor subscription) {
        var listener = new RedisMessageListenerContainer();
        listener.setConnectionFactory(connections);
        listener.setTaskExecutor(dispatch);
        listener.setSubscriptionExecutor(subscription);
        listener.addMessageListener(realtime, new ChannelTopic("trpg-chat:realtime:v1"));
        return listener;
    }

    @Bean
    HealthIndicator realtimeSubscriptionHealth(RedisMessageListenerContainer realtimeSubscriptions) {
        return () -> realtimeSubscriptions.isListening() ? Health.up().build() : Health.down().build();
    }

    @Override
    public void registerWebSocketHandlers(WebSocketHandlerRegistry registry) {
        registry.addHandler(new LegacySocket(), "/ws").addInterceptors(new HandshakeInterceptor() {
            @Override
            public boolean beforeHandshake(ServerHttpRequest request, ServerHttpResponse response,
                    WebSocketHandler handler, Map<String, Object> attributes) {
                if (!(request instanceof ServletServerHttpRequest servlet)) {
                    response.setStatusCode(HttpStatus.BAD_REQUEST);
                    return false;
                }
                try {
                    attributes.put("identity", access.connect(servlet.getServletRequest(), false));
                    return true;
                } catch (ResponseStatusException error) {
                    response.setStatusCode(error.getStatusCode());
                    return false;
                }
            }

            @Override
            public void afterHandshake(ServerHttpRequest request, ServerHttpResponse response,
                    WebSocketHandler handler, Exception error) {}
        });
    }

    private class LegacySocket extends TextWebSocketHandler {
        @Override
        public void afterConnectionEstablished(WebSocketSession socket) {
            socket.setTextMessageSizeLimit(1024);
            var identity = (ChannelAccess.Identity) socket.getAttributes().get("identity");
            var stream = new LegacyStream(new ConcurrentWebSocketSessionDecorator(socket, 5000, 64 * 1024));
            realtime.register("ws:" + socket.getId(), identity, stream);
        }

        @Override
        public void afterConnectionClosed(WebSocketSession socket, CloseStatus status) {
            realtime.unregister("ws:" + socket.getId());
        }

        @Override
        public void handleTransportError(WebSocketSession socket, Throwable error) throws IOException {
            realtime.unregister("ws:" + socket.getId());
            socket.close(CloseStatus.SERVER_ERROR);
        }
    }

    private record LegacyStream(WebSocketSession socket) implements Realtime.Stream {
        @Override
        public void ready() {}

        @Override
        public void send(String payload) throws IOException {
            socket.sendMessage(new TextMessage(payload));
        }

        @Override
        public void heartbeat() throws IOException {
            socket.sendMessage(new PingMessage());
        }

        @Override
        public void close(Realtime.End reason) {
            try {
                socket.close(reason == Realtime.End.ACCESS ? CloseStatus.POLICY_VIOLATION : CloseStatus.SERVICE_RESTARTED);
            } catch (IOException ignored) {
                // The transport may already be closed.
            }
        }
    }
}
