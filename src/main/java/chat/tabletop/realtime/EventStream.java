package chat.tabletop.realtime;

import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.util.ArrayDeque;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicLong;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.task.SimpleAsyncTaskExecutor;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

@RestController
class EventStream {
    private final Realtime realtime;
    private final ChannelAccess access;
    private final Executor executor;
    private final AtomicLong nextId = new AtomicLong();

    EventStream(Realtime realtime, ChannelAccess access, @Qualifier("eventStreamExecutor") Executor executor) {
        this.realtime = realtime;
        this.access = access;
        this.executor = executor;
    }

    @GetMapping(path = "/events", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    SseEmitter events(HttpServletRequest request, HttpServletResponse response) {
        var identity = access.connect(request, "unread".equals(request.getParameter("scope")));
        response.setHeader("Cache-Control", "no-store, no-transform");
        response.setHeader("X-Accel-Buffering", "no");
        var emitter = new SseEmitter(0L);
        String key = "sse:" + nextId.incrementAndGet();
        var stream = new SseStream(emitter, executor, () -> realtime.unregister(key));
        emitter.onCompletion(stream::end);
        emitter.onError(error -> stream.end());
        emitter.onTimeout(stream::end);
        realtime.register(key, identity, stream);
        return emitter;
    }

    private static class SseStream implements Realtime.Stream {
        private static final int MAX_PENDING = 64;

        private record Frame(SseEmitter.SseEventBuilder event, boolean terminal) {}

        private final ArrayDeque<Frame> frames = new ArrayDeque<>();
        private final SseEmitter emitter;
        private final Executor executor;
        private final Runnable remove;
        private boolean flushing;
        private boolean closed;

        SseStream(SseEmitter emitter, Executor executor, Runnable remove) {
            this.emitter = emitter;
            this.executor = executor;
            this.remove = remove;
        }

        @Override
        public void ready() {
            queue(SseEmitter.event().name("ready").data("{}").reconnectTime(1000));
        }

        @Override
        public void send(String payload) {
            queue(SseEmitter.event().data(payload));
        }

        @Override
        public void heartbeat() {
            queue(SseEmitter.event().comment("heartbeat"));
        }

        private synchronized void queue(SseEmitter.SseEventBuilder frame) {
            if (closed) return;
            if (frames.size() >= MAX_PENDING) {
                close(Realtime.End.RECONNECT);
                return;
            }
            frames.add(new Frame(frame, false));
            startFlush();
        }

        @Override
        public synchronized void close(Realtime.End reason) {
            if (closed) return;
            closed = true;
            remove.run();
            frames.clear();
            String event = reason == Realtime.End.ACCESS ? "access" : "reconnect";
            frames.add(new Frame(SseEmitter.event().name(event).data("{}"), true));
            startFlush();
        }

        synchronized void end() {
            closed = true;
            frames.clear();
            remove.run();
        }

        private void startFlush() {
            if (!flushing) {
                flushing = true;
                executor.execute(this::flush);
            }
        }

        private void flush() {
            while (true) {
                Frame frame;
                synchronized (this) {
                    frame = frames.poll();
                    if (frame == null) {
                        flushing = false;
                        return;
                    }
                }
                try {
                    emitter.send(frame.event());
                } catch (IOException | IllegalStateException error) {
                    end();
                    return;
                }
                if (frame.terminal()) {
                    emitter.complete();
                    return;
                }
            }
        }
    }
}

@Configuration
class EventStreamConfig {
    @Bean(defaultCandidate = false)
    SimpleAsyncTaskExecutor eventStreamExecutor() {
        // Slow connections write independently. The Redis dispatcher only queues their frames.
        var executor = new SimpleAsyncTaskExecutor("realtime-sse-");
        executor.setVirtualThreads(true);
        return executor;
    }
}
