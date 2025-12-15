package gr.hua.dit.click.gateway.web.rest;

import gr.hua.dit.click.gateway.service.ClickConsumer;
import gr.hua.dit.click.gateway.service.ClickProducer;

import jakarta.annotation.PreDestroy;

import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.io.IOException;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Public Click REST Controller.
 */
@RestController
@RequestMapping(value = "/api/v1/click", produces = MediaType.APPLICATION_JSON_VALUE)
public class ClickResource {

    private final ClickProducer clickProducer;
    private final ClickConsumer clickConsumer;
    private final Set<SseEmitter> emitters;
    private final AtomicBoolean shuttingDown = new AtomicBoolean(false);

    public ClickResource(final ClickProducer clickProducer, final ClickConsumer clickConsumer) {
        if (clickProducer == null) throw new NullPointerException();
        if (clickConsumer == null) throw new NullPointerException();
        this.clickProducer = clickProducer;
        this.clickConsumer = clickConsumer;
        this.emitters = ConcurrentHashMap.newKeySet();
    }

    // TODO Fix.
    @PreDestroy
    public void shutdown() {
        this.shuttingDown.set(true);
        for (final SseEmitter emitter : this.emitters) {
            try {
                emitter.send(SseEmitter.event()
                    .name("shutdown")
                    .data("Server shutting down"));
            } catch (Exception ignored) {
            } finally {
                emitter.complete();
            }
        }
        this.emitters.clear();
    }

    @PostMapping(value = "", consumes = MediaType.APPLICATION_JSON_VALUE)
    public void collect(@RequestBody final String jsonString) {
        this.clickProducer.produce(jsonString);
    }

    @GetMapping(value = "/stream", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public SseEmitter getStream() {
        if (this.shuttingDown.get()) {
            throw new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE, "Server is shutting down");
        }
        final SseEmitter emitter = new SseEmitter(0L);
        this.emitters.add(emitter);
        emitter.onCompletion(() -> this.emitters.remove(emitter));
        emitter.onTimeout(() -> this.emitters.remove(emitter));
        return emitter;
    }

    @Scheduled(fixedRate = 1000)
    public void push() {
        for (final SseEmitter e : this.emitters) {
            try {
                e.send(SseEmitter.event().data(this.clickConsumer.getUserDataLog()));
            }
            catch (IOException ex) {
                this.emitters.remove(e);
            }
        }
    }
}
