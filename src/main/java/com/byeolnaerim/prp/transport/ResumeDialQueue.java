package com.byeolnaerim.prp.transport;

import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

/** State is confined to the single resume timer. Admission only dispatches to a link's event loop. */
final class ResumeDialQueue {
    private final ScheduledExecutorService timer;
    private final Map<Object, Group> groups = new HashMap<>();

    ResumeDialQueue(ScheduledExecutorService timer) { this.timer = timer; }

    Ticket schedule(Object scope, long delay, Consumer<Ticket> start) {
        Ticket ticket = new Ticket(start);
        ticket.timerTask = timer.schedule(() -> {
            Group group = groups.computeIfAbsent(scope, Group::new);
            ticket.group = group;
            group.waiting.add(ticket);
            group.drain();
        }, delay, TimeUnit.MILLISECONDS);
        return ticket;
    }

    final class Ticket {
        private final Consumer<Ticket> start;
        private ScheduledFuture<?> timerTask;
        private Group group;

        private Ticket(Consumer<Ticket> start) { this.start = start; }

        void cancel() {
            timerTask.cancel(false);
            timer.execute(() -> {
                if (group != null && group.waiting.remove(this)) {
                    group.drain();
                    group = null;
                }
            });
        }

        void finish(boolean failed) { complete(failed, !failed); }

        void discard() { complete(false, false); }

        private void complete(boolean failed, boolean succeeded) {
            timer.execute(() -> {
                if (group == null) return;
                Group owner = group;
                group = null;
                owner.active--;
                if (failed) {
                    owner.healthy = false;
                    owner.backoff();
                } else if (succeeded) {
                    owner.healthy = true;
                    owner.failures = 0;
                }
                owner.drain();
            });
        }
    }

    private final class Group {
        private final Object key;
        private final LinkedHashSet<Ticket> waiting = new LinkedHashSet<>();
        private int active, failures;
        private boolean healthy;
        private ScheduledFuture<?> pause;

        Group(Object key) { this.key = key; }

        void drain() {
            if (pause != null) return;
            if (active == 0 && waiting.isEmpty()) {
                groups.remove(key);
                return;
            }
            while (active < (healthy ? 3 : 1) && !waiting.isEmpty()) {
                active++;
                Ticket ticket = waiting.removeFirst();
                ticket.start.accept(ticket);
            }
        }

        void backoff() {
            failures = Math.min(5, failures + 1);
            if (pause != null) return;
            long base = 100L << (failures - 1);
            pause = timer.schedule(() -> {
                pause = null;
                drain();
            }, ThreadLocalRandom.current().nextLong(base * 3 / 4, base * 5 / 4), TimeUnit.MILLISECONDS);
        }
    }
}
