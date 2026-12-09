package com.wise.eventstream.simulation;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.*;

record TransferRequest(String id, String senderId, String recipientId,
                       String currency, long amountMinor, long timestampSec) {}

record Key(String senderId, String recipientId,
           String currency, long amountMinor) {}

record Window(long startSec, long endSec) {}

public class WiseTest {
    private static final Logger log = LoggerFactory.getLogger(WiseTest.class);

    List<String> findDuplicates(List<TransferRequest> requests) {
        Map<Key, Long> lastSeen = new HashMap<>();
        List<String> duplicates = new ArrayList<>();

        requests.stream()
                .sorted(Comparator.comparingLong(TransferRequest::timestampSec))
                .forEachOrdered(request -> {
                    var key = new Key(
                            request.senderId(), request.recipientId(),
                            request.currency(), request.amountMinor());

                    Optional.ofNullable(lastSeen.put(key, request.timestampSec()))
                            .filter(previous -> {
                                long elapsed = request.timestampSec() - previous;
                                return elapsed >= 0 && elapsed <= 60;
                            })
                            .ifPresent(previous -> duplicates.add(request.id()));
                });

        log.info("Duplicates found {} for the sliding window", String.valueOf((long) duplicates.size()) );

        return duplicates;
    }

    List<Window> mergeWindows(List<Window> windows) {
        var sorted = new ArrayList<>(windows);
        sorted.sort(Comparator.comparingLong(Window::startSec));

        var merged = new ArrayList<Window>();

        for (var window : sorted) {
            if (merged.isEmpty()) {
                merged.add(window);
                continue;
            }

            int lastIndex = merged.size() - 1;
            var last = merged.get(lastIndex);

            if (window.startSec() <= last.endSec()) {
                merged.set(lastIndex, new Window(
                        last.startSec(),
                        Math.max(last.endSec(), window.endSec())));
            } else {
                merged.add(window);
            }
        }

        return merged;
    }

    

}
