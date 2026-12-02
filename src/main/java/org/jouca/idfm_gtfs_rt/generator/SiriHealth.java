package org.jouca.idfm_gtfs_rt.generator;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Deque;
import java.util.List;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

/**
 * Judges whether what IDFM's SIRI Lite API returned can be trusted enough to rebuild the feed from it.
 * <p>
 * On 1 December 2026 the API answered HTTP 504/500 for 65 minutes, then restarted from an empty state (0 journeys,
 * then a few dozen, then hundreds) and refilled over two hours. Rebuilding the feed from such a payload wipes
 * every real-time prediction, and not rebuilding it at all froze the feed with ever older predictions. Two rules:
 * <ul>
 *   <li><b>Volume guard</b>: a payload that suddenly holds less than {@value #COLLAPSE_RATIO} of the recent median
 *       is held back (the previous feed keeps being served), for at most {@value #MAX_HOLD_CYCLES} cycles in a row:
 *       beyond that the new level is taken as real.</li>
 *   <li><b>Degraded mode</b>: after {@value #DEGRADE_AFTER_FAILURES} failed fetches in a row, the feed is rebuilt
 *       without any real-time data (timetable and closures only) instead of serving predictions that are by then
 *       a quarter of an hour old.</li>
 * </ul>
 * Normal evening and night declines are gradual and stay far above the threshold; the guard is also inactive
 * while the recent median is small (deep night).
 */
final class SiriHealth {

    enum Verdict { PUBLISH, HOLD }

    static final double COLLAPSE_RATIO = 0.3;
    /** Not enough history, or a median this low, and the guard stays out of the way (deep night is small anyway). */
    static final int MIN_HISTORY = 5;
    static final int MIN_REFERENCE = 1000;
    static final int MAX_HOLD_CYCLES = 10;
    static final int DEGRADE_AFTER_FAILURES = 10;
    static final int HISTORY_SIZE = 30;

    private final Deque<Integer> history = new ArrayDeque<>();
    private int heldInARow;
    private int failuresInARow;

    /** Decides what to do with a payload that was fetched successfully. */
    synchronized Verdict onPayload(int journeys) {
        failuresInARow = 0;
        int median = median();
        boolean collapse = history.size() >= MIN_HISTORY && median >= MIN_REFERENCE
                && journeys < COLLAPSE_RATIO * median;
        if (collapse && heldInARow < MAX_HOLD_CYCLES) {
            heldInARow++;
            return Verdict.HOLD;
        }
        heldInARow = 0;
        history.addLast(journeys);
        while (history.size() > HISTORY_SIZE) {
            history.removeFirst();
        }
        return Verdict.PUBLISH;
    }

    /** Records a failed fetch; returns true once the feed should be published in degraded mode. */
    synchronized boolean onFetchFailure() {
        failuresInARow++;
        return failuresInARow >= DEGRADE_AFTER_FAILURES;
    }

    synchronized int heldInARow() {
        return heldInARow;
    }

    synchronized int failuresInARow() {
        return failuresInARow;
    }

    synchronized int median() {
        if (history.isEmpty()) {
            return 0;
        }
        List<Integer> sorted = new ArrayList<>(history);
        Collections.sort(sorted);
        return sorted.get(sorted.size() / 2);
    }

    /** Number of journeys in a SIRI Lite payload, 0 when the expected structure is missing. */
    static int journeyCount(JsonNode siri) {
        return siri.path("Siri").path("ServiceDelivery").path("EstimatedTimetableDelivery").path(0)
                .path("EstimatedJourneyVersionFrame").path(0).path("EstimatedVehicleJourney").size();
    }

    /** A payload with the usual structure and no journey, used to publish without real-time data. */
    static JsonNode emptyPayload() {
        try {
            return new ObjectMapper().readTree(
                    "{\"Siri\":{\"ServiceDelivery\":{\"EstimatedTimetableDelivery\":[{\"EstimatedJourneyVersionFrame\":"
                            + "[{\"EstimatedVehicleJourney\":[]}]}]}}}");
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }
}
