package org.jouca.idfm_gtfs_rt.generator;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;

import org.junit.jupiter.api.Test;

import com.google.transit.realtime.GtfsRealtime;

class PassedStopHistoryTest {

    private static final long NOW = 1_000_000L;

    private static GtfsRealtime.FeedEntity.Builder entity() {
        GtfsRealtime.FeedEntity.Builder e = GtfsRealtime.FeedEntity.newBuilder().setId("T1");
        e.getTripUpdateBuilder().getTripBuilder().setTripId("T1");
        return e;
    }

    private static void stop(GtfsRealtime.FeedEntity.Builder e, int seq, long arrival, long departure) {
        GtfsRealtime.TripUpdate.StopTimeUpdate.Builder s = e.getTripUpdateBuilder().addStopTimeUpdateBuilder()
                .setStopSequence(seq).setStopId("S" + seq);
        if (arrival > 0) {
            s.getArrivalBuilder().setTime(arrival);
        }
        if (departure > 0) {
            s.getDepartureBuilder().setTime(departure);
        }
    }

    @Test
    void elapsedStopsNeverSeenAheadAreNotPublished() {
        GtfsRealtime.FeedEntity.Builder e = entity();
        stop(e, 1, NOW - 900, NOW - 880);
        stop(e, 2, NOW - 10, NOW - 5);
        stop(e, 3, NOW + 60, NOW + 80);

        GtfsRealtime.FeedEntity pruned = new PassedStopHistory().apply(e.build(), NOW);

        assertEquals(1, pruned.getTripUpdate().getStopTimeUpdateCount());
        assertEquals(3, pruned.getTripUpdate().getStopTimeUpdate(0).getStopSequence());
    }

    @Test
    void aStopStillBeingDepartedFromIsKept() {
        GtfsRealtime.FeedEntity.Builder e = entity();
        stop(e, 1, NOW - 30, NOW + 30);

        GtfsRealtime.FeedEntity built = e.build();
        assertSame(built, new PassedStopHistory().apply(built, NOW));
    }

    @Test
    void tripWithOnlyElapsedStopsIsDropped() {
        GtfsRealtime.FeedEntity.Builder e = entity();
        stop(e, 1, NOW - 900, NOW - 880);
        stop(e, 2, NOW - 100, NOW - 90);

        assertNull(new PassedStopHistory().apply(e.build(), NOW));
    }

    @Test
    void scheduledTripWithoutAnyStopIsDropped() {
        assertNull(new PassedStopHistory().apply(entity().build(), NOW));
    }

    @Test
    void canceledTripWithoutStopsIsKept() {
        GtfsRealtime.FeedEntity.Builder e = entity();
        e.getTripUpdateBuilder().getTripBuilder()
                .setScheduleRelationship(GtfsRealtime.TripDescriptor.ScheduleRelationship.CANCELED);

        GtfsRealtime.FeedEntity built = e.build();
        assertSame(built, new PassedStopHistory().apply(built, NOW));
    }

    @Test
    void skippedStopsAreKeptEvenWhenElapsed() {
        GtfsRealtime.FeedEntity.Builder e = entity();
        e.getTripUpdateBuilder().addStopTimeUpdateBuilder().setStopSequence(1).setStopId("S1")
                .setScheduleRelationship(GtfsRealtime.TripUpdate.StopTimeUpdate.ScheduleRelationship.SKIPPED);
        stop(e, 2, NOW - 900, NOW - 880);
        stop(e, 3, NOW + 60, NOW + 80);

        GtfsRealtime.FeedEntity pruned = new PassedStopHistory().apply(e.build(), NOW);

        assertEquals(2, pruned.getTripUpdate().getStopTimeUpdateCount());
        assertEquals(1, pruned.getTripUpdate().getStopTimeUpdate(0).getStopSequence());
        assertEquals(3, pruned.getTripUpdate().getStopTimeUpdate(1).getStopSequence());
    }

    @Test
    void stopsWithoutAnyTimeAreKept() {
        GtfsRealtime.FeedEntity.Builder e = entity();
        stop(e, 1, 0, 0);

        GtfsRealtime.FeedEntity built = e.build();
        assertSame(built, new PassedStopHistory().apply(built, NOW));
    }

    private static long[] arrivals(GtfsRealtime.FeedEntity e) {
        return e.getTripUpdate().getStopTimeUpdateList().stream()
                .mapToLong(s -> s.getArrival().getTime()).toArray();
    }

    private static GtfsRealtime.FeedEntity trip(long... arrivalBySequence) {
        GtfsRealtime.FeedEntity.Builder e = entity();
        for (int i = 0; i < arrivalBySequence.length; i++) {
            if (arrivalBySequence[i] > 0) {
                stop(e, i + 1, arrivalBySequence[i], 0);
            }
        }
        return e.build();
    }

    @Test
    void servedStopKeepsItsLastPredictionWhenSiriNoLongerListsIt() {
        PassedStopHistory history = new PassedStopHistory();
        history.apply(trip(NOW + 100, NOW + 200, NOW + 300), NOW);
        history.apply(trip(NOW + 130, NOW + 230, NOW + 330), NOW + 60);

        GtfsRealtime.FeedEntity later = history.apply(trip(0, 0, NOW + 400), NOW + 250);

        assertArrayEquals(new long[] { NOW + 130, NOW + 230, NOW + 400 }, arrivals(later));
    }

    @Test
    void recomputedElapsedTimesDoNotRewriteTheHistory() {
        PassedStopHistory history = new PassedStopHistory();
        history.apply(trip(NOW + 100, NOW + 300), NOW);

        // Rebuilt from the timetable with another delay: the first stop is elapsed either way
        GtfsRealtime.FeedEntity later = history.apply(trip(NOW + 150, NOW + 350), NOW + 200);

        assertArrayEquals(new long[] { NOW + 100, NOW + 350 }, arrivals(later));
    }

    @Test
    void stopPassedAheadOfItsPredictionIsCappedOnceAndForAll() {
        PassedStopHistory history = new PassedStopHistory();
        history.apply(trip(NOW + 100, NOW + 300), NOW);

        history.apply(trip(0, NOW + 250), NOW + 40);
        GtfsRealtime.FeedEntity later = history.apply(trip(0, NOW + 250), NOW + 80);

        assertArrayEquals(new long[] { NOW + 40, NOW + 250 }, arrivals(later));
    }

    @Test
    void recordedTimesArePublishedForServedStops() {
        PassedStopHistory history = new PassedStopHistory();
        history.record("T1", "", trip(NOW - 300).getTripUpdate().getStopTimeUpdateList(), NOW);

        GtfsRealtime.FeedEntity result = history.apply(trip(0, NOW + 60), NOW);

        assertArrayEquals(new long[] { NOW - 300, NOW + 60 }, arrivals(result));
    }

    @Test
    void finishedTripIsDroppedEvenWithAHistory() {
        PassedStopHistory history = new PassedStopHistory();
        history.apply(trip(NOW + 100, NOW + 200), NOW);

        assertNull(history.apply(trip(NOW + 100, NOW + 200), NOW + 500));
    }

    @Test
    void anotherServiceDayDoesNotShareTheHistory() {
        PassedStopHistory history = new PassedStopHistory();
        history.apply(trip(NOW + 100, NOW + 200), NOW);
        GtfsRealtime.FeedEntity.Builder nextDay = trip(0, NOW + 300).toBuilder();
        nextDay.getTripUpdateBuilder().getTripBuilder().setStartDate("20261212");

        assertEquals(1, history.apply(nextDay.build(), NOW + 150).getTripUpdate().getStopTimeUpdateCount());
    }

    @Test
    void unseenTripIsForgotten() {
        PassedStopHistory history = new PassedStopHistory();
        history.apply(trip(NOW + 100, NOW + 5000), NOW);
        history.expire(NOW + PassedStopHistory.RETENTION_SECONDS + 1);

        GtfsRealtime.FeedEntity result = history.apply(trip(0, NOW + 5000), NOW + 2000);

        assertArrayEquals(new long[] { NOW + 5000 }, arrivals(result));
    }
}
