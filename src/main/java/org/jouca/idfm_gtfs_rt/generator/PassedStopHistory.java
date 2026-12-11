package org.jouca.idfm_gtfs_rt.generator;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;

import com.google.transit.realtime.GtfsRealtime;
import com.google.transit.realtime.GtfsRealtime.TripUpdate.StopTimeUpdate;

/**
 * Keeps the stops a vehicle has already served in its TripUpdate until the trip is over, so that
 * consumers do not take those stops for having been on time.
 *
 * <p>SIRI Lite mostly stops listing a call once it is served, so the history has to be remembered
 * from one cycle to the next. A passed stop carries either the times SIRI recorded for it
 * ({@link #record}) or the last prediction published while it was still ahead. The elapsed times of
 * trips re-emitted from the cache or rebuilt from the timetable are never published as such: they
 * are recomputed from a later delay and say nothing about what happened at the stop.
 *
 * <p>A trip with no upcoming stop left is finished, and is dropped.
 */
final class PassedStopHistory {

    /** A trip not seen for this long is forgotten. */
    static final long RETENTION_SECONDS = 30 * 60L;

    private static final class Trip {
        final TreeMap<Integer, StopTimeUpdate> stops = new TreeMap<>();
        long lastSeen;
    }

    private final Map<String, Trip> trips = new ConcurrentHashMap<>();

    /** Remembers the times observed at stops the vehicle has served. */
    void record(String tripId, String startDate, List<StopTimeUpdate> observed, long now) {
        if (observed.isEmpty()) {
            return;
        }
        Trip trip = trip(tripId, startDate, now);
        synchronized (trip) {
            observed.forEach(stu -> trip.stops.put(stu.getStopSequence(), stu));
        }
    }

    /**
     * @return the entity with its passed stops restored from the history, the same instance when
     *         nothing changed, or {@code null} when nothing meaningful is left to publish
     */
    GtfsRealtime.FeedEntity apply(GtfsRealtime.FeedEntity entity, long now) {
        if (!entity.hasTripUpdate()) {
            return entity;
        }
        GtfsRealtime.TripUpdate update = entity.getTripUpdate();
        GtfsRealtime.TripDescriptor descriptor = update.getTrip();
        // A cancelled trip is meaningful without any stop
        if (descriptor.getScheduleRelationship() == GtfsRealtime.TripDescriptor.ScheduleRelationship.CANCELED) {
            return entity;
        }

        List<StopTimeUpdate> current = update.getStopTimeUpdateList();
        int firstUpcoming = 0;
        while (firstUpcoming < current.size() && !isUpcoming(current.get(firstUpcoming), now)) {
            firstUpcoming++;
        }

        List<StopTimeUpdate> result = new ArrayList<>(current.size());
        // The stop sequences of an added trip are renumbered every cycle: they cannot be remembered
        if (firstUpcoming == current.size()
                || descriptor.getScheduleRelationship() == GtfsRealtime.TripDescriptor.ScheduleRelationship.ADDED) {
            current.stream().filter(stu -> !isElapsed(stu, now)).forEach(result::add);
        } else {
            Trip trip = trip(descriptor.getTripId(), descriptor.getStartDate(), now);
            synchronized (trip) {
                result.addAll(passedStops(trip, current, firstUpcoming, now));
                for (StopTimeUpdate stu : current.subList(firstUpcoming, current.size())) {
                    if (!isElapsed(stu, now)) {
                        result.add(stu);
                        trip.stops.put(stu.getStopSequence(), stu);
                    }
                }
            }
        }

        if (result.isEmpty()) {
            return null;
        }
        if (result.equals(current)) {
            return entity;
        }
        GtfsRealtime.FeedEntity.Builder builder = entity.toBuilder();
        builder.getTripUpdateBuilder().clearStopTimeUpdate().addAllStopTimeUpdate(result);
        return builder.build();
    }

    /** Forgets the trips that have not been seen for {@link #RETENTION_SECONDS}. */
    void expire(long now) {
        trips.values().removeIf(trip -> now - trip.lastSeen > RETENTION_SECONDS);
    }

    private Trip trip(String tripId, String startDate, long now) {
        Trip trip = trips.computeIfAbsent(tripId + "|" + startDate, k -> new Trip());
        trip.lastSeen = now;
        return trip;
    }

    /** The stops before the first upcoming one, in stop sequence order. */
    private static List<StopTimeUpdate> passedStops(Trip trip, List<StopTimeUpdate> current, int firstUpcoming,
            long now) {
        StopTimeUpdate next = current.get(firstUpcoming);
        TreeMap<Integer, StopTimeUpdate> passed =
                new TreeMap<>(trip.stops.headMap(next.getStopSequence()));
        // A stop known to be skipped keeps that status, whatever was predicted for it before
        current.subList(0, firstUpcoming).stream()
                .filter(PassedStopHistory::isSkipped)
                .forEach(stu -> passed.put(stu.getStopSequence(), stu));

        // A vehicle running ahead of its last prediction has passed the stop by now, and before the next one
        long ceiling = Math.min(now, next.hasArrival() ? next.getArrival().getTime() : next.getDeparture().getTime());
        List<StopTimeUpdate> result = new ArrayList<>(passed.size());
        for (StopTimeUpdate stu : passed.descendingMap().values()) {
            StopTimeUpdate.Builder capped = stu.toBuilder();
            if (capped.hasDeparture()) {
                ceiling = Math.min(ceiling, capped.getDeparture().getTime());
                capped.getDepartureBuilder().setTime(ceiling);
            }
            if (capped.hasArrival()) {
                ceiling = Math.min(ceiling, capped.getArrival().getTime());
                capped.getArrivalBuilder().setTime(ceiling);
            }
            StopTimeUpdate kept = capped.build();
            // Stored capped, so that the value does not move again on the next cycles
            trip.stops.put(kept.getStopSequence(), kept);
            result.add(kept);
        }
        Collections.reverse(result);
        return result;
    }

    private static boolean isSkipped(StopTimeUpdate stu) {
        return stu.getScheduleRelationship() == StopTimeUpdate.ScheduleRelationship.SKIPPED;
    }

    private static long latestTime(StopTimeUpdate stu) {
        return Math.max(stu.hasArrival() ? stu.getArrival().getTime() : 0,
                stu.hasDeparture() ? stu.getDeparture().getTime() : 0);
    }

    private static boolean isUpcoming(StopTimeUpdate stu, long now) {
        return !isSkipped(stu) && latestTime(stu) >= now;
    }

    private static boolean isElapsed(StopTimeUpdate stu, long now) {
        // SKIPPED stops carry no prediction and their status is worth keeping
        long latest = latestTime(stu);
        return !isSkipped(stu) && latest > 0 && latest < now;
    }
}
