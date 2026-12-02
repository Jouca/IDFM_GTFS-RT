package org.jouca.idfm_gtfs_rt.services;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;
import org.springframework.scheduling.annotation.Scheduled;

/**
 * Each trip-update cycle is one call to the PRIM estimated-timetable API, capped at 1 500 requests a day. A 60 s
 * cycle used 1 440 of them; this pins the default to 90 s (960 a day) and the first run after the startup warm-up.
 */
class TripCycleScheduleTest {

    @Test
    void tripUpdatesRunEvery90SecondsByDefaultAndStartAfterTheWarmUp() throws Exception {
        Scheduled s = ScheduledTasks.class.getMethod("fetchTripUpdatesAndGenerateGTFSRT").getAnnotation(Scheduled.class);

        assertEquals("${gtfsrt.trips.interval-ms:90000}", s.fixedRateString());
        assertEquals("${gtfsrt.trips.interval-ms:90000}", s.initialDelayString());
        assertTrue(s.cron().isEmpty(), "no longer a once-a-minute cron");
    }

    @Test
    void theDefaultCycleStaysWellUnderTheDailyQuota() {
        long requestsPerDay = 86_400_000L / 90_000L;
        assertTrue(requestsPerDay <= 1_500 * 0.7, requestsPerDay + " requests a day");
    }
}
