package org.jouca.idfm_gtfs_rt.generator;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import com.fasterxml.jackson.databind.ObjectMapper;

class SiriHealthTest {

    private static SiriHealth withHistory(int level) {
        SiriHealth h = new SiriHealth();
        for (int i = 0; i < SiriHealth.MIN_HISTORY; i++) {
            assertEquals(SiriHealth.Verdict.PUBLISH, h.onPayload(level));
        }
        return h;
    }

    @Test
    void normalPayloadsAreAlwaysPublishedAndEmptyHistoryNeverHoldsAnything() {
        SiriHealth h = new SiriHealth();
        assertEquals(SiriHealth.Verdict.PUBLISH, h.onPayload(0), "nothing to compare with yet");
        assertEquals(SiriHealth.Verdict.PUBLISH, h.onPayload(13_000));
    }

    @Test
    void aGradualEveningDeclineIsNeverHeldBack() {
        SiriHealth h = withHistory(13_000);
        for (int n = 12_000; n >= 4_000; n -= 500) {
            assertEquals(SiriHealth.Verdict.PUBLISH, h.onPayload(n), "decline step " + n);
        }
    }

    @Test
    void theRestartFromEmptyOfDecember1stIsHeldBack() {
        // 13.5k journeys, then the API came back empty and refilled: 0, 4, 18, 34, 318, 492...
        SiriHealth h = withHistory(13_500);
        for (int n : new int[] {0, 4, 18, 34, 34, 318, 492}) {
            assertEquals(SiriHealth.Verdict.HOLD, h.onPayload(n), "payload of " + n + " journeys");
        }
        assertEquals(7, h.heldInARow());
    }

    @Test
    void aPayloadIsHeldBackAtMostTenCyclesThenTheNewLevelIsTakenAsReal() {
        SiriHealth h = withHistory(13_500);
        for (int i = 0; i < SiriHealth.MAX_HOLD_CYCLES; i++) {
            assertEquals(SiriHealth.Verdict.HOLD, h.onPayload(500));
        }
        assertEquals(SiriHealth.Verdict.PUBLISH, h.onPayload(500), "no more waiting after ten cycles");
        assertEquals(0, h.heldInARow());
    }

    @Test
    void recoveryResetsTheHoldCounter() {
        SiriHealth h = withHistory(13_500);
        h.onPayload(10);
        h.onPayload(10);
        assertEquals(SiriHealth.Verdict.PUBLISH, h.onPayload(12_000));
        assertEquals(0, h.heldInARow());
    }

    @Test
    void theGuardStaysOutOfTheWayWhenTheRecentLevelIsAlreadySmall() {
        // deep night: a few hundred journeys is normal, going lower must not hold the feed
        SiriHealth h = withHistory(800);
        assertEquals(SiriHealth.Verdict.PUBLISH, h.onPayload(100));
    }

    @Test
    void theMedianIsRobustToASingleOddValueAndHistoryIsBounded() {
        SiriHealth h = withHistory(10_000);
        h.onPayload(30_000);
        assertEquals(10_000, h.median());
        for (int i = 0; i < 100; i++) {
            h.onPayload(10_000);
        }
        assertEquals(10_000, h.median());
    }

    @Test
    void degradedModeStartsAfterTenFailedFetchesInARowAndASuccessResetsTheCount() {
        SiriHealth h = new SiriHealth();
        for (int i = 1; i < SiriHealth.DEGRADE_AFTER_FAILURES; i++) {
            assertFalse(h.onFetchFailure(), "failure " + i);
        }
        assertTrue(h.onFetchFailure(), "tenth failure");
        assertTrue(h.onFetchFailure(), "and it stays degraded while the outage lasts");
        h.onPayload(10_000);
        assertEquals(0, h.failuresInARow());
        assertFalse(h.onFetchFailure());
    }

    @Test
    void journeyCountReadsThePayloadAndIsZeroForAMalformedOne() throws Exception {
        ObjectMapper m = new ObjectMapper();
        assertEquals(2, SiriHealth.journeyCount(m.readTree(
            "{\"Siri\":{\"ServiceDelivery\":{\"EstimatedTimetableDelivery\":[{\"EstimatedJourneyVersionFrame\":"
            + "[{\"EstimatedVehicleJourney\":[{},{}]}]}]}}}")));
        assertEquals(0, SiriHealth.journeyCount(m.readTree("{}")));
        assertEquals(0, SiriHealth.journeyCount(SiriHealth.emptyPayload()));
    }

    @Test
    void theEmptyPayloadHasTheStructureTheGeneratorExpects() throws Exception {
        java.lang.reflect.Method m = TripUpdateGenerator.class.getDeclaredMethod("extractEntitiesFromSiriLite",
            com.fasterxml.jackson.databind.JsonNode.class);
        m.setAccessible(true);
        assertEquals(0, ((java.util.List<?>) m.invoke(new TripUpdateGenerator(), SiriHealth.emptyPayload())).size());
    }
}
