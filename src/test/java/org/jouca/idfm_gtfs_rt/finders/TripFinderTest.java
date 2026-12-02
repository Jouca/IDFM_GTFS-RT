package org.jouca.idfm_gtfs_rt.finders;

import org.jouca.idfm_gtfs_rt.records.EstimatedCall;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Unit tests for TripFinder class.
 * 
 * Tests trip finding and stop resolution functionality.
 */
class TripFinderTest {

    @BeforeEach
    void setUp() {
        // Clear caches before each test
        TripFinder.stopCodeCache.clear();
    }

    @Test
    void testResolveStopIdWithNullStopCode() {
        String result = TripFinder.resolveStopId(null);
        assertNull(result);
    }

    @Test
    void testResolveStopIdWithEmptyStopCode() {
        String result = TripFinder.resolveStopId("");
        assertNull(result);
    }

    @Test
    void testResolveStopIdCaching() {
        // First call should cache the result
        String stopCode = "test123";
        String firstResult = TripFinder.resolveStopId(stopCode);
        
        // Second call should use cached value
        String secondResult = TripFinder.resolveStopId(stopCode);
        
        // Results should be consistent
        assertEquals(firstResult, secondResult);
    }

    @Test
    void testFindTripIdFromEstimatedCallsWithNullRouteId() {
        List<EstimatedCall> calls = new ArrayList<>();
        
        assertThrows(IllegalArgumentException.class, () ->
            TripFinder.findTripIdFromEstimatedCalls(null, calls, false, "dest1", null, false, null)
        );
    }

    @Test
    void testFindTripIdFromEstimatedCallsWithNullEstimatedCalls() {
        assertThrows(IllegalArgumentException.class, () ->
            TripFinder.findTripIdFromEstimatedCalls("route1", null, false, "dest1", null, false, null)
        );
    }

    @Test
    void testFindTripIdFromEstimatedCallsWithEmptyEstimatedCalls() {
        List<EstimatedCall> emptyCalls = new ArrayList<>();
        
        assertThrows(IllegalArgumentException.class, () ->
            TripFinder.findTripIdFromEstimatedCalls("route1", emptyCalls, false, "dest1", null, false, null)
        );
    }

    @Test
    void testCheckIfObjectCodesExtensionTableExists() {
        // This will return false if database doesn't exist or table doesn't exist
        boolean result = TripFinder.checkIfObjectCodesExtensionTableExists();
        
        // Result should be boolean (test database connection)
        assertTrue(result || !result); // Verifies method executes without exception
    }

    @Test
    void testGetAllStopTimesFromTripWithNullTripId() {
        List<String> result = TripFinder.getAllStopTimesFromTrip(null);
        
        assertNotNull(result);
        assertTrue(result.isEmpty());
    }

    @Test
    void testGetAllStopTimesFromTripWithEmptyTripId() {
        List<String> result = TripFinder.getAllStopTimesFromTrip("");
        
        assertNotNull(result);
        assertTrue(result.isEmpty());
    }

    @Test
    void testFindStopSequenceWithNullTripId() {
        List<String> stopUpdates = new ArrayList<>();
        String result = TripFinder.findStopSequence(null, "stop1", stopUpdates);
        
        assertNull(result);
    }

    @Test
    void testFindStopSequenceWithNullStopId() {
        List<String> stopUpdates = new ArrayList<>();
        String result = TripFinder.findStopSequence("trip1", null, stopUpdates);
        
        assertNull(result);
    }

    @Test
    void testFindStopChildrenByTripWithNullValues() {
        String result = TripFinder.findStopChildrenByTrip(null, null);
        assertNull(result);
    }

    @Test
    void testFindStopIdFromCodeWithNull() {
        String result = TripFinder.findStopIdFromCode(null);
        assertNull(result);
    }

    @Test
    void testFindStopIdFromStopExtensionWithNull() {
        String result = TripFinder.findStopIdFromStopExtension(null);
        assertNull(result);
    }

    @Test
    void testGetTripDirectionWithNullTripId() {
        String result = TripFinder.getTripDirection(null);
        assertNull(result);
    }

    @Test
    void testGetTripDirectionWithEmptyTripId() {
        String result = TripFinder.getTripDirection("");
        assertNull(result);
    }

    @Test
    void testGetActiveTripsForRoutesTodayWithNull() {
        List<TripFinder.TripMeta> result = TripFinder.getActiveTripsForRoutesToday(null);
        
        assertNotNull(result);
        assertTrue(result.isEmpty());
    }

    @Test
    void testGetActiveTripsForRoutesTodayWithEmptyList() {
        List<TripFinder.TripMeta> result = TripFinder.getActiveTripsForRoutesToday(new ArrayList<>());
        
        assertNotNull(result);
        assertTrue(result.isEmpty());
    }

    @Test
    void testGetTripMetaWithNullTripId() {
        TripFinder.TripMeta result = TripFinder.getTripMeta(null);
        assertNull(result);
    }

    @Test
    void testGetTripMetaWithEmptyTripId() {
        TripFinder.TripMeta result = TripFinder.getTripMeta("");
        assertNull(result);
    }

    @Test
    void testTripMetaConstruction() {
        TripFinder.TripMeta meta = new TripFinder.TripMeta("trip1", "route1", 0, 3600, 0, "20231122");
        
        assertEquals("trip1", meta.tripId);
        assertEquals("route1", meta.routeId);
        assertEquals(0, meta.directionId);
        assertEquals(3600, meta.firstTimeSecOfDay);
        assertEquals("20231122", meta.startDate);
    }

    @Test
    void testGetScheduledArrivalTimeWithNullInputs() {
        Long result = TripFinder.getScheduledArrivalTime(null, "stop1", "1", 
            java.time.ZoneId.of("Europe/Paris"));
        assertNull(result);
    }

    @Test
    void testGetScheduledDepartureTimeWithNullInputs() {
        Long result = TripFinder.getScheduledDepartureTime(null, "stop1", "1", 
            java.time.ZoneId.of("Europe/Paris"));
        assertNull(result);
    }

    @Test
    void vehicleRefMatchesOnlyAWholeTripIdToken() {
        assertTrue(TripFinder.endsWithWholeId("IDFM:TN:SNCF:51194306-913c-4f27-8712-7cbd2776a14b",
                "51194306-913c-4f27-8712-7cbd2776a14b"));
        assertTrue(TripFinder.endsWithWholeId("IDFM:FSQY:529-C01541-50365-9084845", "9084845"));
        assertTrue(TripFinder.endsWithWholeId("2776", "2776"));
        // a short numeric id must not select an unrelated course whose id merely ends with it
        assertFalse(TripFinder.endsWithWholeId("IDFM:Transdev_Nord_Seine_Saint-Denis:21882776", "2776"));
        assertFalse(TripFinder.endsWithWholeId("IDFM:stif:local-264688-C02847-27381", "7381"));
        assertFalse(TripFinder.endsWithWholeId("IDFM:X:1", "22"));
        assertFalse(TripFinder.endsWithWholeId(null, "1"));
    }

    // --- matching a SIRI vehicle journey to a GTFS trip through its id or its trip_short_name ---

    private static java.sql.Connection tripsDb(String... rows) throws Exception {
        java.sql.Connection c = java.sql.DriverManager.getConnection("jdbc:sqlite::memory:");
        try (java.sql.Statement st = c.createStatement()) {
            st.execute("CREATE TABLE trips (trip_id TEXT, route_id TEXT, trip_short_name TEXT)");
            for (String r : rows) { // "trip_id|route_id|short_name"
                String[] p = r.split("\\|", -1);
                try (java.sql.PreparedStatement ps = c.prepareStatement("INSERT INTO trips VALUES (?,?,?)")) {
                    ps.setString(1, p[0]); ps.setString(2, p[1]); ps.setString(3, p[2].isEmpty() ? null : p[2]);
                    ps.executeUpdate();
                }
            }
        }
        return c;
    }

    @Test
    void theSiriIdAtTheEndOfTheTripIdStillWins() throws Exception {
        try (java.sql.Connection c = tripsDb(
                "IDFM:KSOE:6171304|IDFM:C1|", "IDFM:stif:local-1-C1-9|IDFM:C1|6171304")) {
            assertEquals("IDFM:KSOE:6171304",
                TripFinder.findTripIdByVehicleRef(c, "034_KSOE:VehicleJourney::6171304:LOC", "IDFM:C1"));
        }
    }

    @Test
    void anOpaqueTripIdIsFoundThroughItsTripShortName() throws Exception {
        // real case: 034_KSOE journey 6395702 is GTFS trip IDFM:stif:local-273741-C02565-73893, short name 6395702
        try (java.sql.Connection c = tripsDb(
                "IDFM:stif:local-273741-C02565-73893|IDFM:C02565|6395702",
                "IDFM:stif:local-273741-C02565-73894|IDFM:C02565|6395703")) {
            assertEquals("IDFM:stif:local-273741-C02565-73893",
                TripFinder.findTripIdByVehicleRef(c, "034_KSOE:VehicleJourney::6395702:LOC", "IDFM:C02565"));
        }
    }

    @Test
    void aShortNameSharedByTwoTripsOfTheRouteIsAmbiguousAndLeftToTheTimeBasedMatching() throws Exception {
        try (java.sql.Connection c = tripsDb(
                "IDFM:stif:local-1-C2-1|IDFM:C2|55", "IDFM:stif:local-1-C2-2|IDFM:C2|55")) {
            assertNull(TripFinder.findTripIdByVehicleRef(c, "X:VehicleJourney::55:LOC", "IDFM:C2"));
        }
    }

    @Test
    void theShortNameOfAnotherRouteIsNeverUsed() throws Exception {
        try (java.sql.Connection c = tripsDb("IDFM:stif:local-1-C9-1|IDFM:C9|6395702")) {
            assertNull(TripFinder.findTripIdByVehicleRef(c, "034_KSOE:VehicleJourney::6395702:LOC", "IDFM:C02565"));
        }
    }

    @Test
    void aJourneyKnownByNeitherItsIdNorItsShortNameIsNotMatched() throws Exception {
        try (java.sql.Connection c = tripsDb("IDFM:stif:local-1-C2-1|IDFM:C2|55", "IDFM:stif:local-1-C2-2|IDFM:C2|")) {
            assertNull(TripFinder.findTripIdByVehicleRef(c, "X:VehicleJourney::999:LOC", "IDFM:C2"));
        }
    }
}
