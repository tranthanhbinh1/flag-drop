package io.github.tranthanhbinh1.flagdrop.web;

import static io.restassured.RestAssured.given;
import static org.hamcrest.CoreMatchers.is;
import org.junit.jupiter.api.Test;

import io.quarkus.test.junit.QuarkusTest;

@QuarkusTest
class StatusResourceTest {
    @Test
    void reportsTheLoadedSnapshot() {
        given()
                .when().get("/api/v1/status")
                .then()
                .statusCode(200)
                .body("snapshot_id", is("fixture-1"))
                .body("latest_months.yellow", is("2019-06"))
                .body("latest_months.car_service", is("2019-02"))
                .body("latest_months.car_service", is("2019-02"))
                .body("built_at", is("2026-12-24T00:00:00Z"));
    }
}
