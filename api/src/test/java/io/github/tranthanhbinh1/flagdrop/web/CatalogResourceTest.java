package io.github.tranthanhbinh1.flagdrop.web;

import static io.restassured.RestAssured.given;
import static org.hamcrest.CoreMatchers.hasItems;
import static org.hamcrest.CoreMatchers.is;

import org.junit.jupiter.api.Test;

import io.quarkus.test.junit.QuarkusTest;

@QuarkusTest
class CatalogResourceTest {
    @Test
    void returnsTheLoadedCatalog() {
        given()
                .when().get("/api/v1/catalog")
                .then()
                .statusCode(200)
                .body("constants.split_month", is("2019-02"))
                .body("metrics.id", hasItems("trips", "ride_hail_share_pct"))
                .body("zones.find { it.location_id == 74 }.crz_area", is("outside"));
    }
}
