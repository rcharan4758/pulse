package com.raghu.pulse.katas;

import org.junit.jupiter.api.Disabled;

/**
 * YOUR TURN: delete the @Disabled line below, then implement YourKatas until every test is green.
 * Run just this class:  mvn test -Dtest=YourKatasTest
 */
@Disabled("Remove this line to start the katas")
class YourKatasTest extends KataContractTest {
    @Override
    Katas katas() {
        return new YourKatas();
    }
}
