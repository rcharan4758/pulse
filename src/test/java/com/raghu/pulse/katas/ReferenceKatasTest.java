package com.raghu.pulse.katas;

/** Proves the contract is satisfiable. Stays enabled. */
class ReferenceKatasTest extends KataContractTest {
    @Override
    Katas katas() {
        return new ReferenceKatas();
    }
}
