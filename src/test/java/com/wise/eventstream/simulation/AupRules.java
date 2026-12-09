package com.wise.eventstream.simulation;

import java.util.Set;

import com.wise.eventstream.simulation.Domain.Transfer;

/** Acceptable-use policy: transfers must not pay for prohibited purposes. */
final class AupRules extends Rules {
    AupRules(Set<String> prohibitedPurposes) {
        super(new ProhibitedPurpose(prohibitedPurposes));
    }

    static AupRules defaults() {
        return new AupRules(Set.of("GAMBLING", "WEAPONS"));
    }

    @Override
    public String decisionType() {
        return Domain.AUP;
    }

    private record ProhibitedPurpose(Set<String> purposes) implements Rule {
        @Override
        public String reason() {
            return "prohibited-purpose";
        }

        @Override
        public boolean rejects(Transfer transfer) {
            return purposes.contains(transfer.purpose());
        }
    }
}
