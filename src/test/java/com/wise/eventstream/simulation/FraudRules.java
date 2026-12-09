package com.wise.eventstream.simulation;

import java.math.BigDecimal;
import java.util.Set;

import com.wise.eventstream.simulation.Domain.Transfer;

final class FraudRules extends Rules {
    FraudRules(Set<String> watchlist, BigDecimal amountLimit) {
        super(new Watchlist(watchlist), new AmountLimit(amountLimit));
    }

    static FraudRules defaults() {
        return new FraudRules(Set.of("S-13", "S-37"), new BigDecimal("10000.00"));
    }

    @Override
    public String decisionType() {
        return Domain.FRAUD;
    }

    private record Watchlist(Set<String> senders) implements Rule {
        @Override
        public String reason() {
            return "watchlist";
        }

        @Override
        public boolean rejects(Transfer transfer) {
            return senders.contains(transfer.sender());
        }
    }

    private record AmountLimit(BigDecimal limit) implements Rule {
        @Override
        public String reason() {
            return "amount-limit";
        }

        @Override
        public boolean rejects(Transfer transfer) {
            return transfer.amount().compareTo(limit) > 0;
        }
    }
}
