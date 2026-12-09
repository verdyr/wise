package com.wise.eventstream.simulation;

import java.math.BigDecimal;

import com.wise.eventstream.simulation.Domain.Transfer;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class RulesTest {
    private final RuleSet fraud = FraudRules.defaults();
    private final RuleSet aup = AupRules.defaults();

    @Test
    void acceptableTransferHasNoViolations() {
        var transfer = transfer("S-1", "10000.00", "RENT");
        assertThat(fraud.violations(transfer)).isEmpty();
        assertThat(aup.violations(transfer)).isEmpty();
    }

    @Test
    void fraudRulesReportEveryViolatedRule() {
        assertThat(fraud.violations(transfer("S-13", "10.00", "RENT"))).containsExactly("watchlist");
        assertThat(fraud.violations(transfer("S-1", "10000.01", "RENT"))).containsExactly("amount-limit");
        assertThat(fraud.violations(transfer("S-37", "20000.00", "RENT"))).containsExactly("amount-limit", "watchlist");
    }

    @Test
    void aupRulesRejectProhibitedPurposesOnly() {
        assertThat(aup.violations(transfer("S-1", "10.00", "GAMBLING"))).containsExactly("prohibited-purpose");
        assertThat(aup.violations(transfer("S-13", "99999.00", "SALARY"))).isEmpty();
    }

    @Test
    void ruleSetsDeclareTheirDecisionType() {
        assertThat(fraud.decisionType()).isEqualTo("fraud-check");
        assertThat(aup.decisionType()).isEqualTo("aup-check");
    }

    @Test
    void mergedReasonsAreSortedAndDeduplicated() {
        assertThat(Domain.reasons("watchlist,amount-limit", "prohibited-purpose", "", "watchlist"))
                .isEqualTo("amount-limit,prohibited-purpose,watchlist");
    }

    private static Transfer transfer(String sender, String amount, String purpose) {
        return new Transfer("T-1", sender, new BigDecimal(amount), "EUR", purpose);
    }
}
