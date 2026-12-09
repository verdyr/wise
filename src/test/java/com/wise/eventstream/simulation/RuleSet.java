package com.wise.eventstream.simulation;

import java.util.List;

import com.wise.eventstream.simulation.Domain.Transfer;

/** What a decision service needs from its policy: a verdict on a transfer and the fact type it publishes. */
interface RuleSet {
    /** ProcessingReference type under which this rule set's decisions are published. */
    String decisionType();

    /** Sorted reasons of every violated rule; empty when the transfer is acceptable. */
    List<String> violations(Transfer transfer);

    default String reasons(Transfer transfer) {
        return String.join(",", violations(transfer));
    }
}
