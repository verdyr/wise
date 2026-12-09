package com.wise.eventstream.simulation;

import java.util.List;

import com.wise.eventstream.simulation.Domain.Transfer;

/** Base for a policy made of {@link Rule}s; subclasses supply the rules and the decision type. */
abstract class Rules implements RuleSet {
    private final List<Rule> rules;

    protected Rules(Rule... rules) {
        this.rules = List.of(rules);
    }

    @Override
    public final List<String> violations(Transfer transfer) {
        return rules.stream().filter(rule -> rule.rejects(transfer)).map(Rule::reason).sorted().toList();
    }
}
