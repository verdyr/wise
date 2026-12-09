package com.wise.eventstream.simulation;

import com.wise.eventstream.simulation.Domain.Transfer;

/** A single policy check; implementations are small and stateless apart from their configuration. */
interface Rule {
    /** Machine-readable reason reported when this rule rejects a transfer. */
    String reason();

    boolean rejects(Transfer transfer);
}
