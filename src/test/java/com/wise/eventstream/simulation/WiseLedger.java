package com.wise.eventstream.simulation;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.*;

public class WiseLedger {
    private record Transfer(String debitAccount, String creditAccount, long amountMinor) {}

    private final Map<String, Long> balances;
    private final Map<String, Transfer> postedTransfers = new HashMap<>();

    WiseLedger(Map<String, Long> openingBalances) {
        Objects.requireNonNull(openingBalances, "openingBalances");
        var copy = new HashMap<>(openingBalances);

        copy.forEach((accountId, amount) -> {
            if (accountId == null || accountId.isBlank()) {
                throw new IllegalArgumentException("Account ID must not be blank");
            }
            if (amount == null || amount < 0) {
                throw new IllegalArgumentException(
                        "Opening balance must be non-negative for " + accountId);
            }
        });

        this.balances = copy;
    }

    synchronized void post(String transferId, String debitAccount, String creditAccount, long amountMinor) {
        // Check the transfer ID and validate the request.
        // Calculate both new balances before changing either one.
        // Apply both balances and record the successful transfer.
        requireId(transferId, "transferId");
        requireId(debitAccount, "debitAccount");
        requireId(creditAccount, "creditAccount");

        if (amountMinor <= 0) {
            throw new IllegalArgumentException("Amount must be positive");
        }
        if (debitAccount.equals(creditAccount)) {
            throw new IllegalArgumentException("Debit account must not be the same");
        }
        var transfer = new Transfer(debitAccount, creditAccount, amountMinor);
        var previous = postedTransfers.get(transferId);
        if (previous != null) {
            if (previous.equals(transfer)) {
                return;
            }
            throw new IllegalArgumentException("Transfer must not be the same");
        }

        long debit = balance(debitAccount);
        long credit = balance(creditAccount);
        if (debit < amountMinor) {
            throw new IllegalArgumentException("Debit account must not be overdrafted");
        }
        long newDebit = balance(debitAccount) - amountMinor;
        long newCredit = Math.addExact(credit, amountMinor);
        balances.put(debitAccount, newDebit);
        balances.put(creditAccount, newCredit);
        postedTransfers.put(transferId, transfer);

    }

    long balance(String accountId) {
        requireId(accountId, "accountId");
        if (!balances.containsKey(accountId)) {
            throw new IllegalArgumentException("Account ID does not exist");
        }
        return balances.get(accountId);
    }

    private static void requireId(String value, String field) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(field + " must not be blank");
        }
    }
}
