using System.Collections.Concurrent;
using Payments.Api.Features.IngestClaimBatch;

namespace Payments.Api.Ledger;

/// <summary>Thread-safe in-memory ledger store for local demo & deterministic unit testing.</summary>
public sealed class InMemoryPaymentLedgerStore(TimeProvider? timeProvider = null) : IPaymentLedgerStore
{
    private sealed record SagaSnapshot(
        SagaExecutionRecord Record,
        Guid PayerId,
        string ProviderNpi,
        DateTimeOffset ReservedAtUtc);

    private readonly TimeProvider _timeProvider = timeProvider ?? TimeProvider.System;
    private readonly ConcurrentDictionary<TenantPayerKey, decimal> _balances = new();
    private readonly ConcurrentDictionary<ClaimTenantKey, Guid> _idempotencyIndex = new();
    private readonly ConcurrentDictionary<Guid, SagaState> _sagaStates = new();
    private readonly ConcurrentDictionary<Guid, SagaSnapshot> _sagaRecords = new();
    private readonly ConcurrentDictionary<Guid, SagaExecutionRecord> _settledRecords = new();
    private readonly Lock _lock = new();

    public void SeedPayerBalance(Guid tenantId, Guid payerId, decimal balance) => _balances[new TenantPayerKey(tenantId, payerId)] = balance;
    public decimal GetBalance(Guid tenantId, Guid payerId) => _balances.GetValueOrDefault(new TenantPayerKey(tenantId, payerId), 0m);
    public SagaState GetSagaState(Guid sagaId) => _sagaStates[sagaId];

    public Task<(bool Success, Guid SagaId, SagaState CurrentState, string? Error)> TryReserveFundsAsync(ClaimPaymentCommand cmd, CancellationToken ct)
    {
        lock (_lock)
        {
            var key = new ClaimTenantKey(cmd.TenantId, cmd.ClaimId);
            if (_idempotencyIndex.TryGetValue(key, out var existingSagaId))
            {
                var existingState = _sagaStates.GetValueOrDefault(existingSagaId, SagaState.Reserved);

                // Already settled: the caller must return the stored outcome without re-settling.
                if (existingState == SagaState.Settled)
                    return Task.FromResult((true, existingSagaId, SagaState.Settled, (string?)null));

                // In-flight: reject concurrent duplicate execution for the same tenant+claim.
                if (existingState == SagaState.Reserved)
                    return Task.FromResult((false, existingSagaId, SagaState.Reserved, (string?)"Settlement already in progress for ClaimId"));

                // Compensated: the prior attempt released its funds, so a retry reserves cleanly.
                _idempotencyIndex.TryRemove(key, out _);
            }

            var balanceKey = new TenantPayerKey(cmd.TenantId, cmd.PayerId);
            decimal current = _balances.GetValueOrDefault(balanceKey, 0m);
            if (current < cmd.Amount)
                return Task.FromResult((false, Guid.Empty, SagaState.Compensated, (string?)"Insufficient payer liquidity"));

            _balances[balanceKey] = current - cmd.Amount;
            var sagaId = Guid.NewGuid();
            DateTimeOffset now = _timeProvider.GetUtcNow();
            var record = new SagaExecutionRecord(cmd.TenantId, sagaId, cmd.ClaimId, cmd.Amount, SagaState.Reserved, cmd.TraceId);
            _idempotencyIndex[key] = sagaId;
            _sagaStates[sagaId] = SagaState.Reserved;
            _sagaRecords[sagaId] = new SagaSnapshot(record, cmd.PayerId, cmd.ProviderNpi, now);
            return Task.FromResult((true, sagaId, SagaState.Reserved, (string?)null));
        }
    }

    public Task CompensateReservationAsync(Guid tenantId, Guid sagaId, Guid payerId, decimal amount, string? reason, bool isTransient, CancellationToken ct)
    {
        lock (_lock)
        {
            if (_sagaStates.TryGetValue(sagaId, out var state) && state == SagaState.Reserved &&
                _sagaRecords.TryGetValue(sagaId, out var snapshot) && snapshot.Record.TenantId == tenantId)
            {
                var balanceKey = new TenantPayerKey(tenantId, payerId);
                _balances[balanceKey] = _balances.GetValueOrDefault(balanceKey, 0m) + amount;
                _sagaStates[sagaId] = SagaState.Compensated;
                _sagaRecords[sagaId] = snapshot with
                {
                    Record = snapshot.Record with
                    {
                        State = SagaState.Compensated,
                        FailureReason = reason,
                        IsTransient = isTransient
                    }
                };
            }
        }
        return Task.CompletedTask;
    }

    public Task MarkSettledAsync(SagaExecutionRecord record, CancellationToken ct)
    {
        lock (_lock)
        {
            _sagaStates[record.SagaId] = SagaState.Settled;
            if (_sagaRecords.TryGetValue(record.SagaId, out var snapshot) && snapshot.Record.TenantId == record.TenantId)
            {
                _sagaRecords[record.SagaId] = snapshot with { Record = record };
            }
            else
            {
                // Keep backward-compatible behavior for direct calls in tests.
                _sagaRecords[record.SagaId] = new SagaSnapshot(record, Guid.Empty, string.Empty, _timeProvider.GetUtcNow());
            }
            _settledRecords[record.SagaId] = record;
        }
        return Task.CompletedTask;
    }

    public Task<bool> TryMarkSettledByReconciliationAsync(SagaExecutionRecord record, CancellationToken ct)
    {
        lock (_lock)
        {
            if (!_sagaStates.TryGetValue(record.SagaId, out var state) || state != SagaState.Reserved)
                return Task.FromResult(false);

            if (!_sagaRecords.TryGetValue(record.SagaId, out var snapshot) || snapshot.Record.TenantId != record.TenantId)
                return Task.FromResult(false);

            var settled = record with { State = SagaState.Settled, FailureReason = null, IsTransient = false };
            _sagaStates[record.SagaId] = SagaState.Settled;
            _sagaRecords[record.SagaId] = snapshot with { Record = settled };
            _settledRecords[record.SagaId] = settled;
            return Task.FromResult(true);
        }
    }

    public Task<SagaExecutionRecord?> GetSettledRecordAsync(Guid tenantId, Guid sagaId, CancellationToken ct)
    {
        if (_settledRecords.TryGetValue(sagaId, out var record) && record.TenantId == tenantId)
            return Task.FromResult<SagaExecutionRecord?>(record);
        return Task.FromResult<SagaExecutionRecord?>(null);
    }

    public Task<SagaExecutionRecord?> GetSagaRecordAsync(Guid tenantId, Guid sagaId, CancellationToken ct)
    {
        if (!_sagaRecords.TryGetValue(sagaId, out var snapshot) || snapshot.Record.TenantId != tenantId)
            return Task.FromResult<SagaExecutionRecord?>(null);

        SagaState current = _sagaStates.GetValueOrDefault(sagaId, snapshot.Record.State);
        return Task.FromResult<SagaExecutionRecord?>(snapshot.Record with { State = current });
    }

    public Task<IReadOnlyList<ReservedSagaCandidate>> GetStaleReservedSagasAsync(TimeSpan minAge, int maxCount, CancellationToken ct)
    {
        DateTimeOffset now = _timeProvider.GetUtcNow();
        lock (_lock)
        {
            var staleByTenant = _sagaRecords.Values
                .Where(s => _sagaStates.GetValueOrDefault(s.Record.SagaId, s.Record.State) == SagaState.Reserved)
                .Where(s => now - s.ReservedAtUtc >= minAge)
                .OrderBy(s => s.ReservedAtUtc)
                .GroupBy(s => s.Record.TenantId)
                .Select(g => g.OrderBy(s => s.ReservedAtUtc).ToList())
                .ToList();

            // Fairness: round-robin across tenants so one tenant backlog cannot starve others.
            var stale = new List<ReservedSagaCandidate>(maxCount);
            bool added;
            do
            {
                added = false;
                foreach (var bucket in staleByTenant)
                {
                    if (bucket.Count == 0) continue;
                    var s = bucket[0];
                    bucket.RemoveAt(0);
                    stale.Add(new ReservedSagaCandidate(
                        s.Record.TenantId,
                        s.Record.SagaId,
                        s.Record.ClaimId,
                        s.PayerId,
                        s.ProviderNpi,
                        s.Record.Amount,
                        s.Record.TraceId,
                        s.ReservedAtUtc));
                    added = true;
                    if (stale.Count >= maxCount) return Task.FromResult<IReadOnlyList<ReservedSagaCandidate>>(stale);
                }
            } while (added);

            return Task.FromResult<IReadOnlyList<ReservedSagaCandidate>>(stale);
        }
    }

    /// <summary>
    /// Dev/demo helper: creates a stuck Reserved saga (funds reserved, no ACH call recorded).
    /// This exists to deterministically demonstrate status-driven reconciliation.
    /// </summary>
    public (SagaExecutionRecord Record, ReservedSagaCandidate Candidate)? TryCreateStuckReservedSagaForDemo(
        Guid tenantId,
        Guid claimId,
        Guid payerId,
        string providerNpi,
        decimal amount,
        string traceId,
        DateTimeOffset reservedAtUtc)
    {
        lock (_lock)
        {
            var key = new ClaimTenantKey(tenantId, claimId);
            if (_idempotencyIndex.ContainsKey(key)) return null;

            var balanceKey = new TenantPayerKey(tenantId, payerId);
            decimal current = _balances.GetValueOrDefault(balanceKey, 0m);
            if (current < amount) return null;

            _balances[balanceKey] = current - amount;
            var sagaId = Guid.NewGuid();
            var record = new SagaExecutionRecord(tenantId, sagaId, claimId, amount, SagaState.Reserved, traceId);
            _idempotencyIndex[key] = sagaId;
            _sagaStates[sagaId] = SagaState.Reserved;
            _sagaRecords[sagaId] = new SagaSnapshot(record, payerId, providerNpi, reservedAtUtc);
            return (record, new ReservedSagaCandidate(tenantId, sagaId, claimId, payerId, providerNpi, amount, traceId, reservedAtUtc));
        }
    }
}
