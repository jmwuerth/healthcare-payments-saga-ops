using System.Data;
using System.Data.Common;
using System.Diagnostics.CodeAnalysis;
using System.Globalization;
using System.Linq;
using System.Text;
using Payments.Api.IngestDeadLetter;

namespace Payments.Tests;

public sealed class SqlIngestDeadLetterStoreTests
{
    [Fact]
    public async Task SaveAndSnapshot_ShouldMapRows_AndBuildCommands()
    {
        var conn = new FakeDbConnection();
        conn.EnqueueNonQueryResult(1);
        conn.EnqueueReaderResult(new[]
        {
            Row(Guid.NewGuid(), TestTenant.Default, (byte)IngestDeadLetterStatus.Quarantined, false, 0, null, null)
        });

        var store = new SqlIngestDeadLetterStore(() => conn);
        IngestDeadLetterFrame frame = IngestDeadLetterFrameFactory.Create(TestTenant.Default, "trace", "MalformedFrame", new FormatException("bad"), Encoding.UTF8.GetBytes("{bad}"), DateTimeOffset.UtcNow);
        await store.SaveAsync(frame, CancellationToken.None);

        IReadOnlyList<IngestDeadLetterFrame> rows = store.Snapshot(TestTenant.Default);
        Assert.Single(rows);
        Assert.Contains(conn.Commands, c => c.CommandText.Contains("INSERT INTO dbo.IngestDeadLetterFrames", StringComparison.Ordinal));
        Assert.Contains(conn.Commands, c => c.Parameters.Cast<DbParameter>().Any(p => p.ParameterName == "@TenantId"));
    }

    [Fact]
    public async Task Replay_ShouldHandleNotFound_TenantMismatch_Invalid_AlreadyReplayed_AndSuccess()
    {
        Guid id = Guid.NewGuid();
        var conn = new FakeDbConnection();
        var store = new SqlIngestDeadLetterStore(() => conn);

        conn.EnqueueReaderResult(Array.Empty<object?[]>());
        var notFound = await store.TryReplayAsync(TestTenant.Default, id, "r", DateTimeOffset.UtcNow, (_, _) => Task.FromResult<(bool, string?)>((true, null)), CancellationToken.None);
        Assert.Equal(IngestDlqReplayOutcome.NotFound, notFound.Outcome);

        conn.EnqueueReaderResult(new[] { Row(id, TestTenant.Other, (byte)0, false, 0, null, null) });
        var mismatch = await store.TryReplayAsync(TestTenant.Default, id, "r", DateTimeOffset.UtcNow, (_, _) => Task.FromResult<(bool, string?)>((true, null)), CancellationToken.None);
        Assert.Equal(IngestDlqReplayOutcome.TenantMismatch, mismatch.Outcome);

        conn.EnqueueReaderResult(new[] { Row(id, TestTenant.Default, (byte)0, false, 0, null, null) });
        var invalid = await store.TryReplayAsync(TestTenant.Default, id, "r", DateTimeOffset.UtcNow, (_, _) => Task.FromResult<(bool, string?)>((false, "bad")), CancellationToken.None);
        Assert.Equal(IngestDlqReplayOutcome.InvalidPayload, invalid.Outcome);

        conn.EnqueueReaderResult(new[] { Row(id, TestTenant.Default, (byte)1, false, 1, DateTime.UtcNow, "old") });
        var already = await store.TryReplayAsync(TestTenant.Default, id, "r", DateTimeOffset.UtcNow, (_, _) => Task.FromResult<(bool, string?)>((true, null)), CancellationToken.None);
        Assert.Equal(IngestDlqReplayOutcome.AlreadyReplayed, already.Outcome);

        conn.EnqueueReaderResult(new[] { Row(id, TestTenant.Default, (byte)0, false, 0, null, null) }); // GetById
        conn.EnqueueNonQueryResult(1); // update
        conn.EnqueueReaderResult(new[] { Row(id, TestTenant.Default, (byte)1, false, 1, DateTime.UtcNow, "r") }); // GetById after
        var ok = await store.TryReplayAsync(TestTenant.Default, id, "r", DateTimeOffset.UtcNow, (_, _) => Task.FromResult<(bool, string?)>((true, null)), CancellationToken.None);
        Assert.Equal(IngestDlqReplayOutcome.Replayed, ok.Outcome);
        Assert.Contains(conn.Commands, c => c.CommandText.Contains("UPDATE dbo.IngestDeadLetterFrames", StringComparison.Ordinal));
    }

    [Fact]
    public async Task Replay_TruncatedPayload_ShouldReject()
    {
        Guid id = Guid.NewGuid();
        var conn = new FakeDbConnection();
        conn.EnqueueReaderResult(new[] { Row(id, TestTenant.Default, (byte)0, true, 0, null, null) });
        var store = new SqlIngestDeadLetterStore(() => conn);
        var result = await store.TryReplayAsync(TestTenant.Default, id, "r", DateTimeOffset.UtcNow, (_, _) => Task.FromResult<(bool, string?)>((true, null)), CancellationToken.None);
        Assert.Equal(IngestDlqReplayOutcome.TruncatedPayload, result.Outcome);
    }

    private static object?[] Row(Guid id, Guid tenantId, byte status, bool truncated, int replayCount, DateTime? replayedAtUtc, string? replayTraceId)
        => new object?[]
        {
            id, tenantId, "trace", "MalformedFrame", "JsonException", DBNull.Value,
            5L, Encoding.UTF8.GetBytes("{bad}"), new string('b', 64), truncated, status, DateTime.UtcNow,
            (object?)replayedAtUtc ?? DBNull.Value, (object?)replayTraceId ?? DBNull.Value, replayCount
        };

    private sealed class FakeDbConnection : DbConnection
    {
        private readonly Queue<object> _results = new();
        public List<FakeDbCommand> Commands { get; } = [];
        [AllowNull] public override string ConnectionString { get; set; } = string.Empty;
        public override string Database => "fake";
        public override string DataSource => "fake";
        public override string ServerVersion => "1";
        public override ConnectionState State => ConnectionState.Open;
        public override void ChangeDatabase(string databaseName) { }
        public override void Close() { }
        public override void Open() { }
        public override Task OpenAsync(CancellationToken cancellationToken) => Task.CompletedTask;
        protected override DbTransaction BeginDbTransaction(IsolationLevel isolationLevel) => throw new NotSupportedException();
        protected override DbCommand CreateDbCommand() { var cmd = new FakeDbCommand(this); Commands.Add(cmd); return cmd; }
        public void EnqueueReaderResult(object?[][] rows) => _results.Enqueue(rows);
        public void EnqueueNonQueryResult(int value) => _results.Enqueue(value);
        internal object DequeueResult() => _results.Count > 0 ? _results.Dequeue() : 0;
    }

    private sealed class FakeDbCommand(FakeDbConnection connection) : DbCommand
    {
        [AllowNull] public override string CommandText { get; set; } = string.Empty;
        public override int CommandTimeout { get; set; }
        public override CommandType CommandType { get; set; } = CommandType.Text;
        public override bool DesignTimeVisible { get; set; }
        public override UpdateRowSource UpdatedRowSource { get; set; }
        [AllowNull] protected override DbConnection DbConnection { get; set; } = connection;
        protected override DbParameterCollection DbParameterCollection { get; } = new FakeDbParameterCollection();
        protected override DbTransaction? DbTransaction { get; set; }
        public override void Cancel() { }
        public override int ExecuteNonQuery() => (int)connection.DequeueResult();
        public override object? ExecuteScalar() => connection.DequeueResult();
        public override void Prepare() { }
        protected override DbParameter CreateDbParameter() => new FakeDbParameter();
        protected override DbDataReader ExecuteDbDataReader(CommandBehavior behavior) => new FakeDbDataReader((object?[][])connection.DequeueResult());
        protected override Task<DbDataReader> ExecuteDbDataReaderAsync(CommandBehavior behavior, CancellationToken cancellationToken) => Task.FromResult<DbDataReader>(ExecuteDbDataReader(behavior));
        public override Task<int> ExecuteNonQueryAsync(CancellationToken cancellationToken) => Task.FromResult(ExecuteNonQuery());
    }

    private sealed class FakeDbParameterCollection : DbParameterCollection
    {
        private readonly List<DbParameter> _items = [];
        public override int Count => _items.Count;
        public override object SyncRoot => this;
        public override int Add([AllowNull] object value) { _items.Add((DbParameter)value!); return _items.Count - 1; }
        public override void AddRange(Array values) { foreach (var v in values) Add(v); }
        public override void Clear() => _items.Clear();
        public override bool Contains([AllowNull] object value) => _items.Contains((DbParameter)value!);
        public override bool Contains(string value) => _items.Any(i => i.ParameterName == value);
        public override void CopyTo(Array array, int index) => ((System.Collections.ICollection)_items).CopyTo(array, index);
        public override System.Collections.IEnumerator GetEnumerator() => _items.GetEnumerator();
        public override int IndexOf([AllowNull] object value) => _items.IndexOf((DbParameter)value!);
        public override int IndexOf(string parameterName) => _items.FindIndex(i => i.ParameterName == parameterName);
        public override void Insert(int index, [AllowNull] object value) => _items.Insert(index, (DbParameter)value!);
        public override void Remove([AllowNull] object value) => _items.Remove((DbParameter)value!);
        public override void RemoveAt(int index) => _items.RemoveAt(index);
        public override void RemoveAt(string parameterName) => _items.RemoveAt(IndexOf(parameterName));
        protected override DbParameter GetParameter(int index) => _items[index];
        protected override DbParameter GetParameter(string parameterName) => _items[IndexOf(parameterName)];
        protected override void SetParameter(int index, DbParameter value) => _items[index] = value;
        protected override void SetParameter(string parameterName, DbParameter value) => _items[IndexOf(parameterName)] = value;
    }

    private sealed class FakeDbParameter : DbParameter
    {
        public override DbType DbType { get; set; }
        public override ParameterDirection Direction { get; set; }
        public override bool IsNullable { get; set; }
        [AllowNull] public override string ParameterName { get; set; } = string.Empty;
        [AllowNull] public override string SourceColumn { get; set; } = string.Empty;
        [AllowNull] public override object Value { get; set; }
        public override bool SourceColumnNullMapping { get; set; }
        public override int Size { get; set; }
        public override void ResetDbType() { }
    }

    private sealed class FakeDbDataReader(object?[][] rows) : DbDataReader
    {
        private int _index = -1;
        public override object this[int ordinal] => rows[_index][ordinal]!;
        public override object this[string name] => name switch
        {
            "Payload" => rows[_index][7]!,
            _ => throw new NotSupportedException(name)
        };
        public override int Depth => 0;
        public override int FieldCount => rows.Length == 0 ? 0 : rows[0].Length;
        public override bool HasRows => rows.Length > 0;
        public override bool IsClosed => false;
        public override int RecordsAffected => 0;
        public override bool GetBoolean(int ordinal) => (bool)rows[_index][ordinal]!;
        public override byte GetByte(int ordinal) => (byte)rows[_index][ordinal]!;
        public override long GetBytes(int ordinal, long dataOffset, byte[]? buffer, int bufferOffset, int length) => throw new NotSupportedException();
        public override char GetChar(int ordinal) => (char)rows[_index][ordinal]!;
        public override long GetChars(int ordinal, long dataOffset, char[]? buffer, int bufferOffset, int length) => throw new NotSupportedException();
        public override string GetDataTypeName(int ordinal) => rows[_index][ordinal]!.GetType().Name;
        public override DateTime GetDateTime(int ordinal) => (DateTime)rows[_index][ordinal]!;
        public override decimal GetDecimal(int ordinal) => (decimal)rows[_index][ordinal]!;
        public override double GetDouble(int ordinal) => (double)rows[_index][ordinal]!;
        [return: DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicFields | DynamicallyAccessedMemberTypes.PublicProperties)]
        public override Type GetFieldType(int ordinal) => rows[_index][ordinal]!.GetType();
        public override float GetFloat(int ordinal) => (float)rows[_index][ordinal]!;
        public override Guid GetGuid(int ordinal) => (Guid)rows[_index][ordinal]!;
        public override short GetInt16(int ordinal) => (short)rows[_index][ordinal]!;
        public override int GetInt32(int ordinal) => (int)rows[_index][ordinal]!;
        public override long GetInt64(int ordinal) => (long)rows[_index][ordinal]!;
        public override string GetName(int ordinal) => ordinal.ToString(CultureInfo.InvariantCulture);
        public override int GetOrdinal(string name) => int.Parse(name, CultureInfo.InvariantCulture);
        public override string GetString(int ordinal) => (string)rows[_index][ordinal]!;
        public override object GetValue(int ordinal) => rows[_index][ordinal]!;
        public override int GetValues(object[] values) { Array.Copy(rows[_index], values, rows[_index].Length); return rows[_index].Length; }
        public override bool IsDBNull(int ordinal) => rows[_index][ordinal] is DBNull;
        public override bool NextResult() => false;
        public override bool Read() => ++_index < rows.Length;
        public override Task<bool> ReadAsync(CancellationToken cancellationToken) => Task.FromResult(Read());
        public override System.Collections.IEnumerator GetEnumerator() => rows.GetEnumerator();
    }
}
