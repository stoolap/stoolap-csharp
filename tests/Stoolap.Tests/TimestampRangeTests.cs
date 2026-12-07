// Copyright 2026 Stoolap Contributors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0

using Stoolap;
using Stoolap.Ado;
using Stoolap.Native;
using Xunit;

namespace Stoolap.Tests;

/// <summary>
/// Engine 0.5.2 stores TIMESTAMP years 0000 to 9999. The C API still carries
/// a TIMESTAMP as i64 nanoseconds, so a time outside 1677-09-21 to 2262-04-11
/// is bound as RFC 3339 text and read back as a TEXT cell holding that text.
/// </summary>
public class TimestampRangeTests
{
    public static TheoryData<DateTime, string> FarTimes => new()
    {
        { new DateTime(1, 1, 1, 0, 0, 0, DateTimeKind.Utc), "0001-01-01T00:00:00+00:00" },
        { new DateTime(1500, 6, 15, 12, 0, 0, DateTimeKind.Utc).AddTicks(1_234_560), "1500-06-15T12:00:00.123456+00:00" },
        { new DateTime(9999, 12, 31, 23, 59, 59, DateTimeKind.Utc).AddTicks(9_999_990), "9999-12-31T23:59:59.999999+00:00" },
    };

    private static Database Seed(string dsn)
    {
        var db = Database.Open(dsn);
        db.Execute("CREATE TABLE t (id INTEGER PRIMARY KEY, ts TIMESTAMP)");
        return db;
    }

    [Theory]
    [MemberData(nameof(FarTimes))]
    public void FarTimestamp_BindsAndReadsBack_OnEveryPath(DateTime value, string engineText)
    {
        var dsn = $"memory://far-{Guid.NewGuid():N}";
        using var db = Seed(dsn);

        // Plain statement, prepared statement and transaction bind paths.
        db.Execute("INSERT INTO t VALUES (?, ?)", 1L, value);
        using (var ins = db.Prepare("INSERT INTO t VALUES (?, ?)"))
        {
            ins.Execute(2L, value);
        }
        using (var tx = db.Begin())
        {
            tx.Execute("INSERT INTO t VALUES (?, ?)", 3L, value);
            tx.Commit();
        }

        // Per-row path: the typed getter parses the TEXT cell.
        using (var rows = db.QueryStream("SELECT ts FROM t ORDER BY id"))
        {
            int n = 0;
            while (rows.Read())
            {
                n++;
                Assert.Equal(StoolapType.Text, rows.GetFieldType(0));
                Assert.Equal(engineText, rows.GetValue(0));
                Assert.Equal(value, rows.GetDateTime(0));
                Assert.Equal(DateTimeKind.Utc, rows.GetDateTime(0).Kind);
            }
            Assert.Equal(3, n);
        }

        // Packed path: the value is the engine's text.
        var all = db.Query("SELECT ts FROM t ORDER BY id");
        Assert.All(all.Rows, r => Assert.Equal(engineText, r[0]));

        // A far parameter reads as a TIMESTAMP in CAST and in a comparison.
        using (var rows = db.QueryStream("SELECT CAST(? AS TIMESTAMP)", value))
        {
            Assert.True(rows.Read());
            Assert.Equal(value, rows.GetDateTime(0));
        }
        Assert.Equal(3L, db.Query("SELECT COUNT(*) FROM t WHERE ts = ?", value)[0, 0]);

        // ADO.NET reader.
        using var conn = new StoolapConnection($"Data Source={dsn}");
        conn.Open();
        using var cmd = conn.CreateCommand();
        cmd.CommandText = "SELECT ts FROM t WHERE id = @id";
        cmd.Parameters.Add(new StoolapParameter("@id", 2L));
        using var reader = cmd.ExecuteReader();
        Assert.True(reader.Read());
        Assert.Equal(value, reader.GetDateTime(0));
        Assert.Equal(value, reader.GetFieldValue<DateTime>(0));
    }

    [Fact]
    public void NanosecondEdges_TruncateToTicks_WithoutCarryingIntoTheNextSecond()
    {
        using var db = Database.OpenInMemory();
        db.Execute("CREATE TABLE t (id INTEGER PRIMARY KEY, ts TIMESTAMP)");
        db.Execute("INSERT INTO t VALUES (1, '1680-01-01 00:00:00.000000001')");
        db.Execute("INSERT INTO t VALUES (2, '2253-12-31 23:59:59.999999999')");
        db.Execute("INSERT INTO t VALUES (3, '1969-12-31 23:59:59.999999999')");

        // DateTime counts 100 ns ticks: the digits below a tick are dropped,
        // also before 1970 where the nanosecond count is negative.
        var expected = new[]
        {
            new DateTime(1680, 1, 1, 0, 0, 0, DateTimeKind.Utc),
            new DateTime(2253, 12, 31, 23, 59, 59, DateTimeKind.Utc).AddTicks(9_999_999),
            new DateTime(1969, 12, 31, 23, 59, 59, DateTimeKind.Utc).AddTicks(9_999_999),
        };

        using (var rows = db.QueryStream("SELECT ts FROM t ORDER BY id"))
        {
            foreach (var want in expected)
            {
                Assert.True(rows.Read());
                Assert.Equal(StoolapType.Timestamp, rows.GetFieldType(0));
                Assert.Equal(want, rows.GetDateTime(0));
            }
        }

        var packed = db.Query("SELECT ts FROM t ORDER BY id");
        for (int i = 0; i < expected.Length; i++)
        {
            Assert.Equal(expected[i], packed[i, 0]);
        }
    }

    [Fact]
    public void YearZero_GetValueIsText_TypedGetterThrows()
    {
        using var db = Database.OpenInMemory();
        db.Execute("CREATE TABLE t (id INTEGER PRIMARY KEY, ts TIMESTAMP)");
        db.Execute("INSERT INTO t VALUES (1, '0000-06-01 00:00:00')");

        using var rows = db.QueryStream("SELECT ts FROM t");
        Assert.True(rows.Read());
        Assert.Equal("0000-06-01T00:00:00+00:00", rows.GetValue(0));
        var ex = Assert.Throws<InvalidCastException>(() => rows.GetDateTime(0));
        Assert.Contains("0000-06-01T00:00:00+00:00", ex.Message);
    }

    [Fact]
    public void GetDateTime_OnTextThatIsNotATime_Throws()
    {
        using var db = Database.OpenInMemory();
        using var rows = db.QueryStream("SELECT 'hello'");
        Assert.True(rows.Read());
        Assert.Throws<InvalidCastException>(() => rows.GetDateTime(0));
    }
}
