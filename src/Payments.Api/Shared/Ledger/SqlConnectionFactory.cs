using Microsoft.Data.SqlClient;

namespace Payments.Api.Ledger;

public sealed class SqlConnectionFactory(string connectionString)
{
    public SqlConnection Create() => new(connectionString);
}
