using System;
using System.Collections.Generic;
using System.ComponentModel;
using System.ComponentModel.DataAnnotations;
using System.Data;
using System.Data.SqlClient;
using System.Dynamic;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using System.Xml;
using Newtonsoft.Json.Linq;
using Dapper;
using Newtonsoft.Json;
using Newtonsoft.Json.Converters;
using System.Data.Odbc;
using System.Linq;
using System.Text.RegularExpressions;
using System.Text;
#pragma warning disable 1573
#pragma warning disable 1591

namespace Frends.Sql
{
    public enum SqlTransactionIsolationLevel { Default, ReadCommitted, None, Serializable, ReadUncommitted, RepeatableRead, Snapshot }
    public enum SqlCommandType { Text, StoredProcedure }

    public class InputBatchOperation
    {
        public string Query { get; set; }
        public string InputJson { get; set; }
        public string ConnectionString { get; set; }
    }
    public class Parameter
    {
        public string Name { get; set; }
        public string Value { get; set; }
    }
    public class InputProcedure
    {
        /// <summary>
        /// Name of stored procedure to execute.
        /// </summary>
        public string Execute { get; set; }

        /// <summary>
        /// Parameters for stored procedure.
        /// </summary>
        public Parameter[] Parameters { get; set; }

        [PasswordPropertyText]
        [DefaultValue("\"Server=myServerAddress;Database=myDataBase;User Id=myUsername;Password=myPassword;\"")]
        public string ConnectionString { get; set; }
    }
    public class InputQuery
    {
        /// <summary>
        /// Query text.
        /// </summary>
        [DisplayFormat(DataFormatString = "Sql")]
        public string Query { get; set; }
        /// <summary>
        /// Parameters for query.
        /// </summary>
        public Parameter[] Parameters { get; set; }

        /// <summary>
        /// Connection string
        /// </summary>
        [PasswordPropertyText]
        [DefaultValue("\"Server=myServerAddress;Database=myDataBase;User Id=myUsername;Password=myPassword;\"")]
        public string ConnectionString { get; set; }
    }

    public class Options
    {
        public int CommandTimeoutSeconds { get; set; }
        public SqlTransactionIsolationLevel SqlTransactionIsolationLevel { get; set; }
        //public string TransactionIsolationLevel { get; set; }
    }

    public class BulkInsertInput
    {
        public string InputData { get; set; }
        public string TableName { get; set; }
        public string ConnectionString { get; set; }
    }

    public class BulkInsertOptions
    {
        [DefaultValue(60)]
        public int CommandTimeoutSeconds { get; set; }
        /// <summary>
        /// When specified, cause the server to fire the insert triggers for the rows being inserted into the database.
        /// </summary>
        public bool FireTriggers { get; set; }
        /// <summary>
        /// Preserve source identity values. When not specified, identity values are assigned by the destination.
        /// </summary>
        public bool KeepIdentity { get; set; }

        /// <summary>
        /// If the input properties have empty values i.e. "", the values will be converted to null if this parameter is set to true.
        /// </summary>
        public bool ConvertEmptyPropertyValuesToNull { get; set; }
        /// <summary>
        /// Transactions specify an isolation level that defines the degree to which one transaction must be isolated from resource or data modifications made by other transactions. Default is Serializable.
        /// </summary>
        public SqlTransactionIsolationLevel SqlTransactionIsolationLevel { get; set; }
    }

    public class SqlODBC
    {
        public class BatchOperationResult
        {
            public int TotalAffectedRows { get; set; }
            public List<string> Logs { get; set; } = new List<string>();
            public List<Dictionary<string, object>> FailedRecords { get; set; } = new List<Dictionary<string, object>>();
        }


        /// <summary>
        /// Execute a sql query. Can only return one dataset per query. https://github.com/FrendsPlatform/Frends.Sql
        /// </summary>
        /// <param name="input">Input parameters</param>
        /// <param name="options">Optional parameters with default values</param>
        /// <returns>JToken</returns>
        public static async Task<object> ExecuteQuery([PropertyTab] InputQuery input, [PropertyTab] Options options, CancellationToken cancellationToken)
        {
            return await GetSqlCommandResult(input.Query, input.ConnectionString, input.Parameters, options, SqlCommandType.Text, cancellationToken).ConfigureAwait(false);
        }

        /// <summary>
        /// Execute a stored procedure. Can only return one dataset per execution. https://github.com/FrendsPlatform/Frends.Sql
        /// </summary>
        /// <param name="input">Input parameters</param>
        /// <param name="options">Optional parameters with default values</param>
        /// <returns>JToken</returns>
        public static async Task<object> ExecuteProcedure([PropertyTab] InputProcedure input, [PropertyTab] Options options, CancellationToken cancellationToken)
        {
            return await GetSqlCommandResult(input.Execute, input.ConnectionString, input.Parameters, options, SqlCommandType.StoredProcedure, cancellationToken).ConfigureAwait(false);
        }

        /// <summary>
        /// Create a query for a batch operation like insert. The query is executed with Dapper ExecuteAsync. https://github.com/FrendsPlatform/Frends.Sql
        /// </summary>
        /// <param name="input">Input parameters</param>
        /// <param name="options">Optional parameters with default values</param>
        /// <returns>Number of affected rows</returns>

        public static async Task<int> BatchOperation(InputBatchOperation input, Options options, int batchSize, CancellationToken cancellationToken)
        {
            // Parse JSON input
            var records = JsonConvert.DeserializeObject<List<Dictionary<string, object>>>(input.InputJson);

            if (records == null || !records.Any())
            {
                return 0; // Return 0 if input data is empty
            }

            var totalAffectedRows = 0;
            var batches = (int)Math.Ceiling((double)records.Count / batchSize);

            using (var connection = new OdbcConnection(input.ConnectionString))
            {
                await connection.OpenAsync(cancellationToken).ConfigureAwait(false);
                cancellationToken.ThrowIfCancellationRequested();

                for (int batchIndex = 0; batchIndex < batches; batchIndex++)
                {
                    var currentBatch = records.Skip(batchIndex * batchSize).Take(batchSize).ToList();
                    var insertQuery = new StringBuilder(input.Query);

                    // Removing the VALUES part from the original query
                    insertQuery.Length = insertQuery.ToString().LastIndexOf("VALUES");

                    insertQuery.Append(" VALUES ");

                    for (int i = 0; i < currentBatch.Count; i++)
                    {
                        var record = currentBatch[i];
                        insertQuery.Append("(");

                        foreach (var value in record.Values)
                        {
                            insertQuery.Append(value != null ? $"'{value.ToString().Replace("'", "''")}'" : "NULL");
                            insertQuery.Append(",");
                        }

                        insertQuery.Append("CURRENT_DATE(), CURRENT_TIMESTAMP()");

                        if (i < currentBatch.Count - 1)
                        {
                            insertQuery.Append("),");
                        }
                        else
                        {
                            insertQuery.Append(")");
                        }
                    }

                    using (var command = connection.CreateCommand())
                    {
                        command.CommandText = insertQuery.ToString();
                        command.CommandTimeout = options.CommandTimeoutSeconds;

                        totalAffectedRows += await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
                    }
                }
            }

            return totalAffectedRows;
        }


        // Helper function to extract table name from the query
        private static string GetTableNameFromQuery(string query)
        {
            var match = Regex.Match(query, @"INSERT\s+INTO\s+([\w\.]+)", RegexOptions.IgnoreCase);
            return match.Success ? match.Groups[1].Value : throw new ArgumentException("Table name not found in the query.");
        }

        public static async Task<int> BulkInsert(BulkInsertInput input, BulkInsertOptions options, CancellationToken cancellationToken)
        {
            var inputJson = "{\"Table\" : " + input.InputData + " }";
            var dataset = JsonConvert.DeserializeObject<DataSet>(inputJson);

            using (var connection = new OdbcConnection(input.ConnectionString))
            {
                await connection.OpenAsync(cancellationToken).ConfigureAwait(false);
                cancellationToken.ThrowIfCancellationRequested();

                using (var transaction = connection.BeginTransaction())
                {
                    try
                    {
                        foreach (DataTable table in dataset.Tables)
                        {
                        }
                        transaction.Commit();
                        return dataset.Tables[0].Rows.Count;
                    }
                    catch
                    {
                        transaction.Rollback();
                        throw;
                    }
                }
            }
        }
        private static async Task<JToken> GetSqlCommandResult(string query, string connectionString, IEnumerable<Parameter> parameters, Options options, SqlCommandType commandType, CancellationToken cancellationToken)
        {
            using (var sqlConnection = new SqlConnection(connectionString))
            {
                await sqlConnection.OpenAsync(cancellationToken).ConfigureAwait(false);
                cancellationToken.ThrowIfCancellationRequested();
                IDictionary<string, object> parameterObject = new ExpandoObject();
                foreach (var parameter in parameters)
                {
                    parameterObject.Add(parameter.Name, parameter.Value);
                }

                if (options.SqlTransactionIsolationLevel == SqlTransactionIsolationLevel.None)
                {
                    using (var result = await sqlConnection.ExecuteReaderAsync(
                            query,
                            parameterObject,
                            commandTimeout: options.CommandTimeoutSeconds,
                            commandType: commandType.GetSqlCommandType())
                        .ConfigureAwait(false))
                    {
                        var table = new DataTable();
                        table.Load(result);
                        return JToken.FromObject(table);
                    }
                }

                using (var transaction =
                    options.SqlTransactionIsolationLevel == SqlTransactionIsolationLevel.Default
                        ? sqlConnection.BeginTransaction()
                        : sqlConnection.BeginTransaction(options.SqlTransactionIsolationLevel.GetSqlTransactionIsolationLevel()))
                {

                    using (var result = await sqlConnection.ExecuteReaderAsync(
                            query,
                            parameterObject,
                            commandTimeout: options.CommandTimeoutSeconds,
                            commandType: commandType.GetSqlCommandType(), transaction: transaction)
                        .ConfigureAwait(false))
                    {
                        var table = new DataTable();
                        table.Load(result);
                        transaction.Commit();
                        return JToken.FromObject(table);
                    }
                }
            }
        }
    }
}
