using Dapper;
using Microsoft.Data.SqlClient;
using System.Data;

namespace NTDLS.SqlServerDapperWrapper
{
    /// <summary>
    /// A disposable database connection wrapper that functions as an ephemeral instance.
    /// One instance of this class is generally created per query.
    /// </summary>
    public class SqlServerManagedInstance
        : IDisposable
    {
        private SqlTransaction? _transaction;
        private bool _disposed = false;

        /// <summary>
        /// The native underlying SQL Server connection.
        /// </summary>
        public SqlConnection NativeConnection { get; private set; }

        #region Constructors.

        /// <summary>
        /// Creases a new instance of ManagedDataStorageInstance.
        /// </summary>
        public SqlServerManagedInstance(SqlConnectionStringBuilder builder)
        {
            NativeConnection = new SqlConnection(builder.ToString());
            NativeConnection.Open();
        }

        /// <summary>
        /// Creases a new instance of ManagedDataStorageInstance.
        /// </summary>
        public SqlServerManagedInstance(string connectionString)
        {
            NativeConnection = new SqlConnection(connectionString);
            NativeConnection.Open();
        }

        /// <summary>
        /// Creates a new instance of ManagedDataStorageInstance.
        /// </summary>
        public SqlServerManagedInstance(string serverName, string databaseName)
        {
            var connectionString = new SqlConnectionStringBuilder()
            {
                DataSource = serverName,
                InitialCatalog = databaseName,
                TrustServerCertificate = true,
                IntegratedSecurity = true,
            }.ToString();

            NativeConnection = new SqlConnection(connectionString);
            NativeConnection.Open();
        }

        /// <summary>
        /// Creates a new instance of ManagedDataStorageInstance.
        /// </summary>
        public SqlServerManagedInstance(string serverName, string databaseName, string username, string password, int? commandTimeout = null)
        {
            var connectionString = new SqlConnectionStringBuilder()
            {
                DataSource = serverName,
                InitialCatalog = databaseName,
                TrustServerCertificate = true,
                IntegratedSecurity = false,
                UserID = username,
                Password = password,
                ConnectTimeout = commandTimeout ?? 30,
            }.ToString();

            NativeConnection = new SqlConnection(connectionString);
            NativeConnection.Open();
        }

        #endregion

        /// <summary>
        /// Closes and disposes of the native SQL Server connection.
        /// </summary>
        protected virtual void Dispose(bool disposing)
        {
            if (!_disposed)
            {
                _disposed = true;
                if (disposing)
                {
                    try
                    {
                        if (NativeConnection != null && NativeConnection.State == ConnectionState.Open)
                        {
                            NativeConnection.Close();
                        }
                    }
                    catch
                    {
                    }
                    finally
                    {
                        NativeConnection.Dispose();
                    }
                }
            }
        }

        /// <summary>
        /// Closes and disposes of the native SQL Server connection.
        /// </summary>
        public void Dispose()
        {
            Dispose(true);
            GC.SuppressFinalize(this);
        }

        /// <summary>
        /// Returns the currently active transaction, if any.
        /// </summary>
        public SqlTransaction? GetCurrentTransaction()
        {
            if (_transaction != null && _transaction.Connection == null)
            {
                _transaction = null;
            }

            return _transaction;
        }

        /// <summary>
        /// Begins an atomic transaction.
        /// </summary>
        public SqlTransaction BeginTransaction()
        {
            if (_transaction != null)
            {
                throw new Exception("Nested transactions are not supported.");
            }

            _transaction = NativeConnection.BeginTransaction();
            return _transaction;
        }

        /// <summary>
        /// Begins an atomic transaction.
        /// </summary>
        /// <param name="isolationLevel"></param>
        public SqlTransaction BeginTransaction(IsolationLevel isolationLevel)
        {
            if (_transaction != null)
            {
                throw new Exception("Nested transactions are not supported.");
            }

            _transaction = NativeConnection.BeginTransaction(isolationLevel);
            return _transaction;
        }

        #region Query/Execute passthrough.

        /// <summary>
        /// Queries the database using the given script name or SQL text and returns the results.
        /// </summary>
        /// <typeparam name="T"></typeparam>
        /// <param name="sqlTextOrEmbeddedResource">tSQL text oe the name and path of an embedded resource file.</param>
        /// <param name="commandTimeout" optional="true">The command timeout in seconds.</param>
        /// <returns></returns>
        public IEnumerable<T> Query<T>(string sqlTextOrEmbeddedResource, int? commandTimeout = null)
        {
            sqlTextOrEmbeddedResource = SqlScriptLoader.LoadSqlScript(sqlTextOrEmbeddedResource, out var commandType);
            return NativeConnection.Query<T>(sqlTextOrEmbeddedResource, commandType: commandType,
                transaction: GetCurrentTransaction(), commandTimeout: commandTimeout);
        }

        /// <summary>
        /// Queries the database using the given script name or SQL text and returns the results.
        /// </summary>
        /// <typeparam name="T"></typeparam>
        /// <param name="sqlTextOrEmbeddedResource">tSQL text oe the name and path of an embedded resource file.</param>
        /// <param name="param"></param>
        /// <param name="commandTimeout" optional="true">The command timeout in seconds.</param>
        /// <returns></returns>
        public IEnumerable<T> Query<T>(string sqlTextOrEmbeddedResource, object param, int? commandTimeout = null)
        {
            sqlTextOrEmbeddedResource = SqlScriptLoader.LoadSqlScript(sqlTextOrEmbeddedResource, out var commandType);
            return NativeConnection.Query<T>(sqlTextOrEmbeddedResource, param, commandType: commandType,
                transaction: GetCurrentTransaction(), commandTimeout: commandTimeout);
        }

        /// <summary>
        /// Queries the database using the given script name or SQL text and returns the scalar result.
        /// </summary>
        /// <typeparam name="T"></typeparam>
        /// <param name="sqlTextOrEmbeddedResource">tSQL text oe the name and path of an embedded resource file.</param>
        /// <param name="defaultValue"></param>
        /// <param name="commandTimeout" optional="true">The command timeout in seconds.</param>
        /// <returns></returns>
        public T ExecuteScalar<T>(string sqlTextOrEmbeddedResource, T defaultValue, int? commandTimeout = null)
        {
            sqlTextOrEmbeddedResource = SqlScriptLoader.LoadSqlScript(sqlTextOrEmbeddedResource, out var commandType);
            return NativeConnection.ExecuteScalar<T>(sqlTextOrEmbeddedResource, commandType: commandType, transaction: GetCurrentTransaction()) ?? defaultValue;
        }

        /// <summary>
        /// Queries the database using the given script name or SQL text and returns the scalar result.
        /// </summary>
        /// <typeparam name="T"></typeparam>
        /// <param name="sqlTextOrEmbeddedResource">tSQL text oe the name and path of an embedded resource file.</param>
        /// <param name="param"></param>
        /// <param name="defaultValue"></param>
        /// <param name="commandTimeout" optional="true">The command timeout in seconds.</param>
        /// <returns></returns>
        public T ExecuteScalar<T>(string sqlTextOrEmbeddedResource, object param, T defaultValue, int? commandTimeout = null)
        {
            sqlTextOrEmbeddedResource = SqlScriptLoader.LoadSqlScript(sqlTextOrEmbeddedResource, out var commandType);
            return NativeConnection.ExecuteScalar<T>(sqlTextOrEmbeddedResource, param, commandType: commandType, transaction: GetCurrentTransaction()) ?? defaultValue;
        }

        /// <summary>
        /// Queries the database using the given script name or SQL text and returns the first result or throws an exception.
        /// </summary>
        /// <typeparam name="T"></typeparam>
        /// <param name="sqlTextOrEmbeddedResource">tSQL text oe the name and path of an embedded resource file.</param>
        /// <param name="commandTimeout" optional="true">The command timeout in seconds.</param>
        /// <returns></returns>
        public T QueryFirst<T>(string sqlTextOrEmbeddedResource, int? commandTimeout = null)
        {
            sqlTextOrEmbeddedResource = SqlScriptLoader.LoadSqlScript(sqlTextOrEmbeddedResource, out var commandType);
            return NativeConnection.QueryFirst<T>(sqlTextOrEmbeddedResource);
        }

        /// <summary>
        /// Queries the database using the given script name or SQL text and returns the first result or throws an exception.
        /// </summary>
        /// <typeparam name="T"></typeparam>
        /// <param name="sqlTextOrEmbeddedResource">tSQL text oe the name and path of an embedded resource file.</param>
        /// <param name="param"></param>
        /// <param name="commandTimeout" optional="true">The command timeout in seconds.</param>
        /// <returns></returns>
        public T QueryFirst<T>(string sqlTextOrEmbeddedResource, object param, int? commandTimeout = null)
        {
            sqlTextOrEmbeddedResource = SqlScriptLoader.LoadSqlScript(sqlTextOrEmbeddedResource, out var commandType);
            return NativeConnection.QueryFirst<T>(sqlTextOrEmbeddedResource, param, commandType: commandType,
                transaction: GetCurrentTransaction(), commandTimeout: commandTimeout);
        }

        /// <summary>
        /// Queries the database using the given script name or SQL text and returns the first result or a default value.
        /// </summary>
        /// <typeparam name="T"></typeparam>
        /// <param name="sqlTextOrEmbeddedResource">tSQL text oe the name and path of an embedded resource file.</param>
        /// <param name="defaultValue"></param>
        /// <param name="commandTimeout" optional="true">The command timeout in seconds.</param>
        /// <returns></returns>
        public T QueryFirstOrDefault<T>(string sqlTextOrEmbeddedResource, T defaultValue, int? commandTimeout = null)
        {
            sqlTextOrEmbeddedResource = SqlScriptLoader.LoadSqlScript(sqlTextOrEmbeddedResource, out var commandType);
            return NativeConnection.QueryFirstOrDefault<T>(sqlTextOrEmbeddedResource, commandType: commandType, transaction: GetCurrentTransaction()) ?? defaultValue;
        }

        /// <summary>
        /// Queries the database using the given script name or SQL text and returns the first result or a default value.
        /// </summary>
        /// <typeparam name="T"></typeparam>
        /// <param name="sqlTextOrEmbeddedResource">tSQL text oe the name and path of an embedded resource file.</param>
        /// <param name="param"></param>
        /// <param name="defaultValue"></param>
        /// <param name="commandTimeout" optional="true">The command timeout in seconds.</param>
        /// <returns></returns>
        public T QueryFirstOrDefault<T>(string sqlTextOrEmbeddedResource, object param, T defaultValue, int? commandTimeout = null)
        {
            sqlTextOrEmbeddedResource = SqlScriptLoader.LoadSqlScript(sqlTextOrEmbeddedResource, out var commandType);
            return NativeConnection.QueryFirstOrDefault<T>(sqlTextOrEmbeddedResource, param, commandType: commandType, transaction: GetCurrentTransaction()) ?? defaultValue;
        }

        /// <summary>
        /// Queries the database using the given script name or SQL text and returns a single value or throws an exception.
        /// </summary>
        /// <typeparam name="T"></typeparam>
        /// <param name="sqlTextOrEmbeddedResource">tSQL text oe the name and path of an embedded resource file.</param>
        /// <param name="commandTimeout" optional="true">The command timeout in seconds.</param>
        /// <returns></returns>
        public T QuerySingle<T>(string sqlTextOrEmbeddedResource, int? commandTimeout = null)
        {
            sqlTextOrEmbeddedResource = SqlScriptLoader.LoadSqlScript(sqlTextOrEmbeddedResource, out var commandType);
            return NativeConnection.QuerySingle<T>(sqlTextOrEmbeddedResource, commandType: commandType,
                transaction: GetCurrentTransaction(), commandTimeout: commandTimeout);
        }

        /// <summary>
        /// Queries the database using the given script name or SQL text and returns a single value or throws an exception.
        /// </summary>
        /// <typeparam name="T"></typeparam>
        /// <param name="sqlTextOrEmbeddedResource">tSQL text oe the name and path of an embedded resource file.</param>
        /// <param name="param"></param>
        /// <param name="commandTimeout" optional="true">The command timeout in seconds.</param>
        /// <returns></returns>
        public T QuerySingle<T>(string sqlTextOrEmbeddedResource, object param, int? commandTimeout = null)
        {
            sqlTextOrEmbeddedResource = SqlScriptLoader.LoadSqlScript(sqlTextOrEmbeddedResource, out var commandType);
            return NativeConnection.QuerySingle<T>(sqlTextOrEmbeddedResource, param, commandType: commandType,
                transaction: GetCurrentTransaction(), commandTimeout: commandTimeout);
        }

        /// <summary>
        /// Queries the database using the given script name or SQL text and returns a single value or a default.
        /// </summary>
        /// <typeparam name="T"></typeparam>
        /// <param name="sqlTextOrEmbeddedResource">tSQL text oe the name and path of an embedded resource file.</param>
        /// <param name="defaultValue"></param>
        /// <param name="commandTimeout" optional="true">The command timeout in seconds.</param>
        /// <returns></returns>
        public T QuerySingleOrDefault<T>(string sqlTextOrEmbeddedResource, T defaultValue, int? commandTimeout = null)
        {
            sqlTextOrEmbeddedResource = SqlScriptLoader.LoadSqlScript(sqlTextOrEmbeddedResource, out var commandType);
            return NativeConnection.QuerySingleOrDefault<T>(sqlTextOrEmbeddedResource, commandType: commandType, transaction: GetCurrentTransaction()) ?? defaultValue;
        }

        /// <summary>
        /// Queries the database using the given script name or SQL text and returns a single value or a default.
        /// </summary>
        /// <typeparam name="T"></typeparam>
        /// <param name="sqlTextOrEmbeddedResource">tSQL text oe the name and path of an embedded resource file.</param>
        /// <param name="param"></param>
        /// <param name="defaultValue"></param>
        /// <param name="commandTimeout" optional="true">The command timeout in seconds.</param>
        /// <returns></returns>
        public T QuerySingleOrDefault<T>(string sqlTextOrEmbeddedResource, object param, T defaultValue, int? commandTimeout = null)
        {
            sqlTextOrEmbeddedResource = SqlScriptLoader.LoadSqlScript(sqlTextOrEmbeddedResource, out var commandType);
            return NativeConnection.QuerySingleOrDefault<T>(sqlTextOrEmbeddedResource, param, commandType: commandType, transaction: GetCurrentTransaction()) ?? defaultValue;
        }

        /// <summary>
        /// /// Queries the database using the given script name or SQL text and returns a scalar value throws an exception.
        /// </summary>
        /// <typeparam name="T"></typeparam>
        /// <param name="sqlTextOrEmbeddedResource">tSQL text oe the name and path of an embedded resource file.</param>
        /// <param name="commandTimeout" optional="true">The command timeout in seconds.</param>
        /// <returns></returns>
        public T? ExecuteScalar<T>(string sqlTextOrEmbeddedResource, int? commandTimeout = null)
        {
            sqlTextOrEmbeddedResource = SqlScriptLoader.LoadSqlScript(sqlTextOrEmbeddedResource, out var commandType);
            return NativeConnection.ExecuteScalar<T>(sqlTextOrEmbeddedResource, commandType: commandType,
                transaction: GetCurrentTransaction(), commandTimeout: commandTimeout);
        }

        /// <summary>
        /// /// Queries the database using the given script name or SQL text and returns a scalar value throws an exception.
        /// </summary>
        /// <typeparam name="T"></typeparam>
        /// <param name="sqlTextOrEmbeddedResource">tSQL text oe the name and path of an embedded resource file.</param>
        /// <param name="param"></param>
        /// <param name="commandTimeout" optional="true">The command timeout in seconds.</param>
        /// <returns></returns>
        public T? ExecuteScalar<T>(string sqlTextOrEmbeddedResource, object param, int? commandTimeout = null)
        {
            sqlTextOrEmbeddedResource = SqlScriptLoader.LoadSqlScript(sqlTextOrEmbeddedResource, out var commandType);
            return NativeConnection.ExecuteScalar<T>(sqlTextOrEmbeddedResource, param, commandType: commandType,
                transaction: GetCurrentTransaction(), commandTimeout: commandTimeout);
        }

        /// <summary>
        /// Queries the database using the given script name or SQL text and returns the first result or a default value.
        /// </summary>
        /// <typeparam name="T"></typeparam>
        /// <param name="sqlTextOrEmbeddedResource">tSQL text oe the name and path of an embedded resource file.</param>
        /// <param name="commandTimeout" optional="true">The command timeout in seconds.</param>
        /// <returns></returns>
        public T? QueryFirstOrDefault<T>(string sqlTextOrEmbeddedResource, int? commandTimeout = null)
        {
            sqlTextOrEmbeddedResource = SqlScriptLoader.LoadSqlScript(sqlTextOrEmbeddedResource, out var commandType);
            return NativeConnection.QueryFirstOrDefault<T>(sqlTextOrEmbeddedResource, commandType: commandType,
                transaction: GetCurrentTransaction(), commandTimeout: commandTimeout);
        }

        /// <summary>
        /// Queries the database using the given script name or SQL text and returns the first result or a default value.
        /// </summary>
        /// <typeparam name="T"></typeparam>
        /// <param name="sqlTextOrEmbeddedResource">tSQL text oe the name and path of an embedded resource file.</param>
        /// <param name="param"></param>
        /// <param name="commandTimeout" optional="true">The command timeout in seconds.</param>
        /// <returns></returns>
        public T? QueryFirstOrDefault<T>(string sqlTextOrEmbeddedResource, object param, int? commandTimeout = null)
        {
            sqlTextOrEmbeddedResource = SqlScriptLoader.LoadSqlScript(sqlTextOrEmbeddedResource, out var commandType);
            return NativeConnection.QueryFirstOrDefault<T>(sqlTextOrEmbeddedResource, param, commandType: commandType,
                transaction: GetCurrentTransaction(), commandTimeout: commandTimeout);
        }

        /// <summary>
        /// Queries the database using the given script name or SQL text and returns a single value or a default.
        /// </summary>
        /// <typeparam name="T"></typeparam>
        /// <param name="sqlTextOrEmbeddedResource">tSQL text oe the name and path of an embedded resource file.</param>
        /// <param name="commandTimeout" optional="true">The command timeout in seconds.</param>
        /// <returns></returns>
        public T? QuerySingleOrDefault<T>(string sqlTextOrEmbeddedResource, int? commandTimeout = null)
        {
            sqlTextOrEmbeddedResource = SqlScriptLoader.LoadSqlScript(sqlTextOrEmbeddedResource, out var commandType);
            return NativeConnection.QuerySingleOrDefault<T>(sqlTextOrEmbeddedResource, commandType: commandType,
                transaction: GetCurrentTransaction(), commandTimeout: commandTimeout);
        }

        /// <summary>
        /// Queries the database using the given script name or SQL text and returns a single value or a default.
        /// </summary>
        /// <typeparam name="T"></typeparam>
        /// <param name="sqlTextOrEmbeddedResource">tSQL text oe the name and path of an embedded resource file.</param>
        /// <param name="param"></param>
        /// <param name="commandTimeout" optional="true">The command timeout in seconds.</param>
        /// <returns></returns>
        public T? QuerySingleOrDefault<T>(string sqlTextOrEmbeddedResource, object param, int? commandTimeout = null)
        {
            sqlTextOrEmbeddedResource = SqlScriptLoader.LoadSqlScript(sqlTextOrEmbeddedResource, out var commandType);
            return NativeConnection.QuerySingleOrDefault<T>(sqlTextOrEmbeddedResource, param, commandType: commandType,
                transaction: GetCurrentTransaction(), commandTimeout: commandTimeout);
        }

        /// <summary>
        /// Executes the given script name or SQL text on the database and does not return a result.
        /// </summary>
        /// <param name="sqlTextOrEmbeddedResource">tSQL text oe the name and path of an embedded resource file.</param>
        /// <param name="commandTimeout" optional="true">The command timeout in seconds.</param>
        /// <returns></returns>
        public void Execute(string sqlTextOrEmbeddedResource, int? commandTimeout = null)
        {
            sqlTextOrEmbeddedResource = SqlScriptLoader.LoadSqlScript(sqlTextOrEmbeddedResource, out var commandType);
            NativeConnection.Execute(sqlTextOrEmbeddedResource, commandType: commandType,
                transaction: GetCurrentTransaction(), commandTimeout: commandTimeout);
        }

        /// <summary>
        /// Executes the given script name or SQL text on the database and does not return a result.
        /// </summary>
        /// <param name="sqlTextOrEmbeddedResource">tSQL text oe the name and path of an embedded resource file.</param>
        /// <param name="param"></param>
        /// <param name="commandTimeout" optional="true">The command timeout in seconds.</param>
        /// <returns></returns>
        public void Execute(string sqlTextOrEmbeddedResource, object param, int? commandTimeout = null)
        {
            sqlTextOrEmbeddedResource = SqlScriptLoader.LoadSqlScript(sqlTextOrEmbeddedResource, out var commandType);
            NativeConnection.Execute(sqlTextOrEmbeddedResource, param, commandType: commandType,
                transaction: GetCurrentTransaction(), commandTimeout: commandTimeout);
        }

        #endregion

        #region Query/Execute passthrough (async).

        /// <summary>
        /// Queries the database using the given script name or SQL text and returns the results.
        /// </summary>
        /// <typeparam name="T"></typeparam>
        /// <param name="sqlTextOrEmbeddedResource">tSQL text oe the name and path of an embedded resource file.</param>
        /// <param name="commandTimeout" optional="true">The command timeout in seconds.</param>
        /// <returns></returns>
        public async Task<IEnumerable<T>> QueryAsync<T>(string sqlTextOrEmbeddedResource, int? commandTimeout = null)
        {
            sqlTextOrEmbeddedResource = SqlScriptLoader.LoadSqlScript(sqlTextOrEmbeddedResource, out var commandType);
            return await NativeConnection.QueryAsync<T>(sqlTextOrEmbeddedResource, commandType: commandType,
                transaction: GetCurrentTransaction(), commandTimeout: commandTimeout);
        }

        /// <summary>
        /// Queries the database using the given script name or SQL text and returns the results.
        /// </summary>
        /// <typeparam name="T"></typeparam>
        /// <param name="sqlTextOrEmbeddedResource">tSQL text oe the name and path of an embedded resource file.</param>
        /// <param name="param"></param>
        /// <param name="commandTimeout" optional="true">The command timeout in seconds.</param>
        /// <returns></returns>
        public async Task<IEnumerable<T>> QueryAsync<T>(string sqlTextOrEmbeddedResource, object param, int? commandTimeout = null)
        {
            sqlTextOrEmbeddedResource = SqlScriptLoader.LoadSqlScript(sqlTextOrEmbeddedResource, out var commandType);
            return await NativeConnection.QueryAsync<T>(sqlTextOrEmbeddedResource, param, commandType: commandType,
                transaction: GetCurrentTransaction(), commandTimeout: commandTimeout);
        }

        /// <summary>
        /// Queries the database using the given script name or SQL text and returns the scalar result.
        /// </summary>
        /// <typeparam name="T"></typeparam>
        /// <param name="sqlTextOrEmbeddedResource">tSQL text oe the name and path of an embedded resource file.</param>
        /// <param name="defaultValue"></param>
        /// <param name="commandTimeout" optional="true">The command timeout in seconds.</param>
        /// <returns></returns>
        public async Task<T> ExecuteScalarAsync<T>(string sqlTextOrEmbeddedResource, T defaultValue, int? commandTimeout = null)
        {
            sqlTextOrEmbeddedResource = SqlScriptLoader.LoadSqlScript(sqlTextOrEmbeddedResource, out var commandType);
            return await NativeConnection.ExecuteScalarAsync<T>(sqlTextOrEmbeddedResource, commandType: commandType, transaction: GetCurrentTransaction()) ?? defaultValue;
        }

        /// <summary>
        /// Queries the database using the given script name or SQL text and returns the scalar result.
        /// </summary>
        /// <typeparam name="T"></typeparam>
        /// <param name="sqlTextOrEmbeddedResource">tSQL text oe the name and path of an embedded resource file.</param>
        /// <param name="param"></param>
        /// <param name="defaultValue"></param>
        /// <param name="commandTimeout" optional="true">The command timeout in seconds.</param>
        /// <returns></returns>
        public async Task<T> ExecuteScalarAsync<T>(string sqlTextOrEmbeddedResource, object param, T defaultValue, int? commandTimeout = null)
        {
            sqlTextOrEmbeddedResource = SqlScriptLoader.LoadSqlScript(sqlTextOrEmbeddedResource, out var commandType);
            return await NativeConnection.ExecuteScalarAsync<T>(sqlTextOrEmbeddedResource, param, commandType: commandType, transaction: GetCurrentTransaction()) ?? defaultValue;
        }

        /// <summary>
        /// Queries the database using the given script name or SQL text and returns the first result or throws an exception.
        /// </summary>
        /// <typeparam name="T"></typeparam>
        /// <param name="sqlTextOrEmbeddedResource">tSQL text oe the name and path of an embedded resource file.</param>
        /// <param name="commandTimeout" optional="true">The command timeout in seconds.</param>
        /// <returns></returns>
        public async Task<T> QueryFirstAsync<T>(string sqlTextOrEmbeddedResource, int? commandTimeout = null)
        {
            sqlTextOrEmbeddedResource = SqlScriptLoader.LoadSqlScript(sqlTextOrEmbeddedResource, out var commandType);
            return await NativeConnection.QueryFirstAsync<T>(sqlTextOrEmbeddedResource, commandType: commandType,
                transaction: GetCurrentTransaction(), commandTimeout: commandTimeout);
        }

        /// <summary>
        /// Queries the database using the given script name or SQL text and returns the first result or throws an exception.
        /// </summary>
        /// <typeparam name="T"></typeparam>
        /// <param name="sqlTextOrEmbeddedResource">tSQL text oe the name and path of an embedded resource file.</param>
        /// <param name="param"></param>
        /// <param name="commandTimeout" optional="true">The command timeout in seconds.</param>
        /// <returns></returns>
        public async Task<T> QueryFirstAsync<T>(string sqlTextOrEmbeddedResource, object param, int? commandTimeout = null)
        {
            sqlTextOrEmbeddedResource = SqlScriptLoader.LoadSqlScript(sqlTextOrEmbeddedResource, out var commandType);
            return await NativeConnection.QueryFirstAsync<T>(sqlTextOrEmbeddedResource, param, commandType: commandType,
                transaction: GetCurrentTransaction(), commandTimeout: commandTimeout);
        }

        /// <summary>
        /// Queries the database using the given script name or SQL text and returns the first result or a default value.
        /// </summary>
        /// <typeparam name="T"></typeparam>
        /// <param name="sqlTextOrEmbeddedResource">tSQL text oe the name and path of an embedded resource file.</param>
        /// <param name="defaultValue"></param>
        /// <param name="commandTimeout" optional="true">The command timeout in seconds.</param>
        /// <returns></returns>
        public async Task<T> QueryFirstOrDefaultAsync<T>(string sqlTextOrEmbeddedResource, T defaultValue, int? commandTimeout = null)
        {
            sqlTextOrEmbeddedResource = SqlScriptLoader.LoadSqlScript(sqlTextOrEmbeddedResource, out var commandType);
            return await NativeConnection.QueryFirstOrDefaultAsync<T>(sqlTextOrEmbeddedResource, commandType: commandType, transaction: GetCurrentTransaction()) ?? defaultValue;
        }

        /// <summary>
        /// Queries the database using the given script name or SQL text and returns the first result or a default value.
        /// </summary>
        /// <typeparam name="T"></typeparam>
        /// <param name="sqlTextOrEmbeddedResource">tSQL text oe the name and path of an embedded resource file.</param>
        /// <param name="param"></param>
        /// <param name="defaultValue"></param>
        /// <param name="commandTimeout" optional="true">The command timeout in seconds.</param>
        /// <returns></returns>
        public async Task<T> QueryFirstOrDefaultAsync<T>(string sqlTextOrEmbeddedResource, object param, T defaultValue, int? commandTimeout = null)
        {
            sqlTextOrEmbeddedResource = SqlScriptLoader.LoadSqlScript(sqlTextOrEmbeddedResource, out var commandType);
            return await NativeConnection.QueryFirstOrDefaultAsync<T>(sqlTextOrEmbeddedResource, param, commandType: commandType, transaction: GetCurrentTransaction()) ?? defaultValue;
        }

        /// <summary>
        /// Queries the database using the given script name or SQL text and returns a single value or throws an exception.
        /// </summary>
        /// <typeparam name="T"></typeparam>
        /// <param name="sqlTextOrEmbeddedResource">tSQL text oe the name and path of an embedded resource file.</param>
        /// <param name="commandTimeout" optional="true">The command timeout in seconds.</param>
        /// <returns></returns>
        public async Task<T> QuerySingleAsync<T>(string sqlTextOrEmbeddedResource, int? commandTimeout = null)
        {
            sqlTextOrEmbeddedResource = SqlScriptLoader.LoadSqlScript(sqlTextOrEmbeddedResource, out var commandType);
            return await NativeConnection.QuerySingleAsync<T>(sqlTextOrEmbeddedResource, commandType: commandType,
                transaction: GetCurrentTransaction(), commandTimeout: commandTimeout);
        }

        /// <summary>
        /// Queries the database using the given script name or SQL text and returns a single value or throws an exception.
        /// </summary>
        /// <typeparam name="T"></typeparam>
        /// <param name="sqlTextOrEmbeddedResource">tSQL text oe the name and path of an embedded resource file.</param>
        /// <param name="param"></param>
        /// <param name="commandTimeout" optional="true">The command timeout in seconds.</param>
        /// <returns></returns>
        public async Task<T> QuerySingleAsync<T>(string sqlTextOrEmbeddedResource, object param, int? commandTimeout = null)
        {
            sqlTextOrEmbeddedResource = SqlScriptLoader.LoadSqlScript(sqlTextOrEmbeddedResource, out var commandType);
            return await NativeConnection.QuerySingleAsync<T>(sqlTextOrEmbeddedResource, param, commandType: commandType,
                transaction: GetCurrentTransaction(), commandTimeout: commandTimeout);
        }

        /// <summary>
        /// Queries the database using the given script name or SQL text and returns a single value or a default.
        /// </summary>
        /// <typeparam name="T"></typeparam>
        /// <param name="sqlTextOrEmbeddedResource">tSQL text oe the name and path of an embedded resource file.</param>
        /// <param name="defaultValue"></param>
        /// <param name="commandTimeout" optional="true">The command timeout in seconds.</param>
        /// <returns></returns>
        public async Task<T> QuerySingleOrDefaultAsync<T>(string sqlTextOrEmbeddedResource, T defaultValue, int? commandTimeout = null)
        {
            sqlTextOrEmbeddedResource = SqlScriptLoader.LoadSqlScript(sqlTextOrEmbeddedResource, out var commandType);
            return await NativeConnection.QuerySingleOrDefaultAsync<T>(sqlTextOrEmbeddedResource, commandType: commandType, transaction: GetCurrentTransaction()) ?? defaultValue;
        }

        /// <summary>
        /// Queries the database using the given script name or SQL text and returns a single value or a default.
        /// </summary>
        /// <typeparam name="T"></typeparam>
        /// <param name="sqlTextOrEmbeddedResource">tSQL text oe the name and path of an embedded resource file.</param>
        /// <param name="param"></param>
        /// <param name="defaultValue"></param>
        /// <param name="commandTimeout" optional="true">The command timeout in seconds.</param>
        /// <returns></returns>
        public async Task<T> QuerySingleOrDefaultAsync<T>(string sqlTextOrEmbeddedResource, object param, T defaultValue, int? commandTimeout = null)
        {
            sqlTextOrEmbeddedResource = SqlScriptLoader.LoadSqlScript(sqlTextOrEmbeddedResource, out var commandType);
            return await NativeConnection.QuerySingleOrDefaultAsync<T>(sqlTextOrEmbeddedResource, param, commandType: commandType, transaction: GetCurrentTransaction()) ?? defaultValue;
        }

        /// <summary>
        /// /// Queries the database using the given script name or SQL text and returns a scalar value throws an exception.
        /// </summary>
        /// <typeparam name="T"></typeparam>
        /// <param name="sqlTextOrEmbeddedResource">tSQL text oe the name and path of an embedded resource file.</param>
        /// <param name="commandTimeout" optional="true">The command timeout in seconds.</param>
        /// <returns></returns>
        public async Task<T?> ExecuteScalarAsync<T>(string sqlTextOrEmbeddedResource, int? commandTimeout = null)
        {
            sqlTextOrEmbeddedResource = SqlScriptLoader.LoadSqlScript(sqlTextOrEmbeddedResource, out var commandType);
            return await NativeConnection.ExecuteScalarAsync<T>(sqlTextOrEmbeddedResource, commandType: commandType,
                transaction: GetCurrentTransaction(), commandTimeout: commandTimeout);
        }

        /// <summary>
        /// /// Queries the database using the given script name or SQL text and returns a scalar value throws an exception.
        /// </summary>
        /// <typeparam name="T"></typeparam>
        /// <param name="sqlTextOrEmbeddedResource">tSQL text oe the name and path of an embedded resource file.</param>
        /// <param name="param"></param>
        /// <param name="commandTimeout" optional="true">The command timeout in seconds.</param>
        /// <returns></returns>
        public async Task<T?> ExecuteScalarAsync<T>(string sqlTextOrEmbeddedResource, object param, int? commandTimeout = null)
        {
            sqlTextOrEmbeddedResource = SqlScriptLoader.LoadSqlScript(sqlTextOrEmbeddedResource, out var commandType);
            return await NativeConnection.ExecuteScalarAsync<T>(sqlTextOrEmbeddedResource, param, commandType: commandType,
                transaction: GetCurrentTransaction(), commandTimeout: commandTimeout);
        }

        /// <summary>
        /// Queries the database using the given script name or SQL text and returns the first result or a default value.
        /// </summary>
        /// <typeparam name="T"></typeparam>
        /// <param name="sqlTextOrEmbeddedResource">tSQL text oe the name and path of an embedded resource file.</param>
        /// <param name="commandTimeout" optional="true">The command timeout in seconds.</param>
        /// <returns></returns>
        public async Task<T?> QueryFirstOrDefaultAsync<T>(string sqlTextOrEmbeddedResource, int? commandTimeout = null)
        {
            sqlTextOrEmbeddedResource = SqlScriptLoader.LoadSqlScript(sqlTextOrEmbeddedResource, out var commandType);
            return await NativeConnection.QueryFirstOrDefaultAsync<T>(sqlTextOrEmbeddedResource, commandType: commandType,
                transaction: GetCurrentTransaction(), commandTimeout: commandTimeout);
        }

        /// <summary>
        /// Queries the database using the given script name or SQL text and returns the first result or a default value.
        /// </summary>
        /// <typeparam name="T"></typeparam>
        /// <param name="sqlTextOrEmbeddedResource">tSQL text oe the name and path of an embedded resource file.</param>
        /// <param name="param"></param>
        /// <param name="commandTimeout" optional="true">The command timeout in seconds.</param>
        /// <returns></returns>
        public async Task<T?> QueryFirstOrDefaultAsync<T>(string sqlTextOrEmbeddedResource, object param, int? commandTimeout = null)
        {
            sqlTextOrEmbeddedResource = SqlScriptLoader.LoadSqlScript(sqlTextOrEmbeddedResource, out var commandType);
            return await NativeConnection.QueryFirstOrDefaultAsync<T>(sqlTextOrEmbeddedResource, param, commandType: commandType,
                transaction: GetCurrentTransaction(), commandTimeout: commandTimeout);
        }

        /// <summary>
        /// Queries the database using the given script name or SQL text and returns a single value or a default.
        /// </summary>
        /// <typeparam name="T"></typeparam>
        /// <param name="sqlTextOrEmbeddedResource">tSQL text oe the name and path of an embedded resource file.</param>
        /// <param name="commandTimeout" optional="true">The command timeout in seconds.</param>
        /// <returns></returns>
        public async Task<T?> QuerySingleOrDefaultAsync<T>(string sqlTextOrEmbeddedResource, int? commandTimeout = null)
        {
            sqlTextOrEmbeddedResource = SqlScriptLoader.LoadSqlScript(sqlTextOrEmbeddedResource, out var commandType);
            return await NativeConnection.QuerySingleOrDefaultAsync<T>(sqlTextOrEmbeddedResource, commandType: commandType,
                transaction: GetCurrentTransaction(), commandTimeout: commandTimeout);
        }

        /// <summary>
        /// Queries the database using the given script name or SQL text and returns a single value or a default.
        /// </summary>
        /// <typeparam name="T"></typeparam>
        /// <param name="sqlTextOrEmbeddedResource">tSQL text oe the name and path of an embedded resource file.</param>
        /// <param name="param"></param>
        /// <param name="commandTimeout" optional="true">The command timeout in seconds.</param>
        /// <returns></returns>
        public async Task<T?> QuerySingleOrDefaultAsync<T>(string sqlTextOrEmbeddedResource, object param, int? commandTimeout = null)
        {
            sqlTextOrEmbeddedResource = SqlScriptLoader.LoadSqlScript(sqlTextOrEmbeddedResource, out var commandType);
            return await NativeConnection.QuerySingleOrDefaultAsync<T>(sqlTextOrEmbeddedResource, param, commandType: commandType,
                transaction: GetCurrentTransaction(), commandTimeout: commandTimeout);
        }

        /// <summary>
        /// Executes the given script name or SQL text on the database and does not return a result.
        /// </summary>
        /// <param name="sqlTextOrEmbeddedResource">tSQL text oe the name and path of an embedded resource file.</param>
        /// <param name="commandTimeout" optional="true">The command timeout in seconds.</param>
        /// <returns></returns>
        public async Task ExecuteAsync(string sqlTextOrEmbeddedResource, int? commandTimeout = null)
        {
            sqlTextOrEmbeddedResource = SqlScriptLoader.LoadSqlScript(sqlTextOrEmbeddedResource, out var commandType);
            await NativeConnection.ExecuteAsync(sqlTextOrEmbeddedResource, commandType: commandType,
                transaction: GetCurrentTransaction(), commandTimeout: commandTimeout);
        }

        /// <summary>
        /// Executes the given script name or SQL text on the database and does not return a result.
        /// </summary>
        /// <param name="sqlTextOrEmbeddedResource">tSQL text oe the name and path of an embedded resource file.</param>
        /// <param name="param"></param>
        /// <param name="commandTimeout" optional="true">The command timeout in seconds.</param>
        /// <returns></returns>
        public async Task ExecuteAsync(string sqlTextOrEmbeddedResource, object param, int? commandTimeout = null)
        {
            sqlTextOrEmbeddedResource = SqlScriptLoader.LoadSqlScript(sqlTextOrEmbeddedResource, out var commandType);
            await NativeConnection.ExecuteAsync(sqlTextOrEmbeddedResource, param, commandType: commandType,
                transaction: GetCurrentTransaction(), commandTimeout: commandTimeout);
        }

        #endregion

        #region Query/Execute passthrough (unbuffered).

        /// <summary>
        /// Queries the database using the given script name or SQL text and returns the results.
        /// </summary>
        /// <typeparam name="T"></typeparam>
        /// <param name="sqlTextOrEmbeddedResource">tSQL text oe the name and path of an embedded resource file.</param>
        /// <param name="commandTimeout" optional="true">The command timeout in seconds.</param>
        /// <returns></returns>
        public IAsyncEnumerable<T> QueryUnbufferedAsync<T>(string sqlTextOrEmbeddedResource, int? commandTimeout = null)
        {
            sqlTextOrEmbeddedResource = SqlScriptLoader.LoadSqlScript(sqlTextOrEmbeddedResource, out var commandType);
            return NativeConnection.QueryUnbufferedAsync<T>(sqlTextOrEmbeddedResource, commandType: commandType,
                transaction: GetCurrentTransaction(), commandTimeout: commandTimeout);
        }

        /// <summary>
        /// Queries the database using the given script name or SQL text and returns the results.
        /// </summary>
        /// <typeparam name="T"></typeparam>
        /// <param name="sqlTextOrEmbeddedResource">tSQL text oe the name and path of an embedded resource file.</param>
        /// <param name="param"></param>
        /// <param name="commandTimeout" optional="true">The command timeout in seconds.</param>
        /// <returns></returns>
        public IAsyncEnumerable<T> QueryUnbufferedAsync<T>(string sqlTextOrEmbeddedResource, object param, int? commandTimeout = null)
        {
            sqlTextOrEmbeddedResource = SqlScriptLoader.LoadSqlScript(sqlTextOrEmbeddedResource, out var commandType);
            return NativeConnection.QueryUnbufferedAsync<T>(sqlTextOrEmbeddedResource, param, commandType: commandType,
                transaction: GetCurrentTransaction(), commandTimeout: commandTimeout);
        }

        #endregion

        #region Custom ordering and paging.

        /// <summary>
        /// Runs a script for one page: the total number of matching rows, and the rows of the requested page.
        /// The script must contain a CUSTOM_PAGING block and should contain a CUSTOM_ORDER block (ideally with a
        /// [tiebreaker] line so pages are stable). The count is taken by wrapping the script, with its custom blocks
        /// removed, in SELECT COUNT(*) FROM (...), so the script must be a single SELECT statement (no CTE).
        /// </summary>
        /// <typeparam name="T">The row type.</typeparam>
        /// <param name="sqlTextOrEmbeddedResource">tSQL text or the name and path of an embedded resource file.</param>
        /// <param name="param">Query parameters, or null.</param>
        /// <param name="orderByFieldName">A field name listed in the CUSTOM_ORDER block, or null for its [default].</param>
        /// <param name="orderByDirection">"asc" or "desc", or null for the block's default (then ascending).</param>
        /// <param name="pageSize">The page size, or null for the CUSTOM_PAGING block's DefaultPageSize.</param>
        /// <param name="pageNumber">The 1-based page number, or null for the first page.</param>
        /// <param name="commandTimeout" optional="true">The command timeout in seconds.</param>
        public PagedResult<T> QueryPage<T>(string sqlTextOrEmbeddedResource, object? param,
            string? orderByFieldName, string? orderByDirection, int? pageSize, int? pageNumber, int? commandTimeout = null)
        {
            var query = ScriptHelpers.BuildPageQuery(SqlScriptLoader.LoadSqlScript(sqlTextOrEmbeddedResource),
                orderByFieldName, orderByDirection, pageSize, pageNumber);

            var total = NativeConnection.ExecuteScalar<int>(query.CountSql, param,
                transaction: GetCurrentTransaction(), commandTimeout: commandTimeout);

            if (query.Window.Offset >= total)
            {
                return new PagedResult<T>([], query.Window.PageNumber, query.Window.PageSize, total);
            }

            var items = NativeConnection.Query<T>(query.PageSql, CreatePageParameters(param, query.Window),
                transaction: GetCurrentTransaction(), commandTimeout: commandTimeout).ToList();

            return new PagedResult<T>(items, query.Window.PageNumber, query.Window.PageSize, total);
        }

        /// <summary>
        /// Runs a script for one page: the total number of matching rows, and the rows of the requested page.
        /// The script must contain a CUSTOM_PAGING block and should contain a CUSTOM_ORDER block (ideally with a
        /// [tiebreaker] line so pages are stable). The count is taken by wrapping the script, with its custom blocks
        /// removed, in SELECT COUNT(*) FROM (...), so the script must be a single SELECT statement (no CTE).
        /// </summary>
        /// <typeparam name="T">The row type.</typeparam>
        /// <param name="sqlTextOrEmbeddedResource">tSQL text or the name and path of an embedded resource file.</param>
        /// <param name="param">Query parameters, or null.</param>
        /// <param name="orderByFieldName">A field name listed in the CUSTOM_ORDER block, or null for its [default].</param>
        /// <param name="orderByDirection">"asc" or "desc", or null for the block's default (then ascending).</param>
        /// <param name="pageSize">The page size, or null for the CUSTOM_PAGING block's DefaultPageSize.</param>
        /// <param name="pageNumber">The 1-based page number, or null for the first page.</param>
        /// <param name="commandTimeout" optional="true">The command timeout in seconds.</param>
        public async Task<PagedResult<T>> QueryPageAsync<T>(string sqlTextOrEmbeddedResource, object? param,
            string? orderByFieldName, string? orderByDirection, int? pageSize, int? pageNumber, int? commandTimeout = null)
        {
            var query = ScriptHelpers.BuildPageQuery(SqlScriptLoader.LoadSqlScript(sqlTextOrEmbeddedResource),
                orderByFieldName, orderByDirection, pageSize, pageNumber);

            var total = await NativeConnection.ExecuteScalarAsync<int>(query.CountSql, param,
                transaction: GetCurrentTransaction(), commandTimeout: commandTimeout);

            if (query.Window.Offset >= total)
            {
                return new PagedResult<T>([], query.Window.PageNumber, query.Window.PageSize, total);
            }

            var items = await NativeConnection.QueryAsync<T>(query.PageSql, CreatePageParameters(param, query.Window),
                transaction: GetCurrentTransaction(), commandTimeout: commandTimeout);

            return new PagedResult<T>(items.ToList(), query.Window.PageNumber, query.Window.PageSize, total);
        }

        /// <summary>
        /// Runs a script and returns every matching row (or the first <paramref name="top"/>) in the requested order.
        /// CUSTOM_ORDER blocks are applied and CUSTOM_PAGING blocks are removed. When top is supplied, the script
        /// must produce an ORDER BY (a CUSTOM_ORDER block with a [default] line, or an order by field).
        /// </summary>
        /// <typeparam name="T">The row type.</typeparam>
        /// <param name="sqlTextOrEmbeddedResource">tSQL text or the name and path of an embedded resource file.</param>
        /// <param name="param">Query parameters, or null.</param>
        /// <param name="orderByFieldName">A field name listed in the CUSTOM_ORDER block, or null for its [default].</param>
        /// <param name="orderByDirection">"asc" or "desc", or null for the block's default (then ascending).</param>
        /// <param name="top">The maximum number of rows to return, or null for all rows. Not limited by MaxPageSize.</param>
        /// <param name="commandTimeout" optional="true">The command timeout in seconds.</param>
        public List<T> QuerySorted<T>(string sqlTextOrEmbeddedResource, object? param,
            string? orderByFieldName, string? orderByDirection, int? top = null, int? commandTimeout = null)
        {
            var sql = ScriptHelpers.BuildSortedQuery(SqlScriptLoader.LoadSqlScript(sqlTextOrEmbeddedResource),
                orderByFieldName, orderByDirection, top);

            return NativeConnection.Query<T>(sql, param,
                transaction: GetCurrentTransaction(), commandTimeout: commandTimeout).ToList();
        }

        /// <summary>
        /// Runs a script and returns every matching row (or the first <paramref name="top"/>) in the requested order.
        /// CUSTOM_ORDER blocks are applied and CUSTOM_PAGING blocks are removed. When top is supplied, the script
        /// must produce an ORDER BY (a CUSTOM_ORDER block with a [default] line, or an order by field).
        /// </summary>
        /// <typeparam name="T">The row type.</typeparam>
        /// <param name="sqlTextOrEmbeddedResource">tSQL text or the name and path of an embedded resource file.</param>
        /// <param name="param">Query parameters, or null.</param>
        /// <param name="orderByFieldName">A field name listed in the CUSTOM_ORDER block, or null for its [default].</param>
        /// <param name="orderByDirection">"asc" or "desc", or null for the block's default (then ascending).</param>
        /// <param name="top">The maximum number of rows to return, or null for all rows. Not limited by MaxPageSize.</param>
        /// <param name="commandTimeout" optional="true">The command timeout in seconds.</param>
        public async Task<List<T>> QuerySortedAsync<T>(string sqlTextOrEmbeddedResource, object? param,
            string? orderByFieldName, string? orderByDirection, int? top = null, int? commandTimeout = null)
        {
            var sql = ScriptHelpers.BuildSortedQuery(SqlScriptLoader.LoadSqlScript(sqlTextOrEmbeddedResource),
                orderByFieldName, orderByDirection, top);

            var rows = await NativeConnection.QueryAsync<T>(sql, param,
                transaction: GetCurrentTransaction(), commandTimeout: commandTimeout);
            return rows.ToList();
        }

        private static DynamicParameters CreatePageParameters(object? param, ScriptHelpers.PageWindow window)
        {
            var parameters = new DynamicParameters();
            parameters.AddDynamicParams(param);
            parameters.Add(ScriptHelpers.PageOffsetParameterName, window.Offset, DbType.Int64);
            parameters.Add(ScriptHelpers.PageSizeParameterName, window.PageSize, DbType.Int32);
            return parameters;
        }

        #endregion
    }
}