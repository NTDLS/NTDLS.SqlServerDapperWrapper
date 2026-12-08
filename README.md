# NTDLS.SqlServerDapperWrapper

**NTDLS.SqlServerDapperWrapper** is a lightweight C# NuGet package that provides a simple, managed interface to SQL Server on top of [Dapper](https://github.com/DapperLib/Dapper). Every call you make opens a connection, executes your statement, and closes and disposes the connection for you — no connection bookkeeping required. It also transparently detects when you pass a stored procedure name (and runs it as `CommandType.StoredProcedure`), accepts raw t-SQL text, or loads `.sql` scripts embedded in your project as resources. All of this is available in both synchronous and asynchronous flavors.

📦 Be sure to check out the NuGet package: https://www.nuget.org/packages/NTDLS.SqlServerDapperWrapper

## When to use it

You'll want this package if any of the following sound familiar:

- **You're tired of boilerplate.** Opening, closing, and disposing `SqlConnection`s around every Dapper call is repetitive and easy to get wrong. This wrapper handles the lifecycle for you so you can focus on the query.
- **You need short-lived, fire-and-forget database access.** Scripts, maintenance jobs, CLI tools, tests, and small utilities often just need "run this one statement" without managing a long-lived connection pool or connection object.
- **You mix stored procedures, ad-hoc t-SQL, and script files.** Instead of choosing between `CommandType.StoredProcedure` and `CommandType.Text`, just pass the string — a bare procedure name like `TestProc` is detected automatically, while anything else is treated as t-SQL text.
- **You keep SQL in embedded resource files.** Pass the name of an embedded `.sql` file (e.g. `"Scripts/CreateTables.sql"`) and it will be loaded and executed for you.
- **You want transactions across multiple statements without holding a connection open yourself.** The `Ephemeral(...)` / `EphemeralAsync(...)` methods give you a single connection for the duration of a delegate, where you can begin a transaction, run several statements, and commit or roll back — all cleaned up automatically afterwards.

If you *do* want a long-lived process with a persistent connection, you can use the underlying `SqlServerManagedInstance` class directly instead of going through the factory.

## Usage examples

### Create a factory

```csharp
using NTDLS.SqlServerDapperWrapper;

// Build a factory from a server and database name (uses Windows integrated security).
public static SqlServerManagedFactory MyConnection { get; set; } = new("localhost", "tempdb");
```

Other constructors are available: from a full connection string, from `IConfiguration` (`new(configuration, "MyConnectionString")`), or with username/password and an optional command timeout.

### Execute a statement

```csharp
// Each call opens a connection, executes the statement, then closes & disposes the connection.
MyConnection.Execute("DROP TABLE IF EXISTS Test");

// Create a table using inline t-SQL text.
MyConnection.Execute("CREATE TABLE Test (Id int identity(1,1) NOT NULL, [Name] varchar(128) NOT NULL, [Description] varchar(128) NULL)");
```

### Stored procedures, t-SQL, and embedded scripts

The same method accepts three kinds of input, detected automatically:

```csharp
// 1. A stored procedure name is detected and executed as CommandType.StoredProcedure.
var procValue = MyConnection.ExecuteScalar<DateTime>("TestProc");

// 2. Raw t-SQL text is executed as CommandType.Text.
var textValue = MyConnection.ExecuteScalar<DateTime>("SELECT GetDate()");

// 3. An embedded .sql resource file is loaded by name and executed.
var sqlValue = MyConnection.ExecuteScalar<DateTime>("TestSqlFile.sql");
```

### Parameters

```csharp
// Insert records using an inline statement and parameters.
for (int i = 0; i < 100; i++)
{
    var param = new
    {
        Name = $"Name #{i}",
        Description = Guid.NewGuid().ToString()
    };

    // Anonymous types work directly as Dapper parameters.
    MyConnection.Execute("INSERT INTO Test (Name, Description) VALUES (@Name, @Description)", param);
}
```

### Multiple statements on one connection (transactions)

```csharp
// Ephemeral() gives the delegate a single open connection for its lifetime,
// then closes & disposes it when the delegate returns.
MyConnection.Ephemeral(o =>
{
    using var tx = o.BeginTransaction();

    try
    {
        for (int i = 0; i < 100; i++)
        {
            var param = new
            {
                Name = $"Name #{i}",
                Description = Guid.NewGuid().ToString()
            };

            o.Execute("INSERT INTO Test (Name, Description) VALUES (@Name, @Description)", param);
        }

        tx.Commit();
    }
    catch
    {
        tx.Rollback();
        throw;
    }
});
```

There are async equivalents (`EphemeralAsync`) and generic overloads that return a value from the delegate.

### Query results

```csharp
// Map query results to a POCO.
var results = MyConnection.Query<TestModel>("SELECT * FROM Test");

foreach (var result in results)
{
    Console.WriteLine($"{result.Id} {result.Name} {result.Description}");
}
```

Full Dapper-style coverage is provided: `Query`, `QueryFirst`, `QueryFirstOrDefault`, `QuerySingle`, `QuerySingleOrDefault`, `ExecuteScalar`, and `Execute` — each with parameter and optional `commandTimeout` overloads, plus matching `...Async` versions.

## Custom ordering and paging

Scripts can contain special comment blocks that are replaced at runtime with an `ORDER BY` clause and/or an `OFFSET ... FETCH` clause, based on an order-by field name, sort direction, page size, and page number supplied by the caller. Because the blocks are SQL comments, the script still runs as-is in SSMS or any other tool.

### Example script

The examples in this section use this script, embedded in the project as `Scripts/MenuItems.sql`:

```sql
SELECT
	[Id] as [Id],
	[Name] as [Name],
	[Link] as [Link],
	[Ordinal] as [Ordinal]
FROM
	[MenuItem]
WHERE
	[ParentId] = @ParentId
/* CUSTOM_ORDER::
Id {tiebreaker}
Name
Link: Link, Name
Position: Ordinal {default}
::CUSTOM_ORDER */
/* CUSTOM_PAGING::
DefaultPageSize: 25
MaxPageSize: 100
::CUSTOM_PAGING */
```

### Querying a page or a sorted list

```csharp
public class MenuItem
{
    public int Id { get; set; }
    public string Name { get; set; } = string.Empty;
    public string Link { get; set; } = string.Empty;
    public int Ordinal { get; set; }
}

// One page plus the total row count: applies CUSTOM_ORDER and CUSTOM_PAGING, and runs a COUNT(*).
PagedResult<MenuItem> page = await MyConnection.QueryPageAsync<MenuItem>(
    "Scripts/MenuItems.sql", new { ParentId = 5 },
    orderByFieldName: "Name", orderByDirection: "desc", pageSize: 20, pageNumber: 3);

Console.WriteLine($"Page {page.PageNumber} of {page.TotalPages} ({page.TotalCount} rows)");
foreach (var item in page.Items)
{
    Console.WriteLine($"{item.Id} {item.Name}");
}

// The script's defaults: ordered by Position (Ordinal), 25 rows per page, first page.
PagedResult<MenuItem> firstPage = await MyConnection.QueryPageAsync<MenuItem>(
    "Scripts/MenuItems.sql", new { ParentId = 5 }, null, null, null, null);

// Every row in the requested order: applies CUSTOM_ORDER and removes CUSTOM_PAGING.
List<MenuItem> all = await MyConnection.QuerySortedAsync<MenuItem>("Scripts/MenuItems.sql", new { ParentId = 5 }, "Link", "asc");

// The first 5 rows in the default order.
List<MenuItem> top5 = await MyConnection.QuerySortedAsync<MenuItem>("Scripts/MenuItems.sql", new { ParentId = 5 }, null, null, top: 5);
```

- **`QueryPage` / `QueryPageAsync`** run two statements on one connection (and inside the current transaction, if any): a `SELECT COUNT(*)` over the script with its custom blocks removed, then the requested page. The page query is skipped when the page is past the last row. The script must contain a `CUSTOM_PAGING` block.
- **`QuerySorted` / `QuerySortedAsync`** return all rows, or the first `top` rows when `top` is supplied. `top` is not limited by `MaxPageSize`, but it needs an `ORDER BY` (a `{default}` line or an order-by field).
- Pass `null` for the field, direction, page size, or page number to use the script's defaults, and `null` for the parameters if the script has none.
- All four methods exist on both `SqlServerManagedFactory` and `SqlServerManagedInstance`, synchronous and `...Async`.

`PagedResult<T>` has `Items`, `PageNumber`, `PageSize`, `TotalCount`, `TotalPages`, `HasPreviousPage`, and `HasNextPage`.

For the row count, the script is wrapped as `SELECT COUNT(*) FROM (<script>) AS [__CountSource]`, so a paged script must be a single `SELECT` statement (no CTE, no `ORDER BY` outside the blocks). A trailing `OPTION (...)` hint and semicolon are allowed; the hint is moved outside the subquery for the count.

If you build your own queries, the transforms are also public: `ScriptHelpers.TransposeOrderby`, `ScriptHelpers.TransposePaging`, `ScriptHelpers.TransposeOrderbyAndPaging`, and `ScriptHelpers.RemoveCustomBlocks`. They write the paging values into the SQL as literals, while `QueryPage` passes them as the `@__PageOffset` / `@__PageSize` parameters so every page reuses the same query plan.

### Block syntax

Block tags are case-insensitive and tolerate any spacing or line breaks around them, so all of these are equivalent:

```sql
/* CUSTOM_ORDER:: ... ::CUSTOM_ORDER */

/*
CUSTOM_ORDER::
...
::CUSTOM_ORDER
*/

/*CUSTOM_ORDER:: ... ::CUSTOM_ORDER*/
```

Inside either block, blank lines and lines starting with `--` are ignored.

### Custom ordering (`CUSTOM_ORDER`)

Every line has the same shape — a field name, optionally the column(s) to sort by, and optionally markers at the end:

```
Field[: Column, Column...] {marker} {marker}
```

| Line | Meaning |
| --- | --- |
| `Id` | Field `Id` sorts by column `Id`. |
| `Position: Ordinal` | Field `Position` sorts by column `Ordinal`. |
| `Link: Link, Name` | Several columns; the requested direction is applied to each. |
| `Recent: CreatedDate DESC, Id` | A column with its own `ASC`/`DESC` keeps it; the others get the requested direction. |
| `Name: [First Name]` | Columns may be bracketed, qualified (`p.FirstName`), or expressions (`COALESCE(Nick, FirstName)`). |

Markers use curly braces, so they never clash with `[bracketed]` column names:

| Marker | Meaning |
| --- | --- |
| `{default}` | This line is used when the caller requests no field. |
| `{default desc}` / `{default asc}` | The same, with its own direction when the caller requests none. |
| `{tiebreaker}` | This line's columns are appended to every `ORDER BY` (unless already in it) so rows with equal sort values page in a stable order. Use a unique column, or columns that are unique together (`Key: TenantId, Id {tiebreaker}`). |

Markers go at the end of the line, in any order, and can be combined: `Id {default desc} {tiebreaker}` sorts by `Id` when no field is requested and also keeps every other sort stable. A line with a marker is still a field the caller can request.

With the [example script](#example-script):

| Requested field / direction | Block is replaced with |
| --- | --- |
| `Name` / `asc` | `ORDER BY Name ASC, Id ASC` |
| `link` / `desc` | `ORDER BY Link DESC, Name DESC, Id DESC` (field names are case-insensitive) |
| `Id` / `desc` | `ORDER BY Id DESC` (the tie-breaker is already present) |
| *(none)* / *(none)* | `ORDER BY Ordinal ASC, Id ASC` (the `{default}` line) |
| `Ordinal` / `asc` | Throws — the field is named `Position`, not `Ordinal` |

The clauses are shown on one line here; the generated SQL puts each column on its own line.

Rules:

- Field names are matched case-insensitively. A requested field that isn't listed throws an exception — callers can only sort by what the script allows, so a user-supplied field name never ends up in the SQL text.
- Direction is `DESC` only when `desc` is requested; otherwise `ASC`. If no direction is requested, the `{default asc|desc}` direction is used, then `ASC`. The tie-breaker uses the same direction.
- If no field is requested and no line is marked `{default}`, the block is removed and no `ORDER BY` is emitted.
- Marker names are case-insensitive and tolerate extra spaces (`{ Default  DESC }`). These throw an exception: an unknown marker (e.g. a typo like `{defualt}`), a marker anywhere but the end of the line (`{default} Name`), a marker with no field or column before it (`Name: {default}`), the same marker twice on a line, more than one `{default}` or `{tiebreaker}` line in a block, or a line that can't be parsed.
- A marker written with square brackets after a field or column (`Name [default]`) throws with a hint to use `{default}`. A bracketed column on its own or after `:` or `,` is still a column, so `Def: [Default]` sorts by a column named `Default`.

### Custom paging (`CUSTOM_PAGING`)

The block is replaced with `OFFSET {(pageNumber - 1) * pageSize} ROWS FETCH NEXT {pageSize} ROWS ONLY`. It accepts two optional settings:

| Setting | Meaning |
| --- | --- |
| `DefaultPageSize: 25` | Page size used when the caller doesn't supply one. |
| `MaxPageSize: 100` | Largest page size a caller may request; anything larger throws an exception. |

With the [example script](#example-script):

| Requested page size / page number | Block is replaced with |
| --- | --- |
| `10` / `2` | `OFFSET 10 ROWS FETCH NEXT 10 ROWS ONLY` |
| *(none)* / `3` | `OFFSET 50 ROWS FETCH NEXT 25 ROWS ONLY` (uses `DefaultPageSize`) |
| *(none)* / *(none)* | `OFFSET 0 ROWS FETCH NEXT 25 ROWS ONLY` (page number defaults to 1) |
| `500` / `1` | Throws — exceeds `MaxPageSize` |

`ScriptHelpers.TransposePaging` writes these values as shown; `QueryPage` uses `@__PageOffset` and `@__PageSize` parameters in their place.

Rules:

- Page numbers are 1-based. A page size below 1 or a page number below 1 throws an exception.
- If no page size is requested and the block has no `DefaultPageSize`, the block is removed and all rows are returned (`QueryPage` throws instead, since it needs a page size).
- An empty block (`/* CUSTOM_PAGING:: ::CUSTOM_PAGING */`) is valid: paging then happens only when the caller supplies a page size.
- SQL Server requires an `ORDER BY` before `OFFSET/FETCH`. Place the paging block after your `ORDER BY` or after a `CUSTOM_ORDER` block that has a `{default}` line, so an `ORDER BY` is always present when paging is applied.

## License

[MIT](https://choosealicense.com/licenses/mit/)
