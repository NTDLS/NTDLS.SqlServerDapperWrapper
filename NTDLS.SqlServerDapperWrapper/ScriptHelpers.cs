using System.Text;
using System.Text.RegularExpressions;

namespace NTDLS.SqlServerDapperWrapper
{
    /// <summary>
    /// Applies CUSTOM_ORDER and CUSTOM_PAGING comment blocks in SQL scripts.
    /// </summary>
    public static partial class ScriptHelpers
    {
        /// <summary>
        /// Name of the parameter that receives the number of rows to skip when paging is parameterized.
        /// </summary>
        public const string PageOffsetParameterName = "__PageOffset";

        /// <summary>
        /// Name of the parameter that receives the number of rows to take when paging is parameterized.
        /// </summary>
        public const string PageSizeParameterName = "__PageSize";

        #region Regular expressions.

        /// <summary>
        /// Matches a custom order block, tolerating any whitespace/newlines around the tags, e.g.:
        /// <code>
        /// /* CUSTOM_ORDER::
        /// Id {tiebreaker}
        /// Name: LastName, FirstName
        /// Position: Ordinal {default}
        /// ::CUSTOM_ORDER */
        /// </code>
        /// </summary>
        [GeneratedRegex(@"/\*\s*CUSTOM_ORDER\s*::(?<body>.*?)::\s*CUSTOM_ORDER\s*\*/",
            RegexOptions.Singleline | RegexOptions.IgnoreCase | RegexOptions.CultureInvariant)]
        private static partial Regex CustomOrderBlockRegex();

        /// <summary>
        /// Matches a custom paging block, tolerating any whitespace/newlines around the tags, e.g.:
        /// <code>
        /// /* CUSTOM_PAGING::
        /// DefaultPageSize: 25
        /// MaxPageSize: 100
        /// ::CUSTOM_PAGING */
        /// </code>
        /// </summary>
        [GeneratedRegex(@"/\*\s*CUSTOM_PAGING\s*::(?<body>.*?)::\s*CUSTOM_PAGING\s*\*/",
            RegexOptions.Singleline | RegexOptions.IgnoreCase | RegexOptions.CultureInvariant)]
        private static partial Regex CustomPagingBlockRegex();

        /// <summary>
        /// Matches one {marker} at the end of an order line. Braces are not used in T-SQL column names or
        /// expressions, so they never clash with bracketed columns such as "[First Name]".
        /// </summary>
        [GeneratedRegex(@"\{(?<marker>[^{}]*)\}\s*$", RegexOptions.CultureInvariant)]
        private static partial Regex TrailingMarkerRegex();

        /// <summary>
        /// Matches a square-bracketed group that trails a field or column after whitespace (e.g. "Name [default]"),
        /// used to catch "[default]" written instead of "{default}". A bracketed column right after ':' or ','
        /// (e.g. "Def: [Default]") or on its own is a real column and is not matched.
        /// </summary>
        [GeneratedRegex(@"(?<=[^\s,:.])\s+\[(?<marker>[^\[\]]*)\]\s*$", RegexOptions.CultureInvariant)]
        private static partial Regex BracketMarkerRegex();

        /// <summary>
        /// Matches the content of a known marker: "default", "default asc", "default desc" or "tiebreaker".
        /// </summary>
        [GeneratedRegex(@"^\s*(?:(?<default>default)(?:\s+(?<dir>asc|desc))?|(?<tiebreaker>tiebreaker))\s*$",
            RegexOptions.IgnoreCase | RegexOptions.CultureInvariant)]
        private static partial Regex MarkerRegex();

        /// <summary>
        /// Matches an explicit ASC/DESC at the end of an order by column.
        /// </summary>
        [GeneratedRegex(@"\s+(?<dir>ASC|DESC)$", RegexOptions.IgnoreCase | RegexOptions.CultureInvariant)]
        private static partial Regex TrailingDirectionRegex();

        /// <summary>
        /// Matches one paging setting line: "Key: Number".
        /// </summary>
        [GeneratedRegex(@"^(?<key>\w+)\s*:\s*(?<value>\d+)$", RegexOptions.CultureInvariant)]
        private static partial Regex PagingSettingLineRegex();

        /// <summary>
        /// Matches a trailing query hint (and/or semicolon) at the end of a script, e.g. "OPTION (RECOMPILE);".
        /// </summary>
        [GeneratedRegex(@"(?:\bOPTION\s*\((?<options>[^()]*)\)\s*)?;?\s*$",
            RegexOptions.IgnoreCase | RegexOptions.CultureInvariant)]
        private static partial Regex TrailingOptionRegex();

        #endregion

        private record OrderMapping(string Columns, string? DefaultDirection);

        /// <summary>
        /// The resolved paging values of a script.
        /// </summary>
        internal record PageWindow(int PageNumber, int PageSize, long Offset);

        /// <summary>
        /// The SQL needed to fetch one page and the total row count.
        /// </summary>
        internal record PageQuerySql(string CountSql, string PageSql, PageWindow Window);

        #region Public transforms.

        /// <summary>
        /// Replaces each CUSTOM_ORDER block in the script with an ORDER BY clause.
        /// Each line in the block maps a caller-supplied field name to one or more columns ("Name: LastName, FirstName"),
        /// or to a column of the same name when no column is given ("Id"). The requested direction is applied to
        /// every column that does not specify its own ASC/DESC. Markers go at the end of a line, in any order:
        /// {default} (or {default asc} / {default desc}) marks the line used when no field name is supplied, and
        /// {tiebreaker} marks the line whose columns are appended to every ORDER BY (unless already present)
        /// so that paging is stable. When no field name is supplied and no line is marked {default},
        /// the block is removed and no ORDER BY is emitted.
        /// </summary>
        public static string TransposeOrderby(string scriptText, string? orderByFieldName, string? orderByDirection)
            => TransposeOrderby(scriptText, orderByFieldName, orderByDirection, top: null);

        /// <summary>
        /// Replaces each CUSTOM_PAGING block in the script with an OFFSET/FETCH clause using literal values.
        /// The block may contain these optional settings:
        ///   DefaultPageSize: page size used when the caller does not supply one.
        ///   MaxPageSize: the largest page size a caller is allowed to request.
        /// pageNumber is 1-based and defaults to 1. When no page size is supplied and the block has no
        /// DefaultPageSize, the block is removed and all rows are returned.
        /// SQL Server requires an ORDER BY before OFFSET/FETCH, so place this block after the ORDER BY
        /// (or after a CUSTOM_ORDER block that always produces one, i.e. has a {default}).
        /// </summary>
        public static string TransposePaging(string scriptText, int? pageSize, int? pageNumber)
            => TransposePaging(scriptText, pageSize, pageNumber, parameterize: false, out _);

        /// <summary>
        /// Applies both CUSTOM_ORDER and CUSTOM_PAGING blocks in the script.
        /// Ordering is applied first so the ORDER BY that OFFSET/FETCH requires is in place.
        /// See <see cref="TransposeOrderby(string, string?, string?)"/> and
        /// <see cref="TransposePaging(string, int?, int?)"/> for the rules of each block.
        /// </summary>
        public static string TransposeOrderbyAndPaging(string scriptText,
            string? orderByFieldName, string? orderByDirection, int? pageSize, int? pageNumber)
        {
            scriptText = TransposeOrderby(scriptText, orderByFieldName, orderByDirection);
            return TransposePaging(scriptText, pageSize, pageNumber);
        }

        /// <summary>
        /// Removes every CUSTOM_ORDER and CUSTOM_PAGING block from the script, e.g. to count its rows.
        /// </summary>
        public static string RemoveCustomBlocks(string scriptText)
            => CustomPagingBlockRegex().Replace(CustomOrderBlockRegex().Replace(scriptText, string.Empty), string.Empty);

        #endregion

        #region Query builders used by QueryPage / QuerySorted.

        /// <summary>
        /// Builds the count and page SQL for a script. Paging values are emitted as the
        /// @__PageOffset / @__PageSize parameters so every page reuses the same query plan.
        /// </summary>
        internal static PageQuerySql BuildPageQuery(string scriptText,
            string? orderByFieldName, string? orderByDirection, int? pageSize, int? pageNumber)
        {
            if (!CustomPagingBlockRegex().IsMatch(scriptText))
            {
                throw new Exception("The script has no CUSTOM_PAGING block, so it cannot be paged.");
            }

            var pageSql = TransposeOrderby(scriptText, orderByFieldName, orderByDirection);
            pageSql = TransposePaging(pageSql, pageSize, pageNumber, parameterize: true, out var window);

            if (window == null)
            {
                throw new Exception("No page size was supplied and the script's CUSTOM_PAGING block has no DefaultPageSize.");
            }

            return new PageQuerySql(BuildCountQuery(scriptText), pageSql, window);
        }

        /// <summary>
        /// Builds the SQL for a sorted (and optionally top-N) query. Paging blocks are removed so all rows are
        /// returned; when top is supplied it is applied with OFFSET 0 ROWS FETCH NEXT top ROWS ONLY,
        /// which is not limited by MaxPageSize.
        /// </summary>
        internal static string BuildSortedQuery(string scriptText, string? orderByFieldName, string? orderByDirection, int? top)
        {
            if (top < 1)
            {
                throw new Exception($"Top must be at least 1, but was {top}.");
            }

            scriptText = CustomPagingBlockRegex().Replace(scriptText, string.Empty);
            return TransposeOrderby(scriptText, orderByFieldName, orderByDirection, top);
        }

        /// <summary>
        /// Wraps the script (with all custom blocks removed) in SELECT COUNT(*). A trailing
        /// "OPTION (...)" hint is moved outside the derived table, where SQL Server requires it.
        /// </summary>
        internal static string BuildCountQuery(string scriptText)
        {
            var inner = RemoveCustomBlocks(scriptText);
            var option = TrailingOptionRegex().Match(inner);

            var hint = option.Groups["options"].Success ? $" OPTION ({option.Groups["options"].Value.Trim()})" : string.Empty;
            inner = inner.Substring(0, option.Index).TrimEnd();

            return $"SELECT COUNT(*) FROM (\r\n{inner}\r\n) AS [__CountSource]{hint}";
        }

        #endregion

        #region Block transforms.

        private static string TransposeOrderby(string scriptText, string? orderByFieldName, string? orderByDirection, int? top)
        {
            int orderByClausesEmitted = 0;

            var result = CustomOrderBlockRegex().Replace(scriptText, blockMatch =>
            {
                var mappings = new Dictionary<string, OrderMapping>(StringComparer.InvariantCultureIgnoreCase);
                OrderMapping? defaultMapping = null;
                OrderMapping? tieBreaker = null;

                foreach (var rawLine in blockMatch.Groups["body"].Value.Split(['\r', '\n'], StringSplitOptions.RemoveEmptyEntries))
                {
                    var line = rawLine.Trim();
                    if (line.Length == 0 || line.StartsWith("--"))
                    {
                        continue;
                    }

                    var parsed = ParseOrderLine(line, scriptText);
                    mappings[parsed.Key] = parsed.Mapping;

                    if (parsed.IsDefault)
                    {
                        if (defaultMapping != null)
                        {
                            throw new Exception($"More than one {{default}} custom order was found in '{scriptText}'.");
                        }
                        defaultMapping = parsed.Mapping;
                    }

                    if (parsed.IsTieBreaker)
                    {
                        if (tieBreaker != null)
                        {
                            throw new Exception($"More than one {{tiebreaker}} custom order was found in '{scriptText}'.");
                        }
                        tieBreaker = parsed.Mapping;
                    }
                }

                OrderMapping? selected;
                if (string.IsNullOrEmpty(orderByFieldName))
                {
                    selected = defaultMapping;
                    if (selected == null)
                    {
                        return string.Empty; //No field requested and no default: no ORDER BY.
                    }
                }
                else if (!mappings.TryGetValue(orderByFieldName, out selected))
                {
                    throw new Exception($"No custom order mapping was found in '{scriptText}' for the field '{orderByFieldName}'.");
                }

                //Caller's direction wins, then the {default asc|desc} direction, then ascending.
                var direction = !string.IsNullOrWhiteSpace(orderByDirection) ? orderByDirection : selected.DefaultDirection;
                direction = string.Equals(direction, "desc", StringComparison.InvariantCultureIgnoreCase) ? "DESC" : "ASC";

                var parts = new List<string>();
                var seenColumns = new HashSet<string>(StringComparer.InvariantCultureIgnoreCase);

                foreach (var column in SplitColumns(selected.Columns))
                {
                    var explicitDirection = TrailingDirectionRegex().Match(column);
                    if (explicitDirection.Success)
                    {
                        seenColumns.Add(column.Substring(0, explicitDirection.Index).Trim());
                        parts.Add(column);
                    }
                    else
                    {
                        seenColumns.Add(column);
                        parts.Add($"{column} {direction}");
                    }
                }

                if (tieBreaker != null)
                {
                    foreach (var column in SplitColumns(tieBreaker.Columns))
                    {
                        var explicitDirection = TrailingDirectionRegex().Match(column);
                        var name = explicitDirection.Success ? column.Substring(0, explicitDirection.Index).Trim() : column;
                        if (seenColumns.Add(name))
                        {
                            parts.Add(explicitDirection.Success ? column : $"{column} {direction}");
                        }
                    }
                }

                orderByClausesEmitted++;

                var clause = new StringBuilder("ORDER BY\r\n\t").Append(string.Join(",\r\n\t", parts));
                if (top != null)
                {
                    clause.Append($"\r\nOFFSET 0 ROWS FETCH NEXT {top} ROWS ONLY");
                }
                return clause.ToString();
            });

            if (top != null && orderByClausesEmitted == 0)
            {
                throw new Exception("A top row count was requested, but the script produced no ORDER BY. "
                    + "Add a CUSTOM_ORDER block with a {default} line or supply an order by field.");
            }

            return result;
        }

        private static string TransposePaging(string scriptText, int? pageSize, int? pageNumber, bool parameterize, out PageWindow? window)
        {
            PageWindow? resolvedWindow = null;

            var result = CustomPagingBlockRegex().Replace(scriptText, blockMatch =>
            {
                int? defaultPageSize = null;
                int? maxPageSize = null;

                foreach (var rawLine in blockMatch.Groups["body"].Value.Split(['\r', '\n'], StringSplitOptions.RemoveEmptyEntries))
                {
                    var line = rawLine.Trim();
                    if (line.Length == 0 || line.StartsWith("--"))
                    {
                        continue;
                    }

                    var lineMatch = PagingSettingLineRegex().Match(line);
                    if (!lineMatch.Success || !int.TryParse(lineMatch.Groups["value"].Value, out var value))
                    {
                        throw new Exception($"Invalid custom paging line in '{scriptText}': {line}");
                    }

                    switch (lineMatch.Groups["key"].Value.ToLowerInvariant())
                    {
                        case "defaultpagesize": defaultPageSize = value; break;
                        case "maxpagesize": maxPageSize = value; break;
                        default: throw new Exception($"Unknown custom paging setting in '{scriptText}': {line}");
                    }
                }

                var effectivePageSize = pageSize ?? defaultPageSize;
                if (effectivePageSize == null)
                {
                    return string.Empty; //No page size requested and no default: no paging.
                }

                if (effectivePageSize < 1)
                {
                    throw new Exception($"Page size must be at least 1, but was {effectivePageSize}.");
                }
                if (maxPageSize != null && effectivePageSize > maxPageSize)
                {
                    throw new Exception($"Page size {effectivePageSize} exceeds the maximum of {maxPageSize}.");
                }

                var effectivePageNumber = pageNumber ?? 1;
                if (effectivePageNumber < 1)
                {
                    throw new Exception($"Page number must be at least 1, but was {effectivePageNumber}.");
                }

                var blockWindow = new PageWindow(effectivePageNumber, effectivePageSize.Value,
                    (long)(effectivePageNumber - 1) * effectivePageSize.Value);

                if (resolvedWindow != null && resolvedWindow != blockWindow)
                {
                    throw new Exception("The script has more than one CUSTOM_PAGING block and they resolve to different page sizes.");
                }
                resolvedWindow = blockWindow;

                return parameterize
                    ? $"OFFSET @{PageOffsetParameterName} ROWS FETCH NEXT @{PageSizeParameterName} ROWS ONLY"
                    : $"OFFSET {blockWindow.Offset} ROWS FETCH NEXT {blockWindow.PageSize} ROWS ONLY";
            });

            window = resolvedWindow;
            return result;
        }

        private record ParsedOrderLine(string Key, OrderMapping Mapping, bool IsDefault, bool IsTieBreaker);

        /// <summary>
        /// Parses one order line: "Field[: Column, Column...] {marker} {marker}".
        /// Markers are {default}, {default asc}, {default desc} and {tiebreaker}, in any order.
        /// </summary>
        private static ParsedOrderLine ParseOrderLine(string line, string scriptText)
        {
            bool isDefault = false;
            bool isTieBreaker = false;
            string? defaultDirection = null;

            //Peel {markers} off the end of the line, right to left.
            var body = line;
            Match markerMatch;
            while ((markerMatch = TrailingMarkerRegex().Match(body)).Success)
            {
                var marker = MarkerRegex().Match(markerMatch.Groups["marker"].Value);
                if (!marker.Success)
                {
                    throw new Exception($"Unknown custom order marker '{{{markerMatch.Groups["marker"].Value}}}' in '{scriptText}': {line}");
                }

                if (marker.Groups["default"].Success)
                {
                    if (isDefault)
                    {
                        throw new Exception($"Duplicate {{default}} marker in '{scriptText}': {line}");
                    }
                    isDefault = true;
                    defaultDirection = marker.Groups["dir"].Success ? marker.Groups["dir"].Value : null;
                }
                else
                {
                    if (isTieBreaker)
                    {
                        throw new Exception($"Duplicate {{tiebreaker}} marker in '{scriptText}': {line}");
                    }
                    isTieBreaker = true;
                }

                body = body.Substring(0, markerMatch.Index).TrimEnd();
            }

            //What is left is "Field" or "Field: Column, Column...".
            int colon = body.IndexOf(':');
            var key = (colon >= 0 ? body.Substring(0, colon) : body).Trim();
            var columns = colon >= 0 ? body.Substring(colon + 1).Trim() : key;

            //Braces are only valid as trailing markers, so any left over are misplaced (e.g. "{default} Name").
            if (body.IndexOfAny(['{', '}']) >= 0)
            {
                throw new Exception($"Custom order markers must be at the end of the line in '{scriptText}': {line}");
            }

            if (key.Length == 0 || columns.Length == 0)
            {
                throw new Exception($"Invalid custom order line in '{scriptText}': {line}");
            }

            //Catch markers written with square brackets (e.g. "Name [default]"), which would otherwise be read as a column.
            var bracketMarker = BracketMarkerRegex().Match(body);
            if (bracketMarker.Success && MarkerRegex().IsMatch(bracketMarker.Groups["marker"].Value))
            {
                throw new Exception($"Custom order markers use braces, not square brackets: "
                    + $"write '{{{bracketMarker.Groups["marker"].Value.Trim()}}}' in '{scriptText}': {line}");
            }

            return new ParsedOrderLine(key, new OrderMapping(columns, defaultDirection), isDefault, isTieBreaker);
        }

        /// <summary>
        /// Splits a column list on top-level commas, ignoring commas inside parentheses,
        /// [brackets], "quotes" and 'strings' (e.g. COALESCE(a, b)).
        /// </summary>
        private static List<string> SplitColumns(string columns)
        {
            var result = new List<string>();
            var current = new StringBuilder();
            int depth = 0;
            char? closer = null;

            foreach (var c in columns)
            {
                if (closer != null)
                {
                    if (c == closer) closer = null;
                }
                else if (c == '[') closer = ']';
                else if (c == '"') closer = '"';
                else if (c == '\'') closer = '\'';
                else if (c == '(') depth++;
                else if (c == ')') depth--;
                else if (c == ',' && depth == 0)
                {
                    AddColumn();
                    continue;
                }
                current.Append(c);
            }
            AddColumn();

            return result;

            void AddColumn()
            {
                var column = current.ToString().Trim();
                if (column.Length > 0) result.Add(column);
                current.Clear();
            }
        }

        #endregion
    }
}
