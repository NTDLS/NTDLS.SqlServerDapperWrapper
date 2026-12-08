using System.Text.RegularExpressions;

namespace NTDLS.SqlServerDapperWrapper
{
    internal partial class ScriptHelpers
    {
        /// <summary>
        /// Matches a custom order block, tolerating any whitespace/newlines around the tags, e.g.:
        /// <code>
        /// /* CUSTOM_ORDER::
        /// Id
        /// Name: FirstName
        /// Ordinal: FieldOrdinal [default]
        /// ::CUSTOM_ORDER */
        /// </code>
        /// </summary>
        [GeneratedRegex(@"/\*\s*CUSTOM_ORDER\s*::(?<body>.*?)::\s*CUSTOM_ORDER\s*\*/",
            RegexOptions.Singleline | RegexOptions.IgnoreCase | RegexOptions.CultureInvariant)]
        private static partial Regex CustomOrderBlockRegex();

        /// <summary>
        /// Matches one mapping line: "Key", "Key: Column", optionally followed by
        /// "[default]", "[default asc]" or "[default desc]".
        /// </summary>
        [GeneratedRegex(@"^(?<key>[^:]+?)\s*(?::\s*(?<column>.+?))?\s*(?<default>\[\s*default(?:\s+(?<dir>asc|desc))?\s*\])?$",
            RegexOptions.IgnoreCase | RegexOptions.CultureInvariant)]
        private static partial Regex MappingLineRegex();

        private record OrderMapping(string Column, bool IsDefault, string? DefaultDirection);

        /// <summary>
        /// Replaces each CUSTOM_ORDER block in the script with an ORDER BY clause.
        /// Each line in the block maps a caller-supplied field name to a column ("Name: FirstName"),
        /// or to a column of the same name when no column is given ("Id").
        /// When no field name is supplied, the line marked [default] is used; if there is none,
        /// the block is removed and no ORDER BY is emitted.
        /// </summary>
        public static string TransposeOrderby(string scriptText, string? orderByFieldName, string? orderByDirection)
        {
            return CustomOrderBlockRegex().Replace(scriptText, blockMatch =>
            {
                var mappings = new Dictionary<string, OrderMapping>(StringComparer.InvariantCultureIgnoreCase);
                OrderMapping? defaultMapping = null;

                foreach (var rawLine in blockMatch.Groups["body"].Value.Split(['\r', '\n'], StringSplitOptions.RemoveEmptyEntries))
                {
                    var line = rawLine.Trim();
                    if (line.Length == 0 || line.StartsWith("--"))
                    {
                        continue;
                    }

                    var lineMatch = MappingLineRegex().Match(line);
                    if (!lineMatch.Success)
                    {
                        throw new Exception($"Invalid custom order line in '{scriptText}': {line}");
                    }

                    var key = lineMatch.Groups["key"].Value.Trim();
                    var column = lineMatch.Groups["column"].Success ? lineMatch.Groups["column"].Value.Trim() : key;
                    var isDefault = lineMatch.Groups["default"].Success;
                    var mapping = new OrderMapping(column, isDefault, lineMatch.Groups["dir"].Success ? lineMatch.Groups["dir"].Value : null);

                    mappings[key] = mapping;

                    if (isDefault)
                    {
                        if (defaultMapping != null)
                        {
                            throw new Exception($"More than one [default] custom order was found in '{scriptText}'.");
                        }
                        defaultMapping = mapping;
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

                //Caller's direction wins, then the [default asc|desc] direction, then ascending.
                var direction = !string.IsNullOrWhiteSpace(orderByDirection) ? orderByDirection : selected.DefaultDirection;
                direction = string.Equals(direction, "desc", StringComparison.InvariantCultureIgnoreCase) ? "DESC" : "ASC";

                return $"ORDER BY\r\n\t{selected.Column} {direction}";
            });
        }

        /// <summary>
        /// Applies both CUSTOM_ORDER and CUSTOM_PAGING blocks in the script.
        /// Ordering is applied first so the ORDER BY that OFFSET/FETCH requires is in place.
        /// See <see cref="TransposeOrderby"/> and <see cref="TransposePaging"/> for the rules of each block.
        /// </summary>
        public static string TransposeOrderbyAndPaging(string scriptText,
            string? orderByFieldName, string? orderByDirection, int? pageSize, int? pageNumber)
        {
            scriptText = TransposeOrderby(scriptText, orderByFieldName, orderByDirection);
            return TransposePaging(scriptText, pageSize, pageNumber);
        }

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
        /// Matches one paging setting line: "Key: Number".
        /// </summary>
        [GeneratedRegex(@"^(?<key>\w+)\s*:\s*(?<value>\d+)$",
            RegexOptions.CultureInvariant)]
        private static partial Regex PagingSettingLineRegex();

        /// <summary>
        /// Replaces each CUSTOM_PAGING block in the script with an OFFSET/FETCH clause.
        /// The block may contain these optional settings:
        ///   DefaultPageSize: page size used when the caller does not supply one.
        ///   MaxPageSize: the largest page size a caller is allowed to request.
        /// pageNumber is 1-based and defaults to 1. When no page size is supplied and the block has no
        /// DefaultPageSize, the block is removed and all rows are returned.
        /// SQL Server requires an ORDER BY before OFFSET/FETCH, so place this block after the ORDER BY
        /// (or after a CUSTOM_ORDER block that always produces one, i.e. has a [default]).
        /// </summary>
        public static string TransposePaging(string scriptText, int? pageSize, int? pageNumber)
        {
            return CustomPagingBlockRegex().Replace(scriptText, blockMatch =>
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

                long offset = (long)(effectivePageNumber - 1) * effectivePageSize.Value;

                return $"OFFSET {offset} ROWS FETCH NEXT {effectivePageSize} ROWS ONLY";
            });
        }
    }
}
