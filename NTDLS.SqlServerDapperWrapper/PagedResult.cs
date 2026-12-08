namespace NTDLS.SqlServerDapperWrapper
{
    /// <summary>
    /// One page of query results, along with the total number of rows the query matches.
    /// </summary>
    /// <typeparam name="T">The row type.</typeparam>
    public class PagedResult<T>
    {
        /// <summary>
        /// The rows of the requested page.
        /// </summary>
        public List<T> Items { get; }

        /// <summary>
        /// The 1-based page number that was returned.
        /// </summary>
        public int PageNumber { get; }

        /// <summary>
        /// The page size that was used (the requested size, or the script's DefaultPageSize).
        /// </summary>
        public int PageSize { get; }

        /// <summary>
        /// The total number of rows the query matches, across all pages.
        /// </summary>
        public int TotalCount { get; }

        /// <summary>
        /// The total number of pages, given the page size.
        /// </summary>
        public int TotalPages => PageSize > 0 ? (int)((TotalCount + (long)PageSize - 1) / PageSize) : 0;

        /// <summary>
        /// True when there is a page before this one.
        /// </summary>
        public bool HasPreviousPage => PageNumber > 1;

        /// <summary>
        /// True when there is a page after this one.
        /// </summary>
        public bool HasNextPage => PageNumber < TotalPages;

        /// <summary>
        /// Creates a new page of results.
        /// </summary>
        public PagedResult(List<T> items, int pageNumber, int pageSize, int totalCount)
        {
            Items = items;
            PageNumber = pageNumber;
            PageSize = pageSize;
            TotalCount = totalCount;
        }
    }
}
