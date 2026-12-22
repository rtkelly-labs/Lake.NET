using Iceberg.Net.Catalog;

namespace Iceberg.Net.Spec.Tests;

/// <summary>What counts as under a table's location for the operations that delete files.</summary>
public sealed class TableLocationsTests
{
    [Theory]
    [InlineData("s3://b/wh/t/data/f.parquet", "s3://b/wh/t", true)]
    [InlineData("s3a://b/wh/t/data/f.parquet", "s3://b/wh/t", true)]
    [InlineData("file:///wh/t/data/f.parquet", "/wh/t", true)]
    [InlineData("/wh/t/data/f.parquet", "file:/wh/t", true)]
    [InlineData("s3://b/wh/t2/data/f.parquet", "s3://b/wh/t", false)]
    [InlineData("s3://b/wh/t", "s3://b/wh/t", false)]
    [InlineData("s3://b/wh/t/../other/f.parquet", "s3://b/wh/t", false)]
    [InlineData("/wh/t/./data/f.parquet", "/wh/t", false)]
    [InlineData("s3://other/wh/t/data/f.parquet", "s3://b/wh/t", false)]
    [InlineData("/etc/passwd", "/wh/t", false)]
    public void Files_count_as_under_a_prefix_only_strictly_below_it_without_dot_segments(string file, string location, bool under) =>
        Assert.Equal(under, TableLocations.IsUnder(file, [TableLocations.Normalise(location).TrimEnd('/') + "/"]));

    [Theory]
    [InlineData("s3://bucket")]
    [InlineData("s3://bucket/")]
    [InlineData("gs://bucket//")]
    [InlineData("abfss://c@acct.dfs.core.windows.net/")]
    [InlineData("/")]
    [InlineData("file:///")]
    [InlineData("s3://b/wh/t/..")]
    [InlineData("/wh/./t")]
    public void Roots_and_dot_segments_are_unsafe_to_list_under(string location) =>
        Assert.Throws<ArgumentException>(() => TableLocations.RequireSafeRoot(location));

    [Theory]
    [InlineData("s3://bucket/t")]
    [InlineData("/wh/db.db/t")]
    [InlineData("file:///wh/t")]
    public void Locations_below_a_root_are_safe(string location) => TableLocations.RequireSafeRoot(location);

    [Theory]
    [InlineData("file:///C:/wh/a%2Fb", "C:/wh/a%2Fb", "/C:/wh/a%2Fb")]
    [InlineData("file://C:/wh/f", "C:/wh/f", "/wh/f")]
    [InlineData("file:///C:/wh\\f", "C:/wh/f", "/C:/wh\\f")]
    [InlineData("file://server/share/a%2Fb", "//server/share/a%2Fb", "/share/a%2Fb")]
    [InlineData("file://localhost/wh/f", "/wh/f", "/wh/f")]
    public void A_file_location_keeps_its_drive_or_server_on_Windows(string location, string windows, string elsewhere)
    {
        Assert.Equal(windows, Iceberg.Net.IO.LocalFileIO.PathOf(location, windows: true));
        Assert.Equal(elsewhere, Iceberg.Net.IO.LocalFileIO.PathOf(location, windows: false));
    }

    [Theory]
    [InlineData("")]
    [InlineData("file:")]
    [InlineData("file://")]
    public async Task A_listing_names_files_as_the_prefix_is_spelled(string scheme)
    {
        var dir = Directory.CreateTempSubdirectory("iceberg-list").FullName;
        try
        {
            Directory.CreateDirectory(Path.Combine(dir, "data"));
            await File.WriteAllTextAsync(Path.Combine(dir, "data", "a%2Fb"), "x");
            var prefix = scheme + dir.Replace('\\', '/') + "/";
            var listed = new List<string>();
            await foreach (var f in new Iceberg.Net.IO.LocalFileIO().ListAsync(prefix)) listed.Add(f.Location);
            Assert.Equal([prefix + "data/a%2Fb"], listed);
        }
        finally { Directory.Delete(dir, recursive: true); }
    }
}
