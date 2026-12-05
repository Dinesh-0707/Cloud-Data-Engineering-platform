// Usage: dotnet run -- <path to NYCMobility.SemanticModel/definition>
using Microsoft.AnalysisServices.Tabular;

if (args.Length != 1)
{
    Console.Error.WriteLine("usage: TmdlCheck <SemanticModel/definition folder>");
    return 2;
}

Database db;
try
{
    db = TmdlSerializer.DeserializeDatabaseFromFolder(args[0]);
}
catch (Exception ex)
{
    Console.WriteLine($"::error title=TMDL parse failed::{ex.Message.Replace("\n", "%0A")}");
    Console.Error.WriteLine(ex);
    return 1;
}

var model = db.Model;
var problems = new List<string>();

foreach (var table in model.Tables)
{
    if (table.Partitions.Count == 0) problems.Add($"{table.Name}: no partition");
    foreach (var col in table.Columns.OfType<DataColumn>())
    {
        if (string.IsNullOrEmpty(col.SourceColumn)) problems.Add($"{table.Name}.{col.Name}: no sourceColumn");
    }
    foreach (var m in table.Measures)
    {
        if (string.IsNullOrWhiteSpace(m.Expression)) problems.Add($"{table.Name}[{m.Name}]: empty expression");
    }
}
foreach (var rel in model.Relationships.OfType<SingleColumnRelationship>())
{
    if (rel.FromColumn is null || rel.ToColumn is null) problems.Add($"relationship {rel.Name}: unresolved column");
}

var dateTables = model.Tables.Where(t => t.DataCategory == "Time").Select(t => t.Name).ToList();
Console.WriteLine($"Parsed model: {model.Tables.Count} tables, " +
                  $"{model.Tables.Sum(t => t.Columns.Count(c => c is DataColumn))} columns, " +
                  $"{model.Tables.Sum(t => t.Measures.Count)} measures, " +
                  $"{model.Relationships.Count} relationships, " +
                  $"date table: {string.Join(",", dateTables)}, " +
                  $"compatibility level {db.CompatibilityLevel}");

foreach (var p in problems) Console.WriteLine($"::error title=TMDL check::{p}");
return problems.Count == 0 ? 0 : 1;
