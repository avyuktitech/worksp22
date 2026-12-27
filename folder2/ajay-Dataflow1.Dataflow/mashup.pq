[DefaultOutputDestinationSettings = [DestinationDefinition = [Kind = "Reference", QueryName = "DefaultDestination", IsNewTarget = true], UpdateMethod = [Kind = "Replace"], DestinationTypeSettings = [Kind = "Table"]], StagingDefinition = [Kind = "FastCopy"]]
section Section1;
shared Customers = let
  Source = Sql.Database("ajaysqlserver2314.database.windows.net", "ajaysqldb2314"),
  #"Navigation 1" = Source{[Schema = "dbo", Item = "Customers"]}[Data]
in
  #"Navigation 1";
[BindToDefaultDestination = true]
shared Customers1 = let
  Source = Sql.Database("ajaysqlserver2314.database.windows.net", "ajaysqldb2314"),
  #"Navigation 1" = Source{[Schema = "dbo", Item = "Customers1"]}[Data]
in
  #"Navigation 1";
shared DefaultDestination = let
  Source = Lakehouse.Contents([HierarchicalNavigation = true, EnableVorder = true, OutputMetadataRefresh = true, CreateNavigationProperties = false, EnableFolding = false]),
  #"Navigation 1" = Source{[workspaceId = "a33981ec-faeb-4089-9386-d4618c761c45"]}[Data],
  #"Navigation 2" = #"Navigation 1"{[lakehouseId = "02e432b4-ad68-4046-86b8-29e1850a8396"]}[Data],
  #"Navigation 3" = #"Navigation 2"{[Id = "dbo", ItemKind = "Schema"]}[Data]
in
  #"Navigation 3";
[BindToDefaultDestination = true]
shared #"SalesLT Product" = let
  Source = Sql.Database("ajaysqlserver2314.database.windows.net", "ajaysqldb2314"),
  #"Navigation 1" = Source{[Schema = "SalesLT", Item = "Product"]}[Data],
  #"Removed blank rows" = Table.SelectRows(#"Navigation 1", each not List.IsEmpty(List.RemoveMatchingItems(Record.FieldValues(_), {"", null}))),
  #"Filtered rows" = Table.SelectRows(#"Removed blank rows", each ([Size] <> null and [Size] <> "") and ([Weight] <> null) and ([SellEndDate] <> null)),
  #"Removed columns" = Table.RemoveColumns(#"Filtered rows", {"DiscontinuedDate"})
in
  #"Removed columns";
shared #"Sample file" = let
  Source = AzureStorage.DataLake("https://ajaystore33313.dfs.core.windows.net/"),
  #"Filtered hidden files" = Table.SelectRows(Source, each [Attributes]?[Hidden]? <> true),
  Navigation = #"Filtered hidden files"{0}[Content]
in
  Navigation;
shared Parameter = let
  Parameter = #"Sample file" meta [IsParameterQuery = true, IsParameterQueryRequired = false, Type = type binary, BinaryIdentifier = #"Sample file"]
in
  Parameter;
shared #"Transform Sample file" = let
  Source = Csv.Document(#"Parameter (2)", [Delimiter = ",", Columns = 3, QuoteStyle = QuoteStyle.None])
in
  Source;
[FunctionQueryBinding = "{""exemplarFormulaName"":""Transform Sample file""}"]
shared #"Transform file" = (#"Parameter (2)" as binary) => let
  Source = Csv.Document(#"Parameter (2)", [Delimiter = ",", Columns = 3, QuoteStyle = QuoteStyle.None])
in
  Source;
shared #"Sample file (2)" = let
  Source = AzureStorage.DataLake("https://ajaystore33313.dfs.core.windows.net/"),
  #"Filtered hidden files" = Table.SelectRows(Source, each [Attributes]?[Hidden]? <> true),
  Navigation = #"Filtered hidden files"{0}[Content]
in
  Navigation;
shared #"Parameter (2)" = let
  #"Parameter (2)" = #"Sample file (2)" meta [IsParameterQuery = true, IsParameterQueryRequired = false, Type = type binary, BinaryIdentifier = #"Sample file (2)"]
in
  #"Parameter (2)";
shared #"Transform Sample file (2)" = let
  Source = Csv.Document(#"Parameter (2)", [Delimiter = ",", Columns = 3, QuoteStyle = QuoteStyle.None])
in
  Source;
[FunctionQueryBinding = "{""exemplarFormulaName"":""Transform Sample file (2)""}"]
shared #"Transform file (2)" = (#"Parameter (2)" as binary) => let
  Source = Csv.Document(#"Parameter (2)", [Delimiter = ",", Columns = 3, QuoteStyle = QuoteStyle.None])
in
  Source;
[BindToDefaultDestination = true]
shared Query = let
  Source = AzureStorage.DataLake("https://ajaystore33313.dfs.core.windows.net/"),
  Navigation = Source{[#"Folder Path" = "https://ajaystore33313.dfs.core.windows.net/ajayblob23144/", Name = "departments.csv"]}[Content],
  #"Imported CSV" = Csv.Document(Navigation, [Delimiter = ",", Columns = 3, QuoteStyle = QuoteStyle.None])
in
  #"Imported CSV";
