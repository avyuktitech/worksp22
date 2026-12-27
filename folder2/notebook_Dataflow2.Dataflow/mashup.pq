[DefaultOutputDestinationSettings = [DestinationDefinition = [Kind = "Reference", QueryName = "DefaultDestination", IsNewTarget = true], UpdateMethod = [Kind = "Replace"], DestinationTypeSettings = [Kind = "Table"]], StagingDefinition = [Kind = "FastCopy"]]
section Section1;
shared DefaultDestination = let
  Source = Lakehouse.Contents([HierarchicalNavigation = true, EnableVorder = true, OutputMetadataRefresh = true, CreateNavigationProperties = false, EnableFolding = false]),
  #"Navigation 1" = Source{[workspaceId = "a33981ec-faeb-4089-9386-d4618c761c45"]}[Data],
  #"Navigation 2" = #"Navigation 1"{[lakehouseId = "02e432b4-ad68-4046-86b8-29e1850a8396"]}[Data],
  #"Navigation 3" = #"Navigation 2"{[Id = "dbo", ItemKind = "Schema"]}[Data]
in
  #"Navigation 3";
[BindToDefaultDestination = true]
shared #"SalesLT Product" = let
  Source = Lakehouse.Contents([HierarchicalNavigation = null, EnableVorder = true, OutputMetadataRefresh = true]),
  #"Navigation 1" = Source{[workspaceId = "a33981ec-faeb-4089-9386-d4618c761c45"]}[Data],
  #"Navigation 2" = #"Navigation 1"{[lakehouseId = "02e432b4-ad68-4046-86b8-29e1850a8396"]}[Data],
  #"Navigation 3" = #"Navigation 2"{[Id = "SalesLT Product", ItemKind = "Table"]}[Data]
in
  #"Navigation 3";
