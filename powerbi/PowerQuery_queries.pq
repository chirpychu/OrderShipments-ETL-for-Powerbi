// Power Query (M) for the order pipeline.
// How to use: Power BI Desktop > Transform data > New Source > Blank Query > Advanced Editor,
// paste ONE block (from "let" to "in ..."), rename the query to the name in its header comment.
// First create the two parameters below (Home > Manage Parameters > New Parameter):
//   ApiBase      Text  http://localhost:8080/       (Web/API option - live, recommended)
//   ExportFolder Text  C:\path\to\order-pipeline\data\exports\   (CSV-folder option)
// Each query reads from the API; to read the exported CSV files instead, swap the Source line
// for the commented one. RelativePath keeps the URL static so scheduled refresh works through a gateway.

// ===================================================================== query name: orders
let
    Source = Csv.Document(Web.Contents(ApiBase, [RelativePath = "api/orders.csv"]),
                          [Delimiter = ",", Encoding = 65001, QuoteStyle = QuoteStyle.Csv]),
    // Source = Csv.Document(File.Contents(ExportFolder & "orders.csv"), [Delimiter = ",", Encoding = 65001, QuoteStyle = QuoteStyle.Csv]),
    Promoted = Table.PromoteHeaders(Source, [PromoteAllScalars = true]),
    Typed = Table.TransformColumnTypes(Promoted, {
        {"order_id", type text},
        {"customer_id", type text},
        {"customer_name", type text},
        {"country", type text},
        {"product_id", type text},
        {"product_description", type text},
        {"product_category", type text},
        {"quantity", Int64.Type},
        {"unit_price", type number},
        {"order_value", type number},
        {"created_at", type datetimezone},
        {"order_status", type text},
        {"current_version", Int64.Type},
        {"status_event_time", type datetimezone},
        {"last_event_time", type datetimezone},
        {"in_history", Int64.Type},
        {"shipment_count", Int64.Type},
        {"last_shipment_event", type datetimezone},
        {"delivered_at", type datetimezone},
        {"fulfilment_status", type text},
        {"outstanding_to_ship", Int64.Type},
        {"outstanding_to_deliver", Int64.Type}
    }, "en-US")
in
    Typed

// ===================================================================== query name: outstanding_quantities
let
    Source = Csv.Document(Web.Contents(ApiBase, [RelativePath = "api/outstanding_quantities.csv"]),
                          [Delimiter = ",", Encoding = 65001, QuoteStyle = QuoteStyle.Csv]),
    // Source = Csv.Document(File.Contents(ExportFolder & "outstanding_quantities.csv"), [Delimiter = ",", Encoding = 65001, QuoteStyle = QuoteStyle.Csv]),
    Promoted = Table.PromoteHeaders(Source, [PromoteAllScalars = true]),
    Typed = Table.TransformColumnTypes(Promoted, {
        {"order_id", type text},
        {"customer_id", type text},
        {"country", type text},
        {"product_id", type text},
        {"product_category", type text},
        {"quantity", Int64.Type},
        {"outstanding_to_ship", Int64.Type},
        {"outstanding_to_deliver", Int64.Type},
        {"fulfilment_status", type text},
        {"created_at", type datetimezone},
        {"last_event_time", type datetimezone}
    }, "en-US")
in
    Typed

// ===================================================================== query name: order_value_by_country
let
    Source = Csv.Document(Web.Contents(ApiBase, [RelativePath = "api/order_value_by_country.csv"]),
                          [Delimiter = ",", Encoding = 65001, QuoteStyle = QuoteStyle.Csv]),
    // Source = Csv.Document(File.Contents(ExportFolder & "order_value_by_country.csv"), [Delimiter = ",", Encoding = 65001, QuoteStyle = QuoteStyle.Csv]),
    Promoted = Table.PromoteHeaders(Source, [PromoteAllScalars = true]),
    Typed = Table.TransformColumnTypes(Promoted, {
        {"country", type text},
        {"order_count", Int64.Type},
        {"total_quantity", Int64.Type},
        {"total_order_value", type number},
        {"orders_without_value", Int64.Type},
        {"outstanding_to_deliver", Int64.Type}
    }, "en-US")
in
    Typed

// ===================================================================== query name: recent_shipments
let
    Source = Csv.Document(Web.Contents(ApiBase, [RelativePath = "api/recent_shipments.csv"]),
                          [Delimiter = ",", Encoding = 65001, QuoteStyle = QuoteStyle.Csv]),
    // Source = Csv.Document(File.Contents(ExportFolder & "recent_shipments.csv"), [Delimiter = ",", Encoding = 65001, QuoteStyle = QuoteStyle.Csv]),
    Promoted = Table.PromoteHeaders(Source, [PromoteAllScalars = true]),
    Typed = Table.TransformColumnTypes(Promoted, {
        {"shipment_id", type text},
        {"order_id", type text},
        {"status", type text},
        {"label_created_at", type datetimezone},
        {"picked_up_at", type datetimezone},
        {"in_transit_at", type datetimezone},
        {"out_for_delivery_at", type datetimezone},
        {"delivered_at", type datetimezone},
        {"last_event_time", type datetimezone},
        {"event_count", Int64.Type},
        {"customer_id", type text},
        {"country", type text},
        {"quantity", Int64.Type},
        {"order_known", Int64.Type}
    }, "en-US")
in
    Typed

// ===================================================================== query name: delayed_orders
let
    Source = Csv.Document(Web.Contents(ApiBase, [RelativePath = "api/delayed_orders.csv"]),
                          [Delimiter = ",", Encoding = 65001, QuoteStyle = QuoteStyle.Csv]),
    // Source = Csv.Document(File.Contents(ExportFolder & "delayed_orders.csv"), [Delimiter = ",", Encoding = 65001, QuoteStyle = QuoteStyle.Csv]),
    Promoted = Table.PromoteHeaders(Source, [PromoteAllScalars = true]),
    Typed = Table.TransformColumnTypes(Promoted, {
        {"order_id", type text},
        {"fulfilment_status", type text},
        {"country", type text},
        {"quantity", Int64.Type},
        {"order_value", type number},
        {"delay_reason", type text},
        {"clock_started_at", type datetimezone},
        {"hours_waiting", type number},
        {"sla_hours", type number},
        {"shipment_id", type text}
    }, "en-US")
in
    Typed

// ===================================================================== query name: data_quality
let
    Source = Csv.Document(Web.Contents(ApiBase, [RelativePath = "api/data_quality.csv"]),
                          [Delimiter = ",", Encoding = 65001, QuoteStyle = QuoteStyle.Csv]),
    // Source = Csv.Document(File.Contents(ExportFolder & "data_quality.csv"), [Delimiter = ",", Encoding = 65001, QuoteStyle = QuoteStyle.Csv]),
    Promoted = Table.PromoteHeaders(Source, [PromoteAllScalars = true]),
    Typed = Table.TransformColumnTypes(Promoted, {
        {"source", type text},
        {"rule", type text},
        {"severity", type text},
        {"issue_count", Int64.Type}
    }, "en-US")
in
    Typed

// ===================================================================== query name: pipeline_counts
let
    Source = Csv.Document(Web.Contents(ApiBase, [RelativePath = "api/pipeline_counts.csv"]),
                          [Delimiter = ",", Encoding = 65001, QuoteStyle = QuoteStyle.Csv]),
    // Source = Csv.Document(File.Contents(ExportFolder & "pipeline_counts.csv"), [Delimiter = ",", Encoding = 65001, QuoteStyle = QuoteStyle.Csv]),
    Promoted = Table.PromoteHeaders(Source, [PromoteAllScalars = true]),
    Typed = Table.TransformColumnTypes(Promoted, {
        {"stream", type text},
        {"raw_records", Int64.Type},
        {"accepted_unique", Int64.Type},
        {"duplicates", Int64.Type},
        {"rejected", Int64.Type}
    }, "en-US")
in
    Typed

// ===================================================================== query name: shipments
let
    Source = Csv.Document(Web.Contents(ApiBase, [RelativePath = "api/shipments.csv"]),
                          [Delimiter = ",", Encoding = 65001, QuoteStyle = QuoteStyle.Csv]),
    // Source = Csv.Document(File.Contents(ExportFolder & "shipments.csv"), [Delimiter = ",", Encoding = 65001, QuoteStyle = QuoteStyle.Csv]),
    Promoted = Table.PromoteHeaders(Source, [PromoteAllScalars = true]),
    Typed = Table.TransformColumnTypes(Promoted, {
        {"shipment_id", type text},
        {"order_id", type text},
        {"status", type text},
        {"milestone_rank", Int64.Type},
        {"label_created_at", type datetimezone},
        {"picked_up_at", type datetimezone},
        {"in_transit_at", type datetimezone},
        {"out_for_delivery_at", type datetimezone},
        {"delivered_at", type datetimezone},
        {"first_event_time", type datetimezone},
        {"last_event_time", type datetimezone},
        {"event_count", Int64.Type},
        {"order_id_conflict", Int64.Type},
        {"updated_at", type datetimezone}
    }, "en-US")
in
    Typed

// ===================================================================== query name: customers
let
    Source = Csv.Document(Web.Contents(ApiBase, [RelativePath = "api/customers.csv"]),
                          [Delimiter = ",", Encoding = 65001, QuoteStyle = QuoteStyle.Csv]),
    // Source = Csv.Document(File.Contents(ExportFolder & "customers.csv"), [Delimiter = ",", Encoding = 65001, QuoteStyle = QuoteStyle.Csv]),
    Promoted = Table.PromoteHeaders(Source, [PromoteAllScalars = true]),
    Typed = Table.TransformColumnTypes(Promoted, {
        {"customer_id", type text},
        {"name", type text},
        {"country", type text},
        {"raw_id", Int64.Type},
        {"updated_at", type datetimezone}
    }, "en-US")
in
    Typed

// ===================================================================== query name: products
let
    Source = Csv.Document(Web.Contents(ApiBase, [RelativePath = "api/products.csv"]),
                          [Delimiter = ",", Encoding = 65001, QuoteStyle = QuoteStyle.Csv]),
    // Source = Csv.Document(File.Contents(ExportFolder & "products.csv"), [Delimiter = ",", Encoding = 65001, QuoteStyle = QuoteStyle.Csv]),
    Promoted = Table.PromoteHeaders(Source, [PromoteAllScalars = true]),
    Typed = Table.TransformColumnTypes(Promoted, {
        {"product_id", type text},
        {"description", type text},
        {"category", type text},
        {"raw_id", Int64.Type},
        {"updated_at", type datetimezone}
    }, "en-US")
in
    Typed
