//! SQL Server refuses to change the type of an indexed column: the indices of the column are
//! dropped before the change and created again after it, in the same transaction.

use crate::ident::sql_item_name;
use crate::pipe::SqlPipe;

use super::super::{Flavor, SqlConnector, be, frame_docs, kv_int, kv_str};
use meerschaum_connector::ConnectorResult;

/// One index of a table as `sys.indexes` describes it.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
struct Index {
    name: String,
    unique: bool,
    clustered: bool,
    /// `(column, descending)` in key order.
    keys: Vec<(String, bool)>,
    included: Vec<String>,
    filter: Option<String>,
    /// The partition scheme and its column.
    partitions: Option<(String, String)>,
    compression: Option<String>,
}

impl Index {
    fn covers(&self, columns: &[&str]) -> bool {
        let named = |name: &str| columns.iter().any(|c| c.eq_ignore_ascii_case(name));
        self.keys.iter().any(|(name, _)| named(name))
            || self.included.iter().any(|name| named(name))
            || self.partitions.iter().any(|(_, name)| named(name))
    }

    fn drop_query(&self, table: &str) -> String {
        format!("DROP INDEX {} ON {table}", quoted(&self.name))
    }

    fn create_query(&self, table: &str) -> String {
        let list = |names: Vec<String>| names.join(", ");
        let mut query = format!(
            "CREATE {}{}INDEX {} ON {table} ({})",
            if self.unique { "UNIQUE " } else { "" },
            if self.clustered { "CLUSTERED " } else { "" },
            quoted(&self.name),
            list(
                self.keys
                    .iter()
                    .map(|(name, descending)| {
                        format!("{}{}", quoted(name), if *descending { " DESC" } else { "" })
                    })
                    .collect()
            ),
        );
        if !self.included.is_empty() {
            let included = self.included.iter().map(|name| quoted(name)).collect();
            query.push_str(&format!(" INCLUDE ({})", list(included)));
        }
        if let Some(filter) = &self.filter {
            query.push_str(&format!(" WHERE {filter}"));
        }
        if let Some(compression) = &self.compression {
            query.push_str(&format!(" WITH (DATA_COMPRESSION = {compression})"));
        }
        if let Some((scheme, column)) = &self.partitions {
            query.push_str(&format!(" ON {}({})", quoted(scheme), quoted(column)));
        }
        query
    }
}

fn quoted(name: &str) -> String {
    sql_item_name(name, Flavor::Mssql, None)
}

/// The statements to run before and after the types of `columns` change. The clustered index goes
/// last and comes back first, so that the others are built once.
fn statements(
    table: &str,
    mut indices: Vec<Index>,
    columns: &[&str],
) -> (Vec<String>, Vec<String>) {
    indices.retain(|index| index.covers(columns));
    indices.sort_by_key(|index| !index.clustered);
    (
        indices
            .iter()
            .rev()
            .map(|index| index.drop_query(table))
            .collect(),
        indices
            .iter()
            .map(|index| index.create_query(table))
            .collect(),
    )
}

impl SqlConnector {
    /// The statements that drop the indices of `columns` and create them again. Constraints
    /// (a primary key) are left alone: SQL Server's refusal names them.
    pub(super) async fn mssql_index_statements(
        &self,
        sp: &SqlPipe,
        columns: &[&str],
    ) -> ConnectorResult<(Vec<String>, Vec<String>)> {
        let table = self.pipe_table_name(sp);
        let schema = self.get_pipe_schema(sp);
        let literal = |name: &str| name.replace('\'', "''");
        // `NOLOCK`: an in-place sync has a transaction open, whose own staged tables would
        // otherwise block this read for good.
        let rows = self
            .driver()
            .read_frame(&format!(
                "SELECT i.name AS [index], CAST(i.is_unique AS INT) AS [unique], \
                 CAST(i.type AS INT) AS [type], i.filter_definition AS [filter], \
                 c.name AS [column], CAST(ic.key_ordinal AS INT) AS [key], \
                 CAST(ic.is_descending_key AS INT) AS [descending], \
                 CAST(ic.is_included_column AS INT) AS [included], \
                 CAST(ic.partition_ordinal AS INT) AS [partition], \
                 RTRIM(ds.type) AS [space_type], ds.name AS [space], \
                 (SELECT MAX(p.data_compression_desc) FROM sys.partitions p WITH (NOLOCK) \
                 WHERE p.object_id = i.object_id AND p.index_id = i.index_id) AS [compression]\n\
                 FROM sys.schemas s WITH (NOLOCK)\n\
                 JOIN sys.tables t WITH (NOLOCK) ON t.schema_id = s.schema_id\n\
                 JOIN sys.indexes i WITH (NOLOCK) ON i.object_id = t.object_id\n\
                 JOIN sys.index_columns ic WITH (NOLOCK) \
                 ON ic.object_id = i.object_id AND ic.index_id = i.index_id\n\
                 JOIN sys.columns c WITH (NOLOCK) \
                 ON c.object_id = ic.object_id AND c.column_id = ic.column_id\n\
                 JOIN sys.data_spaces ds WITH (NOLOCK) ON ds.data_space_id = i.data_space_id\n\
                 WHERE s.name = N'{}' AND t.name = N'{}' AND i.type IN (1, 2)\n\
                 AND i.is_primary_key = 0 AND i.is_unique_constraint = 0\n\
                 ORDER BY i.index_id, ic.key_ordinal, ic.index_column_id",
                literal(
                    schema
                        .as_deref()
                        .filter(|name| !name.is_empty())
                        .unwrap_or("dbo")
                ),
                literal(&sp.target),
            ))
            .await
            .map_err(be)?;
        let mut indices: Vec<Index> = Vec::new();
        for row in frame_docs(&rows) {
            let text = |key: &str| kv_str(row.get(key)).filter(|value| !value.is_empty());
            let number = |key: &str| kv_int(row.get(key)).unwrap_or_default();
            let (Some(name), Some(column)) = (text("index"), text("column")) else {
                continue;
            };
            if indices.last().is_none_or(|index| index.name != name) {
                indices.push(Index {
                    name,
                    unique: number("unique") != 0,
                    clustered: number("type") == 1,
                    filter: text("filter"),
                    compression: text("compression").filter(|kind| kind != "NONE"),
                    ..Default::default()
                });
            }
            let Some(index) = indices.last_mut() else {
                continue;
            };
            if number("partition") == 1
                && text("space_type").as_deref() == Some("PS")
                && let Some(scheme) = text("space")
            {
                index.partitions = Some((scheme, column.clone()));
            }
            if number("key") > 0 {
                index.keys.push((column, number("descending") != 0));
            } else if number("included") != 0 {
                index.included.push(column);
            }
        }
        Ok(statements(&table, indices, columns))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_the_indices_of_a_changed_column_are_rebuilt_and_the_clustered_one_first() {
        let key = |name: &str| (name.to_string(), false);
        let indices = vec![
            Index {
                name: "IX_other".into(),
                keys: vec![key("other")],
                ..Default::default()
            },
            Index {
                name: "IX_v".into(),
                unique: true,
                keys: vec![("v".into(), true), key("id")],
                included: vec!["note]s".into()],
                filter: Some("([v] IS NOT NULL)".into()),
                ..Default::default()
            },
            Index {
                name: "IX_ts".into(),
                clustered: true,
                keys: vec![key("ts"), key("V")],
                partitions: Some(("scheme".into(), "ts".into())),
                compression: Some("PAGE".into()),
                ..Default::default()
            },
        ];
        let (dropped, created) = statements("[dbo].[t]", indices, &["v"]);
        assert_eq!(
            dropped,
            [
                "DROP INDEX [IX_v] ON [dbo].[t]",
                "DROP INDEX [IX_ts] ON [dbo].[t]"
            ]
        );
        assert_eq!(
            created,
            [
                "CREATE CLUSTERED INDEX [IX_ts] ON [dbo].[t] ([ts], [V]) \
                 WITH (DATA_COMPRESSION = PAGE) ON [scheme]([ts])",
                "CREATE UNIQUE INDEX [IX_v] ON [dbo].[t] ([v] DESC, [id]) \
                 INCLUDE ([note]]s]) WHERE ([v] IS NOT NULL)",
            ]
        );
    }
}
