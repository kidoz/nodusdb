//! Secondary index encoding, lookup and transactional entry maintenance.
use super::*;

type IndexBounds<'a> = (
    &'a str,
    Option<&'a (Value, bool)>,
    Option<&'a (Value, bool)>,
);

impl MemExecutor {
    /// Scans a secondary index to quickly look up primary keys, then fetches those rows.
    pub(crate) fn index_scan(
        &self,
        index_id: nodus_catalog::IndexId,
        index_val: &Value,
        table_id: TableId,
        types: &[String],
        ordered: bool,
        session: &str,
    ) -> Result<Vec<(String, Vec<Value>)>> {
        if ordered
            && let Some(hex) = types
                .first()
                .and_then(|ty| crate::index_keys::key_component(index_val, ty))
        {
            return self.index_prefix_scan(index_id, &hex, None, table_id, session);
        }
        let read_ts = self.read_ts(session);
        self.maybe_read_range_barrier(
            session,
            KeyRange {
                start: Bytes::from(format!("{table_id}:")),
                end: Bytes::from(format!("{table_id};")),
            },
        )?;
        let columns = self.table_columns(table_id);
        let mut rows = Vec::new();
        for (pk, _) in self.index_entries(index_id, index_val, types, ordered, read_ts)? {
            let row_key = Bytes::from(format!("{table_id}:{pk}"));
            if let Some(row_val) = self.kv.get(&row_key, read_ts)? {
                rows.push((pk, Self::decode_row(&row_val, &columns)?));
            }
        }
        Ok(rows)
    }

    /// The entry keys' tails (`{components}-{pk}`) under an encoded key
    /// prefix, optionally bounded on the component that follows the
    /// equalities, each with the entry's payload.
    fn prefix_entry_tails(
        &self,
        index_id: nodus_catalog::IndexId,
        prefix_hex: &str,
        bounds: Option<IndexBounds<'_>>,
        read_ts: u64,
    ) -> Result<Vec<(String, Vec<u8>)>> {
        let Some((_, start, end)) = Self::index_prefix_region(index_id, prefix_hex, bounds) else {
            return Ok(Vec::new());
        };
        let whole = format!("i:{index_id}:");
        let mut entries = Vec::new();
        for pair in self.kv.scan(
            KeyRange {
                start: Bytes::from(start),
                end: Bytes::from(end),
            },
            read_ts,
        )? {
            let pair = pair?;
            let key_str = String::from_utf8_lossy(&pair.key);
            if let Some(tail) = key_str.strip_prefix(&whole) {
                entries.push((tail.to_string(), pair.value.to_vec()));
            }
        }
        Ok(entries)
    }

    /// How many entries an index holds under an encoded key prefix, within
    /// optional bounds — what a bitmap scan's choice is made on.
    pub(crate) fn index_prefix_count(
        &self,
        index_id: nodus_catalog::IndexId,
        prefix_hex: &str,
        bounds: Option<IndexBounds<'_>>,
        session: &str,
    ) -> usize {
        let read_ts = self.read_ts(session);
        self.prefix_entry_tails(index_id, prefix_hex, bounds, read_ts)
            .map(|entries| entries.len())
            .unwrap_or(0)
    }

    /// The rows a bitmap of an index's entries point at: every matching row
    /// key gathered first, then the table read in its own order, as
    /// PostgreSQL's `Bitmap Heap Scan` does.
    pub(crate) fn bitmap_heap_scan(
        &self,
        index_id: nodus_catalog::IndexId,
        prefix_hex: &str,
        bounds: Option<IndexBounds<'_>>,
        table_id: TableId,
        session: &str,
    ) -> Result<Vec<(String, Vec<Value>)>> {
        let read_ts = self.read_ts(session);
        let mut wanted = std::collections::HashSet::new();
        for (tail, _) in self.prefix_entry_tails(index_id, prefix_hex, bounds, read_ts)? {
            if let Some((_, pk)) = tail.split_once('-') {
                wanted.insert(pk.to_string());
            }
        }
        self.maybe_read_range_barrier(
            session,
            KeyRange {
                start: Bytes::from(format!("{table_id}:")),
                end: Bytes::from(format!("{table_id};")),
            },
        )?;
        let columns = self.table_columns(table_id);
        let start = Bytes::from(format!("{table_id}:"));
        let end = Bytes::from(format!("{table_id};"));
        let mut rows = Vec::new();
        for pair in self.kv.scan(KeyRange { start, end }, read_ts)? {
            let pair = pair?;
            let key_str = String::from_utf8_lossy(&pair.key);
            let Some(pk) = key_str.strip_prefix(&format!("{table_id}:")) else {
                continue;
            };
            if wanted.contains(pk) {
                rows.push((pk.to_string(), Self::decode_row(&pair.value, &columns)?));
            }
        }
        Ok(rows)
    }

    /// The rows an index's entries under an encoded key prefix point at:
    /// the stored rows, fetched by their keys.
    pub(crate) fn index_prefix_scan(
        &self,
        index_id: nodus_catalog::IndexId,
        prefix_hex: &str,
        bounds: Option<IndexBounds<'_>>,
        table_id: TableId,
        session: &str,
    ) -> Result<Vec<(String, Vec<Value>)>> {
        let read_ts = self.read_ts(session);
        // Barrier the table group whose rows this index lookup will fetch.
        self.maybe_read_range_barrier(
            session,
            KeyRange {
                start: Bytes::from(format!("{table_id}:")),
                end: Bytes::from(format!("{table_id};")),
            },
        )?;
        let columns = self.table_columns(table_id);
        let mut rows = Vec::new();
        for (tail, _) in self.prefix_entry_tails(index_id, prefix_hex, bounds, read_ts)? {
            let Some((_, pk)) = tail.split_once('-') else {
                continue;
            };
            let row_key = Bytes::from(format!("{table_id}:{pk}"));
            if let Some(row_val) = self.kv.get(&row_key, read_ts)? {
                rows.push((pk.to_string(), Self::decode_row(&row_val, &columns)?));
            }
        }
        Ok(rows)
    }

    /// The row at an index's end, for `min`/`max`: the first entry's row
    /// (or, when `first` is false, the last's) — the one-entry index read
    /// PostgreSQL plans for them.
    pub(crate) fn index_end_rows(
        &self,
        index_id: nodus_catalog::IndexId,
        table_id: TableId,
        data_type: &str,
        first: bool,
        session: &str,
    ) -> Result<Vec<(String, Vec<Value>)>> {
        let read_ts = self.read_ts(session);
        // Barrier the table group whose row this index lookup will fetch.
        self.maybe_read_range_barrier(
            session,
            KeyRange {
                start: Bytes::from(format!("{table_id}:")),
                end: Bytes::from(format!("{table_id};")),
            },
        )?;
        let columns = self.table_columns(table_id);
        let Some((_, start, end)) = Self::index_prefix_region(index_id, "", None) else {
            return Ok(Vec::new());
        };
        let whole = format!("i:{index_id}:");
        let mut chosen: Option<String> = None;
        for pair in self.kv.scan(
            KeyRange {
                start: Bytes::from(start),
                end: Bytes::from(end),
            },
            read_ts,
        )? {
            let pair = pair?;
            let key = String::from_utf8_lossy(&pair.key);
            let Some(tail) = key.strip_prefix(&whole) else {
                continue;
            };
            let Some((components, pk)) = tail.split_once('-') else {
                continue;
            };
            if first {
                chosen = Some(pk.to_string());
                break;
            }
            // Nulls sort after values, so the greatest is the last entry
            // that is not one.
            let component = components.split('!').next().unwrap_or(components);
            if Self::decode_key_component(component, data_type, true)
                .is_some_and(|value| value != Value::Null)
            {
                chosen = Some(pk.to_string());
            }
        }
        let Some(pk) = chosen else {
            return Ok(Vec::new());
        };
        let row_key = Bytes::from(format!("{table_id}:{pk}"));
        if let Some(row_val) = self.kv.get(&row_key, read_ts)? {
            return Ok(vec![(pk, Self::decode_row(&row_val, &columns)?)]);
        }
        Ok(Vec::new())
    }

    /// The rows an index's entries under an encoded key prefix hold
    /// themselves: every key column's value decoded from the entry key, the
    /// `INCLUDE` columns' from the payload.
    pub(crate) fn index_only_prefix_scan(
        &self,
        index_id: nodus_catalog::IndexId,
        prefix_hex: &str,
        bounds: Option<IndexBounds<'_>>,
        table: &nodus_catalog::TableDescriptor,
        index: &nodus_catalog::IndexDescriptor,
        session: &str,
    ) -> Result<Vec<(String, Vec<Value>)>> {
        let read_ts = self.read_ts(session);
        let (types, ordered) = Self::index_entry_encoding(table, index);
        let key_positions: Vec<Option<usize>> = index
            .key_columns
            .iter()
            .map(|key| table.columns.iter().position(|c| c.id == key.column_id))
            .collect();
        let mut rows = Vec::new();
        for (tail, payload) in self.prefix_entry_tails(index_id, prefix_hex, bounds, read_ts)? {
            let Some((components, pk)) = tail.split_once('-') else {
                continue;
            };
            // An index with no `INCLUDE` columns carries a key value and an
            // empty payload.
            if payload.is_empty() && !index.include_columns.is_empty() {
                continue;
            }
            let included = Self::decode_row(
                &payload,
                &index
                    .include_columns
                    .iter()
                    .filter_map(|id| table.columns.iter().find(|c| c.id == *id))
                    .cloned()
                    .collect::<Vec<_>>(),
            )?;
            let mut row = vec![Value::Null; table.columns.len()];
            for (at, component) in components.split('!').enumerate() {
                let Some(position) = key_positions.get(at).copied().flatten() else {
                    continue;
                };
                let Some(data_type) = types.get(at) else {
                    continue;
                };
                if let Some(value) = Self::decode_key_component(component, data_type, ordered) {
                    row[position] = value;
                }
            }
            for (id, value) in index.include_columns.iter().zip(included) {
                if let Some(at) = table.columns.iter().position(|c| c.id == *id) {
                    row[at] = value;
                }
            }
            rows.push((pk.to_string(), row));
        }
        Ok(rows)
    }

    /// The entries under one leading value of an index: each row's key and
    /// the entry's payload (an index's `INCLUDE` columns).
    pub(crate) fn index_entries(
        &self,
        index_id: nodus_catalog::IndexId,
        index_val: &Value,
        types: &[String],
        ordered: bool,
        read_ts: u64,
    ) -> Result<Vec<(String, Vec<u8>)>> {
        let (prefix, start, end) = match ordered.then(|| {
            crate::index_keys::key_component(index_val, types.first()?)
                .and_then(|hex| Self::index_prefix_region(index_id, &hex, None))
        }) {
            Some(Some(region)) => region,
            _ => {
                // The legacy text encoding: one escaped value, `:`-separated.
                let escaped = Self::escape_index_value(&render(&crate::value::key_form(index_val)));
                let prefix = format!("i:{}:{}:", index_id, escaped);
                (
                    prefix.clone(),
                    prefix,
                    format!("i:{}:{};", index_id, escaped),
                )
            }
        };
        self.entries_between(&prefix, &start, &end, read_ts)
    }

    /// The entries between two keys, each with its row key (the key's tail
    /// after `prefix`).
    fn entries_between(
        &self,
        prefix: &str,
        start: &str,
        end: &str,
        read_ts: u64,
    ) -> Result<Vec<(String, Vec<u8>)>> {
        let start = Bytes::from(start.to_string());
        let end = Bytes::from(end.to_string());
        let mut entries = Vec::new();
        for pair in self.kv.scan(KeyRange { start, end }, read_ts)? {
            let pair = pair?;
            let key_str = String::from_utf8_lossy(&pair.key);
            if let Some(pk) = key_str.strip_prefix(prefix) {
                entries.push((pk.to_string(), pair.value.to_vec()));
            }
        }
        Ok(entries)
    }

    /// The entries of an index's leading column between two bounds, with the
    /// rows they point at: `<`, `<=`, `>`, `>=` and their conjunctions, read
    /// from the index's key order.
    pub(crate) fn index_range_scan(
        &self,
        index_id: nodus_catalog::IndexId,
        lower: Option<&(Value, bool)>,
        upper: Option<&(Value, bool)>,
        table_id: TableId,
        data_type: &str,
        session: &str,
    ) -> Result<Vec<(String, Vec<Value>)>> {
        self.index_prefix_scan(
            index_id,
            "",
            Some((data_type, lower, upper)),
            table_id,
            session,
        )
    }

    /// An index-only range scan: like [`Self::index_only_scan`], over the
    /// entries between two bounds, each row's leading value decoded from its
    /// entry key.
    pub(crate) fn index_only_range_scan(
        &self,
        index_id: nodus_catalog::IndexId,
        lower: Option<&(Value, bool)>,
        upper: Option<&(Value, bool)>,
        table: &nodus_catalog::TableDescriptor,
        index: &nodus_catalog::IndexDescriptor,
        session: &str,
    ) -> Result<Vec<(String, Vec<Value>)>> {
        let (types, _) = Self::index_entry_encoding(table, index);
        let Some(data_type) = types.first().cloned() else {
            return Ok(Vec::new());
        };
        self.index_only_prefix_scan(
            index_id,
            "",
            Some((&data_type, lower, upper)),
            table,
            index,
            session,
        )
    }

    fn decode_key_component(encoded: &str, data_type: &str, ordered: bool) -> Option<Value> {
        if !ordered {
            // The legacy encoding is the escaped rendering of the value.
            let unescaped = encoded.replace("\\:", ":").replace("\\\\", "\\");
            return Some(Value::Text(unescaped));
        }
        let bytes: Vec<u8> = encoded
            .as_bytes()
            .chunks(2)
            .filter_map(|pair| {
                std::str::from_utf8(pair)
                    .ok()
                    .and_then(|text| u8::from_str_radix(text, 16).ok())
            })
            .collect();
        match bytes.first()? {
            0x02 => Some(Value::Null),
            0x01 => {
                let payload = &bytes[1..bytes.len().saturating_sub(1)];
                // A temporal column's bytes are the instant's count.
                if let Some(kind) = crate::datetime::Kind::of_type(data_type)
                    && payload.len() == 8
                {
                    use crate::datetime::Kind;
                    let raw = (u64::from_be_bytes(payload.try_into().ok()?) ^ (1 << 63)) as i64;
                    return Some(match kind {
                        Kind::Date => Value::Text(crate::datetime::format_date(
                            chrono::NaiveDate::default()
                                .checked_add_days(chrono::Days::new(raw.max(0) as u64))?,
                        )),
                        Kind::Timestamp | Kind::TimestampTz => {
                            let instant = chrono::DateTime::from_timestamp_micros(raw)?;
                            Value::Text(crate::value::format_timestamp(
                                instant.naive_utc(),
                                matches!(kind, Kind::TimestampTz),
                            ))
                        }
                        _ => return None,
                    });
                }
                match crate::value::column_type(data_type) {
                    crate::value::ColumnType::Int if payload.len() == 8 => {
                        let raw = u64::from_be_bytes(payload.try_into().ok()?) ^ (1 << 63);
                        Some(Value::Int(raw as i64))
                    }
                    crate::value::ColumnType::Float if payload.len() == 8 => {
                        let bits = u64::from_be_bytes(payload.try_into().ok()?);
                        let unflipped = if bits & (1 << 63) != 0 {
                            bits ^ (1 << 63)
                        } else {
                            !bits
                        };
                        Some(Value::Float(f64::from_bits(unflipped)))
                    }
                    crate::value::ColumnType::Bool if payload.len() == 1 => {
                        Some(Value::Bool(payload[0] != 0))
                    }
                    _ => {
                        // Text, or a temporal instant: the bytes were the
                        // UTF-8 text of the value.
                        let text = std::str::from_utf8(payload).ok()?;
                        Some(Value::Text(text.to_string()))
                    }
                }
            }
            _ => None,
        }
    }

    /// An index-only scan: the row's columns synthesized from the entry key
    /// (its leading value) and the `INCLUDE` payload.
    pub(crate) fn index_only_scan(
        &self,
        index_id: nodus_catalog::IndexId,
        index_val: &Value,
        table: &nodus_catalog::TableDescriptor,
        index: &nodus_catalog::IndexDescriptor,
        session: &str,
    ) -> Result<Vec<(String, Vec<Value>)>> {
        let (types, ordered) = Self::index_entry_encoding(table, index);
        if ordered
            && let Some(hex) = types
                .first()
                .and_then(|ty| crate::index_keys::key_component(index_val, ty))
        {
            return self.index_only_prefix_scan(index_id, &hex, None, table, index, session);
        }
        let read_ts = self.read_ts(session);
        let mut rows = Vec::new();
        for (pk, payload) in self.index_entries(index_id, index_val, &types, ordered, read_ts)? {
            if payload.is_empty() && !index.include_columns.is_empty() {
                continue;
            }
            let included = Self::decode_row(
                &payload,
                &index
                    .include_columns
                    .iter()
                    .filter_map(|id| table.columns.iter().find(|c| c.id == *id))
                    .cloned()
                    .collect::<Vec<_>>(),
            )?;
            let mut row = vec![Value::Null; table.columns.len()];
            for key in &index.key_columns {
                if crate::index_keys::is_expression_key(key) {
                    continue;
                }
                if let Some(at) = table.columns.iter().position(|c| c.id == key.column_id) {
                    row[at] = index_val.clone();
                }
            }
            for (id, value) in index.include_columns.iter().zip(included) {
                if let Some(at) = table.columns.iter().position(|c| c.id == *id) {
                    row[at] = value;
                }
            }
            rows.push((pk, row));
        }
        Ok(rows)
    }

    /// The rows an index lists under `index_val`, as the session sees them
    /// (its own pending index entries and rows included), keyed by primary key.
    pub(crate) fn index_rows(
        &self,
        tbl: &nodus_catalog::TableDescriptor,
        index: &nodus_catalog::IndexDescriptor,
        key: &[Value],
        table_id: TableId,
        session: &str,
    ) -> Result<Vec<(String, Vec<Value>)>> {
        let (types, ordered) = Self::index_entry_encoding(tbl, index);
        let region = key
            .first()
            .and_then(|_| {
                ordered
                    .then(|| Self::index_key_components(&types, key))
                    .flatten()
            })
            .and_then(|hex| Self::index_prefix_region(index.id, &hex, None));
        let (prefix, start, end) = match region {
            Some(region) => region,
            None => {
                let leading = key.first().unwrap_or(&Value::Null);
                let escaped = Self::escape_index_value(&render(&crate::value::key_form(leading)));
                let prefix = format!("i:{}:{}:", index.id, escaped);
                (
                    prefix.clone(),
                    prefix,
                    format!("i:{}:{};", index.id, escaped),
                )
            }
        };
        let read_ts = self.read_ts(session);
        let mut pks = std::collections::BTreeSet::new();
        for pair in self.kv.scan(
            KeyRange {
                start: Bytes::from(start),
                end: Bytes::from(end.clone()),
            },
            read_ts,
        )? {
            let pair = pair?;
            if let Some(pk) = String::from_utf8_lossy(&pair.key).strip_prefix(&prefix) {
                pks.insert(pk.to_string());
            }
        }
        if let Some(txn) = self.active_txns.read().get(session) {
            for (key, entry) in txn.overlay.range(prefix.clone()..end) {
                if let Some(pk) = key.strip_prefix(&prefix) {
                    if entry.is_some() {
                        pks.insert(pk.to_string());
                    } else {
                        pks.remove(pk);
                    }
                }
            }
        }
        let mut rows = Vec::new();
        for pk in pks {
            if let Some(row) = self.get_row(table_id, &pk, session)? {
                rows.push((pk, row));
            }
        }
        Ok(rows)
    }

    /// Escapes an index *value* component so a value containing the `:`
    /// separator (text, UUIDs, timestamps, …) cannot be confused with the
    /// value/PK boundary in the `i:{id}:{value}:{pk}` key layout. The PK is the
    /// open-ended tail and needs no escaping.
    fn escape_index_value(value: &str) -> String {
        value.replace('\\', "\\\\").replace(':', "\\:")
    }

    fn index_key(index_id: nodus_catalog::IndexId, index_val: &Value, pk: &str) -> String {
        format!(
            "i:{}:{}:{}",
            index_id,
            Self::escape_index_value(&render(&crate::value::key_form(index_val))),
            pk
        )
    }

    /// How an index's entry keys encode their key columns: each column's
    /// type, and whether the order-preserving encoding applies. A version-3
    /// index encodes every key column (`{hex}[!{hex}]*-{pk}`), a version-2
    /// one just the leading value (`{hex}-{pk}`); an expression key or a
    /// type outside the encoding uses the legacy text form (equality
    /// lookups only).
    pub(crate) fn index_entry_encoding(
        tbl: &nodus_catalog::TableDescriptor,
        idx: &nodus_catalog::IndexDescriptor,
    ) -> (Vec<String>, bool) {
        let column_type = |key: &nodus_catalog::IndexColumn| {
            tbl.columns
                .iter()
                .find(|c| c.id == key.column_id)
                .map(|c| c.data_type.clone())
        };
        let all = idx
            .key_columns
            .iter()
            .all(|key| {
                !crate::index_keys::is_expression_key(key)
                    && column_type(key).is_some_and(|ty| crate::index_keys::order_encoded_type(&ty))
            })
            .then(|| {
                idx.key_columns
                    .iter()
                    .filter_map(column_type)
                    .collect::<Vec<String>>()
            });
        match all {
            Some(types) if idx.key_version >= 3 => (types, true),
            _ => match idx.key_columns.first().and_then(column_type) {
                Some(ty) if idx.key_version >= 2 && crate::index_keys::order_encoded_type(&ty) => {
                    (vec![ty], true)
                }
                _ => (Vec::new(), false),
            },
        }
    }

    /// The entry key of a leading value: the order-preserving encoding when
    /// `ordered`, the legacy text form otherwise.
    fn index_key_for(
        index_id: nodus_catalog::IndexId,
        index_val: &Value,
        pk: &str,
        types: &[String],
        ordered: bool,
        key: &[Value],
    ) -> String {
        if ordered && let Some(hex) = Self::index_key_components(types, key) {
            return format!("i:{index_id}:{hex}-{pk}");
        }
        Self::index_key(index_id, index_val, pk)
    }

    /// The entry key's encoded components — every key column's value
    /// (`types` holds their types), `!`-separated so a shorter value sorts
    /// before a longer one that starts with it.
    fn index_key_components(types: &[String], key: &[Value]) -> Option<String> {
        let mut out = String::new();
        for (at, data_type) in types.iter().enumerate() {
            if at > 0 {
                out.push('!');
            }
            out.push_str(&crate::index_keys::key_component(key.get(at)?, data_type)?);
        }
        Some(out)
    }

    /// The key columns' values in a stored row.
    pub(super) fn row_key_values(
        tbl: &nodus_catalog::TableDescriptor,
        idx: &nodus_catalog::IndexDescriptor,
        row: &[Value],
    ) -> Vec<Value> {
        let parts = crate::index_keys::index_parts(tbl, idx);
        crate::index_keys::key_values(tbl, &parts, row)
    }

    /// Where an index's entries under an encoded key prefix live — the
    /// equalities' components, `!`-joined — optionally bounded on the
    /// component that follows: the prefix their keys share (tail and pk are
    /// `-`-separated), and the range their scan reads.
    fn index_prefix_region(
        index_id: nodus_catalog::IndexId,
        prefix_hex: &str,
        range: Option<IndexBounds<'_>>,
    ) -> Option<(String, String, String)> {
        let base = format!("i:{index_id}:{prefix_hex}");
        let (start, end) = match range {
            // The equalities alone: every entry under the prefix. `G` is
            // above every hex digit, so it bounds them all.
            None => (base.clone(), format!("{base}G")),
            Some((data_type, lower, upper)) => {
                // `>= v` reads from the value's own encoding (its entries
                // extend it); `> v` skips them, staying below any longer
                // value's.
                let start = match lower {
                    Some((value, inclusive)) => {
                        let hex = crate::index_keys::key_component(value, data_type)?;
                        if *inclusive {
                            format!("{base}{hex}")
                        } else {
                            format!("{base}{hex}01")
                        }
                    }
                    None => base.clone(),
                };
                // `<= v` includes the value's own entries; `< v` excludes
                // them.
                let end = match upper {
                    Some((value, inclusive)) => {
                        let hex = crate::index_keys::key_component(value, data_type)?;
                        if *inclusive {
                            format!("{base}{hex}01")
                        } else {
                            format!("{base}{hex}")
                        }
                    }
                    None => format!("{base}G"),
                };
                (start, end)
            }
        };
        Some((format!("{base}-"), start, end))
    }

    /// Writes `tbl`'s entry of `idx` for `row`, payload included — the one
    /// call every index-maintaining path makes.
    pub(crate) fn write_row_index_entry(
        &self,
        session: &str,
        tbl: &nodus_catalog::TableDescriptor,
        idx: &nodus_catalog::IndexDescriptor,
        index_val: &Value,
        pk: &str,
        row: &[Value],
    ) -> Result<()> {
        let payload = Self::index_entry_payload(tbl, idx, row);
        let (types, ordered) = Self::index_entry_encoding(tbl, idx);
        let key_values = Self::row_key_values(tbl, idx, row);
        let key = Self::index_key_for(idx.id, index_val, pk, &types, ordered, &key_values);
        self.write_row(session, key, payload)
    }

    /// Removes `tbl`'s entry of `idx` for `row` (the row as stored, whose
    /// key columns the entry encoded), keyed as it was written.
    pub(crate) fn delete_row_index_entry(
        &self,
        session: &str,
        tbl: &nodus_catalog::TableDescriptor,
        idx: &nodus_catalog::IndexDescriptor,
        index_val: &Value,
        pk: &str,
        row: &[Value],
    ) -> Result<()> {
        let (types, ordered) = Self::index_entry_encoding(tbl, idx);
        let key_values = Self::row_key_values(tbl, idx, row);
        let key = Self::index_key_for(idx.id, index_val, pk, &types, ordered, &key_values);
        self.delete_row(session, key)
    }

    pub(crate) fn delete_index_entry(
        &self,
        session: &str,
        index_id: nodus_catalog::IndexId,
        index_val: &Value,
        pk: &str,
    ) -> Result<()> {
        let key = Self::index_key(index_id, index_val, pk);
        self.delete_row(session, key)
    }
}
