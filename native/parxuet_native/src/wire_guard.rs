use std::convert::TryFrom;

pub const MAX_FOOTER_BYTES: usize = 64 * 1024 * 1024;
const MAX_SINGLE_COLLECTION_ITEMS: usize = 131_072;
const MAX_TOTAL_COLLECTION_ITEMS: usize = 262_144;
const MAX_SCHEMA_ELEMENTS: usize = 8_192;
const MAX_SCHEMA_NAME_BYTES: usize = 1024 * 1024;
const MAX_EXPANDED_SCHEMA_PATH_BYTES: usize = 64 * 1024 * 1024;
const MAX_WIRE_DEPTH: usize = 64;
const MAX_SCHEMA_DEPTH: usize = 64;

#[derive(Clone, Copy, Debug)]
pub struct Preflight {
    pub collection_items: usize,
    pub max_wire_depth: usize,
    pub schema_elements: usize,
    pub schema_depth: usize,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(u8)]
enum WireType {
    Stop = 0,
    BoolTrue = 1,
    BoolFalse = 2,
    Byte = 3,
    I16 = 4,
    I32 = 5,
    I64 = 6,
    Double = 7,
    Binary = 8,
    List = 9,
    Set = 10,
    Map = 11,
    Struct = 12,
    Uuid = 13,
}

impl TryFrom<u8> for WireType {
    type Error = String;

    fn try_from(value: u8) -> Result<Self, Self::Error> {
        match value {
            0 => Ok(Self::Stop),
            1 => Ok(Self::BoolTrue),
            2 => Ok(Self::BoolFalse),
            3 => Ok(Self::Byte),
            4 => Ok(Self::I16),
            5 => Ok(Self::I32),
            6 => Ok(Self::I64),
            7 => Ok(Self::Double),
            8 => Ok(Self::Binary),
            9 => Ok(Self::List),
            10 => Ok(Self::Set),
            11 => Ok(Self::Map),
            12 => Ok(Self::Struct),
            13 => Ok(Self::Uuid),
            _ => Err(format!("invalid compact-protocol type {value}")),
        }
    }
}

pub fn validate_footer(input: &[u8]) -> Result<Preflight, String> {
    if input.len() > MAX_FOOTER_BYTES {
        return Err(format!(
            "footer is {} bytes; maximum is {MAX_FOOTER_BYTES}",
            input.len()
        ));
    }
    if input.is_empty() {
        return Err("footer is empty".to_owned());
    }

    let mut scanner = Scanner {
        input,
        offset: 0,
        collection_items: 0,
        max_wire_depth: 1,
    };
    let (schema_elements, schema_depth) = scanner.scan_file_metadata()?;
    if scanner.offset != input.len() {
        return Err(format!(
            "footer has {} trailing bytes",
            input.len() - scanner.offset
        ));
    }

    Ok(Preflight {
        collection_items: scanner.collection_items,
        max_wire_depth: scanner.max_wire_depth,
        schema_elements,
        schema_depth,
    })
}

struct Scanner<'a> {
    input: &'a [u8],
    offset: usize,
    collection_items: usize,
    max_wire_depth: usize,
}

impl Scanner<'_> {
    fn scan_file_metadata(&mut self) -> Result<(usize, usize), String> {
        let mut last_field_id = 0i16;
        let mut schema_children = None;
        loop {
            let (field_type, field_id) = self.read_field_header(last_field_id)?;
            if field_type == WireType::Stop {
                break;
            }
            if field_id == 2 {
                if field_type != WireType::List {
                    return Err("FileMetaData.schema is not a list".to_owned());
                }
                if schema_children.is_some() {
                    return Err("FileMetaData contains schema more than once".to_owned());
                }
                schema_children = Some(self.scan_schema_list(2)?);
            } else {
                self.scan_field_value(field_type, 2)?;
            }
            last_field_id = field_id;
        }

        let children =
            schema_children.ok_or_else(|| "FileMetaData.schema is missing".to_owned())?;
        let depth = validate_schema_tree(&children)?;
        Ok((children.len(), depth))
    }

    fn scan_schema_list(&mut self, depth: usize) -> Result<Vec<SchemaNode>, String> {
        self.observe_depth(depth)?;
        let (element_type, count) = self.read_list_header()?;
        if element_type != WireType::Struct {
            return Err("FileMetaData.schema does not contain structs".to_owned());
        }
        if count > MAX_SCHEMA_ELEMENTS {
            return Err(format!(
                "schema declares {count} elements; maximum is {MAX_SCHEMA_ELEMENTS}"
            ));
        }

        let mut children = Vec::new();
        children
            .try_reserve_exact(count)
            .map_err(|_| "could not reserve bounded schema preflight buffer".to_owned())?;
        for _ in 0..count {
            children.push(self.scan_schema_element(depth + 1)?);
        }
        Ok(children)
    }

    fn scan_schema_element(&mut self, depth: usize) -> Result<SchemaNode, String> {
        self.observe_depth(depth)?;
        let mut last_field_id = 0i16;
        let mut children = 0usize;
        let mut name_bytes = 0usize;
        loop {
            let (field_type, field_id) = self.read_field_header(last_field_id)?;
            if field_type == WireType::Stop {
                break;
            }
            if field_id == 4 {
                if field_type != WireType::Binary {
                    return Err("SchemaElement.name is not binary".to_owned());
                }
                name_bytes = usize::try_from(self.read_vlq()?)
                    .map_err(|_| "SchemaElement.name length overflows usize".to_owned())?;
                if name_bytes > MAX_SCHEMA_NAME_BYTES {
                    return Err(format!(
                        "schema name is {name_bytes} bytes; maximum is {MAX_SCHEMA_NAME_BYTES}"
                    ));
                }
                self.skip_bytes(name_bytes)?;
            } else if field_id == 5 {
                if field_type != WireType::I32 {
                    return Err("SchemaElement.num_children is not i32".to_owned());
                }
                let value = self.read_zig_zag()?;
                let value = i32::try_from(value)
                    .map_err(|_| "SchemaElement.num_children overflows i32".to_owned())?;
                children = usize::try_from(value)
                    .map_err(|_| "SchemaElement.num_children is negative".to_owned())?;
                if children > MAX_SCHEMA_ELEMENTS {
                    return Err(format!(
                        "schema node declares {children} children; maximum is {MAX_SCHEMA_ELEMENTS}"
                    ));
                }
            } else {
                self.scan_field_value(field_type, depth + 1)?;
            }
            last_field_id = field_id;
        }
        Ok(SchemaNode {
            children,
            name_bytes,
        })
    }

    fn scan_struct(&mut self, depth: usize) -> Result<(), String> {
        self.observe_depth(depth)?;
        let mut last_field_id = 0i16;
        loop {
            let (field_type, field_id) = self.read_field_header(last_field_id)?;
            if field_type == WireType::Stop {
                return Ok(());
            }
            self.scan_field_value(field_type, depth + 1)?;
            last_field_id = field_id;
        }
    }

    fn scan_field_value(&mut self, field_type: WireType, depth: usize) -> Result<(), String> {
        match field_type {
            WireType::BoolTrue | WireType::BoolFalse => Ok(()),
            other => self.scan_payload(other, depth),
        }
    }

    fn scan_element(&mut self, element_type: WireType, depth: usize) -> Result<(), String> {
        match element_type {
            WireType::BoolTrue | WireType::BoolFalse => {
                let value = self.read_byte()?;
                if matches!(value, 0..=2) {
                    Ok(())
                } else {
                    Err(format!("invalid compact-protocol boolean {value}"))
                }
            }
            other => self.scan_payload(other, depth),
        }
    }

    fn scan_payload(&mut self, value_type: WireType, depth: usize) -> Result<(), String> {
        self.observe_depth(depth)?;
        match value_type {
            WireType::Stop => Err("unexpected stop type in value".to_owned()),
            WireType::BoolTrue | WireType::BoolFalse => unreachable!(),
            WireType::Byte => self.skip_bytes(1),
            WireType::I16 | WireType::I32 | WireType::I64 => self.skip_vlq(),
            WireType::Double => self.skip_bytes(8),
            WireType::Binary => {
                let len = usize::try_from(self.read_vlq()?)
                    .map_err(|_| "binary length overflows usize".to_owned())?;
                self.skip_bytes(len)
            }
            WireType::List | WireType::Set => {
                let (element_type, count) = self.read_list_header()?;
                for _ in 0..count {
                    self.scan_element(element_type, depth + 1)?;
                }
                Ok(())
            }
            WireType::Map => {
                let count = usize::try_from(self.read_vlq()?)
                    .map_err(|_| "map length overflows usize".to_owned())?;
                let map_items = count
                    .checked_mul(2)
                    .ok_or_else(|| "map item count overflows preflight budget".to_owned())?;
                self.record_collection(map_items)?;
                if count == 0 {
                    return Ok(());
                }
                let types = self.read_byte()?;
                let key_type = WireType::try_from(types >> 4)?;
                let value_type = WireType::try_from(types & 0x0f)?;
                if key_type == WireType::Stop || value_type == WireType::Stop {
                    return Err("map contains stop element type".to_owned());
                }
                for _ in 0..count {
                    self.scan_element(key_type, depth + 1)?;
                    self.scan_element(value_type, depth + 1)?;
                }
                Ok(())
            }
            WireType::Struct => self.scan_struct(depth),
            WireType::Uuid => self.skip_bytes(16),
        }
    }

    fn read_field_header(&mut self, last_field_id: i16) -> Result<(WireType, i16), String> {
        let header = self.read_byte()?;
        let field_type = WireType::try_from(header & 0x0f)?;
        if field_type == WireType::Stop {
            return Ok((field_type, 0));
        }
        let delta = (header >> 4) as i16;
        let field_id = if delta == 0 {
            i16::try_from(self.read_zig_zag()?)
                .map_err(|_| "compact-protocol field id overflows i16".to_owned())?
        } else {
            last_field_id
                .checked_add(delta)
                .ok_or_else(|| "compact-protocol field id overflows i16".to_owned())?
        };
        Ok((field_type, field_id))
    }

    fn read_list_header(&mut self) -> Result<(WireType, usize), String> {
        let header = self.read_byte()?;
        if header == 0 {
            return Ok((WireType::Byte, 0));
        }
        let element_type = WireType::try_from(header & 0x0f)?;
        if element_type == WireType::Stop {
            return Err("list contains stop element type".to_owned());
        }
        let inline_count = (header >> 4) as usize;
        let count = if inline_count == 15 {
            let count = self.read_vlq()?;
            if count > i32::MAX as u64 {
                return Err("collection length exceeds i32::MAX".to_owned());
            }
            count as usize
        } else {
            inline_count
        };
        self.record_collection(count)?;
        Ok((element_type, count))
    }

    fn record_collection(&mut self, count: usize) -> Result<(), String> {
        if count > MAX_SINGLE_COLLECTION_ITEMS {
            return Err(format!(
                "collection declares {count} items; per-collection maximum is {MAX_SINGLE_COLLECTION_ITEMS}"
            ));
        }
        self.collection_items = self
            .collection_items
            .checked_add(count)
            .ok_or_else(|| "collection item budget overflow".to_owned())?;
        if self.collection_items > MAX_TOTAL_COLLECTION_ITEMS {
            return Err(format!(
                "footer declares {} collection items; total maximum is {MAX_TOTAL_COLLECTION_ITEMS}",
                self.collection_items
            ));
        }
        Ok(())
    }

    fn read_byte(&mut self) -> Result<u8, String> {
        let value = *self
            .input
            .get(self.offset)
            .ok_or_else(|| "unexpected end of footer".to_owned())?;
        self.offset += 1;
        Ok(value)
    }

    fn read_vlq(&mut self) -> Result<u64, String> {
        let mut value = 0u64;
        for index in 0..10 {
            let byte = self.read_byte()?;
            if index == 9 && byte & 0xfe != 0 {
                return Err("compact-protocol varint overflows u64".to_owned());
            }
            value |= u64::from(byte & 0x7f) << (index * 7);
            if byte & 0x80 == 0 {
                return Ok(value);
            }
        }
        Err("compact-protocol varint exceeds ten bytes".to_owned())
    }

    fn read_zig_zag(&mut self) -> Result<i64, String> {
        let value = self.read_vlq()?;
        Ok((value >> 1) as i64 ^ -((value & 1) as i64))
    }

    fn skip_vlq(&mut self) -> Result<(), String> {
        self.read_vlq().map(|_| ())
    }

    fn skip_bytes(&mut self, count: usize) -> Result<(), String> {
        let end = self
            .offset
            .checked_add(count)
            .ok_or_else(|| "footer offset overflow".to_owned())?;
        if end > self.input.len() {
            return Err("unexpected end of footer".to_owned());
        }
        self.offset = end;
        Ok(())
    }

    fn observe_depth(&mut self, depth: usize) -> Result<(), String> {
        if depth > MAX_WIRE_DEPTH {
            return Err(format!(
                "compact-protocol nesting depth {depth} exceeds maximum {MAX_WIRE_DEPTH}"
            ));
        }
        self.max_wire_depth = self.max_wire_depth.max(depth);
        Ok(())
    }
}

#[derive(Clone, Copy, Debug)]
struct SchemaNode {
    children: usize,
    name_bytes: usize,
}

fn validate_schema_tree(nodes: &[SchemaNode]) -> Result<usize, String> {
    if nodes.is_empty() {
        return Err("Parquet schema is empty".to_owned());
    }
    let mut remaining: Vec<(usize, usize)> = Vec::new();
    remaining
        .try_reserve_exact(MAX_SCHEMA_DEPTH)
        .map_err(|_| "could not reserve bounded schema-depth buffer".to_owned())?;
    let mut max_depth = 0usize;
    let mut expanded_path_bytes = 0usize;

    for (index, node) in nodes.iter().enumerate() {
        if index != 0 {
            while remaining.last().is_some_and(|(children, _)| *children == 0) {
                remaining.pop();
            }
            let parent = remaining
                .last_mut()
                .ok_or_else(|| "schema contains elements after the root tree".to_owned())?;
            parent.0 -= 1;
        }
        let parent_path_bytes = remaining.last().map_or(0, |(_, bytes)| *bytes);
        let path_bytes = parent_path_bytes
            .checked_add(node.name_bytes)
            .ok_or_else(|| "expanded schema path length overflow".to_owned())?;
        if path_bytes > MAX_EXPANDED_SCHEMA_PATH_BYTES {
            return Err("a schema path exceeds the expanded path budget".to_owned());
        }
        if node.children == 0 {
            expanded_path_bytes = expanded_path_bytes
                .checked_add(path_bytes)
                .ok_or_else(|| "expanded schema path budget overflow".to_owned())?;
            if expanded_path_bytes > MAX_EXPANDED_SCHEMA_PATH_BYTES {
                return Err(format!(
                    "expanded schema paths exceed {MAX_EXPANDED_SCHEMA_PATH_BYTES} bytes"
                ));
            }
        }
        remaining.push((node.children, path_bytes));
        if remaining.len() > MAX_SCHEMA_DEPTH {
            return Err(format!(
                "schema depth {} exceeds maximum {MAX_SCHEMA_DEPTH}",
                remaining.len()
            ));
        }
        max_depth = max_depth.max(remaining.len());
    }

    while remaining.last().is_some_and(|(children, _)| *children == 0) {
        remaining.pop();
    }
    if !remaining.is_empty() {
        return Err("schema child counts exceed the schema element list".to_owned());
    }
    Ok(max_depth)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_huge_schema_collection_before_allocation() {
        let input = [0x29, 0xfc, 0xff, 0xff, 0xff, 0xff, 0x07];
        let error = validate_footer(&input).unwrap_err();
        assert!(error.contains("per-collection maximum"), "{error}");
    }

    #[test]
    fn rejects_trailing_bytes() {
        let mut input = vec![0x29, 0x1c, 0x00, 0x00];
        assert!(validate_footer(&input).is_ok());
        input.push(0);
        assert!(validate_footer(&input).unwrap_err().contains("trailing"));
    }

    #[test]
    fn rejects_deep_unknown_structs() {
        let mut input = vec![0x29, 0x1c, 0x00];
        input.push(0xac);
        input.extend(std::iter::repeat_n(0x1c, MAX_WIRE_DEPTH + 2));
        input.extend(std::iter::repeat_n(0x00, MAX_WIRE_DEPTH + 4));
        let error = validate_footer(&input).unwrap_err();
        assert!(error.contains("nesting depth"), "{error}");
    }
}
