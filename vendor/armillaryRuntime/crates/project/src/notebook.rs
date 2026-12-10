//! Edit an identified Jupyter cell while preserving the rest of the notebook.
use super::*;

pub(super) fn definition() -> ModelCallTool {
    ModelCallTool {
        name: "NotebookEdit".into(),
        description: "Edit a cell in a previously read Jupyter v4 notebook. Use an existing cell ID or cell-N (zero-based). Insert after a cell, or at the beginning when cell is omitted.".into(),
        inputSchema: json!({
            "type":"object","required":["path","mode"],"additionalProperties":false,
            "properties":{
                "path":{"type":"string"},"mode":{"enum":["insert","replace","delete"]},
                "cell":{"type":"string"},"source":{"type":"string"},
                "cellType":{"enum":["code","markdown"]}
            }
        }),
    }
}

pub(super) fn edit(path: &Path, original: &str, args: &Value) -> io::Result<String> {
    if path.extension().and_then(|s| s.to_str()) != Some("ipynb") {
        return Err(invalid("Expected an .ipynb notebook"));
    }
    let mut doc: Value = serde_json::from_str(original)?;
    if doc["nbformat"] != 4 {
        return Err(invalid("Expected a version 4 notebook"));
    }
    let usesIds = doc["nbformat_minor"].as_u64().is_some_and(|v| v >= 5);
    let cells = doc["cells"]
        .as_array_mut()
        .ok_or_else(|| invalid("Missing notebook cells"))?;
    let mode = arg(args, "mode")?;
    let index = match args.get("cell") {
        Some(value) => {
            let id = value
                .as_str()
                .ok_or_else(|| invalid("Expected a cell ID"))?;
            let mut found = cells
                .iter()
                .enumerate()
                .filter(|(_, c)| c["id"].as_str() == Some(id));
            let first = found.next().map(|(i, _)| i);
            if found.next().is_some() {
                return Err(invalid("Ambiguous notebook cell ID"));
            }
            let i = first
                .or_else(|| id.strip_prefix("cell-")?.parse().ok())
                .filter(|&i| i < cells.len())
                .ok_or_else(|| invalid("Unknown notebook cell"))?;
            if mode == "insert" { i + 1 } else { i }
        }
        None if mode == "insert" => 0,
        None => return Err(invalid("A cell ID is required")),
    };
    match mode {
        "delete" => {
            cells.remove(index);
        }
        "replace" | "insert" => {
            let source = arg(args, "source")?;
            let kind = match args.get("cellType") {
                Some(value) => value.as_str(),
                None if mode == "replace" => cells[index]["cell_type"].as_str(),
                None => None,
            }
            .filter(|kind| matches!(*kind, "code" | "markdown"))
            .ok_or_else(|| invalid("Expected code or markdown cell type"))?
            .to_owned();
            if mode == "insert" {
                let mut cell = json!({"metadata":{}});
                if usesIds {
                    cell["id"] = json!(uuid::Uuid::new_v4().simple().to_string());
                }
                cells.insert(index, cell);
            }
            let cell = cells[index]
                .as_object_mut()
                .ok_or_else(|| invalid("Invalid notebook cell"))?;
            cell.insert("cell_type".into(), json!(kind));
            cell.insert("source".into(), json!(source));
            if kind == "code" {
                cell.remove("attachments");
                cell.insert("outputs".into(), json!([]));
                cell.insert("execution_count".into(), Value::Null);
            } else {
                cell.remove("execution_count");
                cell.remove("outputs");
            }
        }
        _ => return Err(invalid("Unknown notebook edit mode")),
    }
    let mut text = serde_json::to_string_pretty(&doc)?;
    if original.ends_with('\n') {
        text.push('\n');
    }
    if original.contains("\r\n") {
        text = text.replace('\n', "\r\n");
    }
    Ok(text)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn editCellsPreservesNeighborsAndNotebookMetadata() {
        let path = Path::new("example.ipynb");
        let original = json!({"nbformat":4,"nbformat_minor":5,"metadata":{"keep":true},"cells":[
            {"cell_type":"code","id":"alpha","source":["x"],"outputs":[{}],"execution_count":4,"metadata":{"tag":"a"}}
        ]}).to_string();
        let inserted = edit(
            path,
            &original,
            &json!({"mode":"insert","cell":"alpha","cellType":"markdown","source":"text"}),
        )
        .unwrap();
        let replaced = edit(
            path,
            &inserted,
            &json!({"mode":"replace","cell":"cell-0","source":"y"}),
        )
        .unwrap();
        let doc: Value = serde_json::from_str(&replaced).unwrap();
        assert_eq!(doc["cells"][0]["outputs"], json!([]));
        assert_eq!(doc["cells"][0]["metadata"]["tag"], "a");
        let id = &doc["cells"][1]["id"];
        assert!(id.is_string());
        let deleted = edit(path, &replaced, &json!({"mode":"delete","cell":id})).unwrap();
        let doc: Value = serde_json::from_str(&deleted).unwrap();
        assert_eq!(doc["cells"].as_array().unwrap().len(), 1);
        assert_eq!(doc["metadata"]["keep"], true);
        assert!(edit(path, &deleted, &json!({"mode":"delete","cell":"unknown"})).is_err());
    }
}
