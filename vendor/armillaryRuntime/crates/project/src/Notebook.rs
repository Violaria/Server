//! Edit an identified Jupyter cell while preserving the rest of the notebook.
use super::*;

pub(super) fn Definition() -> ModelCallTool {
    ModelCallTool {
        Name: "NotebookEdit".into(),
        Description: "Edit a cell in a previously read Jupyter v4 notebook. Use an existing cell ID or cell-N (zero-based). Insert after a cell, or at the beginning when cell is omitted.".into(),
        InputSchema: json!({
            "type":"object","required":["Path","Mode"],"additionalProperties":false,
            "properties":{
                "Path":{"type":"string"},"Mode":{"enum":["Insert","Replace","Delete"]},
                "Cell":{"type":"string"},"Source":{"type":"string"},
                "CellType":{"enum":["code","markdown"]}
            }
        }),
    }
}

pub(super) fn Edit(Path: &Path, Original: &str, Args: &Value) -> io::Result<String> {
    if Path.extension().and_then(|S| S.to_str()) != Some("ipynb") {
        return Err(Invalid("Expected an .ipynb notebook"));
    }
    let mut Doc: Value = serde_json::from_str(Original)?;
    if Doc["nbformat"] != 4 {
        return Err(Invalid("Expected a version 4 notebook"));
    }
    let UsesIds = Doc["nbformat_minor"].as_u64().is_some_and(|V| V >= 5);
    let Cells = Doc["cells"]
        .as_array_mut()
        .ok_or_else(|| Invalid("Missing notebook cells"))?;
    let Mode = Arg(Args, "Mode")?;
    let Index = match Args.get("Cell") {
        Some(Value) => {
            let Id = Value
                .as_str()
                .ok_or_else(|| Invalid("Expected a cell ID"))?;
            let mut Found = Cells
                .iter()
                .enumerate()
                .filter(|(_, C)| C["id"].as_str() == Some(Id));
            let First = Found.next().map(|(I, _)| I);
            if Found.next().is_some() {
                return Err(Invalid("Ambiguous notebook cell ID"));
            }
            let I = First
                .or_else(|| Id.strip_prefix("cell-")?.parse().ok())
                .filter(|&I| I < Cells.len())
                .ok_or_else(|| Invalid("Unknown notebook cell"))?;
            if Mode == "Insert" { I + 1 } else { I }
        }
        None if Mode == "Insert" => 0,
        None => return Err(Invalid("A cell ID is required")),
    };
    match Mode {
        "Delete" => {
            Cells.remove(Index);
        }
        "Replace" | "Insert" => {
            let Source = Arg(Args, "Source")?;
            let Kind = match Args.get("CellType") {
                Some(Value) => Value.as_str(),
                None if Mode == "Replace" => Cells[Index]["cell_type"].as_str(),
                None => None,
            }
            .filter(|Kind| matches!(*Kind, "code" | "markdown"))
            .ok_or_else(|| Invalid("Expected code or markdown cell type"))?
            .to_owned();
            if Mode == "Insert" {
                let mut Cell = json!({"metadata":{}});
                if UsesIds {
                    // The preview a person approved and the edit it leads to are computed
                    // apart, so the cell has the same ID in both.
                    let Digest = ArmillaryKernel::HashBytes(format!("{Original}{Args}").as_bytes());
                    Cell["id"] = json!(Digest[..32]);
                }
                Cells.insert(Index, Cell);
            }
            let Cell = Cells[Index]
                .as_object_mut()
                .ok_or_else(|| Invalid("Invalid notebook cell"))?;
            Cell.insert("cell_type".into(), json!(Kind));
            Cell.insert("source".into(), json!(Source));
            if Kind == "code" {
                Cell.remove("attachments");
                Cell.insert("outputs".into(), json!([]));
                Cell.insert("execution_count".into(), Value::Null);
            } else {
                Cell.remove("execution_count");
                Cell.remove("outputs");
            }
        }
        _ => return Err(Invalid("Unknown notebook edit mode")),
    }
    let mut Text = serde_json::to_string_pretty(&Doc)?;
    if Original.ends_with('\n') {
        Text.push('\n');
    }
    if Original.contains("\r\n") {
        Text = Text.replace('\n', "\r\n");
    }
    Ok(Text)
}

#[cfg(test)]
mod Tests {
    use super::*;
    #[test]
    fn EditCellsPreservesNeighborsAndNotebookMetadata() {
        let Path = Path::new("example.ipynb");
        let Original = json!({"nbformat":4,"nbformat_minor":5,"metadata":{"keep":true},"cells":[
            {"cell_type":"code","id":"alpha","source":["x"],"outputs":[{}],"execution_count":4,"metadata":{"tag":"a"}}
        ]}).to_string();
        let Inserted = Edit(
            Path,
            &Original,
            &json!({"Mode":"Insert","Cell":"alpha","CellType":"markdown","Source":"Text"}),
        )
        .unwrap();
        let Replaced = Edit(
            Path,
            &Inserted,
            &json!({"Mode":"Replace","Cell":"cell-0","Source":"y"}),
        )
        .unwrap();
        let Doc: Value = serde_json::from_str(&Replaced).unwrap();
        assert_eq!(Doc["cells"][0]["outputs"], json!([]));
        assert_eq!(Doc["cells"][0]["metadata"]["tag"], "a");
        let Id = &Doc["cells"][1]["id"];
        assert!(Id.is_string());
        let Deleted = Edit(Path, &Replaced, &json!({"Mode":"Delete","Cell":Id})).unwrap();
        let Doc: Value = serde_json::from_str(&Deleted).unwrap();
        assert_eq!(Doc["cells"].as_array().unwrap().len(), 1);
        assert_eq!(Doc["metadata"]["keep"], true);
        assert!(Edit(Path, &Deleted, &json!({"Mode":"Delete","Cell":"Unknown"})).is_err());
    }
}
