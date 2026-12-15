//! Triton v2 binary extension. The header never contains tensor data.
use super::*;
use ArmillaryProtocol::{TensorData, TensorSpec};
use std::collections::BTreeSet;

fn Invalid(Code: &str, Name: &str) -> Fault {
    Fault::New(Code, "Tensor does not match its contract").Param("Name", Name.to_owned())
}
pub(super) fn Contract(Value: &Value) -> Result<TensorContract> {
    ArmillaryProtocol::ValidateDocument("TensorContract", Value)
        .map_err(|_| Fault::New("Tensor.Contract", "Invalid tensor contract"))?;
    let Parsed: TensorContract = serde_json::from_value(Value.clone())
        .map_err(|_| Fault::New("Tensor.Contract", "Invalid tensor contract"))?;
    for Specs in [&Parsed.Inputs, &Parsed.Outputs] {
        let mut Names = BTreeSet::new();
        for Spec in Specs {
            if !Names.insert(&Spec.Name) {
                return Err(Invalid("Tensor.Contract", &Spec.Name));
            }
        }
    }
    Ok(Parsed)
}

pub(super) fn Metadata(Data: &Value, Model: &str) -> Result<TensorContract> {
    if Data["name"].as_str() != Some(Model) {
        return Err(Invalid("Tensor.Metadata", Model));
    }
    let Fields = |Key: &str| -> Result<Vec<Value>> {
        let Items = Data[Key]
            .as_array()
            .filter(|V| V.len() <= 16)
            .ok_or_else(|| Invalid("Tensor.Metadata", Model))?;
        Ok(Items
            .iter()
            .map(|X| json!({"Name":X["name"],"Datatype":X["datatype"],"Shape":X["shape"]}))
            .collect())
    };
    Contract(&json!({"Inputs":Fields("inputs")?,"Outputs":Fields("outputs")?}))
        .map_err(|_| Invalid("Tensor.Metadata", Model))
}

fn Matches(Specs: &[TensorSpec], Name: &str, Datatype: &str, Shape: &[u64]) -> bool {
    Specs.iter().any(|S| {
        S.Name == Name
            && S.Datatype == Datatype
            && S.Shape.len() == Shape.len()
            && S.Shape
                .iter()
                .zip(Shape)
                .all(|(&D, &Actual)| Actual <= i32::MAX as u64 && (D == -1 || D as u64 == Actual))
    })
}

pub(super) fn Input(Value: &Value) -> Result<TensorInput> {
    ArmillaryProtocol::ValidateDocument("TensorInput", Value)
        .map_err(|_| Fault::New("Tensor.Input", "Invalid tensor descriptors"))?;
    serde_json::from_value(Value.clone())
        .map_err(|_| Fault::New("Tensor.Input", "Invalid tensor descriptors"))
}

pub(super) fn Check(Contract: &TensorContract, Input: &TensorInput) -> Result<()> {
    let mut Names = BTreeSet::new();
    for T in &Input.Inputs {
        if !Names.insert(&T.Name) || !Matches(&Contract.Inputs, &T.Name, &T.Datatype, &T.Shape) {
            return Err(Invalid("Tensor.Input", &T.Name));
        }
    }
    for S in &Contract.Inputs {
        if !Names.contains(&S.Name) {
            return Err(Invalid("Tensor.Input", &S.Name));
        }
    }
    for Name in &Input.Outputs {
        if !Contract.Outputs.iter().any(|S| &S.Name == Name) {
            return Err(Invalid("Tensor.Input", Name));
        }
    }
    Ok(())
}

/// An exact match is required, including trailing bytes and every BYTES prefix.
fn Fits(Datatype: &str, Shape: &[u64], mut Data: &[u8]) -> bool {
    let Some(Count) = Shape
        .iter()
        .try_fold(1usize, |N, &D| N.checked_mul(usize::try_from(D).ok()?))
    else {
        return false;
    };
    let Size = match Datatype {
        "BOOL" | "UINT8" | "INT8" => 1,
        "FP16" | "BF16" | "UINT16" | "INT16" => 2,
        "FP32" | "UINT32" | "INT32" => 4,
        "FP64" | "UINT64" | "INT64" => 8,
        "BYTES" => {
            if Count > Data.len() / 4 {
                return false;
            }
            for _ in 0..Count {
                let Some((Prefix, Rest)) = Data.split_first_chunk::<4>() else {
                    return false;
                };
                let Some(Next) = Rest.get(u32::from_le_bytes(*Prefix) as usize..) else {
                    return false;
                };
                Data = Next;
            }
            return Data.is_empty();
        }
        _ => return false,
    };
    Count.checked_mul(Size) == Some(Data.len())
}

pub(super) fn Bytes(T: &TensorData, Data: &[u8]) -> Result<()> {
    if !Fits(&T.Datatype, &T.Shape, Data) {
        return Err(Invalid("Tensor.ByteCount", &T.Name));
    }
    Ok(())
}
pub(super) fn Header(Input: &TensorInput, Sizes: &[usize]) -> Result<Vec<u8>> {
    let Inputs:Vec<_>=Input.Inputs.iter().zip(Sizes).map(|(T,N)|json!({
        "name":T.Name,"datatype":T.Datatype,"shape":T.Shape,"parameters":{"binary_data_size":N}
    })).collect();
    let Outputs: Vec<_> = Input
        .Outputs
        .iter()
        .map(|Name| json!({"name":Name,"parameters":{"binary_data":true}}))
        .collect();
    serde_json::to_vec(&json!({"inputs":Inputs,"outputs":Outputs}))
        .map_err(|_| Fault::New("Tensor.Input", "Cannot encode tensor header"))
}

pub(super) struct Output<'a> {
    pub Name: String,
    pub Datatype: String,
    pub Shape: Vec<u64>,
    pub Bytes: &'a [u8],
}

pub(super) fn Parse<'a>(
    Model: &str,
    Contract: &TensorContract,
    Wanted: &[String],
    Split: usize,
    Data: &'a [u8],
) -> Result<Vec<Output<'a>>> {
    let HeaderError = || Fault::New("Tensor.Header", "Invalid Triton binary header length");
    let Bad = || Fault::New("Tensor.Response", "Invalid Triton output descriptors");
    let (Header, mut Body) = Data.split_at_checked(Split).ok_or_else(HeaderError)?;
    let Value: Value = serde_json::from_slice(Header).map_err(|_| HeaderError())?;
    if Value["model_name"].as_str() != Some(Model) {
        return Err(Bad());
    }
    let Rows = Value["outputs"]
        .as_array()
        .filter(|Rows| Rows.len() == Wanted.len())
        .ok_or_else(Bad)?;
    let mut Outputs = Vec::new();
    let mut Names = BTreeSet::new();
    for Row in Rows {
        let Name = Row["name"].as_str().ok_or_else(Bad)?;
        let Datatype = Row["datatype"].as_str().ok_or_else(Bad)?;
        let Shape: Vec<u64> = serde_json::from_value(Row["shape"].clone()).map_err(|_| Bad())?;
        if !Names.insert(Name)
            || !Wanted.iter().any(|W| W == Name)
            || !Matches(&Contract.Outputs, Name, Datatype, &Shape)
            || Row.get("data").is_some()
        {
            return Err(Invalid("Tensor.Response", Name));
        }
        let N = Row["parameters"]["binary_data_size"]
            .as_u64()
            .and_then(|N| usize::try_from(N).ok())
            .ok_or_else(HeaderError)?;
        let (Bytes, Rest) = Body.split_at_checked(N).ok_or_else(HeaderError)?;
        if !Fits(Datatype, &Shape, Bytes) {
            return Err(Invalid("Tensor.OutputSize", Name));
        }
        Outputs.push(Output {
            Name: Name.into(),
            Datatype: Datatype.into(),
            Shape,
            Bytes,
        });
        Body = Rest;
    }
    if !Body.is_empty() {
        return Err(HeaderError());
    }
    Ok(Outputs)
}

#[cfg(test)]
mod Tests {
    use super::*;

    #[test]
    fn DenseNetRequiresAnExactHeaderAndPayload() {
        // HTTP binary response from Triton 2.71.0, FP32 zeros, header length 151.
        let Data = include_bytes!("../../../../../fixtures/triton/densenet.bin");
        let Contract = Metadata(
            &serde_json::from_str(include_str!("../../../../../fixtures/triton/metadata.json"))
                .unwrap(),
            "densenet_onnx",
        )
        .unwrap();
        let Wanted = ["fc6_1".to_owned()];
        let Read = |Split, Data| Parse("densenet_onnx", &Contract, &Wanted, Split, Data);
        let Result = Read(151, Data).unwrap();
        assert_eq!(Result[0].Bytes, &Data[151..]);
        for Split in [0, 150, 152, usize::MAX] {
            assert_eq!(Read(Split, Data).err().unwrap().Code, "Tensor.Header");
        }
        assert_eq!(
            Read(151, &Data[..4150]).err().unwrap().Code,
            "Tensor.Header"
        );
        let mut Oversized = Data.to_vec();
        Oversized.push(0);
        assert_eq!(Read(151, &Oversized).err().unwrap().Code, "Tensor.Header");
        let mut Short = String::from_utf8(Data[..151].to_vec())
            .unwrap()
            .replace("4000", "3999")
            .into_bytes();
        Short.extend_from_slice(&Data[151..4150]);
        assert_eq!(Read(151, &Short).err().unwrap().Code, "Tensor.OutputSize");
    }

    #[test]
    fn BytesChecksEveryLittleEndianLengthAndRejectsOverflow() {
        let Data = b"\x03\0\0\0abc\0\0\0\0";
        assert!(Fits("BYTES", &[1, 2], Data));
        for Length in 0..Data.len() {
            assert!(!Fits("BYTES", &[2], &Data[..Length]));
        }
        assert!(!Fits("BYTES", &[1], Data));
        assert!(!Fits("BYTES", &[1], b"\0\0\0\x01a"));
        assert!(!Fits("FP64", &[u64::MAX, 2], &[]));
        assert!(Fits("BF16", &[], &[0, 0]));
    }
}
