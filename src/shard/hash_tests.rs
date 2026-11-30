#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::many_single_char_names
)]

use serde::Deserialize;
use std::path::Path;

use super::hash::{canonical_bytes, datum_for_column, parse_canonical_decimal, parse_type_token, slot_of};
use crate::sql::partition::{partition_hash, xxh64, KeyDatum, PARTITION_HASH_SEED};
use crate::{DataType, Value};

#[derive(Debug, Deserialize)]
struct VectorRow {
    name: String,
    types: Vec<String>,
    values: Vec<Option<String>>,
    bytes_hex: String,
    hash_hex: String,
    slot: u16,
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn decode_hex_bytes(s: &str) -> Vec<u8> {
    (0..s.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap())
        .collect()
}

#[test]
fn xxh64_seed0_reference_values() {
    assert_eq!(xxh64(b"", PARTITION_HASH_SEED), 0xef46_db37_51d8_e999);
    assert_eq!(xxh64(b"a", PARTITION_HASH_SEED), 0xd24e_c4f1_a98c_6e5b);
    assert_eq!(xxh64(b"abc", PARTITION_HASH_SEED), 0x44bc_2cf5_ad77_0999);
}

#[test]
fn unit_every_published_vector_matches_rust_encoder_and_hash() {
    let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("docs/reference/shard-node-vectors.json");
    let vectors: Vec<VectorRow> = serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
    assert_eq!(vectors.len(), 46);

    for row in &vectors {
        let mut datums = Vec::new();
        for (ty, val) in row.types.iter().zip(row.values.iter()) {
            let datum = match (ty.as_str(), val.as_deref()) {
                ("null", None) => KeyDatum::Null,
                ("bytea", Some(hex_str)) => {
                    datum_for_column(&Value::Bytes(decode_hex_bytes(hex_str)), &DataType::Bytea).unwrap()
                }
                (other, Some(v)) => {
                    let dt = parse_type_token(other).unwrap();
                    datum_for_column(&Value::String(v.to_string()), &dt).unwrap()
                }
                other => panic!("unexpected vector entry: {other:?}"),
            };
            datums.push(datum);
        }

        let bytes = canonical_bytes(&datums);
        assert_eq!(hex(&bytes), row.bytes_hex, "bytes mismatch on {}", row.name);
        let h = partition_hash(&datums);
        assert_eq!(format!("{h:016x}"), row.hash_hex, "hash mismatch on {}", row.name);
        assert_eq!(slot_of(&datums), row.slot, "slot mismatch on {}", row.name);
    }
}

#[test]
fn equivalences_and_distinctness_invariants() {
    // Integer widths agree
    let s_i2 = slot_of(&[datum_for_column(&Value::Int2(7), &DataType::Int2).unwrap()]);
    let s_i4 = slot_of(&[datum_for_column(&Value::Int4(7), &DataType::Int4).unwrap()]);
    let s_i8 = slot_of(&[datum_for_column(&Value::Int8(7), &DataType::Int8).unwrap()]);
    assert_eq!(s_i2, s_i4);
    assert_eq!(s_i4, s_i8);

    // Numeric normalization agrees on 1.5, 1.50, 15e-1 and on 0, 0.00, -0.00
    let n_a = KeyDatum::Numeric(parse_canonical_decimal("1.5").unwrap());
    let n_b = KeyDatum::Numeric(parse_canonical_decimal("1.50").unwrap());
    let n_c = KeyDatum::Numeric(parse_canonical_decimal("15e-1").unwrap());
    assert_eq!(canonical_bytes(&[n_a]), canonical_bytes(&[n_b.clone()]));
    assert_eq!(canonical_bytes(&[n_b]), canonical_bytes(&[n_c]));

    let z_a = KeyDatum::Numeric(parse_canonical_decimal("0").unwrap());
    let z_b = KeyDatum::Numeric(parse_canonical_decimal("0.00").unwrap());
    let z_c = KeyDatum::Numeric(parse_canonical_decimal("-0.00").unwrap());
    assert_eq!(canonical_bytes(&[z_a]), canonical_bytes(&[z_b.clone()]));
    assert_eq!(canonical_bytes(&[z_b]), canonical_bytes(&[z_c]));

    // Every NaN agrees (positive quiet, negative signaling, etc.)
    let nan1 = KeyDatum::Float(f64::NAN);
    let nan2 = KeyDatum::Float(f64::from_bits(0xfff8_0000_0000_0001));
    assert_eq!(canonical_bytes(&[nan1]), canonical_bytes(&[nan2]));

    // Domain errors -> 22003
    assert_eq!(
        parse_canonical_decimal("NaN").unwrap_err().raised_sqlstate(),
        Some("22003")
    );
    assert_eq!(
        parse_canonical_decimal("Infinity").unwrap_err().raised_sqlstate(),
        Some("22003")
    );
}
