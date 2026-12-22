#![forbid(unsafe_code)]
//! Zero-dependency pure-Rust bounded WebAssembly 1.0 sandbox interpreter for `OADS-010`.
//!
//! Enforces:
//! - Hard rejection of `Import` sections (`[AW001]`): zero host/network/FS egress.
//! - Bounded linear memory declaration (`<= 16 MiB`, `[AW001]`).
//! - Bounded operand stack (`MAX_STACK = 1024`) and call locals.
//! - Per-instruction fuel metering (`[AW001]` on exhaustion).

use serde::Serialize;

use super::core::error::OadsError;

const WASM_MAGIC: [u8; 4] = [0x00, 0x61, 0x73, 0x6d];
const WASM_VERSION_1: [u8; 4] = [0x01, 0x00, 0x00, 0x00];
const MAX_STACK: usize = 1_024;
const MAX_LOCALS: usize = 256;
const MAX_MEMORY_PAGES: u32 = 256; // 256 * 64 KiB = 16 MiB

#[derive(Debug, Clone, Serialize)]
pub struct WasmExecResult {
    pub entry: String,
    pub result: Option<i32>,
    pub fuel_used: u64,
    pub fuel_limit: u64,
    pub sandbox: &'static str,
}

#[derive(Debug, Clone)]
struct FuncType {
    param_count: usize,
    result_count: usize,
}

#[derive(Debug, Clone)]
struct ParsedModule<'a> {
    types: Vec<FuncType>,
    funcs: Vec<usize>,
    exports: Vec<(String, u8, usize)>,
    bodies: Vec<&'a [u8]>,
}

#[derive(Debug, Clone)]
struct BlockFrame {
    is_loop: bool,
    start_pc: usize,
    end_pc: usize,
    stack_height: usize,
}

struct Reader<'a> {
    bytes: &'a [u8],
    pos: usize,
}

impl<'a> Reader<'a> {
    fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, pos: 0 }
    }

    fn remaining(&self) -> usize {
        self.bytes.len().saturating_sub(self.pos)
    }

    fn read_u8(&mut self) -> Result<u8, OadsError> {
        let b = *self
            .bytes
            .get(self.pos)
            .ok_or_else(|| OadsError::WasmSandboxViolation("unexpected EOF in WASM binary".into()))?;
        self.pos = self.pos.saturating_add(1);
        Ok(b)
    }

    fn read_slice(&mut self, len: usize) -> Result<&'a [u8], OadsError> {
        let end = self
            .pos
            .checked_add(len)
            .ok_or_else(|| OadsError::WasmSandboxViolation("length overflow in WASM binary".into()))?;
        let slice = self
            .bytes
            .get(self.pos..end)
            .ok_or_else(|| OadsError::WasmSandboxViolation("truncated section in WASM binary".into()))?;
        self.pos = end;
        Ok(slice)
    }

    fn read_leb_u32(&mut self) -> Result<u32, OadsError> {
        let mut result = 0u32;
        let mut shift = 0u32;
        for _ in 0..5 {
            let byte = self.read_u8()?;
            let low = u32::from(byte & 0x7f);
            if shift == 28 && low > 0x0f {
                return Err(OadsError::WasmSandboxViolation("u32 LEB128 overflow".into()));
            }
            result |= low << shift;
            if (byte & 0x80) == 0 {
                return Ok(result);
            }
            shift = shift.saturating_add(7);
        }
        Err(OadsError::WasmSandboxViolation("malformed u32 LEB128".into()))
    }

    fn read_leb_i32(&mut self) -> Result<i32, OadsError> {
        let mut result = 0i32;
        let mut shift = 0u32;
        let mut last = 0u8;
        for _ in 0..5 {
            let byte = self.read_u8()?;
            last = byte;
            if shift < 32 {
                result |= i32::from(byte & 0x7f) << shift;
            }
            shift = shift.saturating_add(7);
            if (byte & 0x80) == 0 {
                if shift < 32 && (last & 0x40) != 0 {
                    result |= !0i32 << shift;
                }
                return Ok(result);
            }
        }
        Err(OadsError::WasmSandboxViolation("malformed i32 LEB128".into()))
    }

    fn read_name(&mut self) -> Result<String, OadsError> {
        let len = self.read_leb_u32()? as usize;
        let raw = self.read_slice(len)?;
        std::str::from_utf8(raw)
            .map(str::to_string)
            .map_err(|_| OadsError::WasmSandboxViolation("non-UTF-8 name in WASM binary".into()))
    }
}

fn parse_module(bytes: &[u8]) -> Result<ParsedModule<'_>, OadsError> {
    if bytes.len() < 8 {
        return Err(OadsError::WasmSandboxViolation(
            "module shorter than 8-byte WASM header".into(),
        ));
    }
    if bytes.get(..4) != Some(&WASM_MAGIC) || bytes.get(4..8) != Some(&WASM_VERSION_1) {
        return Err(OadsError::WasmSandboxViolation(
            "invalid WASM magic or version (expected v1)".into(),
        ));
    }
    let mut r = Reader::new(bytes.get(8..).unwrap_or(&[]));
    let mut types = Vec::new();
    let mut funcs = Vec::new();
    let mut exports = Vec::new();
    let mut bodies = Vec::new();

    while r.remaining() > 0 {
        let sec_id = r.read_u8()?;
        let sec_len = r.read_leb_u32()? as usize;
        let payload = r.read_slice(sec_len)?;
        let mut sr = Reader::new(payload);

        match sec_id {
            0 => {} // custom section ignored
            1 => {
                // Type section
                let count = sr.read_leb_u32()? as usize;
                for _ in 0..count {
                    let form = sr.read_u8()?;
                    if form != 0x60 {
                        return Err(OadsError::WasmSandboxViolation(format!(
                            "unsupported WASM type form 0x{form:02x}"
                        )));
                    }
                    let param_count = sr.read_leb_u32()? as usize;
                    for _ in 0..param_count {
                        let vt = sr.read_u8()?;
                        if vt != 0x7f {
                            return Err(OadsError::WasmSandboxViolation(
                                "only i32 params are supported in pure-Rust sandbox".into(),
                            ));
                        }
                    }
                    let result_count = sr.read_leb_u32()? as usize;
                    if result_count > 1 {
                        return Err(OadsError::WasmSandboxViolation(
                            "multi-value results are not supported".into(),
                        ));
                    }
                    for _ in 0..result_count {
                        let vt = sr.read_u8()?;
                        if vt != 0x7f {
                            return Err(OadsError::WasmSandboxViolation(
                                "only i32 return values are supported in pure-Rust sandbox".into(),
                            ));
                        }
                    }
                    types.push(FuncType {
                        param_count,
                        result_count,
                    });
                }
            }
            2 => {
                return Err(OadsError::WasmSandboxViolation(
                    "host imports are forbidden in egress-none AgentWASM sandbox".into(),
                ));
            }
            3 => {
                // Function section
                let count = sr.read_leb_u32()? as usize;
                for _ in 0..count {
                    funcs.push(sr.read_leb_u32()? as usize);
                }
            }
            5 => {
                // Memory section (limits enforced, no external access)
                let count = sr.read_leb_u32()? as usize;
                for _ in 0..count {
                    let flags = sr.read_u8()?;
                    let min_pages = sr.read_leb_u32()?;
                    if min_pages > MAX_MEMORY_PAGES {
                        return Err(OadsError::WasmSandboxViolation(format!(
                            "declared memory {min_pages} pages exceeds limit {MAX_MEMORY_PAGES}"
                        )));
                    }
                    if (flags & 0x01) != 0 {
                        let max_pages = sr.read_leb_u32()?;
                        if max_pages > MAX_MEMORY_PAGES {
                            return Err(OadsError::WasmSandboxViolation(format!(
                                "declared max memory {max_pages} pages exceeds limit {MAX_MEMORY_PAGES}"
                            )));
                        }
                    }
                }
            }
            7 => {
                // Export section
                let count = sr.read_leb_u32()? as usize;
                for _ in 0..count {
                    let name = sr.read_name()?;
                    let kind = sr.read_u8()?;
                    let idx = sr.read_leb_u32()? as usize;
                    exports.push((name, kind, idx));
                }
            }
            10 => {
                // Code section
                let count = sr.read_leb_u32()? as usize;
                for _ in 0..count {
                    let body_len = sr.read_leb_u32()? as usize;
                    bodies.push(sr.read_slice(body_len)?);
                }
            }
            _ => {}
        }
    }

    Ok(ParsedModule {
        types,
        funcs,
        exports,
        bodies,
    })
}

fn find_matching_end(code: &[u8], start_pc: usize) -> Result<usize, OadsError> {
    let mut depth = 1usize;
    let mut r = Reader::new(code);
    r.pos = start_pc;
    while r.remaining() > 0 {
        let op = r.read_u8()?;
        match op {
            0x02 | 0x03 => {
                let _ = r.read_u8()?; // block type
                depth = depth.saturating_add(1);
            }
            0x0b => {
                depth = depth.saturating_sub(1);
                if depth == 0 {
                    return Ok(r.pos);
                }
            }
            0x0c | 0x0d | 0x20..=0x22 => {
                let _ = r.read_leb_u32()?;
            }
            0x41 => {
                let _ = r.read_leb_i32()?;
            }
            _ => {}
        }
    }
    Err(OadsError::WasmSandboxViolation(
        "unterminated block/loop in WASM body".into(),
    ))
}

fn pop_i32(stack: &mut Vec<i32>) -> Result<i32, OadsError> {
    stack
        .pop()
        .ok_or_else(|| OadsError::WasmSandboxViolation("operand stack underflow".into()))
}

fn push_i32(stack: &mut Vec<i32>, val: i32) -> Result<(), OadsError> {
    if stack.len() >= MAX_STACK {
        return Err(OadsError::WasmSandboxViolation("operand stack overflow".into()));
    }
    stack.push(val);
    Ok(())
}

/// Validate and execute an exported function inside a fuel-metered pure-Rust WASM 1.0 sandbox.
pub fn execute_module(
    bytes: &[u8],
    entry: Option<&str>,
    args: &[i32],
    fuel_limit: u64,
) -> Result<WasmExecResult, OadsError> {
    if fuel_limit == 0 {
        return Err(OadsError::WasmSandboxViolation("fuel_limit must be > 0".into()));
    }
    let module = parse_module(bytes)?;
    let (entry_name, func_idx) = match entry {
        Some(target) => module
            .exports
            .iter()
            .find(|(n, kind, _)| *kind == 0 && n == target)
            .map(|(n, _, idx)| (n.clone(), *idx))
            .ok_or_else(|| OadsError::WasmSandboxViolation(format!("exported function '{target}' not found")))?,
        None => module
            .exports
            .iter()
            .find(|(_, kind, _)| *kind == 0)
            .map(|(n, _, idx)| (n.clone(), *idx))
            .ok_or_else(|| OadsError::WasmSandboxViolation("module has no exported functions".into()))?,
    };

    let type_idx = *module
        .funcs
        .get(func_idx)
        .ok_or_else(|| OadsError::WasmSandboxViolation("function index out of bounds".into()))?;
    let ftype = module
        .types
        .get(type_idx)
        .ok_or_else(|| OadsError::WasmSandboxViolation("type index out of bounds".into()))?;
    if args.len() != ftype.param_count {
        return Err(OadsError::WasmSandboxViolation(format!(
            "entry '{entry_name}' expects {} arg(s), got {}",
            ftype.param_count,
            args.len()
        )));
    }
    let body = *module
        .bodies
        .get(func_idx)
        .ok_or_else(|| OadsError::WasmSandboxViolation("code body index out of bounds".into()))?;

    let mut br = Reader::new(body);
    let local_decl_groups = br.read_leb_u32()? as usize;
    let mut locals = args.to_vec();
    for _ in 0..local_decl_groups {
        let count = br.read_leb_u32()? as usize;
        let vt = br.read_u8()?;
        if vt != 0x7f {
            return Err(OadsError::WasmSandboxViolation(
                "only i32 locals are supported in pure-Rust sandbox".into(),
            ));
        }
        if locals.len().saturating_add(count) > MAX_LOCALS {
            return Err(OadsError::WasmSandboxViolation(
                "local count exceeds sandbox limit".into(),
            ));
        }
        locals.resize(locals.len().saturating_add(count), 0);
    }

    let code = body.get(br.pos..).unwrap_or(&[]);
    let mut r = Reader::new(code);
    let mut stack: Vec<i32> = Vec::with_capacity(64);
    let mut frames: Vec<BlockFrame> = vec![BlockFrame {
        is_loop: false,
        start_pc: 0,
        end_pc: code.len(),
        stack_height: 0,
    }];
    let mut fuel_used = 0u64;

    while r.remaining() > 0 {
        if fuel_used >= fuel_limit {
            return Err(OadsError::WasmSandboxViolation(format!(
                "fuel exhausted ({fuel_limit} instructions) executing '{entry_name}'"
            )));
        }
        fuel_used = fuel_used.saturating_add(1);
        let op = r.read_u8()?;
        match op {
            0x00 => return Err(OadsError::WasmSandboxViolation("WASM trap: unreachable".into())),
            0x01 => {} // nop
            0x02 => {
                let _ = r.read_u8()?; // blocktype
                let end_pc = find_matching_end(code, r.pos)?;
                frames.push(BlockFrame {
                    is_loop: false,
                    start_pc: r.pos,
                    end_pc,
                    stack_height: stack.len(),
                });
            }
            0x03 => {
                let _ = r.read_u8()?; // blocktype
                let end_pc = find_matching_end(code, r.pos)?;
                frames.push(BlockFrame {
                    is_loop: true,
                    start_pc: r.pos,
                    end_pc,
                    stack_height: stack.len(),
                });
            }
            0x0b => {
                if frames.len() <= 1 {
                    break;
                }
                frames.pop();
            }
            0x0c | 0x0d => {
                let depth = r.read_leb_u32()? as usize;
                let take_branch = if op == 0x0d { pop_i32(&mut stack)? != 0 } else { true };
                if take_branch {
                    if depth >= frames.len() {
                        break;
                    }
                    let target_idx = frames.len().saturating_sub(1).saturating_sub(depth);
                    let target = frames
                        .get(target_idx)
                        .cloned()
                        .ok_or_else(|| OadsError::WasmSandboxViolation("invalid branch depth".into()))?;
                    if target.is_loop {
                        frames.truncate(target_idx.saturating_add(1));
                        stack.truncate(target.stack_height);
                        r.pos = target.start_pc;
                    } else {
                        frames.truncate(target_idx);
                        r.pos = target.end_pc;
                    }
                }
            }
            0x0f => break, // return
            0x1a => {
                let _ = pop_i32(&mut stack)?;
            }
            0x1b => {
                let cond = pop_i32(&mut stack)?;
                let b = pop_i32(&mut stack)?;
                let a = pop_i32(&mut stack)?;
                push_i32(&mut stack, if cond != 0 { a } else { b })?;
            }
            0x20 => {
                let idx = r.read_leb_u32()? as usize;
                let v = *locals
                    .get(idx)
                    .ok_or_else(|| OadsError::WasmSandboxViolation("local.get out of bounds".into()))?;
                push_i32(&mut stack, v)?;
            }
            0x21 => {
                let idx = r.read_leb_u32()? as usize;
                let v = pop_i32(&mut stack)?;
                let slot = locals
                    .get_mut(idx)
                    .ok_or_else(|| OadsError::WasmSandboxViolation("local.set out of bounds".into()))?;
                *slot = v;
            }
            0x22 => {
                let idx = r.read_leb_u32()? as usize;
                let v = *stack
                    .last()
                    .ok_or_else(|| OadsError::WasmSandboxViolation("operand stack underflow".into()))?;
                let slot = locals
                    .get_mut(idx)
                    .ok_or_else(|| OadsError::WasmSandboxViolation("local.tee out of bounds".into()))?;
                *slot = v;
            }
            0x41 => {
                let v = r.read_leb_i32()?;
                push_i32(&mut stack, v)?;
            }
            0x45 => {
                let a = pop_i32(&mut stack)?;
                push_i32(&mut stack, i32::from(a == 0))?;
            }
            0x46 => {
                let b = pop_i32(&mut stack)?;
                let a = pop_i32(&mut stack)?;
                push_i32(&mut stack, i32::from(a == b))?;
            }
            0x47 => {
                let b = pop_i32(&mut stack)?;
                let a = pop_i32(&mut stack)?;
                push_i32(&mut stack, i32::from(a != b))?;
            }
            0x48 => {
                let b = pop_i32(&mut stack)?;
                let a = pop_i32(&mut stack)?;
                push_i32(&mut stack, i32::from(a < b))?;
            }
            0x49 => {
                let b = pop_i32(&mut stack)?;
                let a = pop_i32(&mut stack)?;
                push_i32(&mut stack, i32::from((a as u32) < (b as u32)))?;
            }
            0x4a => {
                let b = pop_i32(&mut stack)?;
                let a = pop_i32(&mut stack)?;
                push_i32(&mut stack, i32::from(a > b))?;
            }
            0x4b => {
                let b = pop_i32(&mut stack)?;
                let a = pop_i32(&mut stack)?;
                push_i32(&mut stack, i32::from((a as u32) > (b as u32)))?;
            }
            0x4c => {
                let b = pop_i32(&mut stack)?;
                let a = pop_i32(&mut stack)?;
                push_i32(&mut stack, i32::from(a <= b))?;
            }
            0x4d => {
                let b = pop_i32(&mut stack)?;
                let a = pop_i32(&mut stack)?;
                push_i32(&mut stack, i32::from((a as u32) <= (b as u32)))?;
            }
            0x4e => {
                let b = pop_i32(&mut stack)?;
                let a = pop_i32(&mut stack)?;
                push_i32(&mut stack, i32::from(a >= b))?;
            }
            0x4f => {
                let b = pop_i32(&mut stack)?;
                let a = pop_i32(&mut stack)?;
                push_i32(&mut stack, i32::from((a as u32) >= (b as u32)))?;
            }
            0x6a => {
                let b = pop_i32(&mut stack)?;
                let a = pop_i32(&mut stack)?;
                push_i32(&mut stack, a.wrapping_add(b))?;
            }
            0x6b => {
                let b = pop_i32(&mut stack)?;
                let a = pop_i32(&mut stack)?;
                push_i32(&mut stack, a.wrapping_sub(b))?;
            }
            0x6c => {
                let b = pop_i32(&mut stack)?;
                let a = pop_i32(&mut stack)?;
                push_i32(&mut stack, a.wrapping_mul(b))?;
            }
            0x6d => {
                let b = pop_i32(&mut stack)?;
                let a = pop_i32(&mut stack)?;
                if b == 0 {
                    return Err(OadsError::WasmSandboxViolation("integer divide by zero".into()));
                }
                push_i32(&mut stack, a.wrapping_div(b))?;
            }
            0x6e => {
                let b = pop_i32(&mut stack)? as u32;
                let a = pop_i32(&mut stack)? as u32;
                if b == 0 {
                    return Err(OadsError::WasmSandboxViolation("unsigned divide by zero".into()));
                }
                push_i32(&mut stack, a.wrapping_div(b) as i32)?;
            }
            0x6f => {
                let b = pop_i32(&mut stack)?;
                let a = pop_i32(&mut stack)?;
                if b == 0 {
                    return Err(OadsError::WasmSandboxViolation("integer remainder by zero".into()));
                }
                push_i32(&mut stack, a.wrapping_rem(b))?;
            }
            0x70 => {
                let b = pop_i32(&mut stack)? as u32;
                let a = pop_i32(&mut stack)? as u32;
                if b == 0 {
                    return Err(OadsError::WasmSandboxViolation("unsigned remainder by zero".into()));
                }
                push_i32(&mut stack, a.wrapping_rem(b) as i32)?;
            }
            0x71 => {
                let b = pop_i32(&mut stack)?;
                let a = pop_i32(&mut stack)?;
                push_i32(&mut stack, a & b)?;
            }
            0x72 => {
                let b = pop_i32(&mut stack)?;
                let a = pop_i32(&mut stack)?;
                push_i32(&mut stack, a | b)?;
            }
            0x73 => {
                let b = pop_i32(&mut stack)?;
                let a = pop_i32(&mut stack)?;
                push_i32(&mut stack, a ^ b)?;
            }
            0x74 => {
                let b = pop_i32(&mut stack)?;
                let a = pop_i32(&mut stack)?;
                push_i32(&mut stack, a.wrapping_shl(b as u32))?;
            }
            0x75 => {
                let b = pop_i32(&mut stack)?;
                let a = pop_i32(&mut stack)?;
                push_i32(&mut stack, a.wrapping_shr(b as u32))?;
            }
            0x76 => {
                let b = pop_i32(&mut stack)?;
                let a = pop_i32(&mut stack)? as u32;
                push_i32(&mut stack, a.wrapping_shr(b as u32) as i32)?;
            }
            other => {
                return Err(OadsError::WasmSandboxViolation(format!(
                    "unsupported or forbidden opcode 0x{other:02x}"
                )));
            }
        }
    }

    let result = if ftype.result_count == 1 {
        Some(pop_i32(&mut stack)?)
    } else {
        None
    };

    Ok(WasmExecResult {
        entry: entry_name,
        result,
        fuel_used,
        fuel_limit,
        sandbox: "pure_rust_wasm_v1",
    })
}

#[cfg(test)]
#[allow(clippy::panic)]
mod tests {
    use super::*;

    /// `(module (func (export "add") (param i32 i32) (result i32) local.get 0 local.get 1 i32.add))`
    const ADD_WASM: &[u8] = &[
        0x00, 0x61, 0x73, 0x6d, 0x01, 0x00, 0x00, 0x00, // magic + version
        0x01, 0x07, 0x01, 0x60, 0x02, 0x7f, 0x7f, 0x01, 0x7f, // type: (i32,i32)->i32
        0x03, 0x02, 0x01, 0x00, // func 0 -> type 0
        0x07, 0x07, 0x01, 0x03, b'a', b'd', b'd', 0x00, 0x00, // export "add" func 0
        0x0a, 0x09, 0x01, 0x07, 0x00, 0x20, 0x00, 0x20, 0x01, 0x6a, 0x0b, // code
    ];

    /// `(module (func (export "spin") (loop br 0 end)))`
    const SPIN_WASM: &[u8] = &[
        0x00, 0x61, 0x73, 0x6d, 0x01, 0x00, 0x00, 0x00, // header
        0x01, 0x04, 0x01, 0x60, 0x00, 0x00, // type: ()->()
        0x03, 0x02, 0x01, 0x00, // func 0 -> type 0
        0x07, 0x08, 0x01, 0x04, b's', b'p', b'i', b'n', 0x00, 0x00, // export "spin"
        0x0a, 0x09, 0x01, 0x07, 0x00, 0x03, 0x40, 0x0c, 0x00, 0x0b, 0x0b, // loop br 0 end end
    ];

    #[test]
    fn executes_add_function_with_fuel_accounting() {
        let res = execute_module(ADD_WASM, Some("add"), &[19, 23], 100).unwrap_or_else(|e| {
            panic!("expected ok, got {e}");
        });
        assert_eq!(res.entry, "add");
        assert_eq!(res.result, Some(42));
        assert!(res.fuel_used > 0 && res.fuel_used <= 100);
        assert_eq!(res.sandbox, "pure_rust_wasm_v1");
    }

    #[test]
    fn infinite_loop_exhausts_fuel_with_aw001() {
        let err = execute_module(SPIN_WASM, Some("spin"), &[], 25).err();
        let Some(err) = err else {
            panic!("expected fuel exhaustion error");
        };
        assert_eq!(err.sqlstate(), "AW001");
    }

    #[test]
    fn rejects_import_section_with_aw001() {
        let with_import = [
            0x00, 0x61, 0x73, 0x6d, 0x01, 0x00, 0x00, 0x00, // header
            0x02, 0x01, 0x00, // import section (0 entries, still forbidden)
        ];
        let err = execute_module(&with_import, None, &[], 100).err();
        let Some(err) = err else {
            panic!("expected import rejection");
        };
        assert_eq!(err.sqlstate(), "AW001");
    }
}
