// Copyright 2026 andylokandy
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Internal zero-dependency procedural macro helpers for `observe`.

use proc_macro::Delimiter;
use proc_macro::Group;
use proc_macro::Ident;
use proc_macro::Literal;
use proc_macro::Punct;
use proc_macro::Spacing;
use proc_macro::Span;
use proc_macro::TokenStream;
use proc_macro::TokenTree;

/// Internal single-shot event expander for `observe` event macros.
///
/// Expected input shape (produced by `observe::__emit_event!`):
/// `($crate) ($level) ($callsite_file, $callsite_line | empty) <name_expr> [, <field>, ...]`
#[doc(hidden)]
#[proc_macro]
pub fn __emit_event(input: TokenStream) -> TokenStream {
    match expand_event(input) {
        Ok(stream) => stream,
        Err((span, msg)) => compile_error(span, &msg),
    }
}

struct KeySegment {
    name: String,
    emit: Literal,
    span: Span,
}

#[derive(Default)]
struct ObjectNode {
    entries: Vec<(String, Literal, Span, FieldSlot)>,
}

enum FieldSlot {
    Value(ValNode),
    NestedObject(ObjectNode),
}

enum ValNode {
    PlainStr(Literal),
    InterpolatedStr(Literal, usize),
    Array(Vec<ValNode>),
    Object(ObjectNode),
    Expr(ExprItem),
}

struct ExprItem {
    tokens: Vec<TokenTree>,
    span: Span,
    has_await: bool,
    is_fmt: bool,
    source_idx: usize,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum HoistMode {
    None,
    Owned,
    FmtString,
}

struct CallsiteTokens {
    file: Vec<TokenTree>,
    line: Vec<TokenTree>,
}

fn expand_event(input: TokenStream) -> Result<TokenStream, (Span, String)> {
    let call_span = Span::call_site();
    let hy_span = Span::mixed_site();
    let mut iter = input.into_iter();
    let crate_tokens: Vec<TokenTree> = next_group(&mut iter, call_span)?
        .stream()
        .into_iter()
        .collect();
    let level_tokens: Vec<TokenTree> = next_group(&mut iter, call_span)?
        .stream()
        .into_iter()
        .collect();
    let callsite = parse_callsite(&next_group(&mut iter, call_span)?)?;

    let rest: Vec<TokenTree> = iter.collect();
    let items = split_top_level_commas(&rest);
    if rest.is_empty() || items[0].is_empty() {
        return Err((
            call_span,
            "observe event macro requires an event name expression".to_owned(),
        ));
    }
    let name_tokens = items[0].clone();

    let mut root = ObjectNode::default();
    let mut next_expr_idx = 0usize;
    let field_slices = &items[1..];
    for (idx, field_tokens) in field_slices.iter().enumerate() {
        if field_tokens.is_empty() {
            if idx + 1 == field_slices.len() {
                break;
            }
            return Err((
                call_span,
                "expected 'key = value' field in observe macro".to_owned(),
            ));
        }
        parse_and_insert_field(field_tokens, &mut root, &mut next_expr_idx)?;
    }

    let auto_callsite = callsite.filter(|_| !root.entries.iter().any(|(k, ..)| k == "callsite"));
    let mut eval_items = Vec::new();
    collect_eval_items(&root, &mut eval_items);

    let name_is_plain_str = is_plain_str_tokens(&name_tokens);
    let name_has_await = !name_is_plain_str && contains_await(&name_tokens);
    let any_await = name_has_await || eval_items.iter().any(|e| e.has_await());
    let suffix_start = minimal_hoist_prefix(&eval_items);
    let last_await_end = eval_items
        .iter()
        .filter(|e| e.has_await())
        .map(|e| e.source_idx() + 1)
        .max()
        .unwrap_or(0);
    let hoist_until = suffix_start.max(last_await_end);
    let uses_wrap = eval_items.iter().any(EvalRef::is_regular_expr);

    let emitter_id = Ident::new("__observe_emitter", hy_span);
    let mut hoisted = vec![HoistMode::None; next_expr_idx];
    let mut block_body = Vec::new();
    if uses_wrap {
        block_body.push(ident("use", hy_span));
        block_body.extend(crate_tokens.iter().cloned());
        push_segments(&mut block_body, hy_span, &["__private", "__ToObserveValue"]);
        block_body.extend([
            ident("as", hy_span),
            ident("_", hy_span),
            punct(';', Spacing::Alone, hy_span),
        ]);
    }

    if any_await || hoist_until > 0 {
        let name_arg = if name_is_plain_str {
            name_tokens
        } else {
            let name_id = Ident::new("__observe_name", hy_span);
            let rhs = call_crate_ctor(
                &crate_tokens,
                &["__private", "__owned_str"],
                [
                    punct('&', Spacing::Alone, hy_span),
                    group(Delimiter::Parenthesis, name_tokens, hy_span),
                ],
                hy_span,
            );
            push_let(&mut block_body, &name_id, &rhs, hy_span);
            vec![
                TokenTree::Ident(name_id),
                punct('.', Spacing::Alone, hy_span),
                ident("as_str", hy_span),
                group(Delimiter::Parenthesis, TokenStream::new(), hy_span),
            ]
        };
        eval_items.sort_by_key(EvalRef::source_idx);
        for item in &eval_items {
            let idx = item.source_idx();
            if idx < hoist_until {
                match *item {
                    EvalRef::Expr(expr) if expr.is_fmt => {
                        hoisted[idx] = HoistMode::FmtString;
                        let rhs = make_format_fail_open(&crate_tokens, &expr.tokens, hy_span);
                        push_let(&mut block_body, &expr_ident(idx, hy_span), &rhs, hy_span);
                    }
                    EvalRef::InterpolatedStr(lit, _) => {
                        hoisted[idx] = HoistMode::FmtString;
                        let fmt_call = make_core_format_args(lit, hy_span);
                        let rhs = make_format_fail_open(&crate_tokens, &fmt_call, hy_span);
                        push_let(&mut block_body, &expr_ident(idx, hy_span), &rhs, hy_span);
                    }
                    EvalRef::Expr(expr) => {
                        hoisted[idx] = HoistMode::Owned;
                        let rhs = make_wrap_to_json(
                            &crate_tokens,
                            vec![
                                punct('&', Spacing::Alone, expr.span),
                                group(
                                    Delimiter::Parenthesis,
                                    expr.tokens.iter().cloned(),
                                    expr.span,
                                ),
                            ],
                            expr.span,
                            hy_span,
                        );
                        push_let(&mut block_body, &expr_ident(idx, hy_span), &rhs, hy_span);
                    }
                }
            }
        }
        push_emit_stmt(
            &mut block_body,
            &crate_tokens,
            &emitter_id,
            &level_tokens,
            name_arg,
            &root,
            auto_callsite.as_ref(),
            &hoisted,
            hy_span,
        );
    } else {
        let name_arg = if name_is_plain_str {
            name_tokens
        } else {
            make_as_ref_str(name_tokens, hy_span)
        };
        push_emit_stmt(
            &mut block_body,
            &crate_tokens,
            &emitter_id,
            &level_tokens,
            name_arg,
            &root,
            auto_callsite.as_ref(),
            &hoisted,
            hy_span,
        );
    }

    let mut out = vec![ident("if", hy_span), ident("let", hy_span)];
    push_segments(&mut out, hy_span, &["core", "option", "Option", "Some"]);
    out.extend([
        group(
            Delimiter::Parenthesis,
            [TokenTree::Ident(emitter_id)],
            hy_span,
        ),
        punct('=', Spacing::Alone, hy_span),
    ]);
    out.extend(crate_tokens);
    push_segments(&mut out, hy_span, &["__private", "__active_emitter"]);
    out.push(group(Delimiter::Parenthesis, TokenStream::new(), hy_span));
    out.push(group(Delimiter::Brace, block_body, hy_span));
    Ok(TokenStream::from_iter(out))
}

/// Computes the smallest `s` such that all items with `source_idx >= s` already appear in
/// strictly increasing source order in `tree_order`. Hoisting only `0..s` preserves exact
/// left-to-right evaluation while keeping the trailing suffix inline with zero allocation.
fn minimal_hoist_prefix(tree_order: &[EvalRef<'_>]) -> usize {
    let n = tree_order.len();
    let mut pos = vec![0usize; n];
    for (tree_idx, item) in tree_order.iter().enumerate() {
        pos[item.source_idx()] = tree_idx;
    }
    let mut s = n;
    while s > 0 {
        if s == n || pos[s - 1] < pos[s] {
            s -= 1;
        } else {
            break;
        }
    }
    s
}

#[expect(clippy::too_many_arguments, reason = "internal codegen helper")]
fn push_emit_stmt(
    out: &mut Vec<TokenTree>,
    crate_tokens: &[TokenTree],
    emitter_id: &Ident,
    level_tokens: &[TokenTree],
    name_arg: Vec<TokenTree>,
    root: &ObjectNode,
    callsite: Option<&CallsiteTokens>,
    hoisted: &[HoistMode],
    span: Span,
) {
    let mut args = level_tokens.to_vec();
    args.push(punct(',', Spacing::Alone, span));
    args.extend(name_arg);
    args.push(punct(',', Spacing::Alone, span));
    args.extend(emit_object_slice(
        root,
        callsite,
        crate_tokens,
        hoisted,
        span,
    ));
    out.extend([
        TokenTree::Ident(emitter_id.clone()),
        punct('.', Spacing::Alone, span),
        ident("__emit_macro", span),
        group(Delimiter::Parenthesis, args, span),
        punct(';', Spacing::Alone, span),
    ]);
}

fn make_wrap_to_json(
    crate_tokens: &[TokenTree],
    wrap_arg: Vec<TokenTree>,
    expr_span: Span,
    span: Span,
) -> Vec<TokenTree> {
    let mut recv = vec![
        punct('&', Spacing::Alone, span),
        punct('&', Spacing::Alone, span),
    ];
    recv.extend(call_crate_ctor(
        crate_tokens,
        &["__private", "__Wrap"],
        wrap_arg,
        expr_span,
    ));
    vec![
        group(Delimiter::Parenthesis, recv, span),
        punct('.', Spacing::Alone, span),
        ident("__observe_value", span),
        group(Delimiter::Parenthesis, TokenStream::new(), span),
        punct('.', Spacing::Alone, span),
        ident("to_json", span),
        group(Delimiter::Parenthesis, TokenStream::new(), span),
    ]
}

fn push_let(out: &mut Vec<TokenTree>, var: &Ident, rhs: &[TokenTree], span: Span) {
    out.extend([
        ident("let", span),
        TokenTree::Ident(var.clone()),
        punct('=', Spacing::Alone, span),
    ]);
    out.extend(rhs.iter().cloned());
    out.push(punct(';', Spacing::Alone, span));
}

fn make_core_format_args(lit: &Literal, span: Span) -> Vec<TokenTree> {
    let mut fmt_call = Vec::new();
    push_segments(&mut fmt_call, span, &["core", "format_args"]);
    fmt_call.push(punct('!', Spacing::Alone, span));
    fmt_call.push(group(
        Delimiter::Parenthesis,
        [TokenTree::Literal(lit.clone())],
        span,
    ));
    fmt_call
}

fn make_format_fail_open(
    crate_tokens: &[TokenTree],
    args_tokens: &[TokenTree],
    span: Span,
) -> Vec<TokenTree> {
    call_crate_ctor(
        crate_tokens,
        &["__private", "__format_fail_open"],
        args_tokens.iter().cloned(),
        span,
    )
}

fn call_crate_ctor(
    crate_tokens: &[TokenTree],
    segments: &[&str],
    arg: impl IntoIterator<Item = TokenTree>,
    span: Span,
) -> Vec<TokenTree> {
    let mut out = crate_tokens.to_vec();
    push_segments(&mut out, span, segments);
    out.push(group(Delimiter::Parenthesis, arg, span));
    out
}

fn kv_pair(key: Literal, val: Vec<TokenTree>, span: Span) -> TokenTree {
    let mut pair = vec![TokenTree::Literal(key), punct(',', Spacing::Alone, span)];
    pair.extend(val);
    group(Delimiter::Parenthesis, pair, span)
}

fn emit_object_slice(
    obj: &ObjectNode,
    callsite: Option<&CallsiteTokens>,
    crate_tokens: &[TokenTree],
    hoisted: &[HoistMode],
    span: Span,
) -> Vec<TokenTree> {
    let mut items = Vec::new();
    for (_, key_lit, _, slot) in &obj.entries {
        let val_tokens = match slot {
            FieldSlot::Value(val) => emit_value(val, crate_tokens, hoisted, span),
            FieldSlot::NestedObject(nested) => call_crate_ctor(
                crate_tokens,
                &["Value", "Object"],
                emit_object_slice(nested, None, crate_tokens, hoisted, span),
                span,
            ),
        };
        items.push(kv_pair(key_lit.clone(), val_tokens, span));
        items.push(punct(',', Spacing::Alone, span));
    }

    if let Some(cs) = callsite {
        let mut line_u64 = Vec::new();
        push_segments(&mut line_u64, span, &["core", "primitive", "u64", "from"]);
        line_u64.push(group(Delimiter::Parenthesis, cs.line.clone(), span));
        let cs_entries = vec![
            kv_pair(
                Literal::string("file"),
                call_crate_ctor(crate_tokens, &["Value", "Str"], cs.file.clone(), span),
                span,
            ),
            punct(',', Spacing::Alone, span),
            kv_pair(
                Literal::string("line"),
                call_crate_ctor(crate_tokens, &["Value", "Uint"], line_u64, span),
                span,
            ),
        ];
        let cs_obj = call_crate_ctor(
            crate_tokens,
            &["Value", "Object"],
            [
                punct('&', Spacing::Alone, span),
                group(Delimiter::Bracket, cs_entries, span),
            ],
            span,
        );
        items.push(kv_pair(Literal::string("callsite"), cs_obj, span));
    }

    vec![
        punct('&', Spacing::Alone, span),
        group(Delimiter::Bracket, items, span),
    ]
}

fn emit_value(
    val: &ValNode,
    crate_tokens: &[TokenTree],
    hoisted: &[HoistMode],
    span: Span,
) -> Vec<TokenTree> {
    match val {
        ValNode::PlainStr(lit) => call_crate_ctor(
            crate_tokens,
            &["Value", "Str"],
            [TokenTree::Literal(lit.clone())],
            span,
        ),
        ValNode::InterpolatedStr(lit, source_idx) => match hoisted[*source_idx] {
            HoistMode::FmtString => call_crate_ctor(
                crate_tokens,
                &["Value", "Str"],
                [
                    TokenTree::Ident(expr_ident(*source_idx, span)),
                    punct('.', Spacing::Alone, span),
                    ident("as_str", span),
                    group(Delimiter::Parenthesis, TokenStream::new(), span),
                ],
                span,
            ),
            _ => call_crate_ctor(
                crate_tokens,
                &["Value", "Fmt"],
                make_core_format_args(lit, span),
                span,
            ),
        },
        ValNode::Array(elems) => {
            let mut arr_items = Vec::new();
            for elem in elems {
                arr_items.extend(emit_value(elem, crate_tokens, hoisted, span));
                arr_items.push(punct(',', Spacing::Alone, span));
            }
            call_crate_ctor(
                crate_tokens,
                &["Value", "Array"],
                [
                    punct('&', Spacing::Alone, span),
                    group(Delimiter::Bracket, arr_items, span),
                ],
                span,
            )
        }
        ValNode::Object(obj) => call_crate_ctor(
            crate_tokens,
            &["Value", "Object"],
            emit_object_slice(obj, None, crate_tokens, hoisted, span),
            span,
        ),
        ValNode::Expr(expr) if expr.is_fmt => match hoisted[expr.source_idx] {
            HoistMode::FmtString => call_crate_ctor(
                crate_tokens,
                &["Value", "Str"],
                [
                    TokenTree::Ident(expr_ident(expr.source_idx, span)),
                    punct('.', Spacing::Alone, span),
                    ident("as_str", span),
                    group(Delimiter::Parenthesis, TokenStream::new(), span),
                ],
                span,
            ),
            _ => call_crate_ctor(
                crate_tokens,
                &["Value", "Fmt"],
                expr.tokens.iter().cloned(),
                span,
            ),
        },
        ValNode::Expr(expr) => match hoisted[expr.source_idx] {
            HoistMode::Owned => call_crate_ctor(
                crate_tokens,
                &["__private", "__hoisted_value"],
                [
                    punct('&', Spacing::Alone, span),
                    TokenTree::Ident(expr_ident(expr.source_idx, span)),
                ],
                span,
            ),
            HoistMode::None | HoistMode::FmtString => {
                let expr_span = expr.span;
                let wrap_arg = vec![
                    punct('&', Spacing::Alone, expr_span),
                    group(
                        Delimiter::Parenthesis,
                        expr.tokens.iter().cloned(),
                        expr_span,
                    ),
                ];
                let mut recv = vec![
                    punct('&', Spacing::Alone, span),
                    punct('&', Spacing::Alone, span),
                ];
                recv.extend(call_crate_ctor(
                    crate_tokens,
                    &["__private", "__Wrap"],
                    wrap_arg,
                    expr_span,
                ));
                vec![
                    group(Delimiter::Parenthesis, recv, span),
                    punct('.', Spacing::Alone, span),
                    ident("__observe_value", span),
                    group(Delimiter::Parenthesis, TokenStream::new(), span),
                ]
            }
        },
    }
}

#[derive(Clone, Copy)]
enum EvalRef<'a> {
    Expr(&'a ExprItem),
    InterpolatedStr(&'a Literal, usize),
}

impl EvalRef<'_> {
    fn source_idx(&self) -> usize {
        match self {
            Self::Expr(e) => e.source_idx,
            Self::InterpolatedStr(_, idx) => *idx,
        }
    }

    fn has_await(&self) -> bool {
        match self {
            Self::Expr(e) => e.has_await,
            Self::InterpolatedStr(_, _) => false,
        }
    }

    fn is_regular_expr(&self) -> bool {
        matches!(self, Self::Expr(e) if !e.is_fmt)
    }
}

fn collect_eval_items<'a>(obj: &'a ObjectNode, out: &mut Vec<EvalRef<'a>>) {
    for (_, _, _, slot) in &obj.entries {
        match slot {
            FieldSlot::Value(v) => collect_val_eval_items(v, out),
            FieldSlot::NestedObject(nested) => collect_eval_items(nested, out),
        }
    }
}

fn collect_val_eval_items<'a>(val: &'a ValNode, out: &mut Vec<EvalRef<'a>>) {
    match val {
        ValNode::Expr(e) => out.push(EvalRef::Expr(e)),
        ValNode::InterpolatedStr(lit, idx) => out.push(EvalRef::InterpolatedStr(lit, *idx)),
        ValNode::Array(elems) => elems.iter().for_each(|e| collect_val_eval_items(e, out)),
        ValNode::Object(obj) => collect_eval_items(obj, out),
        ValNode::PlainStr(_) => {}
    }
}

fn make_as_ref_str(expr: Vec<TokenTree>, span: Span) -> Vec<TokenTree> {
    let mut out = Vec::new();
    push_segments(&mut out, span, &["core", "convert", "AsRef"]);
    out.extend([
        punct(':', Spacing::Joint, span),
        punct(':', Spacing::Alone, span),
        punct('<', Spacing::Alone, span),
    ]);
    push_segments(&mut out, span, &["core", "primitive", "str"]);
    out.push(punct('>', Spacing::Alone, span));
    push_segments(&mut out, span, &["as_ref"]);
    out.push(group(
        Delimiter::Parenthesis,
        [
            punct('&', Spacing::Alone, span),
            group(Delimiter::Parenthesis, expr, span),
        ],
        span,
    ));
    out
}

fn strip_outer_parens(tokens: &[TokenTree]) -> Vec<TokenTree> {
    if tokens.len() == 1
        && let TokenTree::Group(g) = &tokens[0]
        && g.delimiter() == Delimiter::Parenthesis
    {
        let inner: Vec<TokenTree> = g.stream().into_iter().collect();
        if !inner.is_empty() && split_top_level_commas(&inner).len() == 1 {
            return strip_outer_parens(&inner);
        }
    }
    tokens.to_vec()
}

fn parse_callsite(group: &Group) -> Result<Option<CallsiteTokens>, (Span, String)> {
    let tokens: Vec<TokenTree> = group.stream().into_iter().collect();
    if tokens.is_empty() {
        return Ok(None);
    }
    let parts = split_top_level_commas(&tokens);
    if parts.len() != 2 || parts[0].is_empty() || parts[1].is_empty() {
        return Err((
            group.span(),
            "observe internal macro: invalid callsite metadata".to_owned(),
        ));
    }
    Ok(Some(CallsiteTokens {
        file: parts[0].clone(),
        line: parts[1].clone(),
    }))
}

fn parse_and_insert_field(
    tokens: &[TokenTree],
    root: &mut ObjectNode,
    next_expr_idx: &mut usize,
) -> Result<(), (Span, String)> {
    let eq_pos = find_top_level_eq(tokens).ok_or_else(|| {
        (
            tokens.first().map_or_else(Span::call_site, TokenTree::span),
            "expected 'key = value' field in observe macro".to_owned(),
        )
    })?;
    let val_tokens = &tokens[eq_pos + 1..];
    if val_tokens.is_empty() {
        return Err((
            tokens[eq_pos].span(),
            "expected value expression after '=' in observe macro".to_owned(),
        ));
    }
    let path = parse_key_path(&tokens[..eq_pos])?;
    let val = parse_value(val_tokens, next_expr_idx)?;
    insert_field(root, &path, val, "")
}

fn insert_field(
    obj: &mut ObjectNode,
    path: &[KeySegment],
    val: ValNode,
    prefix: &str,
) -> Result<(), (Span, String)> {
    let seg = &path[0];
    let full_seg = if prefix.is_empty() {
        seg.name.clone()
    } else {
        format!("{prefix}.{}", seg.name)
    };

    if path.len() == 1 {
        if let Some((_, _, _, existing)) = obj.entries.iter().find(|(k, ..)| k == &seg.name) {
            return match (existing, &val) {
                (FieldSlot::NestedObject(_), ValNode::Object(_)) | (FieldSlot::Value(_), _) => {
                    Err((seg.span, format!("duplicate observe field '{full_seg}'")))
                }
                (FieldSlot::NestedObject(_), _) => Err((
                    seg.span,
                    format!(
                        "observe field '{full_seg}' conflicts with nested key under '{full_seg}.*'"
                    ),
                )),
            };
        }
        let slot = match val {
            ValNode::Object(nested) => FieldSlot::NestedObject(nested),
            other => FieldSlot::Value(other),
        };
        obj.entries
            .push((seg.name.clone(), seg.emit.clone(), seg.span, slot));
        return Ok(());
    }

    if let Some((_, _, _, existing)) = obj.entries.iter_mut().find(|(k, ..)| k == &seg.name) {
        match existing {
            FieldSlot::NestedObject(nested) => insert_field(nested, &path[1..], val, &full_seg),
            FieldSlot::Value(_) => {
                let mut full_target = full_seg.clone();
                for s in &path[1..] {
                    full_target.push('.');
                    full_target.push_str(&s.name);
                }
                Err((
                    seg.span,
                    format!(
                        "observe field '{full_target}' conflicts with value field '{full_seg}'"
                    ),
                ))
            }
        }
    } else {
        let mut nested = ObjectNode::default();
        insert_field(&mut nested, &path[1..], val, &full_seg)?;
        obj.entries.push((
            seg.name.clone(),
            seg.emit.clone(),
            seg.span,
            FieldSlot::NestedObject(nested),
        ));
        Ok(())
    }
}

fn parse_key_path(tokens: &[TokenTree]) -> Result<Vec<KeySegment>, (Span, String)> {
    const BAD_KEY: &str =
        "observe field key must be an identifier, dotted identifier path, or string literal";
    let flat = unwrap_none_groups(tokens);
    if flat.is_empty() {
        return Err((
            Span::call_site(),
            "observe field key cannot be empty".to_owned(),
        ));
    }
    if flat.len() == 1
        && let TokenTree::Literal(lit) = &flat[0]
    {
        let decoded = decode_utf8_str_literal(&lit.to_string())
            .ok_or_else(|| (lit.span(), BAD_KEY.to_owned()))?;
        return Ok(vec![KeySegment {
            name: decoded,
            emit: lit.clone(),
            span: lit.span(),
        }]);
    }

    let mut segments = Vec::new();
    let mut expect_ident = true;
    for tt in &flat {
        if expect_ident {
            let TokenTree::Ident(id) = tt else {
                return Err((tt.span(), BAD_KEY.to_owned()));
            };
            let raw = id.to_string();
            let logical = raw.strip_prefix("r#").unwrap_or(&raw).to_owned();
            let mut lit = Literal::string(&logical);
            lit.set_span(id.span());
            segments.push(KeySegment {
                name: logical,
                emit: lit,
                span: id.span(),
            });
            expect_ident = false;
        } else if is_punct(tt, '.', None) {
            expect_ident = true;
        } else {
            return Err((
                tt.span(),
                "expected '.' between nested observe key segments".to_owned(),
            ));
        }
    }
    if expect_ident {
        return Err((
            flat.last().map_or_else(Span::call_site, TokenTree::span),
            "observe key path cannot end with '.'".to_owned(),
        ));
    }
    Ok(segments)
}

fn parse_value(tokens: &[TokenTree], next_expr_idx: &mut usize) -> Result<ValNode, (Span, String)> {
    // Check direct brace-block nested object or direct bracket array literal BEFORE unwrapping
    // `Delimiter::None` so macro-forwarded `$val:expr` block/array expressions stay untouched.
    if tokens.len() == 1 {
        match &tokens[0] {
            TokenTree::Group(g)
                if g.delimiter() == Delimiter::Brace && is_nested_object_block(g) =>
            {
                let inner: Vec<TokenTree> = g.stream().into_iter().collect();
                let mut obj = ObjectNode::default();
                if !inner.is_empty() {
                    let items = split_top_level_commas(&inner);
                    for (idx, item) in items.iter().enumerate() {
                        if item.is_empty() {
                            if idx + 1 == items.len() {
                                break;
                            }
                            return Err((
                                g.span(),
                                "expected 'key = value' entry in nested observe object".to_owned(),
                            ));
                        }
                        parse_and_insert_field(item, &mut obj, next_expr_idx)?;
                    }
                }
                return Ok(ValNode::Object(obj));
            }
            TokenTree::Group(g) if g.delimiter() == Delimiter::Bracket => {
                let inner: Vec<TokenTree> = g.stream().into_iter().collect();
                if !has_top_level_semicolon(&inner) {
                    let mut elems = Vec::new();
                    if !inner.is_empty() {
                        let items = split_top_level_commas(&inner);
                        for (idx, item) in items.iter().enumerate() {
                            if item.is_empty() {
                                if idx + 1 == items.len() {
                                    break;
                                }
                                return Err((
                                    g.span(),
                                    "unexpected empty element in observe array literal".to_owned(),
                                ));
                            }
                            elems.push(parse_value(item, next_expr_idx)?);
                        }
                    }
                    return Ok(ValNode::Array(elems));
                }
            }
            _ => {}
        }
    }

    let unwrapped = unwrap_single_none_group(tokens);
    if unwrapped.len() == 1
        && let TokenTree::Literal(lit) = &unwrapped[0]
    {
        let repr = lit.to_string();
        if is_regular_str_literal(&repr) {
            return Ok(if is_regular_str_with_format_braces(&repr) {
                let source_idx = *next_expr_idx;
                *next_expr_idx += 1;
                ValNode::InterpolatedStr(lit.clone(), source_idx)
            } else {
                ValNode::PlainStr(lit.clone())
            });
        } else if is_raw_utf8_str_literal(&repr) {
            return Ok(ValNode::PlainStr(lit.clone()));
        }
    }

    let source_idx = *next_expr_idx;
    *next_expr_idx += 1;
    let unwrapped_fmt = strip_outer_parens(&unwrapped);
    if is_explicit_format_args(&unwrapped_fmt) {
        return Ok(ValNode::Expr(ExprItem {
            span: first_token_span(&unwrapped_fmt).unwrap_or_else(Span::call_site),
            has_await: contains_await(&unwrapped_fmt),
            is_fmt: true,
            tokens: unwrapped_fmt,
            source_idx,
        }));
    }

    Ok(ValNode::Expr(ExprItem {
        tokens: tokens.to_vec(),
        span: first_token_span(tokens).unwrap_or_else(Span::call_site),
        has_await: contains_await(tokens),
        is_fmt: false,
        source_idx,
    }))
}

fn is_nested_object_block(group: &Group) -> bool {
    let inner: Vec<TokenTree> = group.stream().into_iter().collect();
    if inner.is_empty() {
        return true;
    }
    if has_top_level_semicolon(&inner) {
        return false;
    }
    let Some(eq_pos) = find_top_level_eq(&inner) else {
        return false;
    };
    let key_part = &inner[..eq_pos];
    if let Some(TokenTree::Ident(first)) = key_part.first()
        && matches!(
            first.to_string().as_str(),
            "let"
                | "const"
                | "static"
                | "fn"
                | "struct"
                | "enum"
                | "type"
                | "trait"
                | "impl"
                | "use"
                | "mod"
                | "if"
                | "match"
                | "while"
                | "for"
                | "loop"
                | "return"
                | "break"
                | "continue"
                | "unsafe"
                | "async"
                | "move"
        )
    {
        return false;
    }
    eq_pos > 0 && parse_key_path(key_part).is_ok()
}

fn has_top_level_semicolon(tokens: &[TokenTree]) -> bool {
    tokens.iter().any(|tt| is_punct(tt, ';', None))
}

fn find_top_level_eq(tokens: &[TokenTree]) -> Option<usize> {
    tokens.iter().enumerate().find_map(|(i, tt)| {
        let TokenTree::Punct(p) = tt else {
            return None;
        };
        if p.as_char() != '=' {
            return None;
        }
        let prev_compound = i > 0
            && matches!(
                &tokens[i - 1],
                TokenTree::Punct(prev)
                    if prev.spacing() == Spacing::Joint
                        && matches!(
                            prev.as_char(),
                            '=' | '!' | '<' | '>' | '+' | '-' | '*' | '/' | '%' | '&' | '|' | '^'
                        )
            );
        let next_eq_or_arrow = p.spacing() == Spacing::Joint
            && tokens.get(i + 1).is_some_and(
                |next| matches!(next, TokenTree::Punct(np) if matches!(np.as_char(), '=' | '>')),
            );
        (!prev_compound && !next_eq_or_arrow).then_some(i)
    })
}

fn split_top_level_commas(tokens: &[TokenTree]) -> Vec<Vec<TokenTree>> {
    let (mut parts, mut cur, mut angle_depth, mut i) = (Vec::new(), Vec::new(), 0usize, 0usize);
    while i < tokens.len() {
        if i + 2 < tokens.len()
            && is_punct(&tokens[i], ':', Some(Spacing::Joint))
            && is_punct(&tokens[i + 1], ':', None)
            && is_punct(&tokens[i + 2], '<', None)
        {
            cur.extend_from_slice(&tokens[i..i + 3]);
            angle_depth += 1;
            i += 3;
            continue;
        }
        if angle_depth > 0 {
            if is_punct(&tokens[i], '<', None) {
                angle_depth += 1;
            } else if is_punct(&tokens[i], '>', None)
                && !(i > 0
                    && matches!(
                        &tokens[i - 1],
                        TokenTree::Punct(prev)
                            if prev.spacing() == Spacing::Joint
                                && matches!(prev.as_char(), '-' | '=')
                    ))
            {
                angle_depth -= 1;
            }
            cur.push(tokens[i].clone());
        } else if is_punct(&tokens[i], ',', None) {
            parts.push(cur);
            cur = Vec::new();
        } else {
            cur.push(tokens[i].clone());
        }
        i += 1;
    }
    parts.push(cur);
    parts
}

fn is_punct(tt: &TokenTree, ch: char, spacing: Option<Spacing>) -> bool {
    matches!(tt, TokenTree::Punct(p) if p.as_char() == ch && spacing.is_none_or(|s| p.spacing() == s))
}

fn unwrap_none_groups(tokens: &[TokenTree]) -> Vec<TokenTree> {
    let mut out = Vec::with_capacity(tokens.len());
    for tt in tokens {
        match tt {
            TokenTree::Group(g) if g.delimiter() == Delimiter::None => {
                let inner: Vec<TokenTree> = g.stream().into_iter().collect();
                out.extend(unwrap_none_groups(&inner));
            }
            other => out.push(other.clone()),
        }
    }
    out
}

fn unwrap_single_none_group(tokens: &[TokenTree]) -> Vec<TokenTree> {
    if tokens.len() == 1
        && let TokenTree::Group(g) = &tokens[0]
        && g.delimiter() == Delimiter::None
    {
        let inner: Vec<TokenTree> = g.stream().into_iter().collect();
        return unwrap_single_none_group(&inner);
    }
    tokens.to_vec()
}

fn is_plain_str_tokens(tokens: &[TokenTree]) -> bool {
    let unwrapped = unwrap_single_none_group(tokens);
    unwrapped.len() == 1
        && matches!(
            &unwrapped[0],
            TokenTree::Literal(lit)
                if {
                    let r = lit.to_string();
                    is_regular_str_literal(&r) || is_raw_utf8_str_literal(&r)
                }
        )
}

fn is_explicit_format_args(tokens: &[TokenTree]) -> bool {
    let mut i = 0;
    if i + 1 < tokens.len()
        && is_punct(&tokens[i], ':', Some(Spacing::Joint))
        && is_punct(&tokens[i + 1], ':', None)
    {
        i += 2;
    }
    if i + 2 < tokens.len()
        && matches!(&tokens[i], TokenTree::Ident(id) if matches!(id.to_string().as_str(), "core" | "std"))
        && is_punct(&tokens[i + 1], ':', Some(Spacing::Joint))
        && is_punct(&tokens[i + 2], ':', None)
    {
        i += 3;
    }
    i + 3 == tokens.len()
        && matches!(&tokens[i], TokenTree::Ident(id) if id.to_string() == "format_args")
        && is_punct(&tokens[i + 1], '!', None)
        && matches!(&tokens[i + 2], TokenTree::Group(_))
}

fn contains_await(tokens: &[TokenTree]) -> bool {
    tokens.iter().enumerate().any(|(i, tt)| match tt {
        TokenTree::Punct(p) if p.as_char() == '.' => {
            matches!(tokens.get(i + 1), Some(TokenTree::Ident(id)) if id.to_string() == "await")
        }
        TokenTree::Group(g) => {
            let inner: Vec<TokenTree> = g.stream().into_iter().collect();
            contains_await(&inner)
        }
        _ => false,
    })
}

fn next_group(
    iter: &mut proc_macro::token_stream::IntoIter,
    span: Span,
) -> Result<Group, (Span, String)> {
    match iter.next() {
        Some(TokenTree::Group(g)) => Ok(g),
        other => Err((
            other.map_or(span, |tt| tt.span()),
            "observe internal macro: expected group".to_owned(),
        )),
    }
}

fn is_regular_str_literal(repr: &str) -> bool {
    let b = repr.as_bytes();
    b.len() >= 2 && b[0] == b'"' && b[b.len() - 1] == b'"'
}

fn is_raw_utf8_str_literal(repr: &str) -> bool {
    let b = repr.as_bytes();
    if b.len() < 3 || b[0] != b'r' {
        return false;
    }
    let hashes = b[1..].iter().take_while(|&&c| c == b'#').count();
    b.len() >= hashes * 2 + 3
        && b[1 + hashes] == b'"'
        && b[b.len() - hashes - 1] == b'"'
        && b[b.len() - hashes..].iter().all(|&c| c == b'#')
}

fn decode_utf8_str_literal(repr: &str) -> Option<String> {
    if is_raw_utf8_str_literal(repr) {
        let hashes = repr.as_bytes()[1..]
            .iter()
            .take_while(|&&c| c == b'#')
            .count();
        return Some(repr[2 + hashes..repr.len() - 1 - hashes].to_owned());
    }
    if !is_regular_str_literal(repr) {
        return None;
    }
    let inner = &repr[1..repr.len() - 1];
    let mut out = String::with_capacity(inner.len());
    let mut chars = inner.chars().peekable();
    while let Some(ch) = chars.next() {
        if ch != '\\' {
            out.push(ch);
            continue;
        }
        match chars.next()? {
            'n' => out.push('\n'),
            'r' => out.push('\r'),
            't' => out.push('\t'),
            '\\' => out.push('\\'),
            '\'' => out.push('\''),
            '"' => out.push('"'),
            '0' => out.push('\0'),
            '\r' | '\n' => {
                while matches!(chars.peek(), Some(' ' | '\t' | '\n' | '\r')) {
                    chars.next();
                }
            }
            'x' => {
                let hi = hex_val(chars.next()? as u8)?;
                let lo = hex_val(chars.next()? as u8)?;
                out.push(((hi << 4) | lo) as char);
            }
            'u' => {
                if chars.next() != Some('{') {
                    return None;
                }
                let mut code: u32 = 0;
                for c in chars.by_ref() {
                    if c == '}' {
                        break;
                    }
                    if c != '_' {
                        code = code
                            .checked_mul(16)?
                            .checked_add(u32::from(hex_val(c as u8)?))?;
                    }
                }
                out.push(char::from_u32(code)?);
            }
            other => out.push(other),
        }
    }
    Some(out)
}

fn is_regular_str_with_format_braces(repr: &str) -> bool {
    is_regular_str_literal(repr)
        && decode_utf8_str_literal(repr)
            .is_some_and(|decoded| decoded.bytes().any(|b| b == b'{' || b == b'}'))
}

const fn hex_val(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

fn first_token_span(tokens: &[TokenTree]) -> Option<Span> {
    match tokens.first()? {
        TokenTree::Group(g) if g.delimiter() == Delimiter::None => {
            let inner: Vec<TokenTree> = g.stream().into_iter().collect();
            first_token_span(&inner).or_else(|| Some(g.span()))
        }
        tt => Some(tt.span()),
    }
}

fn expr_ident(idx: usize, span: Span) -> Ident {
    Ident::new(&format!("__observe_v{idx}"), span)
}

fn ident(name: &str, span: Span) -> TokenTree {
    TokenTree::Ident(Ident::new(name, span))
}

fn punct(ch: char, spacing: Spacing, span: Span) -> TokenTree {
    let mut p = Punct::new(ch, spacing);
    p.set_span(span);
    TokenTree::Punct(p)
}

fn group(delim: Delimiter, stream: impl IntoIterator<Item = TokenTree>, span: Span) -> TokenTree {
    let mut g = Group::new(delim, TokenStream::from_iter(stream));
    g.set_span(span);
    TokenTree::Group(g)
}

fn push_segments(out: &mut Vec<TokenTree>, span: Span, segments: &[&str]) {
    for seg in segments {
        out.push(punct(':', Spacing::Joint, span));
        out.push(punct(':', Spacing::Alone, span));
        out.push(ident(seg, span));
    }
}

fn compile_error(span: Span, msg: &str) -> TokenStream {
    let mut out = Vec::with_capacity(8);
    push_segments(&mut out, span, &["core", "compile_error"]);
    out.push(punct('!', Spacing::Alone, span));
    let mut lit = Literal::string(msg);
    lit.set_span(span);
    out.push(group(
        Delimiter::Parenthesis,
        [TokenTree::Literal(lit)],
        span,
    ));
    TokenStream::from_iter(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_regular_str_brace_detection_and_literal_decoding() {
        assert!(!is_regular_str_with_format_braces(r#""plain""#));
        assert!(!is_regular_str_with_format_braces(r#""""#));
        assert!(!is_regular_str_with_format_braces(r#""quote \" and \\""#));
        assert!(!is_regular_str_with_format_braces(r#""emoji \u{1F600}""#));
        assert!(!is_regular_str_with_format_braces(r#"r"{raw}""#));
        assert!(!is_regular_str_with_format_braces(r##"r#"{"json":1}"#"##));
        assert!(!is_regular_str_with_format_braces(r#"b"{bytes}""#));
        assert!(!is_regular_str_with_format_braces(r#"c"{cstr}""#));
        assert!(!is_regular_str_with_format_braces("'{'"));
        assert!(!is_regular_str_with_format_braces("42"));

        assert!(is_regular_str_with_format_braces(r#""{err}""#));
        assert!(is_regular_str_with_format_braces(r#""{{escaped}}""#));
        assert!(is_regular_str_with_format_braces(r#""trailing }""#));
        assert!(is_regular_str_with_format_braces(r#""backslash \\{err}""#));
        assert!(is_regular_str_with_format_braces("\"cont \\\n  {err}\""));
        assert!(is_regular_str_with_format_braces(r#""\x7berr\x7d""#));
        assert!(is_regular_str_with_format_braces(r#""\u{00_7b}err\u{7D}""#));

        assert!(is_raw_utf8_str_literal(r#"r"raw""#));
        assert!(is_raw_utf8_str_literal(r##"r#"{"json":1}"#"##));
        assert!(!is_raw_utf8_str_literal(r#"br"bytes""#));
        assert!(!is_raw_utf8_str_literal(r#"cr"cstr""#));
        assert!(!is_raw_utf8_str_literal(r#""plain""#));

        assert_eq!(
            decode_utf8_str_literal(r#""callsite""#).as_deref(),
            Some("callsite")
        );
        assert_eq!(
            decode_utf8_str_literal(r#""dotted.key""#).as_deref(),
            Some("dotted.key")
        );
        assert_eq!(
            decode_utf8_str_literal(r#""a\nb\x7b\u{1F600}""#).as_deref(),
            Some("a\nb{😀")
        );
        assert_eq!(
            decode_utf8_str_literal(r##"r#"raw\nkey"#"##).as_deref(),
            Some(r"raw\nkey")
        );
        assert_eq!(decode_utf8_str_literal(r#"b"bytes""#), None);
        assert_eq!(decode_utf8_str_literal("42"), None);
    }
}
