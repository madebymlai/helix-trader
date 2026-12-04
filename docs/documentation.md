# Documentation

Standards for Helix Trader's prose documentation (READMEs and guides) and code documentation (comments, doc comments, and Rustdoc), adapted from NautilusTrader's developer guides (`docs/developer_guide/{docs,markdown_style,coding_standards,rust}.md` in `nautilus_trader`). Test doc comments also follow [testing](testing.md#test-style).

## READMEs and guides

### Ownership and single source of truth

- **Document what cannot be looked up**: Keep current workflows, hard constraints, refusal conditions, verification limits, and non-obvious rationale in the owning module's README. Link to `--help`, `Cargo.toml`, config files, or Rust doc comments for discoverable details instead of copying them.
- **One authoritative home**: State each rule or constraint in one owning README and link to it elsewhere with a short pointer saying what the target covers. Never duplicate paragraphs across sibling READMEs.
- **Keep transient notes out of READMEs**: Put audit findings, probe measurements, and work-in-progress notes in issues rather than READMEs.

### Preventing PR bloat

- **Replace, do not append**: When a PR changes behavior, edit or replace the existing explanation in place instead of appending a new bullet or caveat paragraph.
- **Prune sediment in the same PR**: Delete obsolete caveats, superseded rules, and retired workaround notes whenever the underlying code changes.
- **Keep the root README timeless**: Describe enduring capabilities and link to module and venue guides for specific lists (learners, counts, venue quirks) that change frequently.

### Voice and structure

- **Plain, direct prose**: Write active-voice American English in the present indicative mood ("Startup validates...", "`fill-catalog` fetches..."). Keep sentences short, avoid filler words ("basically", "simply", "just"), and prefer positive phrasing (state what to do and what happens rather than stacking negations).
- **Scannable layout**: Open each README with 1-3 sentences stating what the module owns and linking related guides. Co-locate a concept's definition, rules, and caveats under one heading. Use bullet lists with bold lead-ins (`- **Topic**: ...`) for parallel rules, GFM tables for comparisons or mappings, and numbered lists only for ordered sequences.
- **Markdown conventions**: Use ATX headings (`#` title case, `##` and below sentence case, H4 max), fenced code blocks with language tags, relative internal links, and pure ASCII punctuation (no typographic dashes, curly quotes, or Unicode math symbols). Follow `.markdownlint.jsonc`; `check-markdown-tables` handles table padding.
- **Crate READMEs**: Every workspace crate under `crates/` lists all non-default `[features]` keys once, alphabetically, under `## Feature flags`.

## Comments

1. Leave one blank line above a comment block so it stands apart from the code above it.
2. Write in sentence case: capitalize the first letter and keep the rest lowercase, except proper nouns and acronyms.
3. Leave one space after a period, not two.
4. End a single-line `//` comment without a period, unless it ends with a URL or inline Markdown link that requires punctuation.
5. Join sentences of a multi-line `//` comment with commas rather than a period per line, and end the last line with a period.
6. Keep comments concise, explaining only what is non-obvious.
7. Leave out emoji.

Do not divide a module with box-style banner or separator comments (`// =====`). Express structure with modules and `impl` blocks.

## Doc comments

### Coverage and tone

- Add doc comments to public items. Document private behavior with a normal comment only when non-obvious context prevents a likely misreading.
- Add module documentation (`//!`) to public modules and modules with a non-obvious contract; omit boilerplate on private leaf modules.
- Write in the indicative mood ("Returns the account ID", not "Return the account ID").
- End every doc comment (`///` or `//!`) with a period, including single-line comments, public fields, and enum variants.
- Match the density of neighboring items without filler comments.
- Document important context for private fields on the owning type rather than field by field.

Document a public function whenever its contract is not obvious from its name and signature: fallible conditions, panic conditions, safety obligations, and non-obvious input semantics.

### Rustdoc sections

Title sections in Title Case: `# Examples`, `# Errors`, `# Panics`, `# Safety`, `# Notes`, `# Thread Safety`, or `# Feature Flags`.

Start `# Errors` with `Returns an error if` (or ``Returns `None` if`` for `Option`), and `# Panics` with `Panics if`. Describe failure conditions without repeating concrete signature types, keeping distinctions that affect caller behavior (such as retryable vs. permanent failures).

Single condition (one sentence ending with a period):

```rust
/// # Errors
///
/// Returns an error if the currency conversion fails.
```

Multiple conditions (lead-in with a colon, capitalized bullets ending with periods):

```rust
/// # Panics
///
/// Panics if:
/// - The quantity is zero.
/// - The quantity exceeds the supported range.
```

Write `# Errors` only on functions returning `Result` or `Option`, and `# Panics` only on functions that can panic (omit the section rather than stating it does not panic). Place `// panics-doc-ok` immediately above the doc block of a `Result`-returning function whose documented panic comes from a callee, and `// errors-doc-ok` only for an error contract the signature check cannot recognize. Markers exempt only signature checks, not wording or punctuation.

### Doc examples

Annotate every doc example fence. See [testing](testing.md#running-tests) for running doc tests.

| Fence         | Behavior                  | Use for                                                |
| ------------- | ------------------------- | ------------------------------------------------------ |
| `rust`        | Compiled and run.         | Self-contained examples with no external dependencies. |
| `rust,no_run` | Compiled, not run.        | Examples needing a catalog, network, or venue.         |
| `ignore`      | Neither compiled nor run. | Pseudocode. State why it cannot compile.               |

## Workarounds

A workaround (admitted only once agreed; see [architecture](architecture.md)) is marked where it lives, in its code comment or README paragraph. Open the sentence with `Temporary`, state what Nautilus lacks and what Helix does instead, and cite the retiring issue (`nautilus_trader#N` when tracked upstream, else `helix-trader#N`):

```rust
// Temporary: the leverage, which the adapter does not read, through
// OKX's bare API, until Nautilus' OKX client reads it: helix-trader#21.
```

Code in `src/` constructing a `nautilus_network` HTTP or WebSocket client directly bypasses an adapter and counts as a workaround; place its citation within the five lines above the call. Run `.pre-commit-hooks/check_workarounds.py --open` to find workarounds whose cited issues are closed and ready to retire.

## Wording

- Avoid ", got" in error messages: use ", was" for type mismatches, ", received" for input validation, or ", found" for lookups.
- Spell "hardcoded" as one word.
- Name caught errors `e` (`Err(e)` and `|e|`, not `err` or `error`).

## Checks

Pre-commit hooks enforce the mechanical subset of this standard; code review checks the rest.

| Hook                                                                     | Checks                                                                                                                                                                  |
| ------------------------------------------------------------------------ | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `markdownlint`, `check-markdown-tables`                                  | Markdown syntax, heading hierarchy, list/fence spacing, and aligned GFM table padding                                                                                   |
| `check-links-offline`                                                    | Relative internal Markdown links and `#fragment` anchors via `lychee`                                                                                                   |
| `check-docs-conventions`                                                 | `# Errors`/`# Panics` lead-ins, bullet periods, signature matching, and crate `## Feature flags` lists                                                                  |
| `check-nautilus-conventions`                                             | Box-style banner comments and ", got"                                                                                                                                   |
| `typos`                                                                  | Misspellings                                                                                                                                                            |
| `check-unicode-typography`, `check-non-latin-text`, `check-hidden-chars` | Typographic dashes/quotes, non-Latin text, and hidden control characters                                                                                                |
| `check-workarounds`                                                      | Workaround markers (`Temporary`, "workaround", "hack", "until ... is fixed") and direct `nautilus_network` clients cite a `nautilus_trader#N` or `helix-trader#N` issue |
| `cargo-doc`                                                              | Broken intra-doc links in Rustdoc                                                                                                                                       |
