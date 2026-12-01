//! Finds the strategies. Each folder of `src/strategy` or `src/strategy/examples` with a `mod.rs`
//! is a strategy, named by its folder. The committed strategies are the examples; a private one sits
//! in `src/strategy`.
//!
//! The script writes `strategies.rs` to `OUT_DIR`, and `strategy/mod.rs` includes it. The file
//! holds a module per strategy and `StrategyName`. Each module hands its strategy to a
//! `strategy::Visitor` through the folder's `visit`. No file names a strategy, so a folder kept out
//! of the repository builds where it exists.

use std::{
    env,
    fmt::Write as _,
    fs,
    path::{Path, PathBuf},
};

fn main() {
    let root =
        Path::new(&env::var("CARGO_MANIFEST_DIR").expect("set by Cargo")).join("src/strategy");
    println!("cargo:rerun-if-changed={}", root.display());
    let strategies = strategies(&[root.clone(), root.join("examples")]);
    let out = Path::new(&env::var("OUT_DIR").expect("set by Cargo")).join("strategies.rs");
    fs::write(&out, source(&strategies))
        .unwrap_or_else(|e| panic!("writing {}: {e}", out.display()));
}

struct Found {
    name: String,
    module: PathBuf,
}

/// Returns the strategies under `roots`, by name.
///
/// A folder without a `mod.rs` belongs to a module (`orders/` beside `orders.rs`), or holds
/// strategies (`examples/`).
///
/// # Panics
///
/// Panics if a root cannot be read, if a strategy's folder name is not a lowercase identifier, or if
/// two roots hold a strategy of the same name.
fn strategies(roots: &[PathBuf]) -> Vec<Found> {
    let mut found: Vec<Found> = roots
        .iter()
        .flat_map(|root| {
            fs::read_dir(root).unwrap_or_else(|e| panic!("reading {}: {e}", root.display()))
        })
        .map(|entry| entry.expect("a readable entry").path())
        .filter(|dir| dir.join("mod.rs").is_file())
        .map(|dir| {
            let name = dir
                .file_name()
                .and_then(|name| name.to_str())
                .filter(|name| is_lowercase_identifier(name))
                .unwrap_or_else(|| {
                    panic!(
                        "the strategy folder {} must be named by a lowercase identifier \
                         ([a-z][a-z0-9_]*): it names its module and its command-line name",
                        dir.display()
                    )
                })
                .to_owned();
            Found {
                name,
                module: dir.join("mod.rs"),
            }
        })
        .collect();
    found.sort_by(|a, b| a.name.cmp(&b.name));
    if let Some(pair) = found.windows(2).find(|pair| pair[0].name == pair[1].name) {
        panic!(
            "two strategies are named {}, {} and {}: a strategy's folder name is its module and its \
             command-line name, so rename one",
            pair[0].name,
            pair[0].module.display(),
            pair[1].module.display()
        );
    }
    found
}

fn is_lowercase_identifier(name: &str) -> bool {
    let mut chars = name.chars();
    chars.next().is_some_and(|c| c.is_ascii_lowercase())
        && chars.all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_')
}

fn variant(name: &str) -> String {
    name.split('_')
        .flat_map(|word| {
            let mut chars = word.chars();
            chars
                .next()
                .map(|first| first.to_ascii_uppercase())
                .into_iter()
                .chain(chars)
        })
        .collect()
}

fn source(strategies: &[Found]) -> String {
    let mut src = String::new();

    for found in strategies {
        let path = found.module.to_str().expect("a UTF-8 path");
        writeln!(src, "#[path = {path:?}]\npub mod {};", found.name).unwrap();
    }
    src.push_str(
        "\n/// The strategies, by command-line name: each folder of `src/strategy` \
         or `src/strategy/examples` holding a `mod.rs`, by its folder's name.\n\
         #[derive(Debug, Clone, Copy, PartialEq, Eq, clap::ValueEnum)]\n\
         pub enum StrategyName {\n",
    );

    for found in strategies {
        writeln!(
            src,
            "    #[value(name = {:?})]\n    {},",
            found.name,
            variant(&found.name)
        )
        .unwrap();
    }
    src.push_str(
        "}\n\nimpl StrategyName {\n    \
         /// Hands the strategy to `visitor`, as its folder's `visit` does.\n    \
         pub fn visit<V: Visitor>(self, visitor: V) -> V::Output {\n        \
         match self {\n",
    );

    for found in strategies {
        writeln!(
            src,
            "            Self::{} => {}::visit(visitor),",
            variant(&found.name),
            found.name
        )
        .unwrap();
    }
    src.push_str("        }\n    }\n}\n");
    src
}
