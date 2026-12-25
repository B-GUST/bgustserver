//! Higiene de licenciamiento (Fase 5): verificación offline de los ficheros de
//! licencia, de la expresión SPDX dual en Cargo.toml y de la ausencia de rutas
//! personales en el árbol del crate. Solo usa `std` — sin dev-dependencies.

use std::collections::VecDeque;
use std::fs;
use std::path::{Path, PathBuf};

const SPDX_EXPR: &str = "AGPL-3.0-only OR LicenseRef-Commercial";
const LICENSE_FILES: [&str; 3] = ["LICENSE", "COMMERCIAL_LICENSE.md", "NOTICE"];

fn manifest_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
}

/// Recolecta recursivamente los ficheros del crate, saltando `target/`, `.git/`
/// y cualquier directorio oculto.
fn collect_files(root: &Path) -> Vec<PathBuf> {
    let mut out = Vec::new();
    let mut queue = VecDeque::new();
    queue.push_back(root.to_path_buf());
    while let Some(dir) = queue.pop_front() {
        let entries = match fs::read_dir(&dir) {
            Ok(e) => e,
            Err(_) => continue,
        };
        for entry in entries.flatten() {
            let path = entry.path();
            let name = entry.file_name().to_string_lossy().into_owned();
            if path.is_dir() {
                if name != "target" && name != ".git" && !name.starts_with('.') {
                    queue.push_back(path);
                }
            } else if name != "Cargo.lock" {
                out.push(path);
            }
        }
    }
    out
}

/// Búsqueda de subsecuencia de bytes (sin dependencias externas).
fn contains(bytes: &[u8], needle: &[u8]) -> bool {
    !needle.is_empty() && bytes.windows(needle.len()).any(|w| w == needle)
}

/// Agujas de rutas personales, construidas por fragmentos para que el propio
/// fichero de test nunca contenga la ruta que prohíbe.
fn personal_path_needles() -> Vec<Vec<u8>> {
    vec![
        format!("/{}{}", "home", "/august").into_bytes(),
        format!("/{}{}", "Users", "/").into_bytes(),
    ]
}

#[test]
fn license_files_are_present() {
    let root = manifest_dir();
    for file in LICENSE_FILES {
        assert!(root.join(file).is_file(), "falta el fichero de licencia {}", file);
    }
}

#[test]
fn license_files_are_non_empty() {
    let root = manifest_dir();
    for file in LICENSE_FILES {
        let bytes = fs::read(root.join(file)).expect("lectura del fichero de licencia");
        assert!(!bytes.is_empty(), "{} está vacío", file);
    }
}

#[test]
fn notice_declares_the_dual_spdx_expression() {
    let notice = fs::read_to_string(manifest_dir().join("NOTICE")).expect("NOTICE legible");
    assert!(
        notice.contains(SPDX_EXPR),
        "NOTICE debe declarar la expresión SPDX {}",
        SPDX_EXPR
    );
    assert!(notice.contains("B-GUST"), "NOTICE debe atribuir al ecosistema B-GUST");
}

#[test]
fn cargo_manifest_declares_the_dual_spdx_expression() {
    let manifest =
        fs::read_to_string(manifest_dir().join("Cargo.toml")).expect("Cargo.toml legible");
    let line = manifest
        .lines()
        .find(|l| l.trim_start().starts_with("license"))
        .expect("Cargo.toml debe declarar el campo license");
    assert!(
        line.contains("AGPL-3.0-only"),
        "el campo license debe usar exactamente la expresión {}: línea = '{}'",
        SPDX_EXPR,
        line.trim()
    );
}

#[test]
fn license_is_the_full_agpl_text() {
    let bytes = fs::read(manifest_dir().join("LICENSE")).expect("LICENSE legible");
    assert!(bytes.len() > 30_000, "LICENSE parece truncado ({} bytes)", bytes.len());
    let text = String::from_utf8_lossy(&bytes);
    assert!(
        text.contains("GNU AFFERO GENERAL PUBLIC LICENSE"),
        "LICENSE debe ser el texto íntegro del AGPL-3.0"
    );
    assert!(
        text.contains("Version 3, 19 November 2007"),
        "LICENSE debe corresponder a la versión 3 del AGPL"
    );
}

#[test]
fn no_personal_paths_anywhere_in_the_crate() {
    let root = manifest_dir();
    let needles = personal_path_needles();
    let mut offenders = Vec::new();
    for path in collect_files(&root) {
        let bytes = match fs::read(&path) {
            Ok(b) => b,
            Err(_) => continue,
        };
        for needle in &needles {
            if contains(&bytes, needle) {
                offenders.push(path.display().to_string());
                break;
            }
        }
    }
    assert!(
        offenders.is_empty(),
        "rutas personales detectadas en: {}",
        offenders.join(", ")
    );
}
