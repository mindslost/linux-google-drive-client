use std::collections::HashMap;

use serde::Serialize;

/// Maps Google Workspace native MIME types to their virtual stub extensions (Spec §3.3 & §7.4).
pub fn workspace_stub_extension(mime_type: &str) -> Option<&'static str> {
    match mime_type {
        "application/vnd.google-apps.document" => Some("gdoc"),
        "application/vnd.google-apps.spreadsheet" => Some("gsheet"),
        "application/vnd.google-apps.presentation" => Some("gslides"),
        "application/vnd.google-apps.drawing" => Some("gdraw"),
        "application/vnd.google-apps.form" => Some("gform"),
        _ => None,
    }
}

pub fn default_workspace_url(mime_type: &str, doc_id: &str) -> String {
    match mime_type {
        "application/vnd.google-apps.document" => {
            format!("https://docs.google.com/document/d/{doc_id}/edit")
        }
        "application/vnd.google-apps.spreadsheet" => {
            format!("https://docs.google.com/spreadsheets/d/{doc_id}/edit")
        }
        "application/vnd.google-apps.presentation" => {
            format!("https://docs.google.com/presentation/d/{doc_id}/edit")
        }
        "application/vnd.google-apps.drawing" => {
            format!("https://docs.google.com/drawings/d/{doc_id}/edit")
        }
        "application/vnd.google-apps.form" => {
            format!("https://docs.google.com/forms/d/{doc_id}/edit")
        }
        _ => format!("https://drive.google.com/file/d/{doc_id}/view"),
    }
}

#[derive(Debug, Serialize)]
struct StubPayload<'a> {
    doc_id: &'a str,
    email: &'a str,
    resource_key: &'a str,
    url: &'a str,
}

/// Synthesizes Drive-for-Desktop-compatible `.gdoc`/`.gsheet`/`.gslides` JSON bytes (Spec §7.4).
pub fn render_workspace_stub(
    doc_id: &str,
    email: &str,
    resource_key: Option<&str>,
    mime_type: &str,
    web_view_link: Option<&str>,
) -> Vec<u8> {
    let fallback_url;
    let url = match web_view_link.filter(|u| !u.is_empty()) {
        Some(u) => u,
        None => {
            fallback_url = default_workspace_url(mime_type, doc_id);
            fallback_url.as_str()
        }
    };
    let payload = StubPayload {
        doc_id,
        email,
        resource_key: resource_key.unwrap_or(""),
        url,
    };
    let mut out = serde_json::to_vec_pretty(&payload).expect("serialize stub JSON");
    out.push(b'\n');
    out
}

/// Translates raw Google Drive names into POSIX-safe path components (Spec §3.3).
///
/// - `/` -> `∕` (U+2215 DIVISION SLASH)
/// - NUL (`\0`) stripped
/// - `.` -> `._`, `..` -> `.._`
/// - Appends virtual stub extension (`.gdoc`, etc.) when applicable and not already present.
pub fn sanitize_posix_name(raw_name: &str, mime_type: &str) -> String {
    let mut clean: String = raw_name
        .chars()
        .filter(|&c| c != '\0')
        .map(|c| if c == '/' { '\u{2215}' } else { c })
        .collect();

    if clean.is_empty() {
        clean.push_str("Untitled");
    } else if clean == "." {
        clean = "._".to_string();
    } else if clean == ".." {
        clean = ".._".to_string();
    }

    if let Some(ext) = workspace_stub_extension(mime_type) {
        let suffix = format!(".{ext}");
        if !clean.to_ascii_lowercase().ends_with(&suffix) {
            clean.push_str(&suffix);
        }
    }

    clean
}

/// Inserts a short deterministic disambiguator suffix before the file extension:
/// `Budget.xlsx` + `a8f3c1...` -> `Budget (a8f3c1).xlsx` (or `Budget (a8f3c1-2).xlsx` when `attempt > 1`).
pub fn append_disambiguator(
    posix_name: &str,
    file_id: &str,
    is_folder: bool,
    attempt: Option<usize>,
) -> String {
    let short_id: String = file_id
        .chars()
        .filter(|c| c.is_ascii_alphanumeric())
        .take(6)
        .collect();
    let base_tag = if short_id.is_empty() { "dup" } else { &short_id };
    let tag = match attempt {
        Some(n) if n > 1 => format!("{base_tag}-{n}"),
        _ => base_tag.to_string(),
    };

    if !is_folder {
        if let Some(dot) = posix_name.rfind('.') {
            if dot > 0 {
                let (stem, ext) = posix_name.split_at(dot);
                return format!("{stem} ({tag}){ext}");
            }
        }
    }
    format!("{posix_name} ({tag})")
}

#[derive(Debug, Clone)]
pub struct SiblingNameInput {
    pub file_id: String,
    pub created_time: String,
    pub remote_name: String,
    pub mime_type: String,
    pub is_folder: bool,
}

/// Deterministically resolves duplicate sibling filenames inside a single folder (Spec §3.3).
/// Items are ordered by `(created_time ASC, file_id ASC)`; the earliest item claims the clean name.
pub fn resolve_sibling_names(mut items: Vec<SiblingNameInput>) -> HashMap<String, String> {
    items.sort_by(|a, b| {
        a.created_time
            .cmp(&b.created_time)
            .then_with(|| a.file_id.cmp(&b.file_id))
    });

    let mut claimed: HashMap<String, usize> = HashMap::with_capacity(items.len());
    let mut resolved: HashMap<String, String> = HashMap::with_capacity(items.len());

    for item in items {
        let base = sanitize_posix_name(&item.remote_name, &item.mime_type);
        let mut candidate = if !claimed.contains_key(&base) {
            base.clone()
        } else {
            append_disambiguator(&base, &item.file_id, item.is_folder, None)
        };

        // Guard against extreme edge cases where two IDs share the same 6-char prefix
        let mut counter = 2usize;
        while claimed.contains_key(&candidate) {
            candidate = append_disambiguator(&base, &item.file_id, item.is_folder, Some(counter));
            counter += 1;
        }

        claimed.insert(candidate.clone(), 1);
        resolved.insert(item.file_id, candidate);
    }

    resolved
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sanitizes_illegal_posix_chars_and_workspace_extensions() {
        assert_eq!(
            sanitize_posix_name("Q4/2026 Budget", "application/vnd.google-apps.spreadsheet"),
            "Q4\u{2215}2026 Budget.gsheet"
        );
        assert_eq!(sanitize_posix_name(".", "text/plain"), "._");
        assert_eq!(sanitize_posix_name("..", "text/plain"), ".._");
        assert_eq!(
            sanitize_posix_name("Spec.gdoc", "application/vnd.google-apps.document"),
            "Spec.gdoc"
        );
    }

    #[test]
    fn disambiguates_duplicate_siblings_deterministically() {
        let names = resolve_sibling_names(vec![
            SiblingNameInput {
                file_id: "b9c8d7e6f5".into(),
                created_time: "2026-02-01T00:00:00Z".into(),
                remote_name: "Budget.xlsx".into(),
                mime_type: "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet".into(),
                is_folder: false,
            },
            SiblingNameInput {
                file_id: "a8f3c10000".into(),
                created_time: "2026-01-01T00:00:00Z".into(),
                remote_name: "Budget.xlsx".into(),
                mime_type: "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet".into(),
                is_folder: false,
            },
        ]);

        assert_eq!(names["a8f3c10000"], "Budget.xlsx");
        assert_eq!(names["b9c8d7e6f5"], "Budget (b9c8d7).xlsx");
    }

    #[test]
    fn disambiguates_long_ids_sharing_six_char_prefix_without_looping() {
        let names = resolve_sibling_names(vec![
            SiblingNameInput {
                file_id: "1BxiMVs0XRA5nFMdKvBdBZjgmUUqptlbs74OgvE2upms".into(),
                created_time: "2026-01-01T00:00:00Z".into(),
                remote_name: "Budget.xlsx".into(),
                mime_type: "application/octet-stream".into(),
                is_folder: false,
            },
            SiblingNameInput {
                file_id: "1BxiMVs999999999999999999999999999999999999".into(),
                created_time: "2026-02-01T00:00:00Z".into(),
                remote_name: "Budget.xlsx".into(),
                mime_type: "application/octet-stream".into(),
                is_folder: false,
            },
            SiblingNameInput {
                file_id: "1BxiMVaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".into(),
                created_time: "2026-03-01T00:00:00Z".into(),
                remote_name: "Budget.xlsx".into(),
                mime_type: "application/octet-stream".into(),
                is_folder: false,
            },
        ]);

        assert_eq!(names["1BxiMVs0XRA5nFMdKvBdBZjgmUUqptlbs74OgvE2upms"], "Budget.xlsx");
        assert_eq!(names["1BxiMVs999999999999999999999999999999999999"], "Budget (1BxiMV).xlsx");
        assert_eq!(names["1BxiMVaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"], "Budget (1BxiMV-2).xlsx");
    }

    #[test]
    fn renders_drive_for_desktop_compatible_stub_json() {
        let bytes = render_workspace_stub(
            "1BxiMVs0XRA5nFMdKvBdBZjgmUUqptlbs74OgvE2upms",
            "user@example.com",
            None,
            "application/vnd.google-apps.document",
            None,
        );
        let parsed: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(parsed["doc_id"], "1BxiMVs0XRA5nFMdKvBdBZjgmUUqptlbs74OgvE2upms");
        assert_eq!(parsed["email"], "user@example.com");
        assert_eq!(
            parsed["url"],
            "https://docs.google.com/document/d/1BxiMVs0XRA5nFMdKvBdBZjgmUUqptlbs74OgvE2upms/edit"
        );
    }
}
