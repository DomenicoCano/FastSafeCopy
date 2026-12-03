use serde::{Deserialize, Serialize};
use std::collections::HashSet;
use std::path::Path;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum MediaCategory {
    Photo,
    Video,
    Screenshot,
    ScreenRecording,
    Other,
}

impl MediaCategory {
    pub fn label_ru(&self) -> &'static str {
        match self {
            MediaCategory::Photo => "📷 Фото",
            MediaCategory::Video => "🎬 Видео",
            MediaCategory::Screenshot => "📱 Скриншоты",
            MediaCategory::ScreenRecording => "🎥 Записи экрана",
            MediaCategory::Other => "📄 Прочее",
        }
    }

    pub fn folder_ru(&self) -> &'static str {
        match self {
            MediaCategory::Photo => "Фото",
            MediaCategory::Video => "Видео",
            MediaCategory::Screenshot => "Скриншоты",
            MediaCategory::ScreenRecording => "Записи экрана",
            MediaCategory::Other => "Прочее",
        }
    }

    pub fn icon(&self) -> &'static str {
        match self {
            MediaCategory::Photo => "📷",
            MediaCategory::Video => "🎬",
            MediaCategory::Screenshot => "📱",
            MediaCategory::ScreenRecording => "🎥",
            MediaCategory::Other => "📄",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
pub enum CategoryFilter {
    #[default]
    All,
    Only(MediaCategory),
}

impl CategoryFilter {
    pub fn matches(&self, cat: MediaCategory) -> bool {
        match self {
            CategoryFilter::All => true,
            CategoryFilter::Only(expected) => *expected == cat,
        }
    }
}

fn is_image_ext(ext: &str) -> bool {
    matches!(
        ext,
        "jpg"
            | "jpeg"
            | "png"
            | "webp"
            | "heic"
            | "heif"
            | "dng"
            | "raw"
            | "cr2"
            | "nef"
            | "arw"
            | "orf"
            | "rw2"
            | "avif"
            | "bmp"
            | "gif"
    )
}

fn is_video_ext(ext: &str) -> bool {
    matches!(
        ext,
        "mp4" | "mov" | "mkv" | "avi" | "3gp" | "m4v" | "webm" | "mts" | "ts" | "flv"
    )
}

/// Classify a file into Photo, Video, Screenshot, ScreenRecording, or Other
/// using its parent directory path segments, filename pattern, and extension.
pub fn classify_path(path_hint: &str, file_name: &str) -> MediaCategory {
    let fname_low = file_name.to_ascii_lowercase();
    let fname_ru = file_name.to_lowercase();

    let ext = Path::new(&fname_low)
        .extension()
        .and_then(|e| e.to_str())
        .unwrap_or("");

    let norm_path = path_hint.replace('\\', "/").to_lowercase();
    let dir_part = if let Some((parent, _)) = norm_path.rsplit_once('/') {
        parent
    } else {
        norm_path.as_str()
    };

    if is_image_ext(ext) {
        let dir_is_screenshot = dir_part.split('/').any(|seg| {
            seg == "screenshots"
                || seg == "screenshot"
                || seg == "screen_shots"
                || seg == "screen shots"
                || seg == "скриншоты"
                || seg == "скриншот"
                || seg == "снимки экрана"
                || seg == "снимки_экрана"
        });

        let name_is_screenshot = fname_ru.contains("screenshot")
            || fname_ru.contains("screen_shot")
            || fname_ru.contains("скриншот")
            || fname_ru.contains("снимок экрана")
            || fname_ru.contains("снимок_экрана")
            || fname_ru.contains("capture_")
            || fname_ru.contains("sharex")
            || fname_ru.contains("lightshot")
            || fname_ru.starts_with("scr_")
            || fname_ru.starts_with("screen_");

        if dir_is_screenshot || name_is_screenshot {
            MediaCategory::Screenshot
        } else {
            MediaCategory::Photo
        }
    } else if is_video_ext(ext) {
        let dir_is_rec = dir_part.split('/').any(|seg| {
            seg == "screenrecorder"
                || seg == "screen_recorder"
                || seg == "screenrecording"
                || seg == "screen_recording"
                || seg == "screenrecordings"
                || seg == "записи экрана"
                || seg == "записи_экрана"
        });

        let name_is_rec = fname_ru.contains("screenrecorder")
            || fname_ru.contains("screen_recorder")
            || fname_ru.contains("screen_recording")
            || fname_ru.contains("screen-recording")
            || fname_ru.contains("srecord")
            || fname_ru.contains("vid_screen")
            || fname_ru.contains("запись экрана")
            || fname_ru.contains("запись_экрана")
            || fname_ru.contains("xrecorder")
            || fname_ru.contains("az_recorder")
            || fname_ru.contains("mobizen")
            || fname_ru.contains("bandicam");

        if dir_is_rec || name_is_rec {
            MediaCategory::ScreenRecording
        } else {
            MediaCategory::Video
        }
    } else {
        MediaCategory::Other
    }
}

/// Build a flat category destination relative path (`<CategoryFolder>/<file_name>`)
/// while preventing same-batch filename collisions when flattening nested directories.
pub fn resolve_split_rel_path(
    cat: MediaCategory,
    file_name: &str,
    claimed: &mut HashSet<String>,
) -> String {
    let clean_name: String = file_name
        .chars()
        .map(|c| {
            if matches!(c, '<' | '>' | ':' | '"' | '/' | '\\' | '|' | '?' | '*') {
                '_'
            } else {
                c
            }
        })
        .collect();
    let clean_name = if clean_name.is_empty() {
        "file.bin".to_string()
    } else {
        clean_name
    };

    let folder = cat.folder_ru();
    let candidate = format!("{folder}/{clean_name}");
    if claimed.insert(candidate.to_lowercase()) {
        return candidate;
    }

    let p = Path::new(&clean_name);
    let stem = p.file_stem().and_then(|s| s.to_str()).unwrap_or("file");
    let ext = p.extension().and_then(|e| e.to_str());
    for idx in 1..100_000 {
        let next_name = match ext {
            Some(e) if !e.is_empty() => format!("{stem} ({idx}).{e}"),
            _ => format!("{stem} ({idx})"),
        };
        let next_rel = format!("{folder}/{next_name}");
        if claimed.insert(next_rel.to_lowercase()) {
            return next_rel;
        }
    }
    candidate
}
