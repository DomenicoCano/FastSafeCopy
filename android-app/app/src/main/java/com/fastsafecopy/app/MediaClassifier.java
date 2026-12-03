package com.fastsafecopy.app;

import java.io.File;
import java.util.Arrays;
import java.util.HashSet;
import java.util.Locale;
import java.util.Set;

public final class MediaClassifier {
    public enum Category {
        PHOTO,
        VIDEO,
        SCREENSHOT,
        SCREEN_RECORDING,
        OTHER
    }

    public enum Filter {
        ALL,
        PHOTO,
        VIDEO,
        SCREENSHOT,
        SCREEN_RECORDING;

        public boolean matches(Category cat) {
            switch (this) {
                case PHOTO: return cat == Category.PHOTO;
                case VIDEO: return cat == Category.VIDEO;
                case SCREENSHOT: return cat == Category.SCREENSHOT;
                case SCREEN_RECORDING: return cat == Category.SCREEN_RECORDING;
                default: return true;
            }
        }
    }

    private static final Set<String> IMAGE_EXTS = new HashSet<>(Arrays.asList(
            "jpg", "jpeg", "png", "webp", "heic", "heif", "dng", "raw",
            "cr2", "nef", "arw", "orf", "rw2", "avif", "bmp", "gif"
    ));

    private static final Set<String> VIDEO_EXTS = new HashSet<>(Arrays.asList(
            "mp4", "mov", "mkv", "avi", "3gp", "m4v", "webm", "mts", "ts", "flv"
    ));

    private MediaClassifier() {}

    public static Category classify(File file) {
        String name = file.getName().toLowerCase(Locale.ROOT);
        int dot = name.lastIndexOf('.');
        String ext = dot >= 0 ? name.substring(dot + 1) : "";
        String parent = file.getParent() != null ? file.getParent().replace('\\', '/').toLowerCase(Locale.ROOT) : "";

        if (IMAGE_EXTS.contains(ext)) {
            boolean dirShot = false;
            for (String seg : parent.split("/")) {
                if (seg.equals("screenshots") || seg.equals("screenshot")
                        || seg.equals("screen_shots") || seg.equals("screen shots")
                        || seg.equals("скриншоты") || seg.equals("скриншот")
                        || seg.equals("снимки экрана") || seg.equals("снимки_экрана")) {
                    dirShot = true;
                    break;
                }
            }
            boolean nameShot = name.contains("screenshot") || name.contains("screen_shot")
                    || name.contains("скриншот") || name.contains("снимок экрана")
                    || name.contains("снимок_экрана") || name.contains("capture_")
                    || name.startsWith("scr_") || name.startsWith("screen_");
            return (dirShot || nameShot) ? Category.SCREENSHOT : Category.PHOTO;
        }

        if (VIDEO_EXTS.contains(ext)) {
            boolean dirRec = false;
            for (String seg : parent.split("/")) {
                if (seg.equals("screenrecorder") || seg.equals("screen_recorder")
                        || seg.equals("screenrecording") || seg.equals("screen_recording")
                        || seg.equals("screenrecordings") || seg.equals("записи экрана")) {
                    dirRec = true;
                    break;
                }
            }
            boolean nameRec = name.contains("screenrecorder") || name.contains("screen_recorder")
                    || name.contains("screen_recording") || name.contains("screen-recording")
                    || name.contains("srecord") || name.contains("vid_screen")
                    || name.contains("запись экрана") || name.contains("запись_экрана")
                    || name.contains("xrecorder") || name.contains("az_recorder")
                    || name.contains("mobizen");
            return (dirRec || nameRec) ? Category.SCREEN_RECORDING : Category.VIDEO;
        }

        return Category.OTHER;
    }
}
