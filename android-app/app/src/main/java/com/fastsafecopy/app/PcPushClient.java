package com.fastsafecopy.app;

import org.json.JSONObject;
import java.io.File;
import java.io.FileInputStream;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

public class PcPushClient {
    private static final long SMALL_THRESHOLD = 2L * 1024 * 1024;

    public interface ProgressCallback {
        void onProgress(long doneBytes, long totalBytes, int verifiedFiles, int totalFiles, int failedFiles, double speedBps, String currentFile);
        void onFinished(boolean cancelled, int verifiedFiles, int failedFiles, String errorMsg);
    }

    public static class PushItem {
        public final File file;
        public final String relPath;
        public final long size;

        public PushItem(File file, String relPath, long size) {
            this.file = file;
            this.relPath = relPath;
            this.size = size;
        }
    }

    public static List<PushItem> expandSelection(List<File> selected, MediaClassifier.Filter filter) {
        List<PushItem> items = new ArrayList<>();
        for (File root : selected) {
            if (!root.exists()) continue;
            if (root.isFile()) {
                if (filter.matches(MediaClassifier.classify(root))) {
                    items.add(new PushItem(root, root.getName(), root.length()));
                }
            } else if (root.isDirectory()) {
                collectRecursive(root, root.getName(), filter, items);
            }
        }
        return items;
    }

    private static void collectRecursive(File dir, String relPrefix, MediaClassifier.Filter filter, List<PushItem> out) {
        File[] children = dir.listFiles();
        if (children == null) return;
        for (File c : children) {
            if (c.getName().endsWith(".fscpart")) continue;
            if (c.isDirectory()) {
                collectRecursive(c, relPrefix + "/" + c.getName(), filter, out);
            } else if (c.isFile()) {
                if (filter.matches(MediaClassifier.classify(c))) {
                    out.add(new PushItem(c, relPrefix + "/" + c.getName(), c.length()));
                }
            }
        }
    }

    public static void sendRegisterPhone(String ip, int fsctPort, String token, String deviceId, String model) {
        new Thread(() -> {
            try (Socket s = new Socket()) {
                s.connect(new InetSocketAddress(ip, fsctPort), 4000);
                ProtocolIO.configureSocket(s);
                JSONObject req = new JSONObject();
                req.put("cmd", "REGISTER_PHONE");
                req.put("token", token);
                req.put("device_id", deviceId);
                req.put("model", model);
                req.put("agent_port", TransferForegroundService.PHONE_AGENT_PORT);
                ProtocolIO.writeJsonLine(s.getOutputStream(), req);
                ProtocolIO.readJsonLine(s.getInputStream());
            } catch (Exception ignored) {
            }
        }).start();
    }

    public static void pushBatch(
            String ip,
            int fsctPort,
            String token,
            String deviceModel,
            List<File> roots,
            boolean isMove,
            MediaClassifier.Filter filter,
            boolean autoSplit,
            AtomicBoolean cancelled,
            ProgressCallback cb
    ) {
        new Thread(() -> {
            try {
                List<PushItem> all = expandSelection(roots, filter);
                if (all.isEmpty()) {
                    cb.onFinished(false, 0, 0, "Нет подходящих файлов для выбранной категории");
                    return;
                }
                long totalBytes = 0;
                List<PushItem> small = new ArrayList<>();
                List<PushItem> large = new ArrayList<>();
                for (PushItem it : all) {
                    totalBytes += it.size;
                    if (it.size < SMALL_THRESHOLD) small.add(it);
                    else large.add(it);
                }

                String batchId = "wifi_" + System.currentTimeMillis();
                try (Socket ctrl = new Socket()) {
                    ctrl.connect(new InetSocketAddress(ip, fsctPort), 5000);
                    ProtocolIO.configureSocket(ctrl);
                    JSONObject begin = new JSONObject();
                    begin.put("cmd", "BATCH_BEGIN");
                    begin.put("token", token);
                    begin.put("batch_id", batchId);
                    begin.put("title", (isMove ? "Wi-Fi Перемещение: " : "Wi-Fi Копирование: ") + deviceModel);
                    begin.put("op", isMove ? "Move" : "Copy");
                    begin.put("total_files", all.size());
                    begin.put("total_bytes", totalBytes);
                    ProtocolIO.writeJsonLine(ctrl.getOutputStream(), begin);
                    ProtocolIO.readJsonLine(ctrl.getInputStream());
                }

                AtomicLong doneBytes = new AtomicLong(0);
                AtomicInteger verified = new AtomicInteger(0);
                AtomicInteger failed = new AtomicInteger(0);
                ConcurrentLinkedQueue<String> errors = new ConcurrentLinkedQueue<>();
                long startNs = System.nanoTime();
                final long totalBytesFinal = totalBytes;
                final int totalFilesFinal = all.size();

                // 1. Small files in 4 parallel TCP streams
                if (!small.isEmpty() && !cancelled.get()) {
                    ConcurrentLinkedQueue<PushItem> q = new ConcurrentLinkedQueue<>(small);
                    ExecutorService pool = Executors.newFixedThreadPool(4);
                    List<Future<?>> futs = new ArrayList<>();
                    for (int w = 0; w < 4; w++) {
                        futs.add(pool.submit(() -> {
                            try (Socket sock = new Socket()) {
                                sock.connect(new InetSocketAddress(ip, fsctPort), 8000);
                                ProtocolIO.configureSocket(sock);
                                InputStream in = sock.getInputStream();
                                OutputStream out = sock.getOutputStream();
                                byte[] buf = new byte[256 * 1024];

                                while (!cancelled.get()) {
                                    PushItem it = q.poll();
                                    if (it == null) break;
                                    try {
                                        pushSingleOnSocket(
                                                it, batchId, token, isMove, autoSplit, in, out, buf,
                                                doneBytes, totalBytesFinal, verified, totalFilesFinal, failed, startNs, cancelled, cb
                                        );
                                    } catch (Exception e) {
                                        failed.incrementAndGet();
                                        errors.add(it.relPath + ": " + e.getMessage());
                                    }
                                }
                            } catch (Exception e) {
                                errors.add("Поток: " + e.getMessage());
                            }
                        }));
                    }
                    for (Future<?> f : futs) f.get();
                    pool.shutdown();
                }

                // 2. Large files sequentially with 1 MB buffer
                if (!large.isEmpty() && !cancelled.get()) {
                    try (Socket sock = new Socket()) {
                        sock.connect(new InetSocketAddress(ip, fsctPort), 8000);
                        ProtocolIO.configureSocket(sock);
                        InputStream in = sock.getInputStream();
                        OutputStream out = sock.getOutputStream();
                        byte[] buf = new byte[1024 * 1024];
                        for (PushItem it : large) {
                            if (cancelled.get()) break;
                            try {
                                pushSingleOnSocket(
                                        it, batchId, token, isMove, autoSplit, in, out, buf,
                                        doneBytes, totalBytesFinal, verified, totalFilesFinal, failed, startNs, cancelled, cb
                                );
                            } catch (Exception e) {
                                failed.incrementAndGet();
                                errors.add(it.relPath + ": " + e.getMessage());
                            }
                        }
                    }
                }

                // Prune empty dirs on Move if 0 errors
                if (isMove && failed.get() == 0 && !cancelled.get()) {
                    for (File root : roots) {
                        if (root.isDirectory()) pruneEmptyDirs(root);
                    }
                }

                try (Socket ctrl = new Socket()) {
                    ctrl.connect(new InetSocketAddress(ip, fsctPort), 5000);
                    ProtocolIO.configureSocket(ctrl);
                    JSONObject end = new JSONObject();
                    end.put("cmd", "BATCH_END");
                    end.put("token", token);
                    end.put("batch_id", batchId);
                    end.put("cancelled", cancelled.get());
                    ProtocolIO.writeJsonLine(ctrl.getOutputStream(), end);
                    ProtocolIO.readJsonLine(ctrl.getInputStream());
                } catch (Exception ignored) {
                }

                cb.onFinished(cancelled.get(), verified.get(), failed.get(), errors.peek());
            } catch (Exception e) {
                cb.onFinished(false, 0, 1, e.getMessage());
            }
        }, "FscPushBatch").start();
    }

    private static void pushSingleOnSocket(
            PushItem it,
            String batchId,
            String token,
            boolean isMove,
            boolean autoSplit,
            InputStream in,
            OutputStream out,
            byte[] buf,
            AtomicLong doneBytes,
            long totalBytes,
            AtomicInteger verified,
            int totalFiles,
            AtomicInteger failed,
            long startNs,
            AtomicBoolean cancelled,
            ProgressCallback cb
    ) throws Exception {
        JSONObject req = new JSONObject();
        req.put("cmd", "PUSH_FILE");
        req.put("token", token);
        req.put("batch_id", batchId);
        req.put("rel_path", it.relPath);
        req.put("size", it.size);
        req.put("mtime_ms", it.file.lastModified());
        req.put("auto_split", autoSplit);
        ProtocolIO.writeJsonLine(out, req);

        JSONObject go = ProtocolIO.readJsonLine(in);
        if (go == null || !go.optBoolean("ok", false)) {
            throw new Exception(go != null ? go.optString("error", "Отказ ПК") : "Разрыв соединения");
        }

        MessageDigest sha = MessageDigest.getInstance("SHA-256");
        long lastUi = 0;
        try (FileInputStream fis = new FileInputStream(it.file)) {
            long rem = it.size;
            while (rem > 0) {
                if (cancelled.get()) {
                    throw new Exception("Отменено");
                }
                int n = fis.read(buf, 0, (int) Math.min(buf.length, rem));
                if (n <= 0) break;
                sha.update(buf, 0, n);
                out.write(buf, 0, n);
                rem -= n;
                long curDone = doneBytes.addAndGet(n);
                long now = System.currentTimeMillis();
                if (now - lastUi >= 150) {
                    lastUi = now;
                    double elapsed = Math.max(0.05, (System.nanoTime() - startNs) / 1e9);
                    cb.onProgress(curDone, totalBytes, verified.get(), totalFiles, failed.get(), curDone / elapsed, it.relPath);
                }
            }
        }
        out.flush();

        String localSha = ProtocolIO.bytesToHex(sha.digest());
        JSONObject trailer = new JSONObject();
        trailer.put("sha256", localSha);
        ProtocolIO.writeJsonLine(out, trailer);

        JSONObject ack = ProtocolIO.readJsonLine(in);
        if (ack == null || !ack.optBoolean("ok", false) || !"COMMIT_VERIFIED_OK".equals(ack.optString("status"))) {
            throw new Exception(ack != null ? ack.optString("error", "ПК не подтвердил хеш") : "Нет квитанции ПК");
        }
        if (!localSha.equalsIgnoreCase(ack.optString("sha256", ""))) {
            throw new Exception("Несовпадение контрольной суммы квитанции!");
        }

        int v = verified.incrementAndGet();
        double elapsed = Math.max(0.05, (System.nanoTime() - startNs) / 1e9);
        cb.onProgress(doneBytes.get(), totalBytes, v, totalFiles, failed.get(), doneBytes.get() / elapsed, it.relPath);

        if (isMove) {
            it.file.delete();
        }
    }

    private static void pruneEmptyDirs(File root) {
        List<File> dirs = new ArrayList<>();
        collectDirs(root, dirs);
        Collections.sort(dirs, Comparator.comparingInt((File f) -> f.getAbsolutePath().length()).reversed());
        for (File d : dirs) {
            String[] list = d.list();
            if (list != null && list.length == 0) {
                d.delete();
            }
        }
    }

    private static void collectDirs(File cur, List<File> out) {
        File[] list = cur.listFiles();
        if (list == null) return;
        for (File c : list) {
            if (c.isDirectory()) {
                out.add(c);
                collectDirs(c, out);
            }
        }
    }
}
