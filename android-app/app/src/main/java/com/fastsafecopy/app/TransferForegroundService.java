package com.fastsafecopy.app;

import android.app.Notification;
import android.app.NotificationChannel;
import android.app.NotificationManager;
import android.app.Service;
import android.content.Context;
import android.content.Intent;
import android.content.pm.ServiceInfo;
import android.media.MediaScannerConnection;
import android.net.wifi.WifiManager;
import android.os.Build;
import android.os.Environment;
import android.os.IBinder;
import android.os.PowerManager;
import android.provider.Settings;
import org.json.JSONArray;
import org.json.JSONObject;

import java.io.File;
import java.io.FileInputStream;
import java.io.FileOutputStream;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.ArrayDeque;
import java.util.Arrays;
import java.util.Comparator;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

public class TransferForegroundService extends Service {
    public static final int DISCOVERY_PORT = 8789;
    public static final int PHONE_AGENT_PORT = 8790;
    private static final String CHANNEL_ID = "fastsafecopy_wifi_channel";

    public interface DiscoveryListener {
        void onPcDiscovered(String pcName, String ip, int httpPort, int fsctPort, String token);
    }

    private static volatile DiscoveryListener listener;
    private static volatile boolean running = false;

    private PowerManager.WakeLock wakeLock;
    private WifiManager.WifiLock wifiLock;
    private ServerSocket agentServer;
    private DatagramSocket udpSocket;
    private ExecutorService clientPool;
    private String deviceId;
    private String deviceModel;

    public static void setDiscoveryListener(DiscoveryListener l) {
        listener = l;
    }

    public static void triggerProbe(Context ctx) {
        new Thread(() -> {
            try (DatagramSocket ds = new DatagramSocket()) {
                ds.setBroadcast(true);
                byte[] msg = "FSC_DISCOVER_V1".getBytes(StandardCharsets.UTF_8);
                DatagramPacket pkt = new DatagramPacket(
                        msg,
                        msg.length,
                        InetAddress.getByName("255.255.255.255"),
                        DISCOVERY_PORT
                );
                ds.send(pkt);
            } catch (Exception ignored) {
            }
        }).start();
    }

    @Override
    public void onCreate() {
        super.onCreate();
        running = true;
        deviceId = Settings.Secure.getString(getContentResolver(), Settings.Secure.ANDROID_ID);
        if (deviceId == null || deviceId.isEmpty()) {
            deviceId = "android-phone";
        }
        deviceModel = (Build.MANUFACTURER + " " + Build.MODEL).trim();

        createNotificationChannel();
        Notification notif = new Notification.Builder(this, CHANNEL_ID)
                .setContentTitle("FastSafeCopy Wi-Fi Турбо")
                .setContentText("Фоновый канал передачи активен (0 битых файлов)")
                .setSmallIcon(android.R.drawable.stat_sys_upload)
                .build();

        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.Q) {
            startForeground(101, notif, ServiceInfo.FOREGROUND_SERVICE_TYPE_DATA_SYNC);
        } else {
            startForeground(101, notif);
        }

        acquireLocks();
        clientPool = Executors.newFixedThreadPool(6);
        startAgentServer();
        startUdpDiscovery();
    }

    private void createNotificationChannel() {
        NotificationManager nm = getSystemService(NotificationManager.class);
        if (nm != null) {
            NotificationChannel ch = new NotificationChannel(
                    CHANNEL_ID,
                    "FastSafeCopy Wi-Fi",
                    NotificationManager.IMPORTANCE_LOW
            );
            nm.createNotificationChannel(ch);
        }
    }

    private void acquireLocks() {
        try {
            PowerManager pm = (PowerManager) getSystemService(Context.POWER_SERVICE);
            if (pm != null) {
                wakeLock = pm.newWakeLock(PowerManager.PARTIAL_WAKE_LOCK, "FastSafeCopy::WifiTransfer");
                wakeLock.acquire();
            }
            WifiManager wm = (WifiManager) getApplicationContext().getSystemService(Context.WIFI_SERVICE);
            if (wm != null) {
                int mode = Build.VERSION.SDK_INT >= Build.VERSION_CODES.Q
                        ? WifiManager.WIFI_MODE_FULL_LOW_LATENCY
                        : WifiManager.WIFI_MODE_FULL_HIGH_PERF;
                wifiLock = wm.createWifiLock(mode, "FastSafeCopy::WifiPerf");
                wifiLock.acquire();
            }
        } catch (Exception ignored) {
        }
    }

    private void startUdpDiscovery() {
        new Thread(() -> {
            try {
                udpSocket = new DatagramSocket(DISCOVERY_PORT);
                udpSocket.setBroadcast(true);
                byte[] buf = new byte[4096];
                while (running) {
                    DatagramPacket pkt = new DatagramPacket(buf, buf.length);
                    udpSocket.receive(pkt);
                    String msg = new String(pkt.getData(), 0, pkt.getLength(), StandardCharsets.UTF_8).trim();
                    if ("FSC_DISCOVER_V1".equals(msg)) {
                        JSONObject reply = new JSONObject();
                        reply.put("magic", "FSC_PHONE_V1");
                        reply.put("device_id", deviceId);
                        reply.put("model", deviceModel);
                        reply.put("port", PHONE_AGENT_PORT);
                        byte[] outBytes = reply.toString().getBytes(StandardCharsets.UTF_8);
                        udpSocket.send(new DatagramPacket(outBytes, outBytes.length, pkt.getAddress(), pkt.getPort()));
                    } else if (msg.startsWith("{")) {
                        JSONObject obj = new JSONObject(msg);
                        if ("FSC_PC_V1".equals(obj.optString("magic"))) {
                            DiscoveryListener l = listener;
                            if (l != null) {
                                l.onPcDiscovered(
                                        obj.optString("pc_name", "ПК"),
                                        pkt.getAddress().getHostAddress(),
                                        obj.optInt("http_port", 8787),
                                        obj.optInt("fsct_port", 8788),
                                        obj.optString("token", "")
                                );
                            }
                        }
                    }
                }
            } catch (Exception ignored) {
            }
        }, "FscUdpDiscovery").start();

        // Announce presence every 2 seconds while app is open
        new Thread(() -> {
            while (running) {
                try (DatagramSocket ds = new DatagramSocket()) {
                    ds.setBroadcast(true);
                    JSONObject ann = new JSONObject();
                    ann.put("magic", "FSC_PHONE_V1");
                    ann.put("device_id", deviceId);
                    ann.put("model", deviceModel);
                    ann.put("port", PHONE_AGENT_PORT);
                    byte[] out = ann.toString().getBytes(StandardCharsets.UTF_8);
                    ds.send(new DatagramPacket(out, out.length, InetAddress.getByName("255.255.255.255"), DISCOVERY_PORT));
                } catch (Exception ignored) {
                }
                try {
                    Thread.sleep(2500);
                } catch (InterruptedException e) {
                    break;
                }
            }
        }, "FscUdpAnnounce").start();
    }

    private void startAgentServer() {
        new Thread(() -> {
            try {
                agentServer = new ServerSocket(PHONE_AGENT_PORT);
                while (running) {
                    Socket sock = agentServer.accept();
                    clientPool.submit(() -> handleAgentClient(sock));
                }
            } catch (Exception ignored) {
            }
        }, "FscPhoneAgent").start();
    }

    private void handleAgentClient(Socket sock) {
        try (Socket s = sock) {
            ProtocolIO.configureSocket(s);
            InputStream in = s.getInputStream();
            OutputStream out = s.getOutputStream();

            while (running) {
                JSONObject req = ProtocolIO.readJsonLine(in);
                if (req == null) {
                    break;
                }
                String cmd = req.optString("cmd");
                if ("LIST_DIR".equals(cmd)) {
                    handleListDir(req.optString("path", "/sdcard"), out);
                } else if ("WALK_TREE".equals(cmd)) {
                    handleWalkTree(req.optJSONArray("roots"), out);
                } else if ("PULL_FILE".equals(cmd)) {
                    handlePullFile(req.optString("path"), out);
                } else if ("DELETE_FILE".equals(cmd)) {
                    handleDeleteFile(req.optString("path"), req.optLong("expected_size", -1), out);
                } else if ("WRITE_FILE".equals(cmd)) {
                    handleWriteFile(req, in, out);
                } else {
                    JSONObject err = new JSONObject();
                    err.put("ok", false);
                    err.put("error", "Неизвестная команда: " + cmd);
                    ProtocolIO.writeJsonLine(out, err);
                }
            }
        } catch (Exception ignored) {
        }
    }

    private File normalizeSdPath(String p) {
        if (p == null || p.isEmpty() || "/sdcard".equals(p)) {
            return Environment.getExternalStorageDirectory();
        }
        if (p.startsWith("/sdcard/")) {
            return new File(Environment.getExternalStorageDirectory(), p.substring("/sdcard/".length()));
        }
        return new File(p);
    }

    private void handleListDir(String path, OutputStream out) throws Exception {
        File dir = normalizeSdPath(path);
        JSONObject resp = new JSONObject();
        if (!dir.exists() || !dir.isDirectory()) {
            resp.put("ok", false);
            resp.put("error", "Папка не найдена: " + dir.getAbsolutePath());
            ProtocolIO.writeJsonLine(out, resp);
            return;
        }
        File[] children = dir.listFiles();
        JSONArray arr = new JSONArray();
        if (children != null) {
            Arrays.sort(children, Comparator.comparing((File f) -> !f.isDirectory())
                    .thenComparing(f -> f.getName().toLowerCase()));
            for (File f : children) {
                if (f.getName().endsWith(".fscpart")) continue;
                JSONObject item = new JSONObject();
                item.put("name", f.getName());
                item.put("path", f.getAbsolutePath());
                item.put("is_dir", f.isDirectory());
                item.put("size", f.isDirectory() ? 0L : f.length());
                item.put("mtime_ms", f.lastModified());
                arr.put(item);
            }
        }
        resp.put("ok", true);
        resp.put("entries", arr);
        ProtocolIO.writeJsonLine(out, resp);
    }

    private void handleWalkTree(JSONArray roots, OutputStream out) throws Exception {
        JSONArray filesArr = new JSONArray();
        if (roots != null) {
            for (int i = 0; i < roots.length(); i++) {
                File root = normalizeSdPath(roots.getString(i));
                if (!root.exists()) continue;
                if (root.isFile()) {
                    JSONObject fo = new JSONObject();
                    fo.put("path", root.getAbsolutePath());
                    fo.put("rel_path", root.getName());
                    fo.put("size", root.length());
                    fo.put("mtime_ms", root.lastModified());
                    filesArr.put(fo);
                } else if (root.isDirectory()) {
                    String baseName = root.getName();
                    ArrayDeque<File> q = new ArrayDeque<>();
                    q.add(root);
                    while (!q.isEmpty()) {
                        File cur = q.poll();
                        File[] list = cur.listFiles();
                        if (list == null) continue;
                        for (File child : list) {
                            if (child.getName().endsWith(".fscpart")) continue;
                            if (child.isDirectory()) {
                                q.add(child);
                            } else if (child.isFile()) {
                                String rel = child.getAbsolutePath()
                                        .substring(root.getAbsolutePath().length())
                                        .replace('\\', '/');
                                if (rel.startsWith("/")) rel = rel.substring(1);
                                JSONObject fo = new JSONObject();
                                fo.put("path", child.getAbsolutePath());
                                fo.put("rel_path", baseName + "/" + rel);
                                fo.put("size", child.length());
                                fo.put("mtime_ms", child.lastModified());
                                filesArr.put(fo);
                            }
                        }
                    }
                }
            }
        }
        JSONObject resp = new JSONObject();
        resp.put("ok", true);
        resp.put("files", filesArr);
        ProtocolIO.writeJsonLine(out, resp);
    }

    private void handlePullFile(String path, OutputStream out) throws Exception {
        File f = normalizeSdPath(path);
        if (!f.exists() || !f.isFile()) {
            JSONObject err = new JSONObject();
            err.put("ok", false);
            err.put("error", "Файл не найден: " + path);
            ProtocolIO.writeJsonLine(out, err);
            return;
        }
        long size = f.length();
        JSONObject hdr = new JSONObject();
        hdr.put("ok", true);
        hdr.put("size", size);
        hdr.put("mtime_ms", f.lastModified());
        ProtocolIO.writeJsonLine(out, hdr);

        MessageDigest sha = MessageDigest.getInstance("SHA-256");
        byte[] buf = new byte[1024 * 1024];
        long remaining = size;
        try (FileInputStream fis = new FileInputStream(f)) {
            while (remaining > 0) {
                int toRead = (int) Math.min(buf.length, remaining);
                int n = fis.read(buf, 0, toRead);
                if (n <= 0) break;
                sha.update(buf, 0, n);
                out.write(buf, 0, n);
                remaining -= n;
            }
        }
        out.flush();

        JSONObject trailer = new JSONObject();
        trailer.put("sha256", ProtocolIO.bytesToHex(sha.digest()));
        ProtocolIO.writeJsonLine(out, trailer);
    }

    private void handleDeleteFile(String path, long expectedSize, OutputStream out) throws Exception {
        File f = normalizeSdPath(path);
        JSONObject resp = new JSONObject();
        if (!f.exists()) {
            resp.put("ok", true);
            ProtocolIO.writeJsonLine(out, resp);
            return;
        }
        if (expectedSize >= 0 && f.length() != expectedSize) {
            resp.put("ok", false);
            resp.put("error", "Размер исходника изменился, удаление отменено");
            ProtocolIO.writeJsonLine(out, resp);
            return;
        }
        boolean deleted = f.delete();
        resp.put("ok", deleted);
        if (!deleted) resp.put("error", "Не удалось удалить файл на смартфоне");
        ProtocolIO.writeJsonLine(out, resp);
    }

    private void handleWriteFile(JSONObject req, InputStream in, OutputStream out) throws Exception {
        String relPath = req.optString("rel_path", "file.bin");
        String destDir = req.optString("dest_dir", "/sdcard/Download");
        long size = req.optLong("size", 0);
        long mtimeMs = req.optLong("mtime_ms", 0);

        File baseDir = normalizeSdPath(destDir);
        File finalFile = new File(baseDir, relPath);
        File parent = finalFile.getParentFile();
        if (parent != null && !parent.exists()) {
            parent.mkdirs();
        }
        File partFile = new File(finalFile.getAbsolutePath() + ".fscpart");

        JSONObject ready = new JSONObject();
        ready.put("ok", true);
        ready.put("action", "SEND");
        ProtocolIO.writeJsonLine(out, ready);

        MessageDigest sha = MessageDigest.getInstance("SHA-256");
        byte[] buf = new byte[1024 * 1024];
        long remaining = size;
        long written = 0;

        try (FileOutputStream fos = new FileOutputStream(partFile)) {
            while (remaining > 0) {
                int toRead = (int) Math.min(buf.length, remaining);
                int n = in.read(buf, 0, toRead);
                if (n <= 0) break;
                sha.update(buf, 0, n);
                fos.write(buf, 0, n);
                written += n;
                remaining -= n;
            }
            fos.flush();
            fos.getFD().sync();
        }

        JSONObject trailer = ProtocolIO.readJsonLine(in);
        String expectedSha = trailer != null ? trailer.optString("sha256", "") : "";
        String actualSha = ProtocolIO.bytesToHex(sha.digest());

        JSONObject resp = new JSONObject();
        if (written != size || (!expectedSha.isEmpty() && !expectedSha.equalsIgnoreCase(actualSha))) {
            partFile.delete();
            resp.put("ok", false);
            resp.put("error", "Повреждение данных по Wi-Fi (не совпал SHA-256 или размер)");
            ProtocolIO.writeJsonLine(out, resp);
            return;
        }

        if (mtimeMs > 0) {
            partFile.setLastModified(mtimeMs);
        }
        if (finalFile.exists()) {
            finalFile.delete();
        }
        if (!partFile.renameTo(finalFile)) {
            partFile.delete();
            resp.put("ok", false);
            resp.put("error", "Не удалось переименовать .fscpart");
            ProtocolIO.writeJsonLine(out, resp);
            return;
        }

        MediaScannerConnection.scanFile(
                getApplicationContext(),
                new String[]{finalFile.getAbsolutePath()},
                null,
                null
        );

        resp.put("ok", true);
        resp.put("status", "COMMIT_VERIFIED_OK");
        resp.put("sha256", actualSha);
        ProtocolIO.writeJsonLine(out, resp);
    }

    @Override
    public void onDestroy() {
        running = false;
        try { if (agentServer != null) agentServer.close(); } catch (Exception ignored) {}
        try { if (udpSocket != null) udpSocket.close(); } catch (Exception ignored) {}
        if (clientPool != null) clientPool.shutdownNow();
        try { if (wifiLock != null && wifiLock.isHeld()) wifiLock.release(); } catch (Exception ignored) {}
        try { if (wakeLock != null && wakeLock.isHeld()) wakeLock.release(); } catch (Exception ignored) {}
        super.onDestroy();
    }

    @Override
    public IBinder onBind(Intent intent) {
        return null;
    }
}
