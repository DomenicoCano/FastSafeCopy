package com.fastsafecopy.app;

import android.Manifest;
import android.content.Intent;
import android.content.pm.PackageManager;
import android.net.Uri;
import android.os.Build;
import android.os.Bundle;
import android.os.Environment;
import android.provider.Settings;
import android.view.View;
import android.widget.ArrayAdapter;
import android.widget.Button;
import android.widget.CheckBox;
import android.widget.EditText;
import android.widget.LinearLayout;
import android.widget.ProgressBar;
import android.widget.RadioButton;
import android.widget.Spinner;
import android.widget.TextView;
import android.widget.Toast;

import androidx.activity.result.ActivityResultLauncher;
import androidx.activity.result.contract.ActivityResultContracts;
import androidx.appcompat.app.AlertDialog;
import androidx.appcompat.app.AppCompatActivity;
import androidx.core.content.ContextCompat;

import com.google.mlkit.vision.codescanner.GmsBarcodeScanner;
import com.google.mlkit.vision.codescanner.GmsBarcodeScanning;

import java.io.File;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;

public class MainActivity extends AppCompatActivity {
    private LinearLayout permCard;
    private TextView txtPcStatus;
    private TextView txtSelectionSummary;
    private TextView txtTransferStats;
    private ProgressBar progressBar;
    private RadioButton rbMove;
    private Button btnCancelTransfer;
    private Spinner spinnerCategoryFilter;
    private CheckBox chkAutoSplit;

    private String connectedIp = null;
    private String connectedPcName = null;
    private int connectedFsctPort = 8788;
    private String sessionToken = "";

    private final Set<File> selectedRoots = new LinkedHashSet<>();
    private final AtomicBoolean transferCancelled = new AtomicBoolean(false);
    private volatile boolean transferActive = false;

    private final ActivityResultLauncher<String> notifPermLauncher =
            registerForActivityResult(new ActivityResultContracts.RequestPermission(), granted -> {});

    @Override
    protected void onCreate(Bundle savedInstanceState) {
        super.onCreate(savedInstanceState);
        setContentView(R.layout.activity_main);

        permCard = findViewById(R.id.permCard);
        txtPcStatus = findViewById(R.id.txtPcStatus);
        txtSelectionSummary = findViewById(R.id.txtSelectionSummary);
        txtTransferStats = findViewById(R.id.txtTransferStats);
        progressBar = findViewById(R.id.progressBar);
        rbMove = findViewById(R.id.rbMove);
        btnCancelTransfer = findViewById(R.id.btnCancelTransfer);
        spinnerCategoryFilter = findViewById(R.id.spinnerCategoryFilter);
        chkAutoSplit = findViewById(R.id.chkAutoSplit);

        ArrayAdapter<String> catAdapter = new ArrayAdapter<>(
                this,
                android.R.layout.simple_spinner_dropdown_item,
                new String[]{
                        "Фильтр: Все файлы в выборе",
                        "📷 Только Фото (без скриншотов)",
                        "🎬 Только Видео (без записей экрана)",
                        "📱 Только Скриншоты",
                        "🎥 Только Записи экрана"
                }
        );
        spinnerCategoryFilter.setAdapter(catAdapter);

        if (Build.VERSION.SDK_INT >= 33) {
            if (ContextCompat.checkSelfPermission(this, Manifest.permission.POST_NOTIFICATIONS)
                    != PackageManager.PERMISSION_GRANTED) {
                notifPermLauncher.launch(Manifest.permission.POST_NOTIFICATIONS);
            }
        }

        Intent svcIntent = new Intent(this, TransferForegroundService.class);
        ContextCompat.startForegroundService(this, svcIntent);

        TransferForegroundService.setDiscoveryListener((pcName, ip, httpPort, fsctPort, token) -> runOnUiThread(() -> {
            boolean first = (connectedIp == null);
            connectedIp = ip;
            connectedPcName = pcName;
            connectedFsctPort = fsctPort;
            sessionToken = token;
            txtPcStatus.setText("✅ Подключено к ПК: " + pcName + " (" + ip + ")\nУправляется как с ПК, так и с телефона");
            txtPcStatus.setTextColor(getColor(R.color.accent_green));
            if (first) {
                String devId = Settings.Secure.getString(getContentResolver(), Settings.Secure.ANDROID_ID);
                String model = (Build.MANUFACTURER + " " + Build.MODEL).trim();
                PcPushClient.sendRegisterPhone(ip, fsctPort, token, devId == null ? "android" : devId, model);
            }
        }));

        findViewById(R.id.btnGrantStorage).setOnClickListener(v -> openAllFilesSettings());
        findViewById(R.id.btnDiscoverPc).setOnClickListener(v -> {
            TransferForegroundService.triggerProbe(this);
            Toast.makeText(this, "Поиск ПК в Wi-Fi сети...", Toast.LENGTH_SHORT).show();
        });
        findViewById(R.id.btnScanQr).setOnClickListener(v -> startQrScan());
        findViewById(R.id.btnManualConnect).setOnClickListener(v -> showManualIpDialog());

        findViewById(R.id.btnAddDcim).setOnClickListener(v -> addQuickDir("DCIM/Camera"));
        findViewById(R.id.btnAddMovies).setOnClickListener(v -> addQuickDir("Movies"));
        findViewById(R.id.btnAddDownloads).setOnClickListener(v -> addQuickDir("Download"));
        findViewById(R.id.btnAddScreenshots).setOnClickListener(v -> addFirstExistingDir("Pictures/Screenshots", "DCIM/Screenshots"));
        findViewById(R.id.btnAddScreenRec).setOnClickListener(v -> addFirstExistingDir("DCIM/ScreenRecorder", "Movies/ScreenRecorder"));
        findViewById(R.id.btnPickCustom).setOnClickListener(v -> openFolderPicker(Environment.getExternalStorageDirectory()));
        findViewById(R.id.btnClearSelected).setOnClickListener(v -> {
            selectedRoots.clear();
            updateSelectionLabel();
        });

        findViewById(R.id.btnSendToPc).setOnClickListener(v -> startSend());
        btnCancelTransfer.setOnClickListener(v -> transferCancelled.set(true));

        TransferForegroundService.triggerProbe(this);
    }

    @Override
    protected void onResume() {
        super.onResume();
        boolean hasAllFiles = Build.VERSION.SDK_INT < Build.VERSION_CODES.R || Environment.isExternalStorageManager();
        permCard.setVisibility(hasAllFiles ? View.GONE : View.VISIBLE);
    }

    private void openAllFilesSettings() {
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.R) {
            try {
                Intent i = new Intent(Settings.ACTION_MANAGE_APP_ALL_FILES_ACCESS_PERMISSION);
                i.setData(Uri.parse("package:" + getPackageName()));
                startActivity(i);
            } catch (Exception e) {
                startActivity(new Intent(Settings.ACTION_MANAGE_ALL_FILES_ACCESS_PERMISSION));
            }
        }
    }

    private void startQrScan() {
        GmsBarcodeScanner scanner = GmsBarcodeScanning.getClient(this);
        scanner.startScan()
                .addOnSuccessListener(barcode -> {
                    String raw = barcode.getRawValue();
                    if (raw != null) {
                        parseQrAndConnect(raw);
                    }
                })
                .addOnFailureListener(e -> {
                    Toast.makeText(this, "Сканер недоступен, введите IP вручную", Toast.LENGTH_SHORT).show();
                    showManualIpDialog();
                });
    }

    private void parseQrAndConnect(String raw) {
        try {
            Uri uri = Uri.parse(raw);
            String host = uri.getHost();
            String token = uri.getQueryParameter("t");
            String fp = uri.getQueryParameter("fp");
            int fsctPort = fp != null ? Integer.parseInt(fp) : 8788;
            if (host != null && !host.isEmpty()) {
                connectedIp = host;
                connectedPcName = host;
                connectedFsctPort = fsctPort;
                sessionToken = token != null ? token : "";
                txtPcStatus.setText("✅ Подключено по QR: " + host + ":" + fsctPort);
                txtPcStatus.setTextColor(getColor(R.color.accent_green));
                String devId = Settings.Secure.getString(getContentResolver(), Settings.Secure.ANDROID_ID);
                String model = (Build.MANUFACTURER + " " + Build.MODEL).trim();
                PcPushClient.sendRegisterPhone(host, fsctPort, sessionToken, devId == null ? "android" : devId, model);
                return;
            }
        } catch (Exception ignored) {
        }
        Toast.makeText(this, "Не распознан QR-код FastSafeCopy", Toast.LENGTH_SHORT).show();
    }

    private void showManualIpDialog() {
        LinearLayout box = new LinearLayout(this);
        box.setOrientation(LinearLayout.VERTICAL);
        box.setPadding(40, 20, 40, 10);
        EditText ipEdit = new EditText(this);
        ipEdit.setHint("IP ПК (например 192.168.137.1 или 192.168.1.10)");
        if (connectedIp != null) ipEdit.setText(connectedIp);
        EditText tokEdit = new EditText(this);
        tokEdit.setHint("Токен с экрана ПК");
        tokEdit.setText(sessionToken);
        box.addView(ipEdit);
        box.addView(tokEdit);

        new AlertDialog.Builder(this)
                .setTitle("Подключение по IP")
                .setView(box)
                .setPositiveButton("Подключить", (d, w) -> {
                    String ip = ipEdit.getText().toString().trim();
                    String tok = tokEdit.getText().toString().trim();
                    if (!ip.isEmpty()) {
                        connectedIp = ip;
                        connectedPcName = ip;
                        connectedFsctPort = 8788;
                        sessionToken = tok;
                        txtPcStatus.setText("✅ Подключено вручную: " + ip);
                        txtPcStatus.setTextColor(getColor(R.color.accent_green));
                        String devId = Settings.Secure.getString(getContentResolver(), Settings.Secure.ANDROID_ID);
                        String model = (Build.MANUFACTURER + " " + Build.MODEL).trim();
                        PcPushClient.sendRegisterPhone(ip, 8788, tok, devId == null ? "android" : devId, model);
                    }
                })
                .setNegativeButton("Отмена", null)
                .show();
    }

    private void addQuickDir(String rel) {
        File dir = new File(Environment.getExternalStorageDirectory(), rel);
        if (dir.exists()) {
            selectedRoots.add(dir);
            updateSelectionLabel();
        } else {
            Toast.makeText(this, "Папка не найдена: " + rel, Toast.LENGTH_SHORT).show();
        }
    }

    private void addFirstExistingDir(String... rels) {
        boolean found = false;
        for (String rel : rels) {
            File dir = new File(Environment.getExternalStorageDirectory(), rel);
            if (dir.exists()) {
                selectedRoots.add(dir);
                found = true;
            }
        }
        if (found) {
            updateSelectionLabel();
        } else {
            Toast.makeText(this, "Папка не найдена в памяти", Toast.LENGTH_SHORT).show();
        }
    }

    private void openFolderPicker(File dir) {
        File[] raw = dir.listFiles();
        List<File> children = raw == null ? new ArrayList<>() : new ArrayList<>(Arrays.asList(raw));
        children.sort(Comparator.comparing((File f) -> !f.isDirectory()).thenComparing(f -> f.getName().toLowerCase()));

        List<String> labels = new ArrayList<>();
        labels.add("✅ Выбрать ВСЮ текущую папку (" + dir.getName() + ")");
        if (dir.getParentFile() != null) {
            labels.add("⬆ На уровень вверх");
        }
        for (File c : children) {
            labels.add((c.isDirectory() ? "📁 " : "📄 ") + c.getName());
        }

        new AlertDialog.Builder(this)
                .setTitle(dir.getAbsolutePath())
                .setItems(labels.toArray(new String[0]), (d, which) -> {
                    if (which == 0) {
                        selectedRoots.add(dir);
                        updateSelectionLabel();
                        return;
                    }
                    int offset = 1;
                    if (dir.getParentFile() != null) {
                        if (which == 1) {
                            openFolderPicker(dir.getParentFile());
                            return;
                        }
                        offset = 2;
                    }
                    File picked = children.get(which - offset);
                    if (picked.isDirectory()) {
                        openFolderPicker(picked);
                    } else {
                        selectedRoots.add(picked);
                        updateSelectionLabel();
                    }
                })
                .setNegativeButton("Закрыть", null)
                .show();
    }

    private void updateSelectionLabel() {
        if (selectedRoots.isEmpty()) {
            txtSelectionSummary.setText("Выбрано: ничего");
            return;
        }
        StringBuilder sb = new StringBuilder("Выбрано (" + selectedRoots.size() + "): ");
        int idx = 0;
        for (File f : selectedRoots) {
            if (idx++ > 0) sb.append(", ");
            sb.append(f.getName());
            if (idx >= 4) {
                sb.append("...");
                break;
            }
        }
        txtSelectionSummary.setText(sb.toString());
    }

    private void startSend() {
        if (transferActive) return;
        if (connectedIp == null) {
            Toast.makeText(this, "Сначала подключитесь к ПК (поиск или QR-код)", Toast.LENGTH_SHORT).show();
            return;
        }
        if (selectedRoots.isEmpty()) {
            Toast.makeText(this, "Выберите папки или файлы для отправки", Toast.LENGTH_SHORT).show();
            return;
        }

        transferActive = true;
        transferCancelled.set(false);
        btnCancelTransfer.setVisibility(View.VISIBLE);
        progressBar.setProgress(0);
        boolean isMove = rbMove.isChecked();
        boolean autoSplit = chkAutoSplit.isChecked();
        MediaClassifier.Filter filter = MediaClassifier.Filter.ALL;
        int pos = spinnerCategoryFilter.getSelectedItemPosition();
        if (pos == 1) filter = MediaClassifier.Filter.PHOTO;
        else if (pos == 2) filter = MediaClassifier.Filter.VIDEO;
        else if (pos == 3) filter = MediaClassifier.Filter.SCREENSHOT;
        else if (pos == 4) filter = MediaClassifier.Filter.SCREEN_RECORDING;
        String model = (Build.MANUFACTURER + " " + Build.MODEL).trim();

        PcPushClient.pushBatch(
                connectedIp,
                connectedFsctPort,
                sessionToken,
                model,
                new ArrayList<>(selectedRoots),
                isMove,
                filter,
                autoSplit,
                transferCancelled,
                new PcPushClient.ProgressCallback() {
                    @Override
                    public void onProgress(long doneBytes, long totalBytes, int verifiedFiles, int totalFiles, int failedFiles, double speedBps, String currentFile) {
                        runOnUiThread(() -> {
                            int pct = totalBytes > 0 ? (int) ((doneBytes * 100L) / totalBytes) : 0;
                            progressBar.setProgress(pct);
                            double mbps = speedBps / (1024.0 * 1024.0);
                            txtTransferStats.setText(String.format(
                                    "🚀 %.1f МБ/с • %d%% • Проверено SHA-256: %d/%d (ошибок: %d)\n%s",
                                    mbps, pct, verifiedFiles, totalFiles, failedFiles, currentFile
                            ));
                        });
                    }

                    @Override
                    public void onFinished(boolean cancelled, int verifiedFiles, int failedFiles, String errorMsg) {
                        runOnUiThread(() -> {
                            transferActive = false;
                            btnCancelTransfer.setVisibility(View.GONE);
                            if (cancelled) {
                                txtTransferStats.setText("⏹ Передача остановлена пользователем");
                            } else if (failedFiles == 0) {
                                progressBar.setProgress(100);
                                txtTransferStats.setText("✅ Готово! Подтверждено ПК (SHA-256 + BLAKE3): " + verifiedFiles + " файл(ов), битых: 0");
                                if (isMove) {
                                    selectedRoots.clear();
                                    updateSelectionLabel();
                                }
                            } else {
                                txtTransferStats.setText("⚠ Завершено с ошибками: проверено " + verifiedFiles + ", ошибок " + failedFiles + (errorMsg != null ? "\n" + errorMsg : ""));
                            }
                        });
                    }
                }
        );
    }
}
