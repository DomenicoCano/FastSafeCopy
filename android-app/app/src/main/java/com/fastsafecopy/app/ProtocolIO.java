package com.fastsafecopy.app;

import org.json.JSONObject;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.Socket;
import java.nio.charset.StandardCharsets;

public final class ProtocolIO {
    private ProtocolIO() {}

    public static void configureSocket(Socket s) throws IOException {
        s.setTcpNoDelay(true);
        s.setReceiveBufferSize(4 * 1024 * 1024);
        s.setSendBufferSize(4 * 1024 * 1024);
        s.setSoTimeout(30_000);
    }

    /**
     * Reads one UTF-8 JSON line without over-reading into a buffer,
     * preserving subsequent raw binary file bytes in the InputStream.
     */
    public static JSONObject readJsonLine(InputStream in) throws Exception {
        ByteArrayOutputStream baos = new ByteArrayOutputStream(256);
        int b;
        while ((b = in.read()) != -1) {
            if (b == '\n') {
                break;
            }
            if (b != '\r') {
                baos.write(b);
            }
            if (baos.size() > 64 * 1024) {
                throw new IOException("Заголовок команды превышает 64 КБ");
            }
        }
        if (baos.size() == 0 && b == -1) {
            return null;
        }
        String line = new String(baos.toByteArray(), StandardCharsets.UTF_8).trim();
        if (line.isEmpty()) {
            return null;
        }
        return new JSONObject(line);
    }

    public static void writeJsonLine(OutputStream out, JSONObject obj) throws IOException {
        byte[] data = (obj.toString() + "\n").getBytes(StandardCharsets.UTF_8);
        out.write(data);
        out.flush();
    }

    public static String bytesToHex(byte[] bytes) {
        char[] hexArray = "0123456789abcdef".toCharArray();
        char[] hexChars = new char[bytes.length * 2];
        for (int j = 0; j < bytes.length; j++) {
            int v = bytes[j] & 0xFF;
            hexChars[j * 2] = hexArray[v >>> 4];
            hexChars[j * 2 + 1] = hexArray[v & 0x0F];
        }
        return new String(hexChars);
    }
}
