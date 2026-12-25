package ai.justhodl.app;

import android.content.Context;
import android.util.Log;
import android.webkit.CookieManager;
import android.webkit.WebResourceResponse;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.FileInputStream;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.HttpURLConnection;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.json.JSONObject;

/**
 * Everything the app asks of the network. The screens ask their own address (/_jh/s/… the site, /_jh/p/… the data proxy,
 * /_jh/b/… the stored files); here the question goes out with this phone's app key and, once the owner has signed in, with his
 * cookie through the site's own door (justhodl.ai/_door/…). So the same screens work with the site's sign-in lock off or on.
 * Each answer is kept: with no signal the last one is given, marked as such.
 */
final class Reads {
    static final String DOOR = "__Secure-jh_door", APP = "__Secure-jh_app";
    private static final long MOST = 120L << 20;
    private static File shelf;

    private Reads() { }

    static void start(Context c) {
        shelf = new File(c.getCacheDir(), "reads");
        if (!shelf.isDirectory() && !shelf.mkdirs()) Log.w("JustHodl", "no place for kept answers");
        new Thread(Reads::tidy, "tidy").start();
    }

    private static void tidy() {
        File[] l = shelf.listFiles();
        if (l == null) return;
        long sum = 0;
        Arrays.sort(l, Comparator.comparingLong(File::lastModified).reversed());
        for (File f : l) { sum += f.length(); if (sum > MOST && !f.delete()) return; }
    }

    static boolean ours(String url) { return url.startsWith(App.SITE + "/"); }

    /** Where a question of the screens really goes, or null. */
    static String place(String path) {
        if (path.length() < 7 || !path.startsWith("/_jh/") || path.charAt(6) != '/') return null;
        String rest = path.substring(7);
        boolean in = !Keys.get("door").isEmpty();
        switch (path.charAt(5)) {
            case 's': return App.SITE + "/" + rest;
            case 'p': return (in ? App.SITE + "/_door/p/" : App.PROXY + "/") + rest;
            case 'b': return (in ? App.SITE + "/_door/b/" : App.BUCKET + "/") + rest;
            default: return null;
        }
    }

    static final class Answer { int status; byte[] body = new byte[0]; String type = ""; boolean old; }

    static HttpURLConnection open(String url, String method) throws IOException {
        HttpURLConnection c = (HttpURLConnection) new URL(url).openConnection();
        c.setRequestMethod(method);
        c.setConnectTimeout(12000);
        c.setReadTimeout(40000);
        c.setInstanceFollowRedirects(false);
        c.setUseCaches(false);
        c.setRequestProperty("User-Agent", "JustHodl/" + BuildConfig.VERSION_NAME + " (Android)");
        if (ours(url)) {
            c.setRequestProperty("X-JH-App", Keys.app());
            String d = Keys.get("door");
            if (!d.isEmpty()) c.setRequestProperty("Cookie", DOOR + "=" + d);
        }
        return c;
    }

    static byte[] all(InputStream in) throws IOException {
        if (in == null) return new byte[0];
        try (InputStream i = in; ByteArrayOutputStream o = new ByteArrayOutputStream(65536)) {
            byte[] b = new byte[32768];
            for (int n; (n = i.read(b)) > 0; ) o.write(b, 0, n);
            return o.toByteArray();
        }
    }

    /** The site gives or renews its cookie: it goes into the locked box, and to the view that shows the site's pages. */
    static void cookies(HttpURLConnection c) {
        if (!ours(c.getURL().toString())) return;
        for (Map.Entry<String, List<String>> h : c.getHeaderFields().entrySet()) {
            if (!"set-cookie".equalsIgnoreCase(h.getKey())) continue;
            for (String v : h.getValue()) {
                if (!v.startsWith(DOOR + "=")) continue;
                String value = v.substring(DOOR.length() + 1).split(";", 2)[0];
                try { Keys.set("door", value); } catch (Exception e) { Log.w("JustHodl", "the site's cookie was not kept: " + e.getClass().getSimpleName()); }
                CookieManager.getInstance().setCookie(App.SITE, v);
                CookieManager.getInstance().flush();
            }
        }
    }

    private static File place(String url, String end) throws IOException {
        try {
            StringBuilder s = new StringBuilder();
            for (byte b : MessageDigest.getInstance("SHA-256").digest(url.getBytes(StandardCharsets.UTF_8))) s.append(Character.forDigit(b >> 4 & 15, 16)).append(Character.forDigit(b & 15, 16));
            return new File(shelf, s.substring(0, 40) + end);
        } catch (java.security.NoSuchAlgorithmException e) { throw new IOException(e); }
    }

    /** One question. kept = only what is on the phone. The key of the shelf is the screens' own path, so signing in keeps it. */
    static Answer get(String path, boolean kept) {
        Answer a = new Answer();
        File body = null, head = null;
        JSONObject had = null;
        try {
            body = place(path, "");
            head = place(path, ".h");
            if (body.isFile() && head.isFile()) had = new JSONObject(new String(all(new FileInputStream(head)), StandardCharsets.UTF_8));
        } catch (Exception e) { had = null; }
        if (kept) { if (had == null) { a.status = 404; return a; } return shelf(a, body, had, false); }
        String url = place(path);
        if (url == null) { a.status = 404; return a; }
        try {
            HttpURLConnection c = open(url, "GET");
            try {
                String tag = had == null ? "" : had.optString("tag");
                if (!tag.isEmpty()) c.setRequestProperty("If-None-Match", tag);
                a.status = c.getResponseCode();
                cookies(c);
                if (a.status == 304 && had != null) return shelf(a, body, had, false);
                a.type = c.getContentType() == null ? "" : c.getContentType();
                a.body = all(a.status >= 400 ? c.getErrorStream() : c.getInputStream());
                if (a.status == 200 && a.body.length > 0 && a.body.length < 12 << 20) keep(body, head, a, c.getHeaderField("ETag"));
                if (a.status >= 500 && had != null) return shelf(a, body, had, true);
                return a;
            } finally { c.disconnect(); }
        } catch (IOException e) {
            if (had != null) return shelf(a, body, had, true);
            a.status = 504;
            return a;
        }
    }

    private static Answer shelf(Answer a, File body, JSONObject had, boolean old) {
        try {
            a.body = all(new FileInputStream(body));
            a.type = had.optString("type");
            a.status = 200;
            a.old = old;
        } catch (IOException e) { a.status = 504; }
        return a;
    }

    private static void keep(File body, File head, Answer a, String tag) {
        try {
            File t = File.createTempFile("part", ".in", shelf);
            try (OutputStream o = new FileOutputStream(t)) { o.write(a.body); }
            JSONObject h = new JSONObject().put("type", a.type).put("tag", tag == null ? "" : tag);
            if (!t.renameTo(body)) { if (!t.delete()) Log.w("JustHodl", "left a part"); return; }
            try (OutputStream o = new FileOutputStream(head)) { o.write(h.toString().getBytes(StandardCharsets.UTF_8)); }
        } catch (Exception e) { Log.w("JustHodl", "an answer was not kept: " + e.getClass().getSimpleName()); }
    }

    static WebResourceResponse forScreens(Answer a) {
        String type = a.type.split(";", 2)[0].trim();
        Map<String, String> h = new HashMap<>();
        h.put("Cache-Control", "no-store");
        if (a.old) h.put("X-JH-Stale", "1");
        return new WebResourceResponse(type.isEmpty() ? "application/octet-stream" : type, a.type.contains("utf-8") || type.endsWith("json") ? "utf-8" : null, a.status < 200 || a.status > 599 || a.status / 100 == 3 ? 502 : a.status, a.status == 200 ? "OK" : "No", h, new ByteArrayInputStream(a.body));
    }

    /** A question with a body, for the sign-in, the site's door and the feed; nowhere else. */
    static Answer post(String url, String method, JSONObject headers, String body) throws IOException {
        String to = url;
        String host = new URL(url).getHost();
        boolean floor = !floor().isEmpty() && url.startsWith(floor());
        if (!url.startsWith("https://") || !(url.startsWith(App.SITE + "/_door/") || url.startsWith(App.SIGN_IN + "/auth/v1/") || floor || url.startsWith(App.PROXY + "/userstore/"))) throw new IOException("not an address of this app: " + host);
        if (url.startsWith(App.PROXY + "/") && !Keys.get("door").isEmpty()) to = App.SITE + "/_door/p" + url.substring(App.PROXY.length());
        HttpURLConnection c = open(to, method);
        try {
            for (java.util.Iterator<String> i = headers.keys(); i.hasNext(); ) { String k = i.next(); if (!"cookie".equalsIgnoreCase(k)) c.setRequestProperty(k, headers.optString(k)); }
            if (!"GET".equals(method)) {
                c.setDoOutput(true);
                byte[] b = body.getBytes(StandardCharsets.UTF_8);
                c.setFixedLengthStreamingMode(b.length);
                try (OutputStream o = c.getOutputStream()) { o.write(b); }
            }
            Answer a = new Answer();
            a.status = c.getResponseCode();
            cookies(c);
            a.type = c.getContentType() == null ? "" : c.getContentType();
            a.body = all(a.status >= 400 ? c.getErrorStream() : c.getInputStream());
            return a;
        } finally { c.disconnect(); }
    }

    /** The feed's address: built in, or as the newest release note says. */
    static String floor() {
        if (!BuildConfig.FLOOR.isEmpty()) return BuildConfig.FLOOR;
        Answer a = get(Update.NOTE, true);
        try { String u = new JSONObject(new String(a.body, StandardCharsets.UTF_8)).optString("community"); return u.matches("https://[a-z0-9]+\\.lambda-url\\.us-east-1\\.on\\.aws/") ? u : ""; } catch (Exception e) { return ""; }
    }
}
