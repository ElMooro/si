package ai.justhodl.app;

import android.app.Activity;
import android.app.PendingIntent;
import android.content.Context;
import android.content.Intent;
import android.content.pm.PackageInfo;
import android.content.pm.PackageInstaller;
import android.content.pm.PackageManager;
import android.content.pm.Signature;
import android.net.Uri;
import android.os.Build;
import android.provider.Settings;
import android.util.Base64;
import android.util.Log;
import java.io.ByteArrayInputStream;
import java.io.File;
import java.io.FileInputStream;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.HttpURLConnection;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.cert.Certificate;
import java.security.cert.CertificateFactory;
import java.util.Iterator;
import org.json.JSONObject;

/**
 * New versions. The screens (mobile/ui) come by themselves and are used from the next start; the shell is an ordinary Android
 * install: by itself while the app is not on the screen (Khalid, 2026-12-28: "My app should update automatically"), or on the Update button.
 * Both count only when signed with the same key as the app that is installed, and only when newer.
 * data/desktop/phone/latest.json: {version, code, apk, sha256, community, ui: {version, needs, url, sig}}
 */
final class Update {
    static final String NOTE = "/_jh/b/data/desktop/phone/latest.json";
    private static final int SHELL = 1;            // what the screens may ask of the shell; a bundle that needs more waits for the install

    private Update() { }

    static int uiVersion(File d) {
        try (InputStream i = new FileInputStream(new File(d, "ui.json"))) { return Integer.parseInt(new JSONObject(new String(Reads.all(i), StandardCharsets.UTF_8)).optString("version", "0")); } catch (Exception e) { return -1; }
    }

    static File uiFolder(Context c) { return new File(c.getFilesDir(), "ui"); }

    /** The newest screens on the phone: null = those built into the app. */
    static File screens(Context c) {
        File best = null;
        int v = 0;
        try (InputStream i = c.getAssets().open("ui/ui.json")) { v = Integer.parseInt(new JSONObject(new String(Reads.all(i), StandardCharsets.UTF_8)).optString("version", "0")); } catch (Exception e) { Log.w("JustHodl", "own screens without a version"); }
        File[] l = uiFolder(c).listFiles();
        if (l != null) for (File d : l) { int n = uiVersion(d); if (n > v) { v = n; best = d; } }
        return best;
    }

    /** Asks once; brings new screens; says whether a new shell waits. */
    static JSONObject look(Context c) {
        try {
            byte[] w = next(c, "latest.json");
            if (w == null) { Reads.Answer a = Reads.get(NOTE, false); if (a.status != 200) return null; w = a.body; }
            JSONObject n = new JSONObject(new String(w, StandardCharsets.UTF_8)), ui = n.optJSONObject("ui");
            if (ui != null && ui.optInt("needs", 99) <= SHELL) bring(c, ui);
            return n.optInt("code") > BuildConfig.VERSION_CODE ? n : null;
        } catch (Exception e) { Log.w("JustHodl", "no word on updates: " + e.getClass().getSimpleName()); return null; }
    }

    /** The test's copy of the app may find the next version in its own folder; the released one always asks our own address. */
    private static byte[] next(Context c, String name) {
        File f = new File(c.getFilesDir(), "next/" + name);
        if (!BuildConfig.TESTING || !f.exists()) return null;
        try (InputStream i = new FileInputStream(f)) { return Reads.all(i); } catch (IOException e) { return null; }
    }

    /**
     * Android lets an app renew itself without a question when it says so (UPDATE_PACKAGES_WITHOUT_USER_ACTION) and the owner once allowed it to
     * install its updates. Putting it in closes the app, so this happens only while it is not on the screen. Three tries for each version.
     */
    static void quietly(Context c) {
        try {
            JSONObject n = look(c);
            if (n == null || Main.up || Build.VERSION.SDK_INT < 31 || !c.getPackageManager().canRequestPackageInstalls()) return;
            String k = "put." + n.getInt("code");
            int tries = Watch.box(c).getInt(k, 0);
            if (tries >= 3) return;
            Watch.box(c).edit().putInt(k, tries + 1).commit();
            install(c, n);
        } catch (Exception e) { Log.w("JustHodl", "not renewed: " + e); }
    }

    @SuppressWarnings("deprecation")
    static byte[] ownCert(Context c) throws Exception {
        PackageManager p = c.getPackageManager();
        Signature[] s;
        if (Build.VERSION.SDK_INT >= 28) {
            PackageInfo i = p.getPackageInfo(c.getPackageName(), PackageManager.GET_SIGNING_CERTIFICATES);
            s = i.signingInfo.getApkContentsSigners();
        } else s = p.getPackageInfo(c.getPackageName(), PackageManager.GET_SIGNATURES).signatures;
        return s[0].toByteArray();
    }

    private static byte[] fetch(String key, int most) throws IOException {
        if (!key.matches("data/desktop/phone/[A-Za-z0-9._-]+")) throw new IOException("not a file of ours");
        String url = Reads.place("/_jh/b/" + key);
        HttpURLConnection h = Reads.open(url, "GET");
        try {
            if (h.getResponseCode() != 200) throw new IOException("status " + h.getResponseCode());
            byte[] b = Reads.all(h.getInputStream());
            if (b.length > most) throw new IOException("too large");
            return b;
        } finally { h.disconnect(); }
    }

    private static synchronized void bring(Context c, JSONObject ui) throws Exception {
        int v = ui.getInt("version");
        File now = screens(c), to = new File(uiFolder(c), String.valueOf(v));
        int have = now == null ? builtIn(c) : uiVersion(now);
        if (v <= have) return;
        byte[] b = fetch(ui.getString("url"), 12 << 20);
        Certificate cert = CertificateFactory.getInstance("X.509").generateCertificate(new ByteArrayInputStream(ownCert(c)));
        java.security.Signature s = java.security.Signature.getInstance("SHA256withRSA");
        s.initVerify(cert.getPublicKey());
        s.update(b);
        if (!s.verify(Base64.decode(ui.getString("sig"), Base64.DEFAULT))) throw new IOException("not signed by us");
        JSONObject files = new JSONObject(new String(b, StandardCharsets.UTF_8));
        File part = new File(uiFolder(c), "part");
        wipe(part);
        if (!part.mkdirs()) throw new IOException("no folder");
        for (Iterator<String> i = files.keys(); i.hasNext(); ) {
            String n = i.next();
            if (!n.matches("[A-Za-z0-9][A-Za-z0-9._-]*") || n.equals("ui.json")) continue;
            try (OutputStream o = new FileOutputStream(new File(part, n))) { o.write(Base64.decode(files.getString(n), Base64.DEFAULT)); }
        }
        // ui.json last: a folder without it is never used
        try (OutputStream o = new FileOutputStream(new File(part, "ui.json"))) { o.write(("{\"version\":\"" + v + "\"}").getBytes(StandardCharsets.UTF_8)); }
        wipe(to);
        if (!part.renameTo(to)) throw new IOException("not put in place");
        File[] l = uiFolder(c).listFiles();
        if (l != null) for (File d : l) if (uiVersion(d) < have) wipe(d);
        Log.i("JustHodl", "new screens " + v);
    }

    static int builtIn(Context c) { try (InputStream i = c.getAssets().open("ui/ui.json")) { return Integer.parseInt(new JSONObject(new String(Reads.all(i), StandardCharsets.UTF_8)).optString("version", "0")); } catch (Exception e) { return 0; } }

    static void wipe(File d) {
        File[] l = d.listFiles();
        if (l != null) for (File f : l) wipe(f);
        if (d.exists() && !d.delete()) Log.w("JustHodl", "not removed " + d.getName());
    }

    /** A new shell: fetched, checked against the note, then Android itself asks the owner and checks the signature. */
    static void install(Context a, JSONObject n) throws Exception {
        boolean asked = a instanceof Activity;
        if (!a.getPackageManager().canRequestPackageInstalls()) {
            if (asked) ((Activity) a).runOnUiThread(() -> a.startActivity(new Intent(Settings.ACTION_MANAGE_UNKNOWN_APP_SOURCES, Uri.parse("package:" + a.getPackageName()))));
            throw new IOException("Allow JustHodl to install its updates, then tap again.");
        }
        byte[] here = next(a, "JustHodl.apk"), b = here != null ? here : fetch(n.getString("apk"), 60 << 20);
        StringBuilder x = new StringBuilder();
        for (byte y : MessageDigest.getInstance("SHA-256").digest(b)) x.append(Character.forDigit(y >> 4 & 15, 16)).append(Character.forDigit(y & 15, 16));
        if (!x.toString().equals(n.getString("sha256"))) throw new IOException("The update did not arrive whole. Try again.");
        PackageInstaller p = a.getPackageManager().getPackageInstaller();
        PackageInstaller.SessionParams q = new PackageInstaller.SessionParams(PackageInstaller.SessionParams.MODE_FULL_INSTALL);
        q.setAppPackageName(a.getPackageName());
        if (Build.VERSION.SDK_INT >= 31) q.setRequireUserAction(PackageInstaller.SessionParams.USER_ACTION_NOT_REQUIRED);
        int id = p.createSession(q);
        try (PackageInstaller.Session s = p.openSession(id)) {
            try (OutputStream o = s.openWrite("app", 0, b.length)) { o.write(b); s.fsync(o); }
            if (!asked && Main.up) { s.abandon(); return; }                                       // he came back meanwhile: the next time
            s.commit(PendingIntent.getBroadcast(a, id, new Intent(a, Installed.class), PendingIntent.FLAG_UPDATE_CURRENT | (Build.VERSION.SDK_INT >= 31 ? PendingIntent.FLAG_MUTABLE : 0)).getIntentSender());
        }
    }
}
