package ai.justhodl.app;

import android.Manifest;
import android.app.Activity;
import android.content.ContentResolver;
import android.content.ContentValues;
import android.content.Intent;
import android.content.pm.ActivityInfo;
import android.content.pm.PackageManager;
import android.net.Uri;
import android.os.Build;
import android.os.Bundle;
import android.provider.MediaStore;
import android.util.Base64;
import android.view.HapticFeedbackConstants;
import android.view.WindowManager;
import android.webkit.JavascriptInterface;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import org.json.JSONArray;
import org.json.JSONObject;

/** What the app's own screens may ask of the phone. Only the main view has it, and only the app's own screens load there. */
final class Bridge {
    private final Main m;
    private final ExecutorService work = Executors.newFixedThreadPool(4);

    Bridge(Main m) { this.m = m; }

    @JavascriptInterface public void call(int id, String what, String args) {
        work.execute(() -> {
            try {
                Object r = go(id, what, new JSONObject(args));
                if (r != LATER) m.answer(id, true, r);
            } catch (Exception e) { m.answer(id, false, e.getMessage() == null ? e.getClass().getSimpleName() : e.getMessage()); }
        });
    }
    private static final Object LATER = new Object();

    private Object go(int id, String what, JSONObject a) throws Exception {
        switch (what) {
            case "info": case "keyGet": case "keySet": case "post": return plain(m, what, a);
            case "buzz": {
                boolean ok = "ok".equals(a.optString("kind"));
                m.runOnUiThread(() -> m.web.performHapticFeedback(ok ? (Build.VERSION.SDK_INT >= 30 ? HapticFeedbackConstants.CONFIRM : HapticFeedbackConstants.VIRTUAL_KEY) : HapticFeedbackConstants.CLOCK_TICK));
                return true;
            }
            case "site": m.startActivity(new Intent(m, Site.class).putExtra("url", a.getString("url")).putExtra("title", a.optString("title"))); return true;
            case "tab": tab(m, a.getString("url")); return true;
            case "share": share(a); return true;
            case "save": return save(a);
            case "alerts": return Watch.alerts(m, a.getJSONArray("list") == null ? new JSONArray() : a.getJSONArray("list"));
            case "notify": {
                if (Build.VERSION.SDK_INT < 33 || m.checkSelfPermission(Manifest.permission.POST_NOTIFICATIONS) == PackageManager.PERMISSION_GRANTED) return "granted";
                m.askedNotes = id;
                m.runOnUiThread(() -> m.requestPermissions(new String[]{Manifest.permission.POST_NOTIFICATIONS}, 5));
                return LATER;
            }
            case "turn": {
                boolean w = a.optBoolean("wide");
                m.runOnUiThread(() -> { m.setRequestedOrientation(w ? ActivityInfo.SCREEN_ORIENTATION_SENSOR_LANDSCAPE : ActivityInfo.SCREEN_ORIENTATION_PORTRAIT); m.bars(!w); });
                return true;
            }
            case "tube": m.runOnUiThread(() -> tube(m, m.tube, id, a, m.getWindow())); return LATER;     // a page of YouTube behind the screens (Tube.java)
            case "behind": Behind.choose(m, a.optBoolean("on"), a.optBoolean("data")); return true;      // the same while the app is closed (Behind.java)
            case "ready": m.ready(); return true;
            case "leave": m.runOnUiThread(() -> m.moveTaskToBack(true)); return true;
            case "update": {
                JSONObject n = Update.look(m);
                if (a.optBoolean("go") && n != null) { Update.install(m, n); return true; }
                return n == null ? JSONObject.NULL : n;
            }
            default: throw new IOException("This needs a newer version of the app.");
        }
    }

    /** What the reading page may ask for with and without the app's window. */
    static Object plain(android.content.Context m, String what, JSONObject a) throws Exception {
        switch (what) {
            case "info": return new JSONObject().put("version", BuildConfig.VERSION_NAME).put("code", BuildConfig.VERSION_CODE).put("sdk", Build.VERSION.SDK_INT).put("device", Build.MODEL);
            case "keyGet": return Keys.get("js." + a.getString("name"));
            case "keySet": {
                Keys.set("js." + a.getString("name"), a.optString("value"));
                if ("floor".equals(a.getString("name"))) { Keys.set("floor", a.optString("value")); Watch.plan(m); }
                return true;
            }
            case "post": {
                try {
                    Reads.Answer r = Reads.post(a.getString("url"), a.optString("method", "POST"), a.optJSONObject("headers") == null ? new JSONObject() : a.getJSONObject("headers"), a.optString("body"));
                    if (a.getString("url").equals(App.SITE + "/_door/out")) Keys.set("door", "");
                    return new JSONObject().put("status", r.status).put("body", new String(r.body, StandardCharsets.UTF_8));
                } catch (IOException e) {
                    if (String.valueOf(e.getMessage()).startsWith("not an address")) throw e;
                    return new JSONObject().put("status", 0).put("body", "");
                }
            }
            default: throw new IOException("This needs a newer version of the app.");
        }
    }
    static void tube(Tube.Page m, Tube t, int id, JSONObject a, android.view.Window w) {
        String todo = a.optString("do");
        try {
            switch (todo) {
                case "open": t.open(a.getString("url")); m.answer(id, true, true); return;
                case "js": t.js(id, a.getString("code")); return;
                case "close": t.close(); m.answer(id, true, true); return;
                case "awake": if (w == null) { m.answer(id, true, true); return; } if (a.optBoolean("on")) w.addFlags(WindowManager.LayoutParams.FLAG_KEEP_SCREEN_ON); else w.clearFlags(WindowManager.LayoutParams.FLAG_KEEP_SCREEN_ON); m.answer(id, true, true); return;
                default: m.answer(id, true, new JSONObject().put("metered", t.metered()));
            }
        } catch (Exception e) { m.answer(id, false, String.valueOf(e.getMessage())); }
    }

    /** A page that is not ours opens in the phone's own browser, as a tab over the app. */
    static void tab(Activity a, String url) throws IOException {
        if (!url.startsWith("https://")) throw new IOException("Only https pages open.");
        Bundle none = new Bundle();
        none.putBinder("android.support.customtabs.extra.SESSION", null);
        Intent i = new Intent(Intent.ACTION_VIEW, Uri.parse(url)).putExtras(none).putExtra("android.support.customtabs.extra.TOOLBAR_COLOR", 0xFF000000).putExtra("androidx.browser.customtabs.extra.COLOR_SCHEME", 2);
        try { a.startActivity(i); } catch (android.content.ActivityNotFoundException e) { throw new IOException("There is no browser on this phone."); }
    }

    private static byte[] picture(JSONObject a) throws Exception {
        byte[] b = Base64.decode(a.getString("image"), Base64.DEFAULT);
        if (b.length < 8 || b[0] != (byte) 0x89 || b[1] != 'P') throw new IOException("The picture did not come through.");
        return b;
    }

    private void share(JSONObject a) throws Exception {
        Intent i = new Intent(Intent.ACTION_SEND);
        String text = a.optString("text");
        if (!text.isEmpty()) i.putExtra(Intent.EXTRA_TEXT, text);
        if (a.optString("image").isEmpty()) i.setType("text/plain");
        else {
            Uri u = Files.put(m, a.optString("name", "chart.png"), picture(a));
            i.setType("image/png").putExtra(Intent.EXTRA_STREAM, u).addFlags(Intent.FLAG_GRANT_READ_URI_PERMISSION);
            i.setClipData(android.content.ClipData.newRawUri("", u));
        }
        m.startActivity(Intent.createChooser(i, null).addFlags(Intent.FLAG_GRANT_READ_URI_PERMISSION));
    }

    private boolean save(JSONObject a) throws Exception {
        if (Build.VERSION.SDK_INT < 29) { share(a); return true; }
        ContentValues v = new ContentValues();
        v.put(MediaStore.Images.Media.DISPLAY_NAME, a.optString("name", "chart.png"));
        v.put(MediaStore.Images.Media.MIME_TYPE, "image/png");
        v.put(MediaStore.Images.Media.RELATIVE_PATH, "Pictures/JustHodl");
        ContentResolver r = m.getContentResolver();
        Uri u = r.insert(MediaStore.Images.Media.getContentUri(MediaStore.VOLUME_EXTERNAL_PRIMARY), v);
        if (u == null) throw new IOException("The picture could not be saved.");
        try (OutputStream o = r.openOutputStream(u)) { if (o == null) throw new IOException("The picture could not be saved."); o.write(picture(a)); }
        return true;
    }
}
