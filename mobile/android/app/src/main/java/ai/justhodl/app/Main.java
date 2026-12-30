package ai.justhodl.app;

import android.annotation.SuppressLint;
import android.app.Activity;
import android.content.Intent;
import android.content.pm.PackageManager;
import android.graphics.Color;
import android.graphics.Insets;
import android.net.Uri;
import android.os.Build;
import android.os.Bundle;
import android.util.Log;
import android.view.View;
import android.view.ViewGroup;
import android.view.WindowInsets;
import android.view.WindowInsetsController;
import android.view.WindowManager;
import android.webkit.RenderProcessGoneDetail;
import android.webkit.WebResourceRequest;
import android.webkit.WebResourceResponse;
import android.webkit.WebSettings;
import android.webkit.WebView;
import android.webkit.WebViewClient;
import android.widget.FrameLayout;
import java.io.File;
import java.io.FileInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import org.json.JSONObject;

/** The one window: the app's own screens in a view that can reach nothing but this app. */
public final class Main extends Activity implements Tube.Page {
    static volatile boolean up;
    WebView web;
    Tube tube;
    int askedNotes;
    private boolean ready;
    private final List<String[]> waiting = new ArrayList<>();
    private File screens;
    private String room = "";

    @SuppressLint({"SetJavaScriptEnabled", "AddJavascriptInterface"})
    @Override protected void onCreate(Bundle b) {
        super.onCreate(b);
        if (Build.VERSION.SDK_INT >= 28) { WindowManager.LayoutParams p = getWindow().getAttributes(); p.layoutInDisplayCutoutMode = WindowManager.LayoutParams.LAYOUT_IN_DISPLAY_CUTOUT_MODE_SHORT_EDGES; getWindow().setAttributes(p); }
        WebView.setWebContentsDebuggingEnabled(BuildConfig.TESTING);
        web = new WebView(this);
        web.setBackgroundColor(Color.BLACK);
        web.setOverScrollMode(View.OVER_SCROLL_NEVER);
        web.setVerticalScrollBarEnabled(false);
        FrameLayout all = new FrameLayout(this);
        all.addView(web, new FrameLayout.LayoutParams(-1, -1));
        setContentView(all, new ViewGroup.LayoutParams(-1, -1));
        tube = new Tube(this, all);
        WebSettings s = web.getSettings();
        s.setJavaScriptEnabled(true);
        s.setDomStorageEnabled(true);
        s.setAllowFileAccess(false);
        s.setAllowContentAccess(false);
        s.setTextZoom(100);
        s.setSupportMultipleWindows(false);
        s.setMediaPlaybackRequiresUserGesture(true);
        screens = Update.screens(this);
        web.setWebViewClient(new Screens(this, screens, this::recreate));
        web.addJavascriptInterface(new Bridge(this), "JHNative");
        bars(true);
        web.setOnApplyWindowInsetsListener((v, i) -> { room(i); return i; });
        web.loadUrl(App.HOME + "/index.html");
        came(getIntent());
        Watch.renew(this, false);
        new Thread(() -> {
            JSONObject n = Update.look(this);
            if (n != null) say("update", n.toString());
        }, "update").start();
    }

    @Override protected void onNewIntent(Intent i) { super.onNewIntent(i); setIntent(i); came(i); }
    @Override protected void onStart() { super.onStart(); up = true; Behind.halt(); }
    @Override protected void onStop() { super.onStop(); up = false; tube.close(); if (!isChangingConfigurations()) { Watch.renew(this, true); Behind.plan(this, 90000L); } }
    @Override protected void onResume() { super.onResume(); web.onResume(); }
    @Override protected void onPause() { web.onPause(); super.onPause(); }
    @Override protected void onDestroy() { tube.close(); ((ViewGroup) web.getParent()).removeView(web); web.destroy(); super.onDestroy(); }

    /** What opened the app: the way back from signing in, a tapped notification, a chart link inside a page of the site. */
    private void came(Intent i) {
        if (i == null) return;
        try {
            Uri u = i.getData();
            if (u != null && "ai.justhodl.app".equals(u.getScheme()) && "signin".equals(u.getHost())) say("link", JSONObject.quote(u.toString()));
            JSONObject o = new JSONObject();
            String shared = Intent.ACTION_SEND.equals(i.getAction()) ? i.getStringExtra(Intent.EXTRA_TEXT) : null;
            if (shared != null) o.put("shared", shared.length() > 500 ? shared.substring(0, 500) : shared);
            for (String k : new String[]{"sym", "tab"}) if (i.getStringExtra(k) != null) o.put(k, i.getStringExtra(k));
            if (o.length() > 0) say("open", o.toString());
        } catch (Exception e) { Log.w("JustHodl", "could not read what opened the app"); }
        i.setData(null);
        if (Intent.ACTION_SEND.equals(i.getAction())) { i.setAction(Intent.ACTION_MAIN); i.removeExtra(Intent.EXTRA_TEXT); }
        i.removeExtra("sym");
        i.removeExtra("tab");
    }

    void ready() { runOnUiThread(() -> { ready = true; for (String[] w : waiting) tell(w[0], w[1]); waiting.clear(); if (!room.isEmpty()) tell("room", room); }); }

    /** Something the phone has to say; json is a JSON value. Kept until the screens listen. */
    void say(String name, String json) { runOnUiThread(() -> { if (ready) tell(name, json); else waiting.add(new String[]{name, json}); }); }
    private void tell(String name, String json) { web.evaluateJavascript("window.__jhsay(" + JSONObject.quote(name) + "," + safe(json) + ")", null); }
    @Override public android.content.Context at() { return this; }
    @Override public void answer(int id, boolean ok, Object v) {
        String j = v == null ? "null" : v instanceof String ? JSONObject.quote((String) v) : v.toString();
        runOnUiThread(() -> web.evaluateJavascript("window.__jhn(" + id + "," + ok + "," + safe(j) + ")", null));
    }
    static String safe(String j) { return j.replace("\u2028", "\\u2028").replace("\u2029", "\\u2029"); }

    @SuppressWarnings("deprecation")
    void bars(boolean shown) {
        View d = getWindow().getDecorView();
        if (Build.VERSION.SDK_INT >= 30) {
            getWindow().setDecorFitsSystemWindows(false);
            WindowInsetsController c = d.getWindowInsetsController();
            if (c == null) return;
            c.setSystemBarsAppearance(0, WindowInsetsController.APPEARANCE_LIGHT_STATUS_BARS | WindowInsetsController.APPEARANCE_LIGHT_NAVIGATION_BARS);
            c.setSystemBarsBehavior(WindowInsetsController.BEHAVIOR_SHOW_TRANSIENT_BARS_BY_SWIPE);
            // only the clock's bar: hiding the lower one as well makes Android lay an explanation over the chart
            if (shown) c.show(WindowInsets.Type.statusBars()); else c.hide(WindowInsets.Type.statusBars());
        } else d.setSystemUiVisibility(View.SYSTEM_UI_FLAG_LAYOUT_STABLE | View.SYSTEM_UI_FLAG_LAYOUT_FULLSCREEN | View.SYSTEM_UI_FLAG_LAYOUT_HIDE_NAVIGATION | (shown ? 0 : View.SYSTEM_UI_FLAG_FULLSCREEN | View.SYSTEM_UI_FLAG_HIDE_NAVIGATION | View.SYSTEM_UI_FLAG_IMMERSIVE_STICKY));
    }

    /** How much of the screen the phone's own bars, its camera and the keyboard take, in the page's units. */
    @SuppressWarnings("deprecation")
    private void room(WindowInsets i) {
        int top, bottom, keys;
        if (Build.VERSION.SDK_INT >= 30) {
            Insets b = i.getInsets(WindowInsets.Type.systemBars() | WindowInsets.Type.displayCutout());
            top = b.top; bottom = b.bottom; keys = i.getInsets(WindowInsets.Type.ime()).bottom;
        } else { top = i.getSystemWindowInsetTop(); int all = i.getSystemWindowInsetBottom(); bottom = i.getStableInsetBottom(); keys = all > bottom ? all : 0; }
        float d = getResources().getDisplayMetrics().density;
        String r = "{\"top\":" + Math.round(top / d) + ",\"bottom\":" + Math.round(bottom / d) + ",\"keys\":" + Math.round(keys / d) + "}";
        if (!r.equals(room)) { room = r; if (ready) tell("room", r); }
    }

    @SuppressWarnings("deprecation")
    @SuppressLint("GestureBackNavigation")
    @Override public void onBackPressed() { if (ready) say("back", "null"); else super.onBackPressed(); }

    @Override public void onRequestPermissionsResult(int code, String[] p, int[] r) {
        super.onRequestPermissionsResult(code, p, r);
        if (code == 5 && askedNotes > 0) { answer(askedNotes, true, r.length > 0 && r[0] == PackageManager.PERMISSION_GRANTED ? "granted" : "denied"); askedNotes = 0; }
    }

    static final class Screens extends WebViewClient {
        private final android.content.Context c;
        private final File screens;
        private final Runnable gone;
        Screens(android.content.Context c, File screens, Runnable gone) { this.c = c; this.screens = screens; this.gone = gone; }
        private WebResourceResponse no(int status) { return new WebResourceResponse("text/plain", "utf-8", status, "No", Collections.singletonMap("Cache-Control", "no-store"), new java.io.ByteArrayInputStream(new byte[0])); }

        @Override public WebResourceResponse shouldInterceptRequest(WebView v, WebResourceRequest q) {
            Uri u = q.getUrl();
            if ("data".equals(u.getScheme()) || "blob".equals(u.getScheme())) return null;
            if (!q.getUrl().toString().startsWith(App.HOME + "/") || !"GET".equals(q.getMethod())) return no(403);
            String path = u.getEncodedPath() == null ? "/" : u.getEncodedPath();
            if (path.startsWith("/_jh/")) {
                String query = u.getEncodedQuery();
                boolean kept = "_kept=1".equals(query);
                return Reads.forScreens(Reads.get(path + (query == null || kept ? "" : "?" + query), kept));
            }
            String n = path.substring(1);
            if (!n.matches("[A-Za-z0-9][A-Za-z0-9._-]*")) return no(404);
            try {
                InputStream i = screens != null ? new FileInputStream(new File(screens, n)) : c.getAssets().open("ui/" + n);
                String t = n.endsWith(".html") ? "text/html" : n.endsWith(".js") ? "text/javascript" : n.endsWith(".css") ? "text/css" : n.endsWith(".woff2") ? "font/woff2" : "application/json";
                return new WebResourceResponse(t, t.startsWith("font") ? null : "utf-8", 200, "OK", Collections.singletonMap("Cache-Control", "no-store"), i);
            } catch (IOException e) { return no(404); }
        }
        @Override public boolean shouldOverrideUrlLoading(WebView v, WebResourceRequest q) { return !q.getUrl().toString().startsWith(App.HOME + "/index.html"); }

        /** Android took the page's memory back: the window starts again where the screens were kept. */
        @Override public boolean onRenderProcessGone(WebView v, RenderProcessGoneDetail d) { Log.w("JustHodl", "the page's process ended, crash " + d.didCrash()); gone.run(); return true; }
    }
}
