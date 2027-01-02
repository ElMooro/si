package ai.justhodl.app;

import android.annotation.SuppressLint;
import android.net.ConnectivityManager;
import android.net.Uri;
import android.view.ViewGroup;
import android.webkit.PermissionRequest;
import android.webkit.RenderProcessGoneDetail;
import android.webkit.WebChromeClient;
import android.webkit.WebResourceError;
import android.webkit.WebResourceRequest;
import android.webkit.WebResourceResponse;
import android.webkit.WebSettings;
import android.webkit.WebView;
import android.webkit.WebViewClient;
import android.widget.FrameLayout;
import java.io.ByteArrayInputStream;
import java.io.File;
import java.io.FileInputStream;
import java.io.IOException;
import java.util.regex.Pattern;
import org.json.JSONObject;
import org.json.JSONTokener;

/**
 * One page of YouTube behind the app's own screens (Khalid, 2026-12-28: "Yes add it to my phone"): the app opens a video on this phone's own
 * connection and reads its captions, as the Windows app does on his computer. Only YouTube opens in it. It has no way into the app, signs in
 * nowhere, makes no sound, and is gone as soon as the app leaves the screen. Everything here runs on the phone's main thread.
 */
final class Tube {
    /** Who opens it: the app's window, or the reading that goes on while the app is closed (Behind.java). */
    interface Page { android.content.Context at(); void answer(int id, boolean ok, Object v); }
    private static final Pattern OURS = Pattern.compile("(?:.+\\.)?youtube\\.com");
    private final Page m;
    private final FrameLayout under;
    private WebView web;
    private String failed = "";

    Tube(Page m, FrameLayout under) { this.m = m; this.under = under; }

    boolean metered() { ConnectivityManager c = m.at().getSystemService(ConnectivityManager.class); return c == null || c.isActiveNetworkMetered(); }

    @SuppressLint("SetJavaScriptEnabled")
    void open(String url) throws IOException {
        if (!url.startsWith("https://www.youtube.com/")) throw new IOException("Only YouTube opens here.");
        close();
        failed = "";
        web = new WebView(m.at());
        WebSettings s = web.getSettings();
        s.setJavaScriptEnabled(true);
        s.setDomStorageEnabled(true);
        s.setAllowFileAccess(false);
        s.setAllowContentAccess(false);
        s.setUseWideViewPort(true);
        s.setLoadWithOverviewMode(true);
        s.setSupportMultipleWindows(false);
        s.setLoadsImagesAutomatically(false);                                                   // pictures are not read, so they cost no data
        s.setMediaPlaybackRequiresUserGesture(true);                                            // a video may play here only without its sound
        // the page a computer gets, as Chrome's own "Desktop site" asks for it: the list of what is said stands only there
        s.setUserAgentString(s.getUserAgentString().replaceFirst("\\(Linux; Android[^)]*\\)", "(X11; Linux x86_64)").replace(" Version/4.0", "").replace(" Mobile", ""));
        web.setWebChromeClient(new WebChromeClient() { @Override public void onPermissionRequest(PermissionRequest r) { r.deny(); } });
        web.setWebViewClient(new WebViewClient() {
            @Override public boolean shouldOverrideUrlLoading(WebView v, WebResourceRequest q) { return q.isForMainFrame() && !ours(q.getUrl()); }
            @Override public WebResourceResponse shouldInterceptRequest(WebView v, WebResourceRequest q) { return BuildConfig.TESTING ? stand(q.getUrl()) : null; }
            @Override public void onReceivedError(WebView v, WebResourceRequest q, WebResourceError e) { if (q.isForMainFrame()) failed = String.valueOf(e.getDescription()); }
            @Override public boolean onRenderProcessGone(WebView v, RenderProcessGoneDetail d) { if (v == web) close(); return true; }
        });
        under.addView(web, 0, new FrameLayout.LayoutParams(-1, -1));
        web.loadUrl(url);
    }

    /** Runs one of the app's own reading scripts in that page; the answer comes back as text. */
    void js(int id, String code) {
        if (web == null) { m.answer(id, false, "closed"); return; }
        if (!failed.isEmpty()) { m.answer(id, false, "net " + failed); return; }
        String at = web.getUrl();
        if (at == null || !ours(Uri.parse(at))) { m.answer(id, true, ""); return; }
        web.evaluateJavascript(code, v -> {
            Object o;
            try { o = v == null ? "" : new JSONTokener(v).nextValue(); } catch (org.json.JSONException e) { o = ""; }
            m.answer(id, true, o == null || o == JSONObject.NULL ? "" : o);
        });
    }

    void close() {
        if (web == null) return;
        WebView w = web;
        web = null;
        under.removeView(w);
        w.stopLoading();
        w.destroy();
        if (w.getParent() instanceof ViewGroup) ((ViewGroup) w.getParent()).removeView(w);
    }

    private static boolean ours(Uri u) { return "https".equals(u.getScheme()) && u.getHost() != null && OURS.matcher(u.getHost()).matches(); }

    /** The test's copy of the app never opens YouTube: pages that the test put on the phone stand in for it. */
    private WebResourceResponse stand(Uri u) {
        String p = u.getPath() == null ? "/" : u.getPath(), n = p.equals("/watch") ? "watch.html" : p.equals("/playlist") ? "playlist.html" : p.equals("/results") ? "results.html" : p.startsWith("/@") ? "channel.html" : p.endsWith("/timedtext") ? "timedtext.json" : "none";
        try { return new WebResourceResponse(n.endsWith(".html") ? "text/html" : "application/json", "utf-8", new FileInputStream(new File(m.at().getFilesDir(), "tube/" + n))); } catch (IOException e) { return new WebResourceResponse("text/plain", "utf-8", 404, "No", null, new ByteArrayInputStream(new byte[0])); }
    }
}
