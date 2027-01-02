package ai.justhodl.app;

import android.annotation.SuppressLint;
import android.app.Activity;
import android.content.Intent;
import android.graphics.Bitmap;
import android.graphics.Color;
import android.graphics.Insets;
import android.graphics.Typeface;
import android.net.Uri;
import android.os.Build;
import android.os.Bundle;
import android.text.TextUtils;
import android.view.Gravity;
import android.view.View;
import android.view.ViewGroup;
import android.view.WindowInsets;
import android.webkit.CookieManager;
import android.webkit.RenderProcessGoneDetail;
import android.webkit.WebChromeClient;
import android.webkit.WebResourceRequest;
import android.webkit.WebSettings;
import android.webkit.WebView;
import android.webkit.WebViewClient;
import android.widget.FrameLayout;
import android.widget.LinearLayout;
import android.widget.TextView;
import java.io.IOException;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/** Any page of justhodl.ai, inside the app: with this phone's app key and the owner's sign-in, and nothing of the app itself. */
public final class Site extends Activity {
    private static final Pattern CHART = Pattern.compile("[?#&](?:s|symbol)=([^&#]+)");
    private WebView web;
    private TextView title;
    private View line;

    private int dp(float v) { return Math.round(v * getResources().getDisplayMetrics().density); }

    private TextView knob(String sign, String says, View.OnClickListener go) {
        TextView t = new TextView(this);
        t.setText(sign);
        t.setContentDescription(says);
        t.setTextColor(Color.WHITE);
        t.setTextSize(24);
        t.setGravity(Gravity.CENTER);
        t.setOnClickListener(go);
        return t;
    }

    @SuppressLint("SetJavaScriptEnabled")
    @SuppressWarnings("deprecation")
    @Override protected void onCreate(Bundle b) {
        super.onCreate(b);
        String url = getIntent().getStringExtra("url"), name = getIntent().getStringExtra("title");
        if (url == null || !Reads.ours(url)) { finish(); return; }
        LinearLayout all = new LinearLayout(this);
        all.setOrientation(LinearLayout.VERTICAL);
        all.setBackgroundColor(Color.BLACK);
        LinearLayout top = new LinearLayout(this);
        top.setGravity(Gravity.CENTER_VERTICAL);
        top.addView(knob("‹", "Back", v -> back()), new LinearLayout.LayoutParams(dp(48), dp(48)));
        title = new TextView(this);
        title.setTextColor(Color.WHITE);
        title.setTextSize(17);
        title.setTypeface(Typeface.create("sans-serif-medium", Typeface.NORMAL));
        title.setSingleLine(true);
        title.setEllipsize(TextUtils.TruncateAt.END);
        title.setText(name == null || name.isEmpty() ? "JustHodl" : name);
        top.addView(title, new LinearLayout.LayoutParams(0, -2, 1));
        top.addView(knob("×", "Close", v -> finish()), new LinearLayout.LayoutParams(dp(48), dp(48)));
        all.addView(top);
        FrameLayout hold = new FrameLayout(this);
        web = new WebView(this);
        web.setBackgroundColor(Color.BLACK);
        hold.addView(web);
        line = new View(this);
        line.setBackgroundColor(0xFFE9BD62);
        hold.addView(line, new FrameLayout.LayoutParams(0, dp(2)));
        all.addView(hold, new LinearLayout.LayoutParams(-1, 0, 1));
        setContentView(all);
        all.setOnApplyWindowInsetsListener((v, i) -> {
            if (Build.VERSION.SDK_INT >= 30) { Insets x = i.getInsets(WindowInsets.Type.systemBars() | WindowInsets.Type.displayCutout() | WindowInsets.Type.ime()); v.setPadding(x.left, x.top, x.right, x.bottom); }
            else v.setPadding(i.getSystemWindowInsetLeft(), i.getSystemWindowInsetTop(), i.getSystemWindowInsetRight(), i.getSystemWindowInsetBottom());
            return i;
        });
        WebView.setWebContentsDebuggingEnabled(BuildConfig.TESTING);
        WebSettings s = web.getSettings();
        s.setJavaScriptEnabled(true);
        s.setDomStorageEnabled(true);
        s.setAllowFileAccess(false);
        s.setAllowContentAccess(false);
        s.setUseWideViewPort(true);
        s.setLoadWithOverviewMode(true);
        s.setBuiltInZoomControls(true);
        s.setDisplayZoomControls(false);
        s.setUserAgentString(s.getUserAgentString() + " JustHodl/" + BuildConfig.VERSION_NAME);
        CookieManager c = CookieManager.getInstance();
        c.setAcceptCookie(true);
        c.setCookie(App.SITE, Reads.APP + "=" + Keys.app() + "; Path=/; Max-Age=34473600; Secure; HttpOnly; SameSite=Lax");
        String door = Keys.get("door");
        c.setCookie(App.SITE, Reads.DOOR + "=" + door + "; Path=/; Max-Age=" + (door.isEmpty() ? 0 : 15552000) + "; Secure; HttpOnly; SameSite=Lax");
        web.setWebChromeClient(new WebChromeClient() {
            @Override public void onProgressChanged(WebView v, int p) { ViewGroup.LayoutParams l = line.getLayoutParams(); l.width = hold.getWidth() * p / 100; line.setLayoutParams(l); line.setVisibility(p >= 100 ? View.GONE : View.VISIBLE); }
        });
        web.setWebViewClient(new WebViewClient() {
            @Override public boolean shouldOverrideUrlLoading(WebView v, WebResourceRequest q) {
                String u = q.getUrl().toString();
                if (!q.isForMainFrame()) return false;
                if (Reads.ours(u)) {
                    String p = q.getUrl().getPath();
                    Matcher m = CHART.matcher(u);
                    if (p != null && p.matches("/chart(\\.html)?") && m.find()) {              // a chart opens as the app's own chart
                        startActivity(new Intent(Site.this, Main.class).putExtra("sym", Uri.decode(m.group(1))).addFlags(Intent.FLAG_ACTIVITY_CLEAR_TOP | Intent.FLAG_ACTIVITY_SINGLE_TOP));
                        finish();
                        return true;
                    }
                    return false;
                }
                try { Bridge.tab(Site.this, u); } catch (IOException e) { return true; }
                return true;
            }
            @Override public void onPageStarted(WebView v, String u, Bitmap f) { if (!Reads.ours(u) && !"about:blank".equals(u)) v.stopLoading(); }
            @Override public void onPageFinished(WebView v, String u) { if (name == null || name.isEmpty() || v.canGoBack()) { String t = v.getTitle(); if (t != null && !t.isEmpty() && !t.startsWith("http")) title.setText(t.split("[|·—]")[0].trim()); } }
            @Override public boolean onRenderProcessGone(WebView v, RenderProcessGoneDetail d) { finish(); return true; }
        });
        web.loadUrl(url);
    }

    private void back() { if (web != null && web.canGoBack()) web.goBack(); else finish(); }
    @SuppressWarnings("deprecation")
    @SuppressLint("GestureBackNavigation")
    @Override public void onBackPressed() { back(); }
    @Override protected void onDestroy() { if (web != null) { ((ViewGroup) web.getParent()).removeView(web); web.destroy(); } super.onDestroy(); }
}
