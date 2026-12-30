package ai.justhodl.app;

import android.annotation.SuppressLint;
import android.app.Presentation;
import android.app.job.JobInfo;
import android.app.job.JobParameters;
import android.app.job.JobScheduler;
import android.app.job.JobService;
import android.content.ComponentName;
import android.content.Context;
import android.content.SharedPreferences;
import android.graphics.PixelFormat;
import android.hardware.display.DisplayManager;
import android.hardware.display.VirtualDisplay;
import android.media.Image;
import android.media.ImageReader;
import android.os.Handler;
import android.os.Looper;
import android.util.Log;
import android.view.ViewGroup;
import android.webkit.JavascriptInterface;
import android.webkit.WebSettings;
import android.webkit.WebView;
import android.widget.FrameLayout;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import org.json.JSONObject;

/**
 * His YouTube list while the app is closed (Khalid, 2026-12-30: "My phone is always on so isnt justhodl app always working on the background and
 * extracting those videos then"). While the phone charges on Wi-Fi, Android starts this for a few minutes at a time, also with the screen off: the
 * app's own reading page and its page of YouTube stand on a screen of their own that nobody sees, and do what they do while the app is open
 * (ui/src/lib/reader.js). It ends when he opens the app, unplugs the phone or switches it off under YouTube transcripts.
 */
public final class Behind extends JobService implements Tube.Page {
    private static final int JOB = 10;
    private static final long LONGEST = 9 * 60000L;                                             // Android itself ends a job after ten
    private static final Handler UI = new Handler(Looper.getMainLooper());
    private static Behind now;                                                                  // the one at work; main thread only
    private final ExecutorService work = Executors.newFixedThreadPool(2);
    private JobParameters job;
    private ImageReader eye;
    private VirtualDisplay display;
    private Presentation shown;
    private WebView web;
    private Tube tube;
    private final Runnable late = () -> over(20000L);

    /** What he chose on the YouTube page: at all, and on mobile data too. */
    static void choose(Context c, boolean on, boolean data) { box(c).edit().putBoolean("on", on).putBoolean("data", data).apply(); if (!on) c.getSystemService(JobScheduler.class).cancel(JOB); }
    private static SharedPreferences box(Context c) { return c.getSharedPreferences("behind", MODE_PRIVATE); }

    static void plan(Context c, long in) {
        if (!box(c).getBoolean("on", false)) return;
        c.getSystemService(JobScheduler.class).schedule(new JobInfo.Builder(JOB, new ComponentName(c, Behind.class)).setRequiresCharging(true)
            .setRequiredNetworkType(box(c).getBoolean("data", false) ? JobInfo.NETWORK_TYPE_ANY : JobInfo.NETWORK_TYPE_UNMETERED).setMinimumLatency(in).setPersisted(true).build());
    }
    /** A few times a day, in case an update or a restart took it away. */
    static void still(Context c) { if (c.getSystemService(JobScheduler.class).getPendingJob(JOB) == null) plan(c, 60000L); }

    /** He opened the app: it reads by itself now, and one page at a time may renew the sign-in. */
    static void halt() { if (now != null) now.end(); }

    @SuppressLint({"SetJavaScriptEnabled", "AddJavascriptInterface"})
    @Override public boolean onStartJob(JobParameters p) {
        if (Main.up || now != null) return false;
        now = this; job = p;
        try {
            eye = ImageReader.newInstance(540, 1080, PixelFormat.RGBA_8888, 2);
            eye.setOnImageAvailableListener(r -> { try (Image i = r.acquireLatestImage()) { if (i == null) return; } catch (IllegalStateException e) { /* closing */ } }, UI);
            display = getSystemService(DisplayManager.class).createVirtualDisplay("JustHodl videos", 540, 1080, 210, eye.getSurface(), DisplayManager.VIRTUAL_DISPLAY_FLAG_OWN_CONTENT_ONLY);
            shown = new Presentation(this, display.getDisplay());
            FrameLayout all = new FrameLayout(shown.getContext());
            web = new WebView(shown.getContext());
            all.addView(web, new FrameLayout.LayoutParams(-1, -1));
            shown.setContentView(all, new ViewGroup.LayoutParams(-1, -1));
            tube = new Tube(this, all);
            shown.show();
            WebView.setWebContentsDebuggingEnabled(BuildConfig.TESTING);
            WebSettings s = web.getSettings();
            s.setJavaScriptEnabled(true);
            s.setDomStorageEnabled(true);
            s.setAllowFileAccess(false);
            s.setAllowContentAccess(false);
            web.setWebViewClient(new Main.Screens(this, Update.screens(this), () -> over(600000L)));
            web.addJavascriptInterface(this, "JHNative");
            web.loadUrl(App.HOME + "/index.html?behind=1");
        } catch (RuntimeException e) { Log.w("JustHodl", "behind: " + e); end(); return false; }
        UI.postDelayed(late, LONGEST);
        return true;
    }
    @Override public boolean onStopJob(JobParameters p) { if (now == this) { job = null; end(); } return true; }     // unplugged or no Wi-Fi: Android brings it back when both are there
    @Override public void onDestroy() { if (now == this) { job = null; end(); } super.onDestroy(); }

    private void end() {
        UI.removeCallbacks(late);
        if (now == this) now = null;
        if (tube != null) tube.close();
        if (web != null) { WebView w = web; web = null; if (w.getParent() != null) ((ViewGroup) w.getParent()).removeView(w); w.destroy(); }
        if (shown != null) { shown.dismiss(); shown = null; }
        if (display != null) { display.release(); display = null; }
        if (eye != null) { eye.close(); eye = null; }
        work.shutdownNow();
        if (job != null) { JobParameters j = job; job = null; jobFinished(j, false); }
    }
    private void over(long next) { if (now != this) return; Context c = getApplicationContext(); end(); if (!Main.up) UI.postDelayed(() -> { if (!Main.up) plan(c, next); }, 1000L); }

    @Override public Context at() { return shown == null ? this : shown.getContext(); }
    @Override public void answer(int id, boolean ok, Object v) {
        String j = v == null ? "null" : v instanceof String ? JSONObject.quote((String) v) : v.toString();
        UI.post(() -> { if (web != null) web.evaluateJavascript("window.__jhn(" + id + "," + ok + "," + Main.safe(j) + ")", null); });
    }
    @JavascriptInterface public void call(int id, String what, String args) {
        if (work.isShutdown()) return;
        work.execute(() -> {
            try {
                JSONObject a = new JSONObject(args);
                if ("tube".equals(what)) UI.post(() -> { if (web != null) Bridge.tube(this, tube, id, a, null); });
                else if ("behind".equals(what)) { long next = Math.max(20000L, Math.min(12 * 3600000L, a.optLong("again"))); answer(id, true, true); UI.post(() -> over(next)); }
                else answer(id, true, Bridge.plain(this, what, a));
            } catch (Exception e) { answer(id, false, e.getMessage() == null ? e.getClass().getSimpleName() : e.getMessage()); }
        });
    }
}
