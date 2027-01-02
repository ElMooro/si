package ai.justhodl.app;

import android.Manifest;
import android.app.Notification;
import android.app.NotificationManager;
import android.app.PendingIntent;
import android.app.job.JobInfo;
import android.app.job.JobParameters;
import android.app.job.JobScheduler;
import android.app.job.JobService;
import android.content.ComponentName;
import android.content.Context;
import android.content.Intent;
import android.content.SharedPreferences;
import android.content.pm.PackageManager;
import android.os.Build;
import android.util.Log;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Calendar;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.TimeZone;
import org.json.JSONArray;
import org.json.JSONObject;

/** While the app is closed: about every 15 minutes, the prices with an alert on them and what was written on the owner's charts. */
public final class Watch extends JobService {
    private static final int JOB = 7, LEFT = 8, DAY = 9;
    private Thread run;

    static SharedPreferences box(Context c) { return c.getSharedPreferences("watch", MODE_PRIVATE); }

    static void plan(Context c) {
        JobScheduler s = c.getSystemService(JobScheduler.class);
        boolean want = open(c).length() > 0 || !Keys.get("floor").isEmpty(), is = s.getPendingJob(JOB) != null;
        if (want && !is) s.schedule(new JobInfo.Builder(JOB, new ComponentName(c, Watch.class)).setPeriodic(15 * 60000L).setRequiredNetworkType(JobInfo.NETWORK_TYPE_ANY).setPersisted(true).build());
        else if (!want && is) s.cancel(JOB);
    }

    /** A newer app is looked for a minute after this one leaves the screen, and a few times a day. */
    static void renew(Context c, boolean left) {
        JobScheduler s = c.getSystemService(JobScheduler.class);
        ComponentName me = new ComponentName(c, Watch.class);
        if (left) s.schedule(new JobInfo.Builder(LEFT, me).setMinimumLatency(60000L).setRequiredNetworkType(JobInfo.NETWORK_TYPE_ANY).build());
        else if (s.getPendingJob(DAY) == null) s.schedule(new JobInfo.Builder(DAY, me).setPeriodic(6 * 3600000L).setRequiredNetworkType(JobInfo.NETWORK_TYPE_ANY).setPersisted(true).build());
    }

    static JSONArray open(Context c) { try { return new JSONArray(box(c).getString("alerts", "[]")); } catch (Exception e) { return new JSONArray(); } }

    /** The screens give the whole list of open alerts, and hear which of them went off while they were closed. */
    static synchronized JSONObject alerts(Context c, JSONArray list) throws Exception {
        JSONArray fired = new JSONArray(box(c).getString("fired", "[]"));
        List<String> gone = new ArrayList<>();
        for (int i = 0; i < fired.length(); i++) gone.add(fired.getString(i));
        JSONArray left = new JSONArray();
        for (int i = 0; i < list.length(); i++) if (!gone.contains(list.getJSONObject(i).getString("id"))) left.put(list.getJSONObject(i));
        box(c).edit().putString("alerts", left.toString()).putString("fired", "[]").apply();
        plan(c);
        return new JSONObject().put("fired", fired);
    }

    @Override public boolean onStartJob(JobParameters p) {
        run = new Thread(() -> {
            if (p.getJobId() == DAY) Behind.still(this);
            if (p.getJobId() != JOB) { Update.quietly(this); jobFinished(p, false); return; }
            try { prices(this); } catch (Exception e) { Log.w("JustHodl", "prices: " + e); }
            try { feed(this); } catch (Exception e) { Log.w("JustHodl", "feed: " + e); }
            SharedPreferences b = box(this);
            if (System.currentTimeMillis() - b.getLong("looked", 0) > 6 * 3600000L) { b.edit().putLong("looked", System.currentTimeMillis()).apply(); Update.look(this); }
            jobFinished(p, false);
        }, "watch");
        run.start();
        return true;
    }
    @Override public boolean onStopJob(JobParameters p) { if (run != null) run.interrupt(); return false; }

    /** US stocks have no new price at night or at the weekend. */
    static boolean stocksMove(long at) {
        Calendar n = Calendar.getInstance(TimeZone.getTimeZone("America/New_York"), Locale.US);
        n.setTimeInMillis(at);
        int d = n.get(Calendar.DAY_OF_WEEK), h = n.get(Calendar.HOUR_OF_DAY);
        return d != Calendar.SATURDAY && d != Calendar.SUNDAY && h >= 4 && h < 21;
    }

    static JSONObject read(String path) throws Exception {
        Reads.Answer a = Reads.get("/_jh/p/" + path, false);
        return a.status == 200 && !a.old ? new JSONObject(new String(a.body, StandardCharsets.UTF_8)) : new JSONObject();
    }

    static void prices(Context c) throws Exception {
        JSONArray l = open(c);
        if (l.length() == 0) return;
        Map<String, Double> px = new HashMap<>();
        List<String> stocks = new ArrayList<>(), rest = new ArrayList<>();
        for (int i = 0; i < l.length(); i++) {
            JSONObject a = l.getJSONObject(i);
            List<String> to = a.optBoolean("stock") ? stocks : rest;
            if (!to.contains(a.getString("sym"))) to.add(a.getString("sym"));
        }
        if (!stocks.isEmpty() && stocksMove(System.currentTimeMillis())) {
            StringBuilder q = new StringBuilder();
            for (String s : stocks.subList(0, Math.min(60, stocks.size()))) q.append(q.length() > 0 ? "," : "").append(s.replace('-', '.'));
            JSONObject t = read("quotes?tickers=" + URLEncoder.encode(q.toString(), "UTF-8")).optJSONObject("tickers");
            if (t != null) for (String s : stocks) { JSONObject x = t.optJSONObject(s.replace('-', '.')); if (x != null && x.optDouble("price", 0) > 0) px.put(s, x.getDouble("price")); }
        }
        for (String s : rest.subList(0, Math.min(12, rest.size()))) {
            JSONArray b = read("yf-ohlc?symbol=" + URLEncoder.encode(s, "UTF-8") + "&range=5d&interval=1d&nowarehouse=1").optJSONArray("bars");
            if (b != null && b.length() > 0 && b.getJSONObject(b.length() - 1).optDouble("close", 0) > 0) px.put(s, b.getJSONObject(b.length() - 1).getDouble("close"));
        }
        List<JSONObject> hit = new ArrayList<>();
        synchronized (Watch.class) {                       // read again: the screens may have changed the list meanwhile
            JSONArray now = open(c), left = new JSONArray(), fired = new JSONArray(box(c).getString("fired", "[]"));
            for (int i = 0; i < now.length(); i++) {
                JSONObject a = now.getJSONObject(i);
                Double v = px.get(a.getString("sym"));
                if (v != null && ("up".equals(a.getString("op")) ? v >= a.getDouble("px") : v <= a.getDouble("px"))) { hit.add(a.put("now", v)); fired.put(a.getString("id")); } else left.put(a);
            }
            if (!hit.isEmpty()) box(c).edit().putString("alerts", left.toString()).putString("fired", fired.toString()).commit();
        }
        for (JSONObject a : hit) say(c, App.PRICES, a.getString("id").hashCode(), a.optString("name", a.getString("sym")) + " is " + ("up".equals(a.getString("op")) ? "above " : "below ") + money(a.getDouble("px")), "Now " + money(a.getDouble("now")), "sym", a.getString("sym"));
    }

    static String money(double v) { return String.format(Locale.US, Math.abs(v) >= 1 ? "%,.2f" : "%.5f", v); }

    static void feed(Context c) throws Exception {
        String s = Keys.get("floor"), url = Reads.floor();
        if (s.isEmpty() || url.isEmpty() || Main.up) return;
        String after = box(c).getString("feed", "");
        JSONObject h = new JSONObject().put("Content-Type", "application/json").put("Authorization", "Bearer " + s);
        Reads.Answer a = Reads.post(url, "POST", h, new JSONObject().put("op", "news").put("after", after.isEmpty() ? String.valueOf(System.currentTimeMillis() - 900000L) : after).toString());
        if (a.status != 200) return;
        JSONObject r = new JSONObject(new String(a.body, StandardCharsets.UTF_8));
        box(c).edit().putString("feed", r.getString("at")).apply();
        JSONArray l = r.getJSONArray("list");
        for (int i = Math.max(0, l.length() - 4); i < l.length(); i++) {
            JSONObject m = l.getJSONObject(i);
            say(c, App.FEED, ("m" + m.getLong("at")).hashCode(), m.optBoolean("report") ? "Somebody reported a post" : m.getString("name"), m.getString("text"), "tab", "feed");
        }
    }

    static void say(Context c, String channel, int id, String title, String text, String key, String value) {
        if (Build.VERSION.SDK_INT >= 33 && c.checkSelfPermission(Manifest.permission.POST_NOTIFICATIONS) != PackageManager.PERMISSION_GRANTED) return;
        Intent to = new Intent(c, Main.class).setAction("open." + id).putExtra(key, value).addFlags(Intent.FLAG_ACTIVITY_NEW_TASK);
        c.getSystemService(NotificationManager.class).notify(id, new Notification.Builder(c, channel).setSmallIcon(R.drawable.ic_note).setColor(0xFFE9BD62).setContentTitle(title).setContentText(text).setStyle(new Notification.BigTextStyle().bigText(text)).setAutoCancel(true)
            .setContentIntent(PendingIntent.getActivity(c, id, to, PendingIntent.FLAG_UPDATE_CURRENT | PendingIntent.FLAG_IMMUTABLE)).build());
    }
}
