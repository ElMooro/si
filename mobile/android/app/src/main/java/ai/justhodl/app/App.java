package ai.justhodl.app;

import android.app.Application;
import android.app.NotificationChannel;
import android.app.NotificationManager;

/** What every part of the app shares. */
public final class App extends Application {
    static final String SITE = "https://justhodl.ai", PROXY = "https://justhodl-data-proxy.raafouis.workers.dev", BUCKET = "https://justhodl-dashboard-live.s3.amazonaws.com";
    static final String SIGN_IN = "https://bdmjenqcyvzouusfcgow.supabase.co";
    /** The screens' own address. It exists nowhere: every read of it is answered inside the app (.invalid never resolves). */
    static final String HOME = "https://justhodl.invalid";
    static final String PRICES = "prices", FEED = "feed";

    @Override public void onCreate() {
        super.onCreate();
        Keys.start(this);
        Reads.start(this);
        NotificationManager n = getSystemService(NotificationManager.class);
        n.createNotificationChannel(new NotificationChannel(PRICES, "Price alerts", NotificationManager.IMPORTANCE_HIGH));
        n.createNotificationChannel(new NotificationChannel(FEED, "Messages on your charts", NotificationManager.IMPORTANCE_DEFAULT));
    }
}
